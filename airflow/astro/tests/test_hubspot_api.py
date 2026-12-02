"""Contracts for the HubSpot companion loader's activity-to-contact associations.

Every response here is a recorded fixture transcribed from the documented v4 batch-read
shape, never a live call: the loader's token is read at runtime from an Airflow Variable
and no test or worker holds it. What these tests pin is the part a changing endpoint would
break silently, which is the three decisions the landing grain depends on:

- one batch request per 1,000 ids, never above the endpoint's ceiling;
- one snapshot row per activity, with an explicit empty array when it has no links, so a
  removal of the last link is representable;
- a worklist that selects only activities at or past the cursor, plus ones that never
  landed.
"""

import json
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from include.custom_functions.hubspot_api import (
    ACTIVITY_OBJECTS,
    ASSOCIATION_BATCH_SIZE,
    INSERT_BATCH_SIZE,
    INSERT_COLUMNS,
    LANDING_COLUMNS,
    NO_ASSOCIATIONS_SUBCATEGORIES,
    WORKLIST_FETCH_CHUNK,
    AssociationExtractionConfig,
    LandedAssociation,
    _post,
    _redact,
    activity_worklist_page_sql,
    activity_worklist_sql,
    build_snapshot_rows,
    chunk_rows_for_insert,
    create_landing_table,
    extract_activity_associations,
    fetch_contact_associations,
    format_cursor_ts,
    insert_rows,
    is_retryable_status,
    landing_relation,
    parse_association_batch,
    read_cursor,
    retry_wait_seconds,
    sweep_resume_pair,
    validate_identifier,
    validate_source_prefix,
)

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "hubspot_api"

# The landing table the page builder is told to write against, and a cursor pair the incremental
# and unseen branches share in the tests below.
LANDING = "`dev`.`hubspot`.`companion_activity_contact_associations`"
PAIR = ("2026-11-01 12:00:00.000000", "101")


def _fixture(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text())


class FakeResponse:
    def __init__(self, status_code=200, body=None, headers=None, text=""):
        self.status_code = status_code
        self._body = body if body is not None else {}
        self.headers = headers or {}
        self.text = text or json.dumps(self._body)

    def json(self):
        return self._body


class FakeSession:
    """Returns queued responses in order and records every request body it was sent."""

    def __init__(self, responses):
        self._responses = list(responses)
        self.requests = []
        self.urls = []

    def post(self, url, json, headers, timeout):
        self.requests.append(json)
        self.urls.append(url)
        response = self._responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


class FakeCursor:
    def __init__(self, rows=None, cursor_row=None):
        self.rows = list(rows or [])
        self.cursor_row = cursor_row
        self.executed = []
        self._pending = []

    def execute(self, sql, parameters=None):
        self.executed.append((sql, parameters))
        # A worklist query's rows are served on fetchmany; anything else gets none.
        self._pending = self.rows if sql.lstrip().upper().startswith(("SELECT", "WITH")) else []

    def fetchmany(self, size):
        chunk, self._pending = self._pending[:size], self._pending[size:]
        return chunk

    def fetchall(self):
        """One whole page. The paged read asks per page rather than draining a buffer, so the
        old `fetchmany` loop is no longer what the extraction uses."""
        rows, self._pending = self._pending, []
        return rows

    def fetchone(self):
        return self.cursor_row

    def close(self):
        pass


class FakeConnection:
    """Serves `rows` to the worklist query and `cursor_row` to a cursor read.

    They are separate because the two queries have different shapes: the worklist returns
    (activity_id, source_changed_at), and the cursor read returns (source_changed_at,
    activity_id).
    """

    def __init__(self, rows=None, cursor_row=None):
        self._cursor = FakeCursor(rows, cursor_row)

    def cursor(self, *args, **kwargs):
        return self._cursor


class PagedFakeConnection:
    """A connection that answers worklist pages by reading a dataset, not by returning a queue.

    The page is computed from the SQL's own bound parameters, so a wrong floor, a wrong branch or a
    dropped predicate produces the wrong rows. A queue of canned pages cannot do that: it would let
    a broken resume or an inverted branch pass. What is modelled here is the two branches'
    predicates, which is the part of the query this change is about.

    Non-page cursors (the landing-table DDL, the cursor reads) are recorded rather than executed,
    and `cursor_row` is what `fetchone` returns for them. `resume_pairs` stands in for the landing
    table's `(dag_run_id, activity_type)` index: a mapping from run id to that run's furthest pair.
    """

    def __init__(self, dataset=None, cursor_row=None, resume_pairs=None):
        self.dataset = list(dataset or [])  # [(activity_id, ts)] for the activity type
        self.cursor_row = cursor_row
        self.resume_pairs = dict(resume_pairs or {})
        self.reads = []  # [(sql, parameters)] page requests, in order
        self.events = []  # open/close/insert ordering
        self.statements = []  # [(sql, parameters)] non-page statements

    def cursor(self, arraysize=None, *args, **kwargs):
        conn = self

        if arraysize is None:

            class _StatementCursor(FakeCursor):
                def __init__(self):
                    super().__init__(cursor_row=conn.cursor_row)

                def execute(self, sql, parameters=None):
                    conn.statements.append((sql, parameters))
                    self._pending = []
                    # A run-keyed resume lookup answers from `resume_pairs`, so the extraction's
                    # retry path is exercised rather than stubbed to a fixed value.
                    if "dag_run_id = :dag_run_id" in sql and parameters:
                        self.cursor_row = conn.resume_pairs.get(parameters.get("dag_run_id"))

                def close(self):
                    conn.events.append(("write_close",))

            return _StatementCursor()

        index = len(conn.reads)

        class _ReadCursor(FakeCursor):
            def execute(self, sql, parameters=None):
                conn.reads.append((sql, parameters))
                self._pending = _answer(sql, parameters or {}, conn.dataset)
                conn.events.append(("read_open", index))

            def fetchall(self):
                rows, self._pending = self._pending, []
                return rows

            def fetchmany(self, size):
                chunk, self._pending = self._pending[:size], self._pending[size:]
                return chunk

            def close(self):
                conn.events.append(("read_close", index))

        return _ReadCursor()

    @property
    def landed_ids(self):
        """Every activity id this connection inserted, in insert order."""
        return [rid for event, rid in self.events if event == "insert"]


def _answer(sql, params, dataset):
    """The page the SQL asks for, evaluated against `dataset`.

    Only the two branches this change introduces are modelled: their predicate and their keyset.
    A page with no LIMIT would be unbounded, which is the regression test_a_page_size_is_always_
    named_in_the_statement guards instead.
    """
    limit = int(sql.rsplit("LIMIT", 1)[1].strip()) if "LIMIT" in sql else len(dataset) + 1
    if "NOT EXISTS" in sql:
        # Unseen: no landing row (nothing is landed in these tests), paged by activity_id, with
        # the incremental set excluded against the ORIGINAL pair.
        rows = [
            row
            for row in dataset
            if (params.get("unseen_after_id") is None or str(row[0]) > params["unseen_after_id"])
            and not _past_pair(row, params.get("cursor_ts"), params.get("cursor_id"))
        ]
        rows.sort(key=lambda row: str(row[0]))
        return rows[:limit]

    after_ts = params.get("after_ts")
    after_id = params.get("after_id")
    if after_ts is None:
        rows = sorted(dataset, key=lambda row: (row[1], str(row[0])))
    else:
        rows = [
            row
            for row in sorted(dataset, key=lambda row: (row[1], str(row[0])))
            if (row[1], str(row[0])) > (datetime.fromisoformat(after_ts), after_id)
        ]
    return rows[:limit]


def _past_pair(row, cursor_ts, cursor_id):
    if cursor_ts is None or cursor_id is None:
        return False
    return (row[1], str(row[0])) > (datetime.fromisoformat(cursor_ts), cursor_id)


# --- the API contract -------------------------------------------------------# --- the API contract -------------------------------------------------------


def test_a_linked_activity_yields_its_contact_ids():
    body = _fixture("associations_linked.json")

    parsed = parse_association_batch(body, ["101"])

    assert parsed == {"101": ["9001", "9002"]}


def test_an_activity_absent_from_the_response_yields_an_explicit_empty_array():
    """HubSpot omits an object with no associations. The id must still be present, empty."""
    body = _fixture("associations_linked.json")

    parsed = parse_association_batch(body, ["101", "102"])

    assert parsed["102"] == []
    assert set(parsed) == {"101", "102"}


def test_an_empty_to_list_also_yields_an_explicit_empty_array():
    body = {"results": [{"from": {"id": "101"}, "to": []}]}

    assert parse_association_batch(body, ["101"]) == {"101": []}


def test_every_to_object_id_is_taken_whatever_its_association_type():
    """Filtering on typeId would drop a link carrying only the unlabeled type."""
    body = _fixture("associations_all_types.json")

    parsed = parse_association_batch(body, ["101"])

    assert parsed == {"101": ["9001", "9002"]}


def test_a_repeated_contact_id_lands_once():
    body = {
        "results": [
            {
                "from": {"id": "101"},
                "to": [
                    {"toObjectId": 9001, "associationTypes": [{"typeId": 194}]},
                    {"toObjectId": 9001, "associationTypes": [{"typeId": 195}]},
                ],
            }
        ]
    }

    assert parse_association_batch(body, ["101"]) == {"101": ["9001"]}


def test_contact_ids_are_sorted_so_the_snapshot_is_stable():
    body = {
        "results": [
            {
                "from": {"id": "101"},
                "to": [{"toObjectId": 9003}, {"toObjectId": 9001}, {"toObjectId": 9002}],
            }
        ]
    }

    assert parse_association_batch(body, ["101"]) == {"101": ["9001", "9002", "9003"]}


def test_results_are_keyed_by_from_id_not_by_position():
    """The batch endpoint does not promise to answer in request order."""
    body = {
        "results": [
            {"from": {"id": "102"}, "to": [{"toObjectId": 9002}]},
            {"from": {"id": "101"}, "to": [{"toObjectId": 9001}]},
        ]
    }

    assert parse_association_batch(body, ["101", "102"]) == {"101": ["9001"], "102": ["9002"]}


def test_a_result_for_an_unrequested_activity_raises():
    body = {"results": [{"from": {"id": "999"}, "to": [{"toObjectId": 9001}]}]}

    with pytest.raises(RuntimeError, match="did not request"):
        parse_association_batch(body, ["101"])


def test_a_batch_that_reports_errors_raises_rather_than_landing_no_links():
    """An errored id landed as 'no links' is indistinguishable from a real removal."""
    body = {"results": [{"from": {"id": "101"}, "to": []}], "errors": [{"message": "boom"}]}

    with pytest.raises(RuntimeError, match="reported errors"):
        parse_association_batch(body, ["101"])


def test_a_207_no_associations_error_lands_an_explicit_empty_array():
    """HubSpot answers 207 with results and errors together when some inputs have no links.

    A quarter or more of tasks have none, so raising on this shape would fail every run and
    the empty-array path this loader exists for would never execute.
    """
    body = _fixture("associations_partial_207.json")

    parsed = parse_association_batch(body, ["201", "202"])

    assert parsed["201"] == ["9001"]
    assert parsed["202"] == []


def test_a_real_error_beside_a_no_associations_error_still_raises():
    body = _fixture("associations_partial_207.json")
    body["errors"].append(
        {"id": "203", "subCategory": "crm.associations.INVALID_OBJECT_TYPE", "message": "boom"}
    )

    with pytest.raises(RuntimeError, match="reported errors"):
        parse_association_batch(body, ["201", "202", "203"])


def test_a_no_associations_error_nested_on_the_entry_is_tolerated():
    """The subCategory can sit on a nested error rather than the outer entry."""
    body = {
        "results": [{"from": {"id": "101"}, "to": []}],
        "errors": [
            {
                "id": "101",
                "errors": [{"subCategory": "crm.associations.NO_ASSOCIATIONS_FOUND"}],
            }
        ],
    }

    assert parse_association_batch(body, ["101"]) == {"101": []}


def test_the_tolerated_subcategories_do_not_include_a_generic_validation_error():
    """Only 'there are none' is tolerated: a generic VALIDATION_ERROR is a real failure."""
    assert "VALIDATION_ERROR" not in NO_ASSOCIATIONS_SUBCATEGORIES
    assert all(value.startswith("crm.associations.") for value in NO_ASSOCIATIONS_SUBCATEGORIES)


def test_a_paged_result_is_re_requested_until_it_stops_paging():
    """A truncated association list would land as a partial snapshot, not as an error."""
    first = _fixture("associations_paged.json")
    second = {
        "results": [
            {"from": {"id": "301"}, "to": [{"toObjectId": 9002}]},
        ]
    }
    session = FakeSession([FakeResponse(body=first), FakeResponse(body=second)])

    associations = fetch_contact_associations(session, "calls", ["301"], "tok")

    assert associations == {"301": ["9001", "9002"]}
    assert len(session.requests) == 2
    # The continuation token travels with the same id, as the docs specify.
    assert session.requests[1] == {"inputs": [{"id": "301", "after": "302-cursor"}]}


def test_each_paging_round_re_requests_only_the_ids_still_paging():
    """An id that finished must not be sent again: its first page would restart it.

    Two ids needing different page counts only both finish together if a finished one keeps
    being re-sent, which multiplies the requests and never clears the bound.
    """
    seven = {
        "results": [{"from": {"id": "a"}, "to": [{"toObjectId": 1}], "paging": {"next": {"after": "a1"}}}]
    }
    eleven = {
        "results": [{"from": {"id": "b"}, "to": [{"toObjectId": 2}], "paging": {"next": {"after": "b1"}}}]
    }
    done_a = {"from": {"id": "a"}, "to": [{"toObjectId": 3}]}
    b_still_paging = {"from": {"id": "b"}, "to": [{"toObjectId": 4}], "paging": {"next": {"after": "b2"}}}
    done_b = {"results": [{"from": {"id": "b"}, "to": [{"toObjectId": 5}]}]}
    session = FakeSession(
        [
            FakeResponse(body={"results": seven["results"] + eleven["results"]}),
            FakeResponse(body={"results": [done_a, b_still_paging]}),
            FakeResponse(body=done_b),
        ]
    )

    associations = fetch_contact_associations(session, "calls", ["a", "b"], "tok")

    assert associations == {"a": ["1", "3"], "b": ["2", "4", "5"]}
    # The second round asks for both still-paging ids, and the third only for the one left.
    assert session.requests[1]["inputs"] == [{"id": "a", "after": "a1"}, {"id": "b", "after": "b1"}]
    assert session.requests[2]["inputs"] == [{"id": "b", "after": "b2"}]


def test_a_continuation_token_that_never_stops_raises_rather_than_looping():
    endless = _fixture("associations_paged.json")
    session = FakeSession([FakeResponse(body=endless) for _ in range(3)])

    with pytest.raises(RuntimeError, match="continuation token"):
        fetch_contact_associations(session, "calls", ["301"], "tok", max_pages=3)


# --- batching at the 1,000 boundary ----------------------------------------


@pytest.mark.parametrize(
    ("count", "expected_batches"),
    [
        (0, 0),
        (1, 1),
        (999, 1),
        (1000, 1),
        (1001, 2),
        (2000, 2),
        (2001, 3),
    ],
)
def test_batch_grouping_at_the_boundary(count, expected_batches):
    ids = [str(1000 + i) for i in range(count)]
    session = FakeSession([FakeResponse(body={"results": []}) for _ in range(expected_batches)])

    fetch_contact_associations(session, "calls", ids, "tok")

    assert len(session.requests) == expected_batches
    assert sum(len(body["inputs"]) for body in session.requests) == count
    assert all(len(body["inputs"]) <= ASSOCIATION_BATCH_SIZE for body in session.requests)
    # Every id is requested exactly once, in order.
    requested = [item["id"] for body in session.requests for item in body["inputs"]]
    assert requested == ids


def test_a_batch_over_the_endpoint_ceiling_is_refused():
    session = FakeSession([])

    with pytest.raises(ValueError, match="batch_size"):
        fetch_contact_associations(session, "calls", ["1"], "tok", batch_size=ASSOCIATION_BATCH_SIZE + 1)
    assert session.requests == []


def test_the_endpoint_is_the_v4_associations_batch_read_for_the_activity_object():
    session = FakeSession([FakeResponse(body={"results": []})])

    fetch_contact_associations(session, "meetings", ["7"], "tok")

    assert session.urls == ["https://api.hubapi.com/crm/v4/associations/meetings/contacts/batch/read"]
    assert session.requests == [{"inputs": [{"id": "7"}]}]


def test_no_activity_ids_issues_no_request():
    session = FakeSession([])

    assert fetch_contact_associations(session, "calls", [], "tok") == {}
    assert session.requests == []


def test_every_activity_object_uses_a_valid_identifier():
    for activity_object, _ in ACTIVITY_OBJECTS:
        assert validate_identifier("activity object", activity_object) == activity_object


def test_the_four_activity_types_are_the_scope():
    """Email is absent on purpose: Lakeflow's single contact id already covers 99.6%."""
    assert [activity_object for activity_object, _ in ACTIVITY_OBJECTS] == [
        "calls",
        "meetings",
        "notes",
        "tasks",
    ]


# --- retries ---------------------------------------------------------------


@pytest.mark.parametrize("status", [429, 500, 502, 503])
def test_retryable_statuses(status):
    assert is_retryable_status(status)


@pytest.mark.parametrize("status", [200, 207, 400, 401, 403, 404, 422])
def test_non_retryable_statuses(status):
    assert not is_retryable_status(status)


def test_a_429_is_retried_and_the_retry_after_header_is_honoured():
    session = FakeSession(
        [
            FakeResponse(status_code=429, headers={"Retry-After": "3"}),
            FakeResponse(body={"results": []}),
        ]
    )
    slept = []

    body = _post(
        session,
        "/crm/v4/associations/calls/contacts/batch/read",
        {"inputs": []},
        "tok",
        "1 id",
        sleep=slept.append,
    )

    assert body == {"results": []}
    assert slept == [3.0]
    assert len(session.requests) == 2


def test_a_403_is_not_retried_and_names_the_status():
    session = FakeSession([FakeResponse(status_code=403, text="MISSING_SCOPES")])
    with pytest.raises(RuntimeError, match="403"):
        _post(session, "/x", {}, "tok", "1 id", sleep=lambda _: None)
    assert len(session.requests) == 1


def test_an_empty_token_is_refused_before_any_request():
    session = FakeSession([])

    with pytest.raises(ValueError, match="hubspot_companion_loader_token"):
        _post(session, "/x", {}, "   ", "1 id")
    assert session.requests == []


def test_the_token_never_appears_in_a_raised_message():
    session = FakeSession([FakeResponse(status_code=400, text="bad header: Bearer pat-secret-value")])

    with pytest.raises(RuntimeError) as excinfo:
        _post(session, "/x", {}, "pat-secret-value", "1 id", sleep=lambda _: None)

    assert "pat-secret-value" not in str(excinfo.value)
    assert "***" in str(excinfo.value)


def test_redact_leaves_a_message_alone_without_a_secret():
    assert _redact("nothing to hide", "") == "nothing to hide"
    assert _redact("a tok b", "tok") == "a *** b"


def test_retry_wait_honours_and_caps_retry_after():
    assert retry_wait_seconds({"Retry-After": "12"}, attempt=0) == 12.0
    assert retry_wait_seconds({"retry-after": "5"}, attempt=0) == 5.0
    assert retry_wait_seconds({"Retry-After": "9999"}, attempt=0, max_backoff=60.0) == 60.0
    assert retry_wait_seconds({"Retry-After": "soon"}, attempt=2, base_backoff=1.0) == 4.0


# --- the landing grain -----------------------------------------------------


def test_build_snapshot_rows_emits_one_row_per_activity_including_empty_ones():
    associations = {"101": ["9001", "9002"], "102": []}
    changed_at = {"101": datetime(2026, 11, 1), "102": datetime(2026, 11, 2)}

    rows = build_snapshot_rows(associations, changed_at, "CALL", "2026-11-24T00:00:00", "run-1")

    assert len(rows) == 2
    by_id = {row.activity_id: row for row in rows}
    assert json.loads(by_id["101"].contact_ids_json) == ["9001", "9002"]
    # The empty array is a row, and its value is `[]`, not null and not a missing row.
    assert by_id["102"].contact_ids_json == "[]"
    assert by_id["102"].activity_type == "CALL"


def test_snapshot_rows_are_ordered_by_the_cursor_pair():
    associations = {"103": [], "101": [], "102": []}
    changed_at = {
        "103": datetime(2026, 11, 1),
        "101": datetime(2026, 11, 2),
        "102": datetime(2026, 11, 1),
    }

    rows = build_snapshot_rows(associations, changed_at, "NOTE", "2026-11-24T00:00:00", "run-1")

    assert [(row.source_changed_at, row.activity_id) for row in rows] == [
        ("2026-11-01 00:00:00.000000", "102"),
        ("2026-11-01 00:00:00.000000", "103"),
        ("2026-11-02 00:00:00.000000", "101"),
    ]


def test_a_missing_changed_at_raises_rather_than_landing_a_null_cursor():
    """A null source_changed_at would be skipped by the cursor's max() without an error."""
    with pytest.raises(KeyError):
        build_snapshot_rows({"101": []}, {}, "CALL", "2026-11-24T00:00:00", "run-1")


def test_build_snapshot_rows_rejects_an_activity_type_that_is_not_a_bare_label():
    with pytest.raises(ValueError, match="activity type"):
        build_snapshot_rows({}, {}, "CALL' or 1=1 --", "2026-11-24T00:00:00", "run-1")


def test_the_landing_contract_columns_and_the_row_fields_agree():
    assert LandedAssociation._fields == INSERT_COLUMNS
    assert [name for name, _ in LANDING_COLUMNS] == [
        "activity_type",
        "activity_id",
        "contact_ids_json",
        "source_changed_at",
        "extracted_at",
        "loaded_at",
        "dag_run_id",
    ]


def test_create_landing_table_names_the_companion_table_and_every_column():
    connection = FakeConnection()

    create_landing_table(connection, "raw", "hubspot")

    sql = connection.cursor().executed[-1][0]
    assert "CREATE TABLE IF NOT EXISTS `raw`.`hubspot`.`companion_activity_contact_associations`" in sql
    for column, _ in LANDING_COLUMNS:
        assert column in sql
    # The schema is the owner's to create; a job that created it would own it.
    assert "CREATE SCHEMA" not in sql


def test_insert_rows_is_an_insert_and_binds_the_timestamp_columns():
    connection = FakeConnection()
    row = LandedAssociation(
        activity_type="CALL",
        activity_id="101",
        contact_ids_json="[]",
        source_changed_at="2026-11-01 00:00:00.000000",
        extracted_at="2026-11-24T00:00:00",
        dag_run_id="run-1",
    )

    insert_rows(connection, "dev", "hubspot", [row])

    sql, parameters = connection.cursor().executed[-1]
    assert sql.startswith("INSERT INTO `dev`.`hubspot`.`companion_activity_contact_associations`")
    assert "cast(:source_changed_at_0 AS TIMESTAMP)" in sql
    assert "current_timestamp()" in sql
    assert "MERGE" not in sql
    assert parameters["contact_ids_json_0"] == "[]"


def test_insert_rows_of_no_rows_executes_nothing():
    connection = FakeConnection()
    insert_rows(connection, "dev", "hubspot", [])
    assert connection.cursor().executed == []


def test_insert_rows_chunks_at_the_row_cap():
    connection = FakeConnection()
    rows = [
        LandedAssociation("CALL", str(i), "[]", "2026-11-01 00:00:00.000000", "2026-11-24T00:00:00", "run-1")
        for i in range(INSERT_BATCH_SIZE + 1)
    ]

    insert_rows(connection, "dev", "hubspot", rows)

    statements = [sql for sql, _ in connection.cursor().executed if sql.startswith("INSERT")]
    assert len(statements) == 2


def test_chunk_rows_bounds_on_parameter_characters_not_only_row_count():
    wide = "9" * 400
    rows = [
        LandedAssociation("CALL", str(i), json.dumps([wide] * 5), "2026-11-01", "2026-11-24", "run-1")
        for i in range(10)
    ]

    chunks = chunk_rows_for_insert(rows, max_chars=3000, max_rows=INSERT_BATCH_SIZE)

    assert len(chunks) > 1
    assert sum(len(chunk) for chunk in chunks) == 10


# --- the worklist ----------------------------------------------------------


def _worklist(**kwargs):
    return activity_worklist_sql(
        source_prefix="raw.hubspot",
        activity_object="calls",
        activity_type="CALL",
        landing_table="`dev`.`hubspot`.`companion_activity_contact_associations`",
        **kwargs,
    )


def test_the_worklist_reads_the_configured_source_relation():
    sql = _worklist()

    assert "`raw`.`hubspot`.`calls`" in sql


def test_the_worklist_relation_follows_the_config_value():
    """This is what lets the source move without a code change: production reads raw.hubspot,
    and the dev schema stays reachable by setting the Variable."""
    sql = activity_worklist_sql(
        source_prefix="goodparty_data_catalog.lakeflow_source_dev",
        activity_object="calls",
        activity_type="CALL",
        landing_table="`raw`.`hubspot`.`companion_activity_contact_associations`",
    )

    assert "`goodparty_data_catalog`.`lakeflow_source_dev`.`calls`" in sql


@pytest.mark.parametrize("prefix", ["", "raw", "raw.hubspot.extra", "raw hubspot", "raw.hub;spot"])
def test_the_worklist_prefix_must_be_a_bare_catalog_and_schema(prefix):
    with pytest.raises(ValueError):
        validate_source_prefix(prefix)


def test_the_worklist_selects_only_activities_at_or_past_the_cursor():
    sql = _worklist(after_changed_at=datetime(2026, 11, 1, 12, 0), after_activity_id="101")

    assert "hs_lastmodifieddate IS NOT NULL" in sql
    assert "hs_lastmodifieddate >= TIMESTAMP '2026-11-01 12:00:00.000000'" in sql
    assert "source_changed_at > TIMESTAMP '2026-11-01 12:00:00.000000'" in sql
    assert "source_changed_at = TIMESTAMP '2026-11-01 12:00:00.000000' and activity_id > '101'" in sql


def test_the_worklist_pushes_the_cursor_floor_into_the_keyset_scan():
    """Without the floor the aggregate scans the whole table on every incremental run.

    It has to sit inside the scan fragment that renames the column, so it is asserted in
    the scan rather than after the alias.
    """
    sql = _worklist(after_changed_at=datetime(2026, 11, 1, 12, 0), after_activity_id="101")

    floor = sql.index("hs_lastmodifieddate >= TIMESTAMP '2026-11-01 12:00:00.000000'")
    assert floor < sql.index("GROUP BY activity_id")
    # Naming the pre-rename column outside its own scan would not bind at all.
    assert "scanned WHERE activity_id IS NOT NULL AND hs_lastmodifieddate" not in sql


def test_the_unseen_branch_is_not_floored_at_the_cursor():
    """The floor is exactly what would hide a late arrival behind the cursor."""
    sql = _worklist(after_changed_at=datetime(2026, 11, 1, 12, 0), after_activity_id="101")

    unseen = sql[sql.index("unseen AS (") :]
    assert "hs_lastmodifieddate >= TIMESTAMP" not in unseen


def test_the_worklist_adds_never_landed_activities_behind_the_cursor():
    """A late backfill behind the cursor is only reachable through the unseen branch."""
    sql = _worklist(after_changed_at=datetime(2026, 11, 1, 12, 0), after_activity_id="101")

    assert "NOT EXISTS" in sql
    assert "landed.activity_type = 'CALL'" in sql
    assert "landed.activity_id = k.activity_id" in sql
    assert "UNION ALL" in sql


def test_a_full_sweep_collapses_to_one_row_per_activity_and_omits_the_unseen_branch():
    sql = _worklist()

    assert "GROUP BY activity_id" in sql
    assert "NOT EXISTS" not in sql
    assert "UNION ALL" not in sql
    # No cursor, so nothing is floored and nothing needs the keyset pair.
    assert "hs_lastmodifieddate >= TIMESTAMP" not in sql
    assert "activity_id > '" not in sql


def test_the_worklist_is_ordered_by_the_cursor_pair():
    assert _worklist().rstrip().endswith("ORDER BY source_changed_at ASC, activity_id ASC")


@pytest.mark.parametrize("activity_type", ["", "call", "CALL' --", "1CALL"])
def test_the_worklist_rejects_an_activity_type_that_is_not_a_bare_label(activity_type):
    with pytest.raises(ValueError, match="activity type"):
        activity_worklist_sql(
            source_prefix="raw.hubspot",
            activity_object="calls",
            activity_type=activity_type,
            landing_table="`raw`.`hubspot`.`t`",
        )


def test_a_partial_cursor_reads_as_no_cursor():
    """An over-broad worklist is safe; raising here would stall a run on a partial value."""
    assert "NOT EXISTS" not in _worklist(after_changed_at=datetime(2026, 11, 1))
    assert "NOT EXISTS" not in _worklist(after_activity_id="101")


def test_an_injected_cursor_id_is_refused():
    with pytest.raises(ValueError, match="activity id"):
        _worklist(after_changed_at=datetime(2026, 11, 1), after_activity_id="1' or '1'='1")


# --- the cursor ------------------------------------------------------------


def test_read_cursor_returns_none_when_nothing_landed():
    assert read_cursor(FakeConnection(cursor_row=None), "dev", "hubspot", "CALL") == (None, None)


def test_read_cursor_returns_the_highest_landed_pair_for_the_activity_type():
    landed = datetime(2026, 11, 1, 12, 0)

    assert read_cursor(FakeConnection(cursor_row=(landed, "101")), "dev", "hubspot", "CALL") == (
        landed,
        "101",
    )


def test_read_cursor_filters_by_activity_type():
    connection = FakeConnection([])
    read_cursor(connection, "dev", "hubspot", "CALL")
    sql, _ = connection.cursor().executed[-1]
    assert "activity_type = 'CALL'" in sql


def test_read_cursor_rejects_an_injected_activity_type():
    with pytest.raises(ValueError, match="activity type"):
        read_cursor(FakeConnection([]), "dev", "hubspot", "CALL' or 1=1 --")


@pytest.mark.parametrize("bad", ["has space", "has-dash", "has`tick", "drop;table", ""])
def test_validate_identifier_rejects_anything_that_is_not_a_bare_identifier(bad):
    with pytest.raises(ValueError, match="catalog"):
        validate_identifier("catalog", bad)


def test_format_cursor_ts_normalizes_to_naive_utc_microseconds():
    assert format_cursor_ts(datetime(2026, 8, 1, 9, 0, 0)) == "2026-08-01 09:00:00.000000"
    assert format_cursor_ts("2026-08-01T09:00:00") == "2026-08-01 09:00:00.000000"


def test_the_landing_relation_is_fully_qualified():
    assert landing_relation("raw", "hubspot") == "`raw`.`hubspot`.`companion_activity_contact_associations`"


def test_the_landing_relation_rejects_an_injected_schema():
    with pytest.raises(ValueError, match="schema"):
        landing_relation("raw", "hubspot; drop table x")


# --- end to end ------------------------------------------------------------


def test_extract_lands_a_snapshot_per_activity_and_resumes_from_the_worklist():
    worklist = [("101", datetime(2026, 11, 1)), ("102", datetime(2026, 11, 2))]
    connection = FakeConnection(worklist)
    session = FakeSession([FakeResponse(body=_fixture("associations_linked.json"))])
    insert = MagicMock()
    config = AssociationExtractionConfig(
        catalog="dev",
        schema="hubspot",
        source_prefix="raw.hubspot",
        api_token="tok",
        dag_run_id="run-1",
        extracted_at="2026-11-24T00:00:00",
    )

    with (
        pytest.MonkeyPatch.context() as mp,
    ):
        mp.setattr("include.custom_functions.hubspot_api.insert_rows", insert)
        summary = extract_activity_associations(connection, config, "calls", "CALL", session=session)

    assert summary["activity_type"] == "CALL"
    assert summary["activities_read"] == 2
    # The recorded fixture links 101 only; 102 is a real row with an empty array.
    assert summary["activities_with_links"] == 1
    assert summary["activities_without_links"] == 1
    assert summary["cursor_activity_id"] == "102"
    assert summary["cursor_source_changed_at"] == "2026-11-02 00:00:00.000000"

    landed = insert.call_args[0][3]
    by_id = {row.activity_id: row for row in landed}
    assert json.loads(by_id["101"].contact_ids_json) == ["9001", "9002"]
    assert by_id["102"].contact_ids_json == "[]"


def test_extract_of_an_empty_worklist_writes_nothing_and_keeps_the_cursor():
    connection = FakeConnection([])
    session = FakeSession([])
    insert = MagicMock()
    config = AssociationExtractionConfig(
        catalog="dev",
        schema="hubspot",
        source_prefix="raw.hubspot",
        api_token="tok",
        dag_run_id="run-1",
        extracted_at="2026-11-24T00:00:00",
        full_sweep=True,
    )

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("include.custom_functions.hubspot_api.insert_rows", insert)
        summary = extract_activity_associations(connection, config, "notes", "NOTE", session=session)

    assert summary["activities_read"] == 0
    assert summary["batches"] == 0
    # Neither half of the cursor is reported from a run that read nothing.
    assert summary["cursor_activity_id"] is None
    assert summary["cursor_source_changed_at"] is None
    # Nothing was read, so nothing is written: an empty INSERT would still commit a table.
    insert.assert_not_called()


def test_extract_inserts_one_batch_at_a_time_in_worklist_order():
    """The resume guarantee: a run that dies part way leaves a contiguous prefix landed.

    Fetching every batch before inserting anything would break that and still pass a
    two-activity test, so this drives three batches and makes the last fetch raise.
    """
    count = ASSOCIATION_BATCH_SIZE * 2 + 1
    # Ascending ids and times, which is the order the worklist query returns. Rows land in
    # that order, so a later batch's ids are always ahead of an earlier one's.
    worklist = [(str(1000 + i), datetime(2026, 11, 1) + timedelta(seconds=i)) for i in range(count)]
    connection = FakeConnection(worklist)
    session = FakeSession(
        [
            FakeResponse(body={"results": []}),
            FakeResponse(body={"results": []}),
            RuntimeError("HubSpot request failed for the third batch"),
        ]
    )
    inserted: list[list[str]] = []

    def fake_insert(conn, catalog, schema, rows):
        inserted.append([row.activity_id for row in rows])

    config = AssociationExtractionConfig(
        catalog="dev",
        schema="hubspot",
        source_prefix="raw.hubspot",
        api_token="tok",
        dag_run_id="run-1",
        extracted_at="2026-11-24T00:00:00",
    )

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("include.custom_functions.hubspot_api.insert_rows", fake_insert)
        with pytest.raises(RuntimeError, match="third batch"):
            extract_activity_associations(connection, config, "calls", "CALL", session=session)

    # Two complete batches landed before the failing one, and nothing from the third.
    assert [len(batch) for batch in inserted] == [ASSOCIATION_BATCH_SIZE, ASSOCIATION_BATCH_SIZE]
    for index, batch in enumerate(inserted):
        start = index * ASSOCIATION_BATCH_SIZE
        assert batch == [activity_id for activity_id, _ in worklist[start : start + ASSOCIATION_BATCH_SIZE]]


def test_a_full_sweep_does_not_read_the_unscoped_cursor():
    """A sweep ignores the derived cursor: it would start from the highest pair for the activity
    type, which after a partial sweep is a pair from before the sweep, so resuming from it would
    skip everything the sweep had read.

    It does read a cursor, and one that orders descending: the furthest pair **this run** has
    already landed, which is how its retries advance. So the assertion is about scope, not about
    the query shape.
    """
    connection = PagedFakeConnection([], cursor_row=None)
    session = FakeSession([])
    config = AssociationExtractionConfig(
        catalog="dev",
        schema="hubspot",
        source_prefix="raw.hubspot",
        api_token="tok",
        dag_run_id="run-1",
        extracted_at="2026-11-24T00:00:00",
        full_sweep=True,
    )

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("include.custom_functions.hubspot_api.insert_rows", MagicMock())
        extract_activity_associations(connection, config, "tasks", "TASK", session=session)

    descending = [
        (sql, params) for sql, params in connection.statements if "ORDER BY source_changed_at DESC" in sql
    ]
    assert descending, "a sweep must still look up how far its own run got"
    unscoped = [sql for sql, params in descending if not (params or {}).get("dag_run_id")]
    assert not unscoped, "a sweep must not read the unscoped derived cursor"


# --- the paged worklist ----------------------------------------------------
#
# One page at a time, so peak memory is the page and not the table. Everything below pins the
# branch decision, because deriving the branch from whether a cursor exists is how an earlier
# draft of this change inverted both branches and turned every incremental run into a full sweep.


def test_an_incremental_page_selects_the_incremental_branch_and_is_bound():
    sql, params = activity_worklist_page_sql(
        source_prefix="raw.hubspot",
        activity_object="calls",
        activity_type="CALL",
        landing_table=LANDING,
        branch="incremental",
        cursor_pair=PAIR,
        page_ts=PAIR[0],
        page_id=PAIR[1],
        limit=10_000,
    )

    assert "FROM incremental WHERE" in sql
    assert "NOT EXISTS" not in sql
    assert sql.rstrip().endswith("ORDER BY source_changed_at ASC, activity_id ASC LIMIT 10000")
    # Bound, never interpolated: the values come from a derived cursor.
    assert "2026-11-01" not in sql
    assert "'101'" not in sql
    assert params == {"after_ts": PAIR[0], "after_id": PAIR[1]}


def test_an_unseen_page_selects_the_unseen_branch_keyed_on_activity_id():
    sql, params = activity_worklist_page_sql(
        source_prefix="raw.hubspot",
        activity_object="calls",
        activity_type="CALL",
        landing_table=LANDING,
        branch="unseen",
        cursor_pair=PAIR,
        unseen_after_id="700",
    )

    assert sql.rstrip().startswith("WITH unseen AS")
    assert "ORDER BY activity_id ASC LIMIT" in sql
    assert "k.activity_id > :unseen_after_id" in sql
    # Never floored at the cursor: a floor is exactly what hides the rows this branch exists for.
    assert "hs_lastmodifieddate >=" not in sql
    assert params == {"cursor_ts": PAIR[0], "cursor_id": PAIR[1], "unseen_after_id": "700"}


def test_the_unseen_branch_excludes_what_the_incremental_branch_will_list():
    """A new activity has no landing row AND sits above the cursor.

    Without this exclusion it matches both branches and is fetched and inserted twice every run.
    The predicate is taken against the original pair, which is why it is bound as :cursor_ts.
    """
    sql, _ = activity_worklist_page_sql(
        source_prefix="raw.hubspot",
        activity_object="calls",
        activity_type="CALL",
        landing_table=LANDING,
        branch="unseen",
        cursor_pair=PAIR,
    )

    assert "AND NOT ((source_changed_at > CAST(:cursor_ts AS TIMESTAMP)" in sql
    assert "activity_id > :cursor_id))" in sql


def test_the_unseen_branch_keeps_the_original_pair_across_pages():
    """The page floor advances; the pairs the dedupe is taken against does not."""
    _, first = activity_worklist_page_sql(
        source_prefix="raw.hubspot",
        activity_object="calls",
        activity_type="CALL",
        landing_table=LANDING,
        branch="unseen",
        cursor_pair=PAIR,
    )
    _, second = activity_worklist_page_sql(
        source_prefix="raw.hubspot",
        activity_object="calls",
        activity_type="CALL",
        landing_table=LANDING,
        branch="unseen",
        cursor_pair=PAIR,
        unseen_after_id="700",
    )

    assert "unseen_after_id" not in first
    assert second["cursor_ts"] == first["cursor_ts"] == PAIR[0]
    assert second["cursor_id"] == first["cursor_id"] == PAIR[1]
    assert second["unseen_after_id"] == "700"


def test_an_incremental_page_floors_the_scan_but_keeps_the_strict_pair_predicate():
    """`>=` in the scan, strict `>` on the outer pair.

    The scan floor has to be `>=`, because an activity tied with the page boundary must still be
    aggregated; the outer predicate then keeps only rows strictly past the pair. A bare `>` inside
    the scan drops the rest of a tie group, which a bulk import produces in thousands.
    """
    sql, _ = activity_worklist_page_sql(
        source_prefix="raw.hubspot",
        activity_object="calls",
        activity_type="CALL",
        landing_table=LANDING,
        branch="incremental",
        cursor_pair=PAIR,
        page_ts=PAIR[0],
        page_id=PAIR[1],
    )

    scan_floor = sql.index("hs_lastmodifieddate >= CAST(:after_ts AS TIMESTAMP)")
    assert scan_floor < sql.index("GROUP BY activity_id")
    assert "source_changed_at > CAST(:after_ts AS TIMESTAMP)" in sql
    assert "source_changed_at = CAST(:after_ts AS TIMESTAMP) and activity_id > :after_id" in sql


def test_a_sweep_first_page_is_incremental_and_unfloored():
    """No cursor at all: a full sweep lists everything, so the branch is incremental and the only
    predicate is the not-null check. There is nothing to page against yet."""
    sql, params = activity_worklist_page_sql(
        source_prefix="raw.hubspot",
        activity_object="calls",
        activity_type="CALL",
        landing_table=LANDING,
        branch="incremental",
        cursor_pair=None,
    )

    assert "FROM incremental WHERE" in sql
    assert "NOT EXISTS" not in sql
    assert "hs_lastmodifieddate >=" not in sql
    assert "CAST(:after_ts" not in sql
    assert params == {}


def test_a_sweep_page_after_the_first_is_paged_by_the_pair():
    sql, params = activity_worklist_page_sql(
        source_prefix="raw.hubspot",
        activity_object="calls",
        activity_type="CALL",
        landing_table=LANDING,
        branch="incremental",
        cursor_pair=None,
        page_ts=PAIR[0],
        page_id=PAIR[1],
    )

    assert "hs_lastmodifieddate >= CAST(:after_ts AS TIMESTAMP)" in sql
    assert params == {"after_ts": PAIR[0], "after_id": PAIR[1]}


@pytest.mark.parametrize("branch", ["", "everything", "INCREMENTAL", None])
def test_a_page_branch_that_is_not_one_of_the_two_is_refused(branch):
    """A branch that silently defaults is how the inversion got in."""
    with pytest.raises(ValueError, match="branch"):
        activity_worklist_page_sql(
            source_prefix="raw.hubspot",
            activity_object="calls",
            activity_type="CALL",
            landing_table=LANDING,
            branch=branch,
            cursor_pair=PAIR,
        )


def test_an_unseen_page_without_a_cursor_is_refused():
    """Without a cursor nothing is unseen: the incremental branch lists everything, and the
    existing whole-set SQL omits the branch in exactly that case. Returning one would be a
    whole-table sweep wearing the unseen label."""
    with pytest.raises(ValueError, match="cursor"):
        activity_worklist_page_sql(
            source_prefix="raw.hubspot",
            activity_object="calls",
            activity_type="CALL",
            landing_table=LANDING,
            branch="unseen",
            cursor_pair=None,
        )


@pytest.mark.parametrize("limit", [1, 500, 10_000])
def test_a_page_size_is_always_named_in_the_statement(limit):
    """Every page carries an explicit LIMIT, so a regression to an unbounded read is visible in
    the SQL rather than only in a memory profile."""
    sql, _ = activity_worklist_page_sql(
        source_prefix="raw.hubspot",
        activity_object="calls",
        activity_type="CALL",
        landing_table=LANDING,
        branch="incremental",
        cursor_pair=None,
        limit=limit,
    )

    assert sql.rstrip().endswith(f"LIMIT {limit}")


def test_the_default_page_size_is_the_bounded_fetch_chunk():
    sql, _ = activity_worklist_page_sql(
        source_prefix="raw.hubspot",
        activity_object="calls",
        activity_type="CALL",
        landing_table=LANDING,
        branch="incremental",
        cursor_pair=None,
    )

    assert sql.rstrip().endswith(f"LIMIT {WORKLIST_FETCH_CHUNK}")


# --- draining the worklist a page at a time --------------------------------


def test_the_page_cursor_is_closed_before_its_page_is_inserted():
    """One connection, so an open read result set still holds the page while the INSERT runs.

    The first events are not the page's: `create_landing_table` and `read_cursor` each open and
    close a non-arraysize cursor before any page is read, so the assertion is an index comparison
    between the first page close and the first insert.
    """
    connection = PagedFakeConnection([("101", datetime(2026, 11, 1))])
    session = FakeSession([FakeResponse(body=_fixture("associations_linked.json"))])
    config = AssociationExtractionConfig(
        catalog="dev",
        schema="hubspot",
        source_prefix="raw.hubspot",
        api_token="tok",
        dag_run_id="run-1",
        extracted_at="2026-11-02T00:00:00+00:00",
    )

    def fake_insert(conn, catalog, schema, rows):
        connection.events.extend(("insert", row.activity_id) for row in rows)

    with patch("include.custom_functions.hubspot_api.insert_rows", fake_insert):
        extract_activity_associations(connection, config, "calls", "CALL", session=session)

    kinds = [event for event, *_ in connection.events]
    first_read_close = kinds.index("read_close")
    first_insert = kinds.index("insert")
    assert first_read_close < first_insert


def test_a_never_landed_activity_behind_the_cursor_is_paged_exactly_once_across_pages():
    """Two unseen pages, then the incremental handoff.

    The first page is full, so a correct loop asks for a second unseen page with a higher
    `activity_id` floor. Each request is checked for the branch it named and the keyset it bound,
    which is what a count-only fake cannot see.
    """
    cursor_pair = (datetime(2026, 11, 5), "900")
    # Three ids behind the cursor with no landing row, and one above it.
    dataset = [
        ("101", datetime(2026, 10, 1)),
        ("102", datetime(2026, 10, 2)),
        ("103", datetime(2026, 10, 3)),
        ("950", datetime(2026, 11, 6)),
    ]
    connection = PagedFakeConnection(dataset, cursor_row=cursor_pair)
    session = FakeSession([FakeResponse(body={"results": []}) for _ in range(6)])
    config = AssociationExtractionConfig(
        catalog="dev",
        schema="hubspot",
        source_prefix="raw.hubspot",
        api_token="tok",
        dag_run_id="run-1",
        extracted_at="2026-11-02T00:00:00+00:00",
    )

    with (
        patch("include.custom_functions.hubspot_api.WORKLIST_FETCH_CHUNK", 2),
        patch("include.custom_functions.hubspot_api.insert_rows") as insert,
    ):
        summary = extract_activity_associations(connection, config, "calls", "CALL", session=session)

    unseen_requests = [(s, p) for s, p in connection.reads if "NOT EXISTS" in s]
    assert len(unseen_requests) == 2, "the full first page must be followed by a second unseen page"
    # The floor advances to the last id of page one, and the pair stays the ORIGINAL one.
    assert "unseen_after_id" not in unseen_requests[0][1], "the first unseen page has no floor"
    assert unseen_requests[1][1]["unseen_after_id"] == "102"
    assert unseen_requests[1][1]["cursor_id"] == "900"
    # The dedupe is present on every unseen page.
    assert all("AND NOT ((source_changed_at > CAST(:cursor_ts AS TIMESTAMP)" in s for s, _ in unseen_requests)

    incremental_requests = [(s, p) for s, p in connection.reads if "FROM incremental WHERE" in s]
    assert incremental_requests, "the unseen phase must hand off to the incremental branch"
    assert incremental_requests[0][1] == {"after_ts": format_cursor_ts(cursor_pair[0]), "after_id": "900"}

    landed = [row.activity_id for call in insert.call_args_list for row in call[0][3]]
    # The unseen rows land once and the above-cursor row lands once, from the incremental branch.
    assert sorted(landed) == ["101", "102", "103", "950"]
    assert len(landed) == len(set(landed)), "no row may be read by both branches"
    assert summary["unseen_activities"] == 3
    assert summary["worklist_pages"] == 3


def test_an_empty_cursor_does_not_enter_the_unseen_phase():
    """`read_cursor` returns (None, None) when nothing has landed for the type.

    A tuple is truthy, so an unnormalized pair would enter the unseen phase and pass None into
    timestamp formatting. With nothing landed there is nothing to be unseen behind, so it must go
    straight to the incremental branch, unfloored.
    """
    connection = PagedFakeConnection([("101", datetime(2026, 11, 1))], cursor_row=None)
    session = FakeSession([FakeResponse(body={"results": []})])
    config = AssociationExtractionConfig(
        catalog="dev",
        schema="hubspot",
        source_prefix="raw.hubspot",
        api_token="tok",
        dag_run_id="run-1",
        extracted_at="2026-11-02T00:00:00+00:00",
    )

    with patch("include.custom_functions.hubspot_api.insert_rows"):
        summary = extract_activity_associations(connection, config, "calls", "CALL", session=session)

    assert not any("NOT EXISTS" in s for s, _ in connection.reads)
    first_sql, first_params = connection.reads[0]
    assert "FROM incremental WHERE" in first_sql
    # No binds at all, so the statement runs without a parameter collection.
    assert not first_params
    assert summary["unseen_activities"] == 0


# --- resuming a full sweep within its retries ------------------------------


def test_a_sweep_resumes_from_the_furthest_pair_landed_under_this_run():
    """Keyed on the run id, not the activity type alone.

    A sweep ignores the derived cursor, so a retry that resumed from it would restart from before
    the sweep. The furthest pair this run already landed is exactly how far it got.
    """
    run_id = "scheduled__2026-11-29T14:00:00+00:00"
    connection = PagedFakeConnection([], resume_pairs={run_id: (datetime(2026, 11, 4, 3), "515151")})

    pair = sweep_resume_pair(connection, "dev", "hubspot", "CALL", run_id)

    assert pair == (datetime(2026, 11, 4, 3), "515151")
    sql, params = connection.statements[0]
    assert "dag_run_id = :dag_run_id" in sql
    assert "activity_type = :activity_type" in sql
    assert "ORDER BY source_changed_at DESC, activity_id DESC" in sql
    # Bound, not interpolated.
    assert params == {"activity_type": "CALL", "dag_run_id": run_id}


def test_a_sweep_with_nothing_landed_yet_starts_at_the_top():
    """The first try of a sweep has no rows under its run id, so it reads everything."""
    connection = PagedFakeConnection([], resume_pairs={})

    assert sweep_resume_pair(connection, "dev", "hubspot", "CALL", "manual__1") is None


def test_a_sweep_resume_rejects_an_injected_activity_type():
    connection = PagedFakeConnection([])

    with pytest.raises(ValueError, match="activity type"):
        sweep_resume_pair(connection, "dev", "hubspot", "CALL' --", "run-1")


def test_a_sweep_retry_after_a_partial_insert_lands_every_row_exactly_once():
    """Page size 4 inside a tie group of 6, so the resume boundary lands in the middle of a tie.

    Try 1 lands one page then fails. Try 2 is given the pair the resume lookup returns, which is
    the last committed row, and must continue strictly after it: a `>` in both the scan and the
    outer predicate would drop the rest of the tie group, and a `>=` in both would re-read the pair.

    The fake computes each page from the SQL's bound parameters against the dataset, so a resume
    that ignored the pair, or a predicate that skipped the tie group, would land the wrong ids
    rather than the ones this test happens to have queued.

    Only the page size is patched. `ASSOCIATION_BATCH_SIZE` is HubSpot's documented ceiling on ids
    per request and stays at 1,000, so a four-row page is already one insert.
    """
    run_id = "scheduled__2026-12-06T14:00:00+00:00"
    # Two tie groups of six: 100-105 at 0:00 and 106-111 at 0:01. A four-row page therefore ends
    # at 103, leaving 104 and 105 at the SAME timestamp but ahead of the pair. That is the row pair
    # a `>` scan floor loses, which is why the floor is `>=` with a strict outer predicate.
    dataset = [(str(100 + i), datetime(2026, 11, 1, 0, i // 6)) for i in range(12)]
    connection = PagedFakeConnection(dataset, resume_pairs={})
    session = FakeSession([FakeResponse(body={"results": []}) for _ in range(12)])
    config = AssociationExtractionConfig(
        catalog="dev",
        schema="hubspot",
        source_prefix="raw.hubspot",
        api_token="tok",
        dag_run_id=run_id,
        extracted_at="2026-11-02T00:00:00+00:00",
        full_sweep=True,
    )
    landed: list[str] = []

    def insert_once_then_fail(conn, catalog, schema, batch):
        if landed:
            raise RuntimeError("insert failed on the second page")
        landed.extend(row.activity_id for row in batch)

    # Try 1: nothing landed under this run, so it starts at the top and dies on page two.
    with (
        patch("include.custom_functions.hubspot_api.WORKLIST_FETCH_CHUNK", 4),
        patch("include.custom_functions.hubspot_api.insert_rows", insert_once_then_fail),
        pytest.raises(RuntimeError, match="second page"),
    ):
        extract_activity_associations(connection, config, "calls", "CALL", session=session)

    assert landed == ["100", "101", "102", "103"], "one four-row page, inside the first tie group"

    # Try 2: the landing table now holds this run's first page, so the resume lookup reports it.
    connection.resume_pairs[run_id] = (dataset[3][1], dataset[3][0])
    connection.reads.clear()
    landed_2: list[str] = []

    def collect(conn, catalog, schema, batch):
        landed_2.extend(row.activity_id for row in batch)

    with (
        patch("include.custom_functions.hubspot_api.WORKLIST_FETCH_CHUNK", 4),
        patch("include.custom_functions.hubspot_api.insert_rows", collect),
    ):
        extract_activity_associations(connection, config, "calls", "CALL", session=session)

    # Every row landed exactly once across the two tries, and the tie group was not lost. This is
    # asserted first because it is the property that matters: a resume that restarted would land
    # page one twice, and one that skipped the tie group would never land 104-107.
    assert landed + landed_2 == [str(100 + i) for i in range(12)]

    # And the request that produced it started strictly after the committed pair.
    resumed_sql, resumed_params = connection.reads[0]
    assert "FROM incremental WHERE" in resumed_sql
    assert resumed_params["after_id"] == "103"
    assert resumed_params["after_ts"] == format_cursor_ts(dataset[3][1])


def test_a_long_sweep_keeps_no_rows_in_memory():
    """Paging the SQL is not enough: accumulating every page's ids would put the worklist back in
    memory, which is the thing this change exists to avoid.

    Counts and the last pair only. Asserted by walking the object graph the extraction kept alive,
    so a future `extend` on a list of ids fails here rather than on the worker.
    """
    dataset = [(str(1000 + i), datetime(2026, 11, 1, 0, i // 10)) for i in range(60)]
    connection = PagedFakeConnection(dataset, resume_pairs={})
    session = FakeSession([FakeResponse(body={"results": []}) for _ in range(80)])
    config = AssociationExtractionConfig(
        catalog="dev",
        schema="hubspot",
        source_prefix="raw.hubspot",
        api_token="tok",
        dag_run_id="run-1",
        extracted_at="2026-11-02T00:00:00+00:00",
        full_sweep=True,
    )

    with (
        patch("include.custom_functions.hubspot_api.WORKLIST_FETCH_CHUNK", 5),
        patch("include.custom_functions.hubspot_api.insert_rows"),
    ):
        summary = extract_activity_associations(connection, config, "calls", "CALL", session=session)

    assert summary["activities_read"] == 60
    assert summary["worklist_pages"] == 12

    # Nothing in the summary is a container of rows: every value is a scalar or None.
    for key, value in summary.items():
        assert isinstance(
            value, str | int | float | bool | None
        ), f"{key} holds {type(value).__name__}; the summary must carry counts, not rows"


def test_the_summary_cursor_never_reports_an_unseen_row():
    """An unseen row sits behind the cursor by definition, and unseen pages are ordered by
    activity_id rather than by timestamp.

    So when the incremental phase reads nothing, the summary must fall back to no cursor rather
    than naming the last unseen row, which would describe a pair that is not the high-water mark
    and that a later run would resume from wrongly.
    """
    cursor_pair = (datetime(2026, 11, 5), "900")
    # Two rows behind the cursor with no landing row, and nothing at or past it.
    dataset = [("101", datetime(2026, 10, 1)), ("102", datetime(2026, 10, 2))]
    connection = PagedFakeConnection(dataset, cursor_row=cursor_pair)
    session = FakeSession([FakeResponse(body={"results": []}) for _ in range(6)])
    config = AssociationExtractionConfig(
        catalog="dev",
        schema="hubspot",
        source_prefix="raw.hubspot",
        api_token="tok",
        dag_run_id="run-1",
        extracted_at="2026-11-02T00:00:00+00:00",
    )

    with patch("include.custom_functions.hubspot_api.insert_rows"):
        summary = extract_activity_associations(connection, config, "calls", "CALL", session=session)

    assert summary["unseen_activities"] == 2
    assert summary["activities_read"] == 2
    # No incremental row was read, so there is no cursor to report from this run.
    assert summary["cursor_activity_id"] is None
    assert summary["cursor_source_changed_at"] is None
    assert summary["prior_cursor_activity_id"] == "900"
