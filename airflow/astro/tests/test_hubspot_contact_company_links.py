"""Contracts for the contact-to-company links loader.

Every response here is a recorded fixture shaped like the documented `2026-09` batch-read
answer, never a live call: the loader's token is read at runtime from an Airflow Variable and
no test holds it. What these pin is the part a changing endpoint would break silently, which is
the decisions the landing grain depends on:

- one row per contact with an explicit empty array where it has no companies, so removing a
  contact's last link is representable rather than invisible;
- a `207` no-associations error landing `[]` while any other error raises, because an errored id
  landed as "no links" is indistinguishable from a real removal;
- a response keyed by contact id rather than position, so a reordered answer cannot land every
  link on the wrong contact;
- the read landing only the contacts whose company set changed, a removal included, since that is
  where the whole run-cost argument rests;
- a completion marker scoped to the attempt and written last, so a retry cannot publish a failed
  attempt's rows;
- nothing accumulated across worklist pages, which is the #1456 out-of-memory failure.
"""

import json
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
from include.custom_functions.hubspot_api import ASSOCIATION_BATCH_SIZE
from include.custom_functions.hubspot_contact_company_links import (
    ASSOCIATION_PATH,
    ASSOCIATION_TABLE,
    INSERT_COLUMNS,
    LANDING_COLUMNS,
    RUNS_COLUMNS,
    RUNS_INSERT_COLUMNS,
    RUNS_TABLE,
    ContactCompanyLinksConfig,
    LandedContactSnapshot,
    changed_rows,
    ensure_landing_tables,
    extract_contact_company_links,
    fetch_company_ids,
    insert_snapshot_rows,
    landing_relation,
    read_newest_snapshots,
    runs_relation,
    same_company_set,
    worklist_page_sql,
    write_completion_marker,
)
from include.custom_functions.hubspot_office_holders import attempt_run_id

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "hubspot_contact_company_links"

TOKEN = "test-token"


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


class PagedConnection:
    """Answers the two queries the loader makes by computing them, not from a queue.

    A queue of canned rows would let a wrong page floor, a wrong id range or a dropped predicate
    pass. `dataset` is the whole contacts table as `(contact_id, source_changed_at)`;
    `snapshot` is every landed row per contact. Ordering is by string id, which is what the SQL
    orders by.

    `published_attempts` stands in for the `run_id IN (SELECT run_id FROM ..._runs)` subquery: a
    row whose attempt is absent from it exists in the table but is not published, which is the
    case the read must ignore. The patched INSERT helper maintains it.
    """

    def __init__(self, dataset=None, snapshot=None):
        self.dataset = list(dataset or [])
        # contact_id -> {attempt_id: company_ids_json}, so an unpublished attempt's row can sit
        # beside a published one for the same contact.
        self.snapshot = {contact_id: dict(rows) for contact_id, rows in (snapshot or {}).items()}
        self.published_attempts: set[str] = set()
        self.reads = []
        self.page_sizes = []
        self.inserts = []
        self.markers = []
        self.events = []
        self.statements = []

    def _published_snapshot(self, lo: str, hi: str) -> list[tuple[str, str]]:
        """The newest published row per contact in an id range, as the SQL's rn = 1 would give."""
        rows = []
        for contact_id, by_attempt in self.snapshot.items():
            if not lo <= contact_id <= hi:
                continue
            published = [value for attempt, value in by_attempt.items() if attempt in self.published_attempts]
            if published:
                rows.append((contact_id, published[-1]))
        return rows

    def cursor(self, arraysize=None, *args, **kwargs):
        conn = self

        if arraysize is None:

            class _StatementCursor:
                def execute(self, sql, parameters=None):
                    conn.statements.append((sql, parameters))
                    self._rows = []
                    if sql.startswith("SELECT contact_id, company_ids_json"):
                        self._rows = conn._published_snapshot(
                            parameters["min_contact_id"], parameters["max_contact_id"]
                        )

                def fetchall(self):
                    return self._rows

                def fetchone(self):
                    return self._rows[0] if self._rows else None

                def close(self):
                    pass

            return _StatementCursor()

        index = len(conn.reads)

        class _ReadCursor:
            def execute(self, sql, parameters=None):
                conn.reads.append((sql, parameters or {}))
                limit = int(sql.rsplit("LIMIT", 1)[1].strip())
                rows = sorted(conn.dataset, key=lambda row: str(row[0]))
                after = (parameters or {}).get("after_contact_id")
                if after is not None:
                    rows = [row for row in rows if str(row[0]) > after]
                self._rows = rows[:limit]
                conn.events.append(("read_open", index))

            def fetchall(self):
                rows, self._rows = self._rows, []
                conn.page_sizes.append(len(rows))
                return rows

            def close(self):
                conn.events.append(("read_close", index))

        return _ReadCursor()


def _config(**overrides):
    values = {
        "catalog": "dev",
        "schema": "hubspot",
        "source_prefix": "raw.hubspot",
        "api_token": TOKEN,
        "run_id": "scheduled__run.1",
        "extracted_at": "2026-12-05T11:30:00+00:00",
    }
    values.update(overrides)
    return ContactCompanyLinksConfig(**values)


def _insert_with_connection(connection, published=True):
    """Patch the module's INSERT helpers so each landing is visible to the next page's diff.

    An INSERT under an attempt that has no marker must not become visible, which is what
    `published` models: the read filters on attempts that wrote one.
    """

    def insert_rows(conn, catalog, schema, rows):
        for row in rows:
            connection.inserts.append((row.contact_id, row.company_ids_json))
            connection.snapshot.setdefault(row.contact_id, {})[row.run_id] = row.company_ids_json
            if published:
                connection.published_attempts.add(row.run_id)
            connection.events.append(("insert", row.contact_id))

    def marker(conn, catalog, schema, run_id, started_at, contacts_read, rows_landed, with_links):
        connection.markers.append(run_id)
        connection.published_attempts.add(run_id)
        connection.events.append(("marker", run_id))

    return (
        patch(
            "include.custom_functions.hubspot_contact_company_links.insert_snapshot_rows",
            insert_rows,
        ),
        patch(
            "include.custom_functions.hubspot_contact_company_links.write_completion_marker",
            marker,
        ),
        patch("include.custom_functions.hubspot_contact_company_links.ensure_landing_tables"),
    )


# --- the landing contract ----------------------------------------------------------------


def test_the_landing_row_fields_line_up_with_the_insert_columns():
    """A field that stopped matching its column would bind every later value one off."""
    assert LandedContactSnapshot._fields == INSERT_COLUMNS


def test_the_landing_table_carries_no_label_and_no_primary_company():
    """Both were cut deliberately: nothing reads a label, and the primary company is already
    Lakeflow's `associatedcompanyid` in the contacts history."""
    columns = {name for name, _ in LANDING_COLUMNS}

    assert columns == {
        "contact_id",
        "company_ids_json",
        "source_changed_at",
        "extracted_at",
        "loaded_at",
        "run_id",
    }


def test_the_runs_table_binds_every_column_it_declares():
    assert set(RUNS_INSERT_COLUMNS) == {name for name, _ in RUNS_COLUMNS} - {"completed_at"}


def test_the_two_tables_are_named_for_the_companion_loader_and_sit_beside_the_others():
    """Staging reads the landing table and joins the marker, so both names are an interface."""
    assert landing_relation("raw", "hubspot") == f"`raw`.`hubspot`.`{ASSOCIATION_TABLE}`"
    assert runs_relation("raw", "hubspot") == f"`raw`.`hubspot`.`{RUNS_TABLE}`"
    assert ASSOCIATION_TABLE.startswith("companion_")
    assert RUNS_TABLE.startswith("companion_")


@pytest.mark.parametrize("bad", ["hubspot; drop table x", "has space", "", "a`b"])
def test_a_malformed_identifier_is_refused_before_it_reaches_a_statement(bad):
    with pytest.raises(ValueError, match="not a valid SQL identifier"):
        landing_relation("raw", bad)


def test_ensuring_the_tables_creates_both_and_never_the_schema():
    """`raw.hubspot` is the owner's to create; a schema created here would belong to this job."""
    connection = PagedConnection()

    ensure_landing_tables(connection, "raw", "hubspot")

    executed = [sql for sql, _ in connection.statements]
    assert len(executed) == 2
    assert not any("CREATE SCHEMA" in sql.upper() for sql in executed)
    assert any(ASSOCIATION_TABLE in sql for sql in executed)
    assert any(RUNS_TABLE in sql for sql in executed)
    for sql in executed:
        assert sql.startswith("CREATE TABLE IF NOT EXISTS")


# --- the read ----------------------------------------------------------------------------


def test_a_linked_contact_yields_its_company_ids():
    session = FakeSession([FakeResponse(body=_fixture("associations_linked.json"))])

    assert fetch_company_ids(session, ["101", "102"], TOKEN) == {"101": ["8001", "8002"], "102": []}


def test_a_contact_with_no_links_lands_an_explicit_empty_array():
    """The whole reason for the snapshot grain: an absent row cannot mean "no companies", so a
    removed last link would otherwise survive as the newest snapshot forever."""
    session = FakeSession([FakeResponse(body=_fixture("associations_linked.json"))])

    associations = fetch_company_ids(session, ["101", "102"], TOKEN)

    assert associations["102"] == []
    assert set(associations) == {"101", "102"}


def test_a_207_no_associations_error_lands_an_empty_array_and_any_other_error_raises():
    """An errored id landed as "no links" is indistinguishable downstream from a real removal.

    Two halves, one test, because the decision is the boundary between them: the same status
    code means success for one input and a failed run for another.
    """
    session = FakeSession([FakeResponse(status_code=207, body=_fixture("associations_partial_207.json"))])
    assert fetch_company_ids(session, ["201", "202"], TOKEN) == {"201": ["8001"], "202": []}

    failed = _fixture("associations_partial_207.json")
    failed["errors"].append({"id": "203", "subCategory": "crm.associations.INVALID_OBJECT_TYPE"})
    session = FakeSession([FakeResponse(status_code=207, body=failed)])

    with pytest.raises(RuntimeError, match="reported errors"):
        fetch_company_ids(session, ["201", "202", "203"], TOKEN)


def test_the_response_is_keyed_by_contact_id_not_position():
    """The batch endpoint does not promise request order, and a shifted answer would land every
    link on the wrong contact while the row count stayed identical."""
    body = {
        "results": [
            {"from": {"id": "102"}, "to": [{"toObjectId": 8002, "associationTypes": []}]},
            {"from": {"id": "101"}, "to": [{"toObjectId": 8001, "associationTypes": []}]},
        ]
    }
    session = FakeSession([FakeResponse(body=body)])

    assert fetch_company_ids(session, ["101", "102"], TOKEN) == {"101": ["8001"], "102": ["8002"]}


def test_a_result_for_a_contact_this_batch_did_not_request_raises():
    body = {"results": [{"from": {"id": "999"}, "to": [{"toObjectId": 8001}]}]}
    session = FakeSession([FakeResponse(body=body)])

    with pytest.raises(RuntimeError, match="did not request"):
        fetch_company_ids(session, ["101"], TOKEN)


def test_a_paging_after_token_is_re_requested_with_the_same_contact_id():
    """Landing only the first page would truncate the snapshot and read as a real shortfall."""
    first = _fixture("associations_paged.json")
    second = {"results": [{"from": {"id": "301"}, "to": [{"toObjectId": 8002}]}]}
    session = FakeSession([FakeResponse(body=first), FakeResponse(body=second)])

    assert fetch_company_ids(session, ["301"], TOKEN) == {"301": ["8001", "8002"]}
    assert session.requests[1] == {"inputs": [{"id": "301", "after": "302-cursor"}]}


def test_a_continuation_token_that_never_stops_raises_rather_than_looping():
    endless = _fixture("associations_paged.json")
    session = FakeSession([FakeResponse(body=endless) for _ in range(3)])

    with pytest.raises(RuntimeError, match="continuation token"):
        fetch_company_ids(session, ["301"], TOKEN, max_pages=3)


def test_the_request_is_the_2026_09_route_and_never_sends_a_type_filter():
    """v4 goes unsupported on 2027-03-30, and a `typeId` filter would drop a link carrying only
    the unlabeled type."""
    session = FakeSession([FakeResponse(body={"results": []})])

    fetch_company_ids(session, ["101"], TOKEN)

    assert session.urls == [f"https://api.hubapi.com{ASSOCIATION_PATH}"]
    assert ASSOCIATION_PATH == "/crm/associations/2026-09/contacts/companies/batch/read"
    assert session.requests == [{"inputs": [{"id": "101"}]}]


def test_the_batch_width_is_the_activity_loaders_constant_and_is_refused_above_it():
    """The `2026-09` page states no maximum for `inputs`, so 1,000 is the constant that already
    ships against v4 rather than a documented ceiling. The first run proves it for this route."""
    contact_ids = [str(1000 + i) for i in range(ASSOCIATION_BATCH_SIZE + 1)]
    session = FakeSession([FakeResponse(body={"results": []}) for _ in range(2)])

    fetch_company_ids(session, contact_ids, TOKEN)

    assert [len(body["inputs"]) for body in session.requests] == [ASSOCIATION_BATCH_SIZE, 1]
    with pytest.raises(ValueError, match="batch_size"):
        fetch_company_ids(FakeSession([]), ["1"], TOKEN, batch_size=ASSOCIATION_BATCH_SIZE + 1)


def test_no_contact_ids_issues_no_request():
    session = FakeSession([])

    assert fetch_company_ids(session, [], TOKEN) == {}
    assert session.requests == []


# --- the changed-set diff ----------------------------------------------------------------


def test_only_a_changed_company_set_produces_a_row():
    landed = {"101": '["8001"]', "102": '["8002"]'}
    associations = {"101": ["8001"], "102": ["8003"]}

    rows = changed_rows(
        associations,
        {"101": datetime(2026, 12, 1), "102": datetime(2026, 12, 1)},
        landed,
        "run.1",
        "extracted",
    )

    assert [row.contact_id for row in rows] == ["102"]
    assert json.loads(rows[0].company_ids_json) == ["8003"]


def test_a_removed_link_lands_a_reduced_array_and_a_removed_last_link_lands_an_empty_one():
    """A removal has to count as a change, or the removed company stays the newest snapshot. This
    is the case the whole diff exists for, so both shapes are pinned."""
    landed = {"101": '["8001", "8002"]', "102": '["8003"]'}
    associations = {"101": ["8001"], "102": []}

    rows = changed_rows(
        associations,
        {"101": datetime(2026, 12, 1), "102": datetime(2026, 12, 1)},
        landed,
        "run.1",
        "extracted",
    )
    by_id = {row.contact_id: row for row in rows}

    assert json.loads(by_id["101"].company_ids_json) == ["8001"]
    assert by_id["102"].company_ids_json == "[]"


def test_a_contact_with_no_published_snapshot_is_a_change():
    rows = changed_rows({"101": []}, {"101": datetime(2026, 12, 1)}, {}, "run.1", "extracted")

    assert [row.contact_id for row in rows] == ["101"]
    assert rows[0].company_ids_json == "[]"


def test_an_unreadable_landed_value_counts_as_changed():
    """Re-landing one snapshot is cheap next to a contact silently keeping a stale list."""
    rows = changed_rows({"101": ["8001"]}, {"101": None}, {"101": "not json"}, "run.1", "extracted")

    assert [row.contact_id for row in rows] == ["101"]


def test_the_comparison_is_over_sets_so_ordering_is_not_a_change():
    assert same_company_set('["8002", "8001"]', ["8001", "8002"])
    assert not same_company_set('["8001"]', ["8001", "8002"])
    assert not same_company_set(None, [])


# --- the worklist ------------------------------------------------------------------------


def test_the_worklist_reads_lakeflow_contacts_and_pages_by_id():
    """Live-only is a property of Lakeflow's contacts table, which mirrors current state, so a
    frozen-only contact HubSpot no longer has never appears here."""
    sql, params = worklist_page_sql("raw.hubspot", after_contact_id="500", limit=1000)

    assert "`raw`.`hubspot`.`contacts`" in sql
    assert "ORDER BY contact_id ASC LIMIT 1000" in sql
    assert "contact_id > :after_contact_id" in sql
    assert params == {"after_contact_id": "500"}


def test_the_first_worklist_page_has_no_floor():
    sql, params = worklist_page_sql("raw.hubspot")

    assert "after_contact_id" not in sql
    assert params == {}


def test_the_worklist_reads_the_timestamp_column_lakeflow_actually_names():
    """Lakeflow flattens HubSpot's properties to their internal names, which is why the contacts
    history model reads `lastmodifieddate` and not `hs_lastmodifieddate`."""
    sql, _ = worklist_page_sql("raw.hubspot")

    assert "cast(lastmodifieddate AS TIMESTAMP)" in sql
    assert "hs_lastmodifieddate" not in sql


def test_the_published_snapshot_read_only_counts_attempts_with_a_marker():
    """Diffing against an unpublished attempt's rows would let a contact whose set a failed
    attempt recorded go unlanded by the retry, and it would leave the snapshot."""
    from include.custom_functions.hubspot_contact_company_links import newest_snapshot_sql

    sql = newest_snapshot_sql("raw", "hubspot")

    assert f"landing.run_id IN (SELECT run_id FROM `raw`.`hubspot`.`{RUNS_TABLE}`)" in sql
    # Bounded by the page's own id range, not by the table.
    assert ">= :min_contact_id" in sql
    assert "<= :max_contact_id" in sql


def test_the_published_snapshot_read_answers_per_contact_from_the_id_range():
    connection = PagedConnection(snapshot={"101": {"run.0": '["8001"]'}, "999": {"run.0": '["8"]'}})
    connection.published_attempts.add("run.0")

    assert read_newest_snapshots(connection, "raw", "hubspot", "100", "200") == {"101": '["8001"]'}


# --- the marker --------------------------------------------------------------------------


def test_the_marker_is_attempt_scoped_and_written_last():
    """Airflow retries a task under the same dag run. A retry reusing the run id would publish
    the failed attempt's rows by writing the marker over them, so the attempt is the scope and
    the marker is the last write."""
    connection = PagedConnection(dataset=[("101", datetime(2026, 12, 1)), ("102", datetime(2026, 12, 1))])
    session = FakeSession([FakeResponse(body=_fixture("associations_linked.json"))])
    with (
        patch(
            "include.custom_functions.hubspot_contact_company_links.insert_snapshot_rows",
            lambda *a, **k: connection.events.append(("rows", None)),
        ),
        patch(
            "include.custom_functions.hubspot_contact_company_links.write_completion_marker",
            lambda *a, **k: connection.events.append(("marker", None)),
        ),
        patch("include.custom_functions.hubspot_contact_company_links.ensure_landing_tables"),
    ):
        extract_contact_company_links(connection, _config(), session=session)

    kinds = [event for event, *_ in connection.events if event in ("rows", "marker")]
    assert kinds == ["rows", "marker"]


def test_the_marker_recorded_by_a_retry_is_the_retrys_own():
    connection = PagedConnection(dataset=[("101", datetime(2026, 12, 1))])
    session = FakeSession([FakeResponse(body={"results": []})])
    inserts, markers, ensure = _insert_with_connection(connection)
    with inserts, markers, ensure:
        extract_contact_company_links(connection, _config(run_id="scheduled__run.2"), session=session)

    assert connection.markers == ["scheduled__run.2"]


def test_the_attempt_id_is_the_dag_run_id_plus_the_try_number():
    """The Office Holders convention, reused rather than re-derived."""
    first = attempt_run_id({"dag_run": Mock(run_id="scheduled__1"), "ti": Mock(try_number=1)})
    retried = attempt_run_id({"dag_run": Mock(run_id="scheduled__1"), "ti": Mock(try_number=2)})

    assert first == "scheduled__1.1"
    assert retried == "scheduled__1.2"
    assert first != retried


def test_a_failing_read_writes_no_marker():
    connection = PagedConnection(dataset=[("101", datetime(2026, 12, 1))])
    session = FakeSession(
        [FakeResponse(status_code=207, body={"results": [], "errors": [{"category": "BAD"}]})]
    )
    inserts, markers, ensure = _insert_with_connection(connection)
    with inserts, markers, ensure, pytest.raises(RuntimeError, match="reported errors"):
        extract_contact_company_links(connection, _config(), session=session)

    assert connection.markers == []


def test_an_empty_worklist_is_refused_rather_than_marked_complete():
    """An empty read is a broken Lakeflow read, and a marker over it would publish nobody."""
    connection = PagedConnection(dataset=[])
    inserts, markers, ensure = _insert_with_connection(connection)
    with inserts, markers, ensure, pytest.raises(RuntimeError, match="no contacts"):
        extract_contact_company_links(connection, _config(), session=FakeSession([]))

    assert connection.markers == []


def test_the_marker_binds_the_columns_it_declares():
    connection = PagedConnection()

    write_completion_marker(connection, "dev", "hubspot", "run.1", "2026-12-05T11:30:00", 3, 1, 2)

    sql, parameters = connection.statements[-1]
    assert sql.startswith(f"INSERT INTO `dev`.`hubspot`.`{RUNS_TABLE}`")
    assert "current_timestamp()" in sql
    assert parameters["run_id_0"] == "run.1"
    assert parameters["contacts_read_0"] == 3
    assert parameters["rows_landed_0"] == 1
    assert parameters["contacts_with_links_0"] == 2


def test_the_snapshot_insert_is_an_insert_and_binds_the_timestamp_columns():
    connection = PagedConnection()
    row = LandedContactSnapshot("101", "[]", "2026-12-01 00:00:00.000000", "2026-12-05T11:30:00", "run.1")

    insert_snapshot_rows(connection, "dev", "hubspot", [row])

    sql, parameters = connection.statements[-1]
    assert sql.startswith(f"INSERT INTO `dev`.`hubspot`.`{ASSOCIATION_TABLE}`")
    assert "cast(:source_changed_at_0 AS TIMESTAMP)" in sql
    assert "current_timestamp()" in sql
    assert "MERGE" not in sql
    assert parameters["company_ids_json_0"] == "[]"


def test_inserting_no_rows_executes_nothing():
    connection = PagedConnection()

    insert_snapshot_rows(connection, "dev", "hubspot", [])

    assert connection.statements == []


# --- design (a): a second run lands only what changed -------------------------------------


def test_a_second_run_lands_only_the_contacts_whose_company_set_changed():
    """Design (a)'s whole economy rests on this: re-landing all 333,000 rows every run would turn
    a 10-minute pass into a 30-minute one."""
    dataset = [("101", datetime(2026, 12, 1)), ("102", datetime(2026, 12, 2))]
    connection = PagedConnection(dataset=dataset)
    # 101 is unchanged, 102's set moved.
    connection.snapshot = {"101": {"run.0": '["8001"]'}, "102": {"run.0": '["8009"]'}}
    connection.published_attempts.add("run.0")
    session = FakeSession(
        [
            FakeResponse(
                body={
                    "results": [
                        {"from": {"id": "101"}, "to": [{"toObjectId": 8001}]},
                        {"from": {"id": "102"}, "to": [{"toObjectId": 8002}]},
                    ]
                }
            )
        ]
    )
    inserts, markers, ensure = _insert_with_connection(connection)
    with inserts, markers, ensure:
        summary = extract_contact_company_links(connection, _config(), session=session)

    assert [contact_id for contact_id, _ in connection.inserts] == ["102"]
    assert summary["contacts_read"] == 2
    assert summary["rows_landed"] == 1


def test_a_first_run_lands_every_contact():
    """Nothing published yet, so every contact is a change."""
    dataset = [("101", datetime(2026, 12, 1)), ("102", datetime(2026, 12, 2))]
    connection = PagedConnection(dataset=dataset)
    session = FakeSession([FakeResponse(body={"results": []})])
    inserts, markers, ensure = _insert_with_connection(connection)
    with inserts, markers, ensure:
        summary = extract_contact_company_links(connection, _config(), session=session)

    assert sorted(contact_id for contact_id, _ in connection.inserts) == ["101", "102"]
    assert summary["rows_landed"] == 2
    # No links at all here, so the empty array is what lands.
    assert {value for _, value in connection.inserts} == {"[]"}


def test_a_link_removed_since_the_last_run_lands_an_empty_array():
    """A removed last link is the case the snapshot grain exists for, asserted through the whole
    read rather than only the diff."""
    connection = PagedConnection(
        dataset=[("101", datetime(2026, 12, 1))], snapshot={"101": {"run.0": '["8001"]'}}
    )
    connection.published_attempts.add("run.0")
    session = FakeSession([FakeResponse(body={"results": []})])
    inserts, markers, ensure = _insert_with_connection(connection)
    with inserts, markers, ensure:
        extract_contact_company_links(connection, _config(), session=session)

    assert connection.inserts == [("101", "[]")]


def test_an_unpublished_attempt_does_not_suppress_its_contacts_next_landing():
    """The published-set filter's consequence: a contact whose set an unmarked attempt recorded
    still lands, so a failed attempt cannot leave a contact out of the snapshot.

    The attempt's rows exist under the same contact id, but no marker publishes them, so the diff
    sees no published snapshot and lands the contact again.
    """
    # A row under an attempt that never wrote a marker: present in the table, not published.
    connection = PagedConnection(
        dataset=[("101", datetime(2026, 12, 1))], snapshot={"101": {"scheduled__run.0": "[]"}}
    )
    session = FakeSession([FakeResponse(body={"results": []})])
    inserts, markers, ensure = _insert_with_connection(connection)
    with inserts, markers, ensure:
        extract_contact_company_links(connection, _config(), session=session)

    assert connection.inserts == [("101", "[]")]


# --- memory: one page at a time ----------------------------------------------------------


def test_each_page_is_compared_and_inserted_before_the_next_one_is_read():
    """A page that is read and held for later pages is how the worklist gets back in memory.

    Asserted per page rather than by counting: every INSERT that follows a page's read close must
    come before the next page's read open, which a whole-worklist-then-insert order would fail.
    """
    dataset = [(f"{1000 + i}", datetime(2026, 12, 1)) for i in range(12)]
    connection = PagedConnection(dataset=dataset)
    inserts, markers, ensure = _insert_with_connection(connection)
    with (
        inserts,
        markers,
        ensure,
        patch("include.custom_functions.hubspot_contact_company_links.WORKLIST_FETCH_CHUNK", 4),
    ):
        extract_contact_company_links(
            connection, _config(), session=FakeSession([FakeResponse(body={"results": []}) for _ in range(3)])
        )

    assert len(connection.reads) == 4, "three full pages then the empty read that ends the drain"
    # The floor advanced by a page each time, so no contact was read twice. The last read is the
    # one that comes back empty.
    assert [params.get("after_contact_id") for _, params in connection.reads] == [
        None,
        "1003",
        "1007",
        "1011",
    ]
    assert connection.page_sizes == [4, 4, 4, 0]

    positions = {kind: [] for kind in ("read_close", "insert")}
    for position, event in enumerate(connection.events):
        if event[0] in positions:
            positions[event[0]].append(position)

    assert len(positions["insert"]) == 12, "one row per contact on a first load"
    # Only the reads that returned a page can be followed by inserts; the fourth comes back empty.
    page_closes = positions["read_close"][: len(connection.reads) - 1]
    for page_index, close_position in enumerate(page_closes):
        later = positions["read_close"][page_index + 1 :]
        boundary = later[0] if later else len(connection.events)
        landed_in_page = [p for p in positions["insert"] if close_position < p < boundary]
        assert landed_in_page, f"page {page_index}'s rows must land before the next page is read"


def test_a_long_read_keeps_no_rows_in_memory():
    """Paging the SQL is not enough: accumulating every page's ids would put the worklist back in
    memory, which is the #1456 failure this loader must not repeat."""
    dataset = [(f"{1000 + i}", datetime(2026, 12, 1)) for i in range(60)]
    connection = PagedConnection(dataset=dataset)
    inserts, markers, ensure = _insert_with_connection(connection)
    with (
        inserts,
        markers,
        ensure,
        patch("include.custom_functions.hubspot_contact_company_links.WORKLIST_FETCH_CHUNK", 5),
    ):
        summary = extract_contact_company_links(
            connection,
            _config(),
            session=FakeSession([FakeResponse(body={"results": []}) for _ in range(12)]),
        )

    assert summary["contacts_read"] == 60
    assert summary["worklist_pages"] == 12
    # Nothing in the summary is a container of rows: every value is a scalar or None.
    for key, value in summary.items():
        assert isinstance(
            value, str | int | None
        ), f"{key} holds {type(value).__name__}; the summary must carry counts, not rows"


def test_a_page_size_other_than_the_default_still_drains_to_the_end():
    """A short-page check against the module default rather than the asked-for size would end the
    read on page one."""
    dataset = [(f"{1000 + i}", datetime(2026, 12, 1)) for i in range(7)]
    connection = PagedConnection(dataset=dataset)
    inserts, markers, ensure = _insert_with_connection(connection)
    with (
        inserts,
        markers,
        ensure,
        patch("include.custom_functions.hubspot_contact_company_links.WORKLIST_FETCH_CHUNK", 3),
    ):
        summary = extract_contact_company_links(
            connection, _config(), session=FakeSession([FakeResponse(body={"results": []}) for _ in range(3)])
        )

    assert summary["contacts_read"] == 7
    assert summary["worklist_pages"] == 3


def test_the_read_cursor_is_closed_before_its_page_is_written():
    """One connection is shared, so an open result set would hold the page through the INSERT."""
    connection = PagedConnection(dataset=[("101", datetime(2026, 12, 1))])
    inserts, markers, ensure = _insert_with_connection(connection)
    with inserts, markers, ensure:
        extract_contact_company_links(
            connection, _config(), session=FakeSession([FakeResponse(body={"results": []})])
        )

    kinds = [event for event, *_ in connection.events]
    assert kinds.index("read_close") < kinds.index("insert")


def test_the_summary_reports_both_halves_and_the_read_shape():
    connection = PagedConnection(
        dataset=[("101", datetime(2026, 12, 1)), ("102", datetime(2026, 12, 2))],
    )
    session = FakeSession(
        [
            FakeResponse(
                body={
                    "results": [
                        {"from": {"id": "101"}, "to": [{"toObjectId": 8001}]},
                    ]
                }
            )
        ]
    )
    inserts, markers, ensure = _insert_with_connection(connection)
    with inserts, markers, ensure:
        summary = extract_contact_company_links(connection, _config(), session=session)

    assert summary["contacts_with_links"] == 1
    assert summary["contacts_without_links"] == 1
    assert summary["batches"] == 1
    assert summary["run_id"] == "scheduled__run.1"
    assert summary["last_contact_id"] == "102"
