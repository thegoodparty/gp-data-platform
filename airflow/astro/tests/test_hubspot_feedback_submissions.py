"""Contracts for the extract_hubspot_feedback_submissions loader.

Feedback survey submissions are a HubSpot CRM object (type `0-19`) with no Lakeflow table, so this
loader is their only path into the warehouse. Every test here is written against a recorded or
hand-built response, never a live call: the loader's token is read at runtime from an Airflow Variable
and no test holds it.

What these tests pin, in the order a reviewer asks for it:

- the object type and the cursor loop, because a wrong object id or a loop that does not advance
  fails silently by returning nothing;
- the property list, because a property omitted from the request comes back null rather than as an
  error, which reads downstream as empty data;
- the landing shape, because a missing key must land a null in a fixed column, not a missing column;
- the completion marker, because that is what makes a partial run unable to shrink the live set.
"""

from typing import ClassVar
from unittest.mock import MagicMock, patch

import pytest
from include.custom_functions.hubspot_feedback_submissions import (
    INSERT_COLUMNS,
    LANDING_COLUMNS,
    LANDING_TABLE,
    OBJECT_TYPE,
    PAGE_LIMIT,
    PROPERTIES,
    RUNS_COLUMNS,
    RUNS_INSERT_COLUMNS,
    RUNS_TABLE,
    FeedbackExtractionConfig,
    extract_feedback_submissions,
    insert_landing_rows,
    list_submissions,
    submission_row_values,
)


class FakeResponse:
    def __init__(self, body=None, status_code=200, headers=None):
        self._body = body if body is not None else {}
        self.status_code = status_code
        self.headers = headers or {}

    def json(self):
        return self._body


class FakeSession:
    """Returns queued responses in order and records every request it was sent."""

    def __init__(self, responses):
        self._responses = list(responses)
        self.requests = []

    def request(self, method, url, headers=None, params=None, timeout=None):
        self.requests.append({"url": url, "params": dict(params or {})})
        response = self._responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


# --- the object and the paging loop ----------------------------------------


def test_the_object_type_is_feedback_submissions_0_19():
    """HubSpot's object-type table: Feedback submissions is `0-19`.

    A wrong id here fails as an empty or 404 read, not as a type error, so it is pinned.
    """
    assert OBJECT_TYPE == "0-19"


def test_the_page_loop_reads_the_object_by_its_after_cursor_until_it_stops():
    """Three pages, then no cursor. Each request carries the previous page's `after` token."""
    session = FakeSession(
        [
            FakeResponse({"results": [{"id": "1"}], "paging": {"next": {"after": "AAA"}}}),
            FakeResponse({"results": [{"id": "2"}], "paging": {"next": {"after": "BBB"}}}),
            FakeResponse({"results": [{"id": "3"}]}),
        ]
    )

    records = list(list_submissions(session, "tok"))

    assert [r["id"] for r in records] == ["1", "2", "3"]
    assert [r["params"].get("after") for r in session.requests] == [None, "AAA", "BBB"]
    assert all(r["url"].endswith(f"/crm/v3/objects/{OBJECT_TYPE}") for r in session.requests)
    assert all(r["params"]["limit"] == PAGE_LIMIT for r in session.requests)


def test_a_cursor_that_stops_advancing_raises_rather_than_looping():
    """A server repeating the same token would otherwise spin until the task times out."""
    session = FakeSession(
        [FakeResponse({"results": [], "paging": {"next": {"after": "SAME"}}}) for _ in range(3)]
    )

    with pytest.raises(Exception, match="paging|advance|after"):
        list(list_submissions(session, "tok", max_pages=10))


# --- the property list -----------------------------------------------------


def test_every_property_is_requested_in_the_list_call():
    """A property omitted from the request comes back null, not as an error.

    This is the test that catches the most likely real bug: a property-name typo reads as empty
    data downstream rather than failing anywhere.
    """
    session = FakeSession([FakeResponse({"results": []})])

    list(list_submissions(session, "tok"))

    requested = session.requests[0]["params"]["properties"].split(",")
    assert set(requested) == set(PROPERTIES)
    assert len(PROPERTIES) == 24


def test_the_property_list_is_exactly_the_24_the_frozen_table_carries():
    """An exact set, not a count and two names.

    A one-for-one typo in an unpinned name passes a count assertion while requesting the wrong
    property and dropping the expected column, so every name is written out.
    """
    assert set(PROPERTIES) == {
        "feature_request",
        "hs_content",
        "hs_createdate",
        "hs_contact_email_rollup",
        "hs_contact_firstname",
        "hs_contact_id",
        "hs_contact_lastname",
        "hs_lastmodifieddate",
        "hs_object_id",
        "hs_response_group",
        "hs_submission_timestamp",
        "hs_submission_url",
        "hs_survey_channel",
        "hs_survey_id",
        "hs_survey_name",
        "hs_survey_type",
        "pmf_additional_feedback",
        "pmf_score",
        "pmf_survey_4_options",
        "survey_additional_notes",
        "user_research_opt_in",
        "user_satisfaction_rating",
        "user_satisfaction_stars",
        "win_user_research_opt_in",
    }
    assert len(PROPERTIES) == 24


# --- the landing shape -----------------------------------------------------


def test_a_record_missing_a_property_lands_a_null_not_a_missing_column():
    """The landing has a fixed column list; an omitted key must produce a null, not a gap."""
    values = submission_row_values(
        {"id": "42", "properties": {"hs_survey_id": "8"}},
        run_id="run-1",
        loaded_at="2026-12-02T00:00:00+00:00",
    )

    # The row carries only the bound columns: `loaded_at` is server-set, so it is not a value.
    assert len(values) == len(INSERT_COLUMNS)
    by_name = dict(zip(INSERT_COLUMNS, values, strict=True))
    assert by_name["record_id"] == "42"
    assert by_name["hs_survey_id"] == "8"
    assert by_name["hs_content"] is None


def test_the_landing_carries_the_top_level_object_timestamps():
    """`createdAt`/`updatedAt` are top-level fields, not properties.

    Measured on the frozen set: they are absent from `properties` and non-null on every row. Landing
    only the properties would leave them null and the parity filter would match nothing.
    """
    values = submission_row_values(
        {
            "id": "42",
            "createdAt": "2026-01-02T03:04:05Z",
            "updatedAt": "2026-01-03T00:00:00Z",
            "properties": {},
        },
        run_id="run-1",
        loaded_at="2026-12-02T00:00:00+00:00",
    )
    by_name = dict(zip(INSERT_COLUMNS, values, strict=True))

    assert by_name["hs_created_at"] == "2026-01-02T03:04:05Z"
    assert by_name["hs_updated_at"] == "2026-01-03T00:00:00Z"


def test_every_landed_column_is_either_a_property_a_top_level_field_or_loader_metadata():
    names = [name for name, _ in LANDING_COLUMNS]
    assert names[:2] == ["record_id", "run_id"]
    assert "loaded_at" in names
    assert "hs_created_at" in names and "hs_updated_at" in names
    props = [
        n
        for n in names
        if n.startswith("hs_")
        or n.startswith("pmf_")
        or n.startswith("user_")
        or n.startswith("survey_")
        or n.startswith("feature_")
    ]
    assert set(props) <= set(PROPERTIES) | {"hs_created_at", "hs_updated_at"}


# --- the completion marker -------------------------------------------------


def test_the_completion_marker_is_the_last_write():
    """Staging reads only runs that have a marker, so ordering is the whole property."""
    writes = []
    connection = MagicMock()

    with (
        patch(
            "include.custom_functions.hubspot_feedback_submissions.ensure_landing_tables",
            lambda *a, **k: None,
        ),
        patch(
            "include.custom_functions.hubspot_feedback_submissions.list_submissions",
            lambda *a, **k: iter([{"id": "1", "properties": {"hs_survey_id": "8"}}]),
        ),
        patch(
            "include.custom_functions.hubspot_feedback_submissions.insert_landing_rows",
            lambda *a, **k: writes.append("rows"),
        ),
        patch(
            "include.custom_functions.hubspot_feedback_submissions.write_completion_marker",
            lambda *a, **k: writes.append("marker"),
        ),
    ):
        extract_feedback_submissions(
            connection,
            FakeSession([]),
            FeedbackExtractionConfig(
                catalog="raw",
                schema="hubspot",
                token="tok",
                run_id="run-1",
            ),
        )

    assert writes == ["rows", "marker"]


def test_a_run_that_fails_before_the_marker_writes_no_marker():
    writes = []
    connection = MagicMock()

    def boom(*a, **k):
        raise RuntimeError("insert failed")

    with (
        patch(
            "include.custom_functions.hubspot_feedback_submissions.ensure_landing_tables",
            lambda *a, **k: None,
        ),
        patch(
            "include.custom_functions.hubspot_feedback_submissions.list_submissions",
            lambda *a, **k: iter([{"id": "1", "properties": {}}]),
        ),
        patch("include.custom_functions.hubspot_feedback_submissions.insert_landing_rows", boom),
        patch(
            "include.custom_functions.hubspot_feedback_submissions.write_completion_marker",
            lambda *a, **k: writes.append("marker"),
        ),
        pytest.raises(RuntimeError, match="insert failed"),
    ):
        extract_feedback_submissions(
            connection,
            FakeSession([]),
            FeedbackExtractionConfig(catalog="raw", schema="hubspot", token="tok", run_id="run-1"),
        )

    assert writes == []


def test_a_sweep_that_returns_nothing_is_an_error_not_an_empty_snapshot():
    """A marker over zero records would publish an empty live set."""
    writes = []

    with (
        patch(
            "include.custom_functions.hubspot_feedback_submissions.ensure_landing_tables",
            lambda *a, **k: None,
        ),
        patch(
            "include.custom_functions.hubspot_feedback_submissions.list_submissions",
            lambda *a, **k: iter([]),
        ),
        patch(
            "include.custom_functions.hubspot_feedback_submissions.write_completion_marker",
            lambda *a, **k: writes.append("marker"),
        ),
        pytest.raises(Exception, match="no .*records|empty"),
    ):
        extract_feedback_submissions(
            MagicMock(),
            FakeSession([]),
            FeedbackExtractionConfig(catalog="raw", schema="hubspot", token="tok", run_id="run-1"),
        )

    assert writes == []


def _capturing_connection():
    """A connection whose cursor records every statement and bound parameters."""
    statements: list[tuple[str, dict]] = []
    connection = MagicMock()

    class _Cursor:
        def execute(self, sql, parameters=None):
            statements.append((sql, parameters or {}))

        def fetchone(self):
            return (1,)  # the schema exists

        def close(self):
            pass

    connection.cursor.return_value = _Cursor()
    return connection, statements


def test_the_insert_placeholders_match_the_parameter_keys():
    """Every bound parameter the SQL names must be one the call supplies, and vice versa.

    A bound parameter the statement never references is dead weight at best and a rejected INSERT at
    worst, and the server-set `loaded_at` is exactly the kind of column that goes wrong here.
    """
    import re

    connection, statements = _capturing_connection()
    rows = [
        submission_row_values({"id": "1", "properties": {}}, run_id="run-1"),
        submission_row_values({"id": "2", "properties": {}}, run_id="run-1"),
    ]

    insert_landing_rows(connection, "raw", "hubspot", rows)

    sql, parameters = statements[0]
    # Column names can carry digits themselves (`pmf_survey_4_options`), so anchor on the
    # trailing `_<row index>` rather than on the first digit.
    named = set(re.findall(r":([a-z_0-9]+_([0-9]+))(?![a-z_0-9])", sql))
    named = {match[0] for match in named}
    assert named == set(parameters), "the statement names exactly the parameters supplied"
    assert "loaded_at" in sql and "current_timestamp()" in sql
    assert not any(key.startswith("loaded_at_") for key in parameters)


def test_the_loaded_at_column_is_server_set_not_bound():
    assert "loaded_at" in dict(LANDING_COLUMNS)
    assert "loaded_at" not in INSERT_COLUMNS
    assert "completed_at" in dict(RUNS_COLUMNS)
    assert "completed_at" not in RUNS_INSERT_COLUMNS


# --- the HTTP path ---------------------------------------------------------


def test_a_transport_error_is_retried_and_then_raised_redacted():
    """A timeout or reset is retryable like a 5xx, and the token must not reach the log.

    Without the catch, the first transport error fails the attempt and Airflow re-sweeps from page
    one; without the redaction, requests can put the header value in its exception text. The
    exception deliberately carries the token, because that is how the real one can leak: requests
    embeds header values in some of its messages.
    """
    import requests
    from include.custom_functions.hubspot_feedback_submissions import request_json

    token = "SECRET-TOKEN-1234"
    session = MagicMock()
    session.request.side_effect = requests.exceptions.ReadTimeout(f"timed out sending Bearer {token}")

    with pytest.raises(Exception) as raised:
        request_json(session, "GET", "/crm/v3/objects/0-19", token, sleep=lambda _s: None)

    message = str(raised.value)
    assert session.request.call_count == 5, "every attempt is tried before giving up"
    assert "ReadTimeout" in message, "the failure names its cause"
    assert token not in message, f"the token reached the exception text: {message!r}"
    assert "***" in message, "the redaction is visible, not just absent by luck"


def test_a_429_is_retried_and_retry_after_is_honoured():
    import include.custom_functions.hubspot_feedback_submissions as mod

    waited: list[float] = []
    session = MagicMock()
    session.request.side_effect = [
        FakeResponse(status_code=429, headers={"Retry-After": "7"}),
        FakeResponse(body={"results": []}),
    ]

    body = mod.request_json(session, "GET", "/crm/v3/objects/0-19", "tok", sleep=waited.append)

    assert body == {"results": []}
    assert waited == [7.0]


def test_a_non_retryable_status_raises_with_the_status_and_no_body():
    """A missing scope is a 403 with an unknown body; the status is the fact worth reporting."""
    import include.custom_functions.hubspot_feedback_submissions as mod

    class Opaque:
        status_code = 403
        headers: ClassVar[dict] = {}

        def json(self):
            raise ValueError("not json")

    session = MagicMock()
    session.request.return_value = Opaque()

    with pytest.raises(Exception, match="403"):
        mod.request_json(session, "GET", "/crm/v3/objects/0-19", "tok", sleep=lambda _s: None)


def test_the_landing_relation_checks_the_identifiers_it_is_given():
    """The catalog and schema come from a Variable, so they are validated rather than trusted."""
    from include.custom_functions.hubspot_feedback_submissions import landing_relation

    assert landing_relation("raw", "hubspot", "t") == "`raw`.`hubspot`.`t`"
    with pytest.raises(ValueError):
        landing_relation("raw; drop table x", "hubspot", "t")


def test_the_schema_check_creates_nothing_when_the_schema_exists():
    """The loader's principal has no CREATE_SCHEMA on any catalog, so this branch is the prod path."""
    from include.custom_functions.hubspot_feedback_submissions import ensure_landing_tables

    statements: list[str] = []

    class _Cursor:
        def execute(self, sql, parameters=None):
            statements.append(sql)

        def fetchone(self):
            return (1,)  # the schema exists

        def close(self):
            pass

    connection = MagicMock()
    connection.cursor.return_value = _Cursor()

    ensure_landing_tables(connection, "raw", "hubspot")

    assert not any(sql.upper().startswith("CREATE SCHEMA") for sql in statements)
    assert sum(1 for sql in statements if "CREATE TABLE IF NOT EXISTS" in sql) == 2


def test_rows_are_chunked_by_the_row_cap_and_by_parameter_characters():
    from include.custom_functions.hubspot_feedback_submissions import _chunk_rows

    rows = [("a",) for _ in range(5)]
    assert [len(c) for c in _chunk_rows(rows, max_chars=10_000)] == [5]

    big = [("x" * 50,) for _ in range(5)]
    chunks = list(_chunk_rows(big, max_chars=120))
    assert len(chunks) > 1
    assert sum(len(c) for c in chunks) == 5


def test_dry_run_writes_nothing():
    with (
        patch("include.custom_functions.hubspot_feedback_submissions.write_completion_marker") as marker,
        patch("include.custom_functions.hubspot_feedback_submissions.insert_landing_rows") as insert,
    ):
        summary = extract_feedback_submissions(
            MagicMock(),
            FakeSession([]),
            FeedbackExtractionConfig(
                catalog="raw", schema="hubspot", token="tok", run_id="run-1", dry_run=True
            ),
            records=[{"id": "1", "properties": {}}],
        )

    marker.assert_not_called()
    insert.assert_not_called()
    assert summary["records"] == 1


def test_the_landing_table_names_are_the_companion_prefix():
    assert LANDING_TABLE == "companion_feedback_submissions"
    assert RUNS_TABLE == "companion_feedback_submissions_runs"
