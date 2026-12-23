"""Contracts for the extract_stripe loader.

The loader replaces Airbyte's Stripe sync, so the frozen `airbyte_source_finance.stripe_api_*`
tables are its contract: every stream keeps the same business columns in the same order and with
the same types, and the synthetic `updated` column Airbyte added is reproduced. Every test here
runs against hand-built responses; no test calls Stripe or Databricks, and no test holds a key.
"""

import hashlib
import json
from unittest.mock import MagicMock, patch

import pytest
import requests
from include.custom_functions.stripe_api import (
    API_BASE,
    API_VERSION,
    INSERT_BATCH_ROWS,
    PAGE_LIMIT,
    REQUEST_PARAMS,
    RUNS_COLUMNS,
    RUNS_TABLE,
    STREAM_COLUMNS,
    STREAM_PATHS,
    STREAMS,
    StripeApiError,
    StripeExtractionConfig,
    attempt_run_id,
    ensure_landing_tables,
    extract_stream,
    insert_rows,
    iter_stream_records,
    landing_columns,
    landing_relation,
    list_objects,
    make_session,
    normalize_row,
    payload_hash,
    read_frozen_rows,
    read_previous_rows,
    split_landing_schema,
    write_completion_marker,
)

TARGET_STREAMS = (
    "accounts",
    "application_fees",
    "application_fees_refunds",
    "balance_transactions",
    "charges",
    "checkout_sessions",
    "customer_balance_transactions",
    "customers",
    "invoice_items",
    "invoice_line_items",
    "invoices",
    "payouts",
    "plans",
    "prices",
    "products",
    "promotion_codes",
    "refunds",
    "subscription_items",
    "subscription_schedule",
    "subscriptions",
    "transfer_reversals",
    "transfers",
)


class FakeResponse:
    def __init__(self, body=None, status_code=200, headers=None):
        self._body = body if body is not None else {}
        self.status_code = status_code
        self.headers = headers or {}

    def json(self):
        return self._body


class FakeSession:
    def __init__(self, responses):
        self._responses = list(responses)
        self.requests = []
        self.headers = {}

    def request(self, method, url, headers=None, params=None, timeout=None):
        self.requests.append(
            {
                "method": method,
                "url": url,
                "headers": dict(headers or {}),
                "params": dict(params or {}),
                "timeout": timeout,
            }
        )
        response = self._responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


def _config(**overrides):
    values = {
        "catalog": "raw",
        "schema": "stripe",
        "api_key": "rk_test_abc",
        "run_id": "scheduled__1.1",
        "dry_run": False,
    }
    values.update(overrides)
    return StripeExtractionConfig(**values)


class RecordingConnection:
    """Captures statements and parameters; serves the schema check and previous-state reads."""

    def __init__(self, previous_rows=None, frozen_rows=None):
        self.statements = []
        self.previous_rows = previous_rows or []
        self.frozen_rows = frozen_rows or []
        self._results = []

    def cursor(self):
        conn = self

        class _Cursor:
            def execute(self, sql, parameters=None):
                conn.statements.append((sql, parameters or {}))
                if "information_schema.schemata" in sql:
                    conn._results = [(1,)]
                elif "airbyte_source_finance" in sql:
                    conn._results = list(conn.frozen_rows)
                elif "row_number()" in sql and "stripe_stream_runs" in sql:
                    conn._results = list(conn.previous_rows)
                else:
                    conn._results = []

            def fetchone(self):
                return conn._results[0] if conn._results else None

            def fetchall(self):
                return list(conn._results)

            def close(self):
                pass

        return _Cursor()

    def close(self):
        pass


# --- the stream set and column contract --------------------------------------------


def test_the_loader_covers_exactly_the_twenty_two_frozen_streams():
    assert STREAMS == TARGET_STREAMS
    assert tuple(STREAM_COLUMNS) == TARGET_STREAMS


def test_every_stream_is_keyed_on_id_with_the_loader_metadata_columns_around_it():
    for stream, columns in STREAM_COLUMNS.items():
        names = [name for name, _type in columns]
        assert names[0] == "id", stream
        landed = [name for name, _type in landing_columns(stream)]
        assert landed[:3] == ["run_id", "extracted_at", "payload_hash"]
        assert landed[-1] == "loaded_at"
        assert landed[3:-1] == names


def test_the_declared_types_are_only_the_frozen_ones():
    allowed = {"STRING", "BIGINT", "BOOLEAN", "DECIMAL(38,10)"}
    for stream, columns in STREAM_COLUMNS.items():
        for name, column_type in columns:
            assert column_type in allowed, f"{stream}.{name} has unexpected type {column_type}"


def test_the_paths_that_differ_from_the_stream_name_follow_the_connector():
    assert STREAM_PATHS["checkout_sessions"] == "checkout/sessions"
    assert STREAM_PATHS["invoice_items"] == "invoiceitems"
    assert STREAM_PATHS["subscription_schedule"] == "subscription_schedules"
    assert STREAM_PATHS["charges"] == "charges"
    assert set(STREAM_PATHS) == set(TARGET_STREAMS)


def test_request_params_match_the_connector_expansions_and_cancelled_subscriptions():
    assert REQUEST_PARAMS["charges"] == {"expand[]": "data.refunds"}
    assert REQUEST_PARAMS["invoices"] == {"expand[]": ["data.discounts", "data.total_tax_amounts.tax_rate"]}
    assert REQUEST_PARAMS["plans"] == {"expand[]": "data.tiers"}
    assert REQUEST_PARAMS["subscriptions"] == {"status": "all"}


def test_the_runs_table_binds_every_marker_column():
    names = [name for name, _type in RUNS_COLUMNS]
    assert names == [
        "run_id",
        "stream",
        "started_at",
        "completed_at",
        "record_count",
        "rows_landed",
    ]


# --- the paged listing ---------------------------------------------------------------


def test_the_page_loop_follows_starting_after_until_has_more_is_false():
    session = FakeSession(
        [
            FakeResponse({"data": [{"id": "cus_1"}, {"id": "cus_2"}], "has_more": True}),
            FakeResponse({"data": [{"id": "cus_3"}], "has_more": False}),
        ]
    )

    records = list(list_objects(session, "rk_test_abc", "customers", sleep=lambda _: None))

    assert [r["id"] for r in records] == ["cus_1", "cus_2", "cus_3"]
    assert [r["params"].get("starting_after") for r in session.requests] == [None, "cus_2"]
    assert all(r["params"]["limit"] == PAGE_LIMIT for r in session.requests)
    assert all(r["url"].startswith(f"{API_BASE}/customers") for r in session.requests)
    assert all(r["headers"]["Stripe-Version"] == API_VERSION for r in session.requests)
    assert all(r["headers"]["Authorization"] == "Bearer rk_test_abc" for r in session.requests)


def test_a_400_from_the_listing_raises_rather_than_reading_as_an_empty_stream():
    session = FakeSession([FakeResponse({"error": {"message": "bad"}}, status_code=400)])

    with pytest.raises(StripeApiError, match="400"):
        list(list_objects(session, "rk_test_abc", "customers", sleep=lambda _: None))


def test_a_403_raises_because_a_missing_permission_must_not_look_like_an_empty_stream():
    session = FakeSession([FakeResponse({}, status_code=403)])

    with pytest.raises(StripeApiError, match="403"):
        list(list_objects(session, "rk_test_abc", "charges", sleep=lambda _: None))


def test_a_404_on_a_top_level_listing_raises_but_a_child_listing_can_be_empty():
    session = FakeSession([FakeResponse({}, status_code=404)])
    with pytest.raises(StripeApiError, match="404"):
        list(list_objects(session, "rk_test_abc", "customers", sleep=lambda _: None))

    session = FakeSession([FakeResponse({}, status_code=404)])
    assert (
        list(
            list_objects(
                session,
                "rk_test_abc",
                "customers/cus_gone/balance_transactions",
                allow_not_found=True,
                sleep=lambda _: None,
            )
        )
        == []
    )


def test_a_429_is_retried_honoring_retry_after_and_then_succeeds():
    session = FakeSession(
        [
            FakeResponse({}, status_code=429, headers={"Retry-After": "7"}),
            FakeResponse({"data": [{"id": "ch_1"}], "has_more": False}),
        ]
    )
    waits = []

    records = list(list_objects(session, "rk_test_abc", "charges", sleep=waits.append))

    assert [r["id"] for r in records] == ["ch_1"]
    assert waits == [7.0]


def test_a_5xx_is_retried_with_exponential_backoff_and_then_raises():
    session = FakeSession([FakeResponse({}, status_code=503) for _ in range(5)])
    waits = []

    with pytest.raises(StripeApiError, match="503"):
        list(list_objects(session, "rk_test_abc", "charges", sleep=waits.append))

    assert waits == [1.0, 2.0, 4.0, 8.0]


def test_a_transport_error_is_retried_and_the_key_is_redacted_from_the_error():
    key = "rk_test_supersecret"
    session = FakeSession(
        [
            requests.exceptions.ConnectionError(f"boom with {key}"),
            requests.exceptions.ConnectionError(f"boom with {key}"),
            requests.exceptions.ConnectionError(f"boom with {key}"),
            requests.exceptions.ConnectionError(f"boom with {key}"),
            requests.exceptions.ConnectionError(f"boom with {key}"),
        ]
    )

    with pytest.raises(StripeApiError) as caught:
        list(list_objects(session, key, "charges", sleep=lambda _: None))
    assert key not in str(caught.value)
    assert "***" in str(caught.value)


def test_the_api_key_is_stripped_and_an_empty_key_raises_before_any_request():
    session = FakeSession([FakeResponse({"data": [], "has_more": False})])
    list(list_objects(session, " rk_test_abc\n", "charges", sleep=lambda _: None))
    assert session.requests[0]["headers"]["Authorization"] == "Bearer rk_test_abc"

    with pytest.raises(StripeApiError, match="empty"):
        list(list_objects(FakeSession([]), "  ", "charges", sleep=lambda _: None))


def test_a_page_loop_that_never_ends_raises_rather_than_spinning():
    session = FakeSession([FakeResponse({"data": [{"id": f"ch_{n}"}], "has_more": True}) for n in range(12)])

    with pytest.raises(StripeApiError, match="still paging"):
        list(list_objects(session, "rk_test_abc", "charges", max_pages=10, sleep=lambda _: None))


def test_a_stuck_cursor_raises_instead_of_repeating_the_same_page():
    session = FakeSession([FakeResponse({"data": [{"id": "ch_1"}], "has_more": True}) for _ in range(2)])

    with pytest.raises(StripeApiError, match="did not advance"):
        list(list_objects(session, "rk_test_abc", "charges", sleep=lambda _: None))


def test_a_page_with_no_rows_but_has_more_stops_rather_than_repeating_the_last_cursor():
    session = FakeSession([FakeResponse({"data": [], "has_more": True})])

    with pytest.raises(StripeApiError, match="no rows"):
        list(list_objects(session, "rk_test_abc", "charges", sleep=lambda _: None))


# --- row normalization -----------------------------------------------------------------


def test_nested_objects_and_lists_land_as_compact_json_strings_not_python_reprs():
    record = {
        "id": "ch_1",
        "metadata": {"paymentType": "outreach_purchase"},
        "refunds": {"object": "list", "data": [], "has_more": False},
        "amount": 1000,
        "paid": True,
    }

    row = normalize_row("charges", record, extracted_epoch=1_700_000_000)

    assert row["metadata"] == '{"paymentType":"outreach_purchase"}'
    assert row["refunds"] == '{"object":"list","data":[],"has_more":false}'
    assert row["amount"] == 1000
    assert row["paid"] is True
    assert row["description"] is None
    assert list(row) == [name for name, _type in STREAM_COLUMNS["charges"]]


def test_string_columns_keep_numbers_as_text_and_missing_keys_land_null():
    row = normalize_row(
        "subscription_items",
        {"id": "si_1", "current_period_end": 1732372837, "quantity": 1},
        extracted_epoch=1_700_000_000,
    )

    assert row["current_period_end"] == "1732372837"
    assert row["customer"] is None
    assert row["status"] is None


def test_the_synthetic_updated_falls_back_to_created_then_to_the_read_time():
    with_created = normalize_row(
        "charges", {"id": "ch_1", "created": 1719153637}, extracted_epoch=1_700_000_000
    )
    assert with_created["updated"] == 1719153637

    without_created = normalize_row("charges", {"id": "ch_2"}, extracted_epoch=1_700_000_000)
    assert without_created["updated"] == 1_700_000_000

    explicit = normalize_row(
        "charges", {"id": "ch_3", "created": 1, "updated": 42}, extracted_epoch=1_700_000_000
    )
    assert explicit["updated"] == 42


def test_customer_balance_transactions_land_a_null_updated_as_the_connector_stripped_it():
    row = normalize_row(
        "customer_balance_transactions",
        {"id": "cbtxn_1", "created": 100, "updated": 200, "customer": "cus_1"},
        extracted_epoch=1_700_000_000,
    )
    assert row["updated"] is None


def test_is_deleted_lands_null_on_a_full_relist_row_because_no_event_marks_it():
    row = normalize_row(
        "subscriptions", {"id": "sub_1", "status": "canceled", "created": 1}, extracted_epoch=10
    )
    assert row["is_deleted"] is None


def test_decimal_columns_bind_as_strings_so_no_float_rounding_reaches_the_warehouse():
    row = normalize_row(
        "application_fees", {"id": "fee_1", "amount": 1000, "created": 1719153637}, extracted_epoch=10
    )
    assert row["amount"] == "1000"
    assert row["created"] == "1719153637"


# --- child streams ---------------------------------------------------------------------


def test_invoice_line_items_are_listed_per_invoice_and_carry_the_parent_fields():
    session = FakeSession(
        [
            FakeResponse(
                {
                    "data": [
                        {
                            "id": "in_1",
                            "created": 111,
                            "updated": 222,
                        }
                    ],
                    "has_more": False,
                }
            ),
            FakeResponse({"data": [{"id": "il_1", "amount": 1000}], "has_more": False}),
        ]
    )

    records = list(iter_stream_records(session, "rk_test_abc", "invoice_line_items", sleep=lambda _: None))

    assert records == [
        {
            "id": "il_1",
            "amount": 1000,
            "invoice_id": "in_1",
            "invoice_created": 111,
            "invoice_updated": 222,
        }
    ]
    assert session.requests[1]["url"].startswith(f"{API_BASE}/invoices/in_1/lines")


def test_subscription_items_are_listed_by_subscription_and_carry_the_parent_updated():
    session = FakeSession(
        [
            FakeResponse({"data": [{"id": "sub_1", "created": 111, "updated": 333}], "has_more": False}),
            FakeResponse({"data": [{"id": "si_1"}], "has_more": False}),
        ]
    )

    records = list(iter_stream_records(session, "rk_test_abc", "subscription_items", sleep=lambda _: None))

    assert records == [{"id": "si_1", "subscription_updated": 333}]
    assert session.requests[1]["url"].startswith(f"{API_BASE}/subscription_items")
    assert session.requests[1]["params"]["subscription"] == "sub_1"


def test_customer_balance_transactions_are_listed_per_customer_and_a_missing_one_is_skipped():
    session = FakeSession(
        [
            FakeResponse({"data": [{"id": "cus_1"}, {"id": "cus_gone"}], "has_more": False}),
            FakeResponse({"data": [{"id": "cbtxn_1", "created": 5}], "has_more": False}),
            FakeResponse({}, status_code=404),
        ]
    )

    records = list(
        iter_stream_records(session, "rk_test_abc", "customer_balance_transactions", sleep=lambda _: None)
    )

    assert records == [{"id": "cbtxn_1", "created": 5, "customer": "cus_1"}]
    assert session.requests[1]["url"].startswith(f"{API_BASE}/customers/cus_1/balance_transactions")


def test_application_fee_refunds_and_transfer_reversals_are_listed_per_parent():
    session = FakeSession(
        [
            FakeResponse({"data": [{"id": "fee_1"}], "has_more": False}),
            FakeResponse({"data": [{"id": "fr_1"}], "has_more": False}),
        ]
    )
    assert list(
        iter_stream_records(session, "rk_test_abc", "application_fees_refunds", sleep=lambda _: None)
    ) == [{"id": "fr_1", "fee": "fee_1"}]

    session = FakeSession(
        [
            FakeResponse({"data": [{"id": "tr_1"}], "has_more": False}),
            FakeResponse({"data": [{"id": "trr_1"}], "has_more": False}),
        ]
    )
    assert list(iter_stream_records(session, "rk_test_abc", "transfer_reversals", sleep=lambda _: None)) == [
        {"id": "trr_1", "transfer": "tr_1"}
    ]


def test_a_child_stream_with_no_parents_makes_no_child_calls():
    session = FakeSession([FakeResponse({"data": [], "has_more": False})])

    records = list(
        iter_stream_records(session, "rk_test_abc", "application_fees_refunds", sleep=lambda _: None)
    )

    assert records == []
    assert len(session.requests) == 1


def test_the_top_level_streams_request_their_connector_paths_and_params():
    session = FakeSession([FakeResponse({"data": [], "has_more": False})])
    list(iter_stream_records(session, "rk_test_abc", "checkout_sessions", sleep=lambda _: None))
    assert session.requests[0]["url"].startswith(f"{API_BASE}/checkout/sessions")

    session = FakeSession([FakeResponse({"data": [], "has_more": False})])
    list(iter_stream_records(session, "rk_test_abc", "invoices", sleep=lambda _: None))
    assert session.requests[0]["params"]["expand[]"] == [
        "data.discounts",
        "data.total_tax_amounts.tax_rate",
    ]

    session = FakeSession([FakeResponse({"data": [], "has_more": False})])
    list(iter_stream_records(session, "rk_test_abc", "subscriptions", sleep=lambda _: None))
    assert session.requests[0]["params"]["status"] == "all"


def test_an_unknown_stream_raises_before_any_request():
    with pytest.raises(ValueError, match="unknown Stripe stream"):
        list(iter_stream_records(FakeSession([]), "rk_test_abc", "charges_v2"))


# --- landing, changed rows and the marker -----------------------------------------------


def test_the_payload_hash_is_stable_and_ignores_nothing_that_differs():
    record = {"id": "cus_1", "email": "a@example.com", "created": 100}
    row = normalize_row("customers", record, extracted_epoch=1)
    same = normalize_row("customers", record, extracted_epoch=2)
    changed = normalize_row("customers", {**record, "email": "b@example.com"}, extracted_epoch=2)

    assert payload_hash(row) == payload_hash(same)
    assert payload_hash(row) != payload_hash(changed)
    assert (
        payload_hash(row)
        == hashlib.sha256(json.dumps(row, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    )


def test_landing_relations_validate_identifiers_before_they_reach_a_statement():
    assert landing_relation("raw", "stripe", "charges") == "`raw`.`stripe`.`charges`"
    with pytest.raises(ValueError, match="not a valid SQL identifier"):
        landing_relation("raw", "stri pe", "charges")


def test_ensuring_tables_requires_the_schema_and_creates_every_stream_and_runs():
    connection = RecordingConnection()

    ensure_landing_tables(connection, "raw", "stripe")

    creates = [sql for sql, _ in connection.statements if sql.startswith("CREATE TABLE IF NOT EXISTS")]
    assert len(creates) == len(TARGET_STREAMS) + 1
    assert any(f"`raw`.`stripe`.`{RUNS_TABLE}`" in sql for sql in creates)
    assert any("`raw`.`stripe`.`charges`" in sql for sql in creates)
    assert not any("CREATE SCHEMA" in sql.upper() for sql in creates)
    charges_ddl = next(sql for sql in creates if "`raw`.`stripe`.`charges`" in sql)
    for name, _type in STREAM_COLUMNS["charges"]:
        assert f"`{name}`" in charges_ddl
    assert "`run_id` STRING" in charges_ddl
    assert "`payload_hash` STRING" in charges_ddl
    assert "`loaded_at` TIMESTAMP" in charges_ddl


def test_ensuring_tables_fails_when_the_schema_is_missing():
    connection = MagicMock()

    class _Cursor:
        def execute(self, sql, parameters=None):
            self.sql = sql

        def fetchone(self):
            return None

        def close(self):
            pass

    connection.cursor.return_value = _Cursor()

    with pytest.raises(Exception, match="schema"):
        ensure_landing_tables(connection, "raw", "stripe")


def test_invoice_items_updated_falls_back_to_date_not_the_read_time():
    first = normalize_row("invoice_items", {"id": "ii_1", "date": 100}, extracted_epoch=1_700_000_000)
    second = normalize_row("invoice_items", {"id": "ii_1", "date": 100}, extracted_epoch=1_800_000_000)
    assert first["updated"] == 100
    assert payload_hash(first) == payload_hash(second)


def test_a_stream_with_no_updated_created_or_date_does_not_reland_when_the_read_time_moves():
    """`invoice_items` has no created, so a run-time synthetic `updated` must not enter the hash."""
    first = extract_with_epoch("invoice_items", {"id": "ii_1", "date": 100, "amount": 500}, 1_700_000_000)
    assert first["rows_landed"] == 1

    previous_row = {
        **next(row for row in first["rows"] if row["id"] == "ii_1"),
        "loaded_at": "2026-12-01 22:00:05",
    }
    connection = RecordingConnection(
        previous_rows=[tuple(previous_row[name] for name, _t in landing_columns("invoice_items"))]
    )
    inserts = []
    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([{"id": "ii_1", "date": 100, "amount": 500}]),
        ),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            lambda conn, catalog, schema, stream, rows: inserts.extend(rows),
        ),
        patch("include.custom_functions.stripe_api.write_completion_marker", lambda *a, **k: None),
    ):
        result = extract_stream(connection, FakeSession([]), _config(), "invoice_items")

    assert inserts == []
    assert result["rows_landed"] == 0


def test_a_row_repeated_inside_one_run_is_landed_once():
    record = {"id": "ch_1", "created": 1}
    inserts = []
    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([record, record]),
        ),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            lambda conn, catalog, schema, stream, rows: inserts.extend(rows),
        ),
        patch("include.custom_functions.stripe_api.write_completion_marker", lambda *a, **k: None),
    ):
        result = extract_stream(RecordingConnection(), FakeSession([]), _config(), "charges")

    assert [row["id"] for row in inserts] == ["ch_1"]
    assert result == {"stream": "charges", "records": 2, "rows_landed": 1, "dry_run": False}


def test_changed_rows_are_inserted_in_batches_while_the_stream_is_still_being_read():
    """A large stream must not hold every changed row in memory until the last page."""
    batches = []

    def records():
        for n in range(INSERT_BATCH_ROWS + 1):
            yield {"id": f"ch_{n}", "created": n}

    with (
        patch("include.custom_functions.stripe_api.iter_stream_records", lambda *a, **k: records()),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            lambda conn, catalog, schema, stream, rows: batches.append(len(rows)),
        ),
        patch("include.custom_functions.stripe_api.write_completion_marker", lambda *a, **k: None),
    ):
        extract_stream(RecordingConnection(), FakeSession([]), _config(), "charges")

    assert batches == [INSERT_BATCH_ROWS, 1]


def test_a_changed_row_lands_and_an_unchanged_one_is_skipped():
    record_unchanged = {"id": "ch_1", "created": 1, "description": "same"}
    record_changed = {"id": "ch_2", "created": 2, "description": "new"}
    record_new = {"id": "ch_3", "created": 3}
    rows = [
        normalize_row("charges", record_unchanged, extracted_epoch=100),
        normalize_row("charges", record_changed, extracted_epoch=100),
        normalize_row("charges", record_new, extracted_epoch=100),
    ]
    connection = RecordingConnection(
        previous_rows=[
            _previous_tuple("charges", "ch_1", rows[0]),
            _previous_tuple("charges", "ch_2", {**rows[1], "description": "old"}),
        ]
    )
    inserts = []

    def fake_insert(conn, catalog, schema, stream, to_insert):
        inserts.extend(to_insert)

    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([record_unchanged, record_changed, record_new]),
        ),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            fake_insert,
        ),
        patch(
            "include.custom_functions.stripe_api.write_completion_marker",
            lambda *a, **k: None,
        ),
    ):
        result = extract_stream(
            connection,
            FakeSession([]),
            _config(),
            "charges",
        )

    assert [row["id"] for row in inserts] == ["ch_2", "ch_3"]
    assert result == {"stream": "charges", "records": 3, "rows_landed": 2, "dry_run": False}


def test_the_previous_state_read_counts_only_marked_attempts_for_this_stream():
    connection = RecordingConnection(previous_rows=[])

    read_previous_rows(connection, "raw", "stripe", "charges")

    sql, parameters = connection.statements[-1]
    assert "stripe_stream_runs" in sql
    assert "runs.stream = :stream" in sql
    assert parameters == {"stream": "charges"}
    assert "row_number()" in sql


def test_the_previous_state_read_returns_the_whole_row_keyed_by_id():
    landed = _landed_row("charges", {"id": "ch_1", "created": 1, "description": "old"})
    connection = RecordingConnection(
        previous_rows=[tuple(landed[name] for name, _t in landing_columns("charges"))]
    )

    previous = read_previous_rows(connection, "raw", "stripe", "charges")

    assert set(previous) == {"ch_1"}
    assert previous["ch_1"]["description"] == "old"
    assert previous["ch_1"]["payload_hash"] == landed["payload_hash"]


def test_an_unmarked_attempt_never_counts_as_previous_state():
    """The state query joins the marker table so a dead attempt cannot hide a changed row."""
    connection = RecordingConnection()

    read_previous_rows(connection, "raw", "stripe", "charges")

    sql, _parameters = connection.statements[-1]
    assert f"INNER JOIN `raw`.`stripe`.`{RUNS_TABLE}`" in sql
    assert "ON landed.run_id = runs.run_id" in sql


def test_an_id_missing_from_a_relist_lands_a_tombstone_on_a_stream_with_is_deleted():
    """Stripe list endpoints do not return deleted objects, which is how Airbyte's
    `is_deleted` got set. A re-list has to derive it from what disappeared."""
    gone = _landed_row(
        "subscriptions",
        {"id": "sub_gone", "created": 1, "status": "active", "customer": "cus_1"},
    )
    kept = _landed_row(
        "subscriptions",
        {"id": "sub_kept", "created": 2, "status": "active", "customer": "cus_2"},
    )
    connection = RecordingConnection(
        previous_rows=[
            tuple(gone[name] for name, _t in landing_columns("subscriptions")),
            tuple(kept[name] for name, _t in landing_columns("subscriptions")),
        ]
    )
    inserts = []
    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([{"id": "sub_kept", "created": 2, "status": "active"}]),
        ),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            lambda conn, catalog, schema, stream, rows: inserts.extend(rows),
        ),
        patch("include.custom_functions.stripe_api.write_completion_marker", lambda *a, **k: None),
    ):
        result = extract_stream(connection, FakeSession([]), _config(), "subscriptions")

    tombstone = next(row for row in inserts if row["id"] == "sub_gone")
    assert tombstone["is_deleted"] is True
    assert tombstone["customer"] == "cus_1"
    assert tombstone["status"] == "active"
    assert result == {"stream": "subscriptions", "records": 1, "rows_landed": 2, "dry_run": False}


def test_a_frozen_id_missing_from_the_first_relist_gets_a_tombstone():
    """Objects deleted between the Airbyte freeze and the first run exist only in the frozen table."""
    gone = _landed_row(
        "subscriptions",
        {"id": "sub_frozen_gone", "created": 1, "status": "active", "customer": "cus_1"},
    )
    kept = _landed_row("subscriptions", {"id": "sub_kept", "created": 2, "status": "active"})
    connection = RecordingConnection(
        frozen_rows=[
            tuple(gone[name] for name, _t in STREAM_COLUMNS["subscriptions"]),
            tuple(kept[name] for name, _t in STREAM_COLUMNS["subscriptions"]),
        ]
    )
    inserts = []
    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([{"id": "sub_kept", "created": 2, "status": "active"}]),
        ),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            lambda conn, catalog, schema, stream, rows: inserts.extend(rows),
        ),
        patch("include.custom_functions.stripe_api.write_completion_marker", lambda *a, **k: None),
    ):
        extract_stream(connection, FakeSession([]), _config(), "subscriptions")

    tombstone = next(row for row in inserts if row["id"] == "sub_frozen_gone")
    assert tombstone["is_deleted"] is True
    assert tombstone["customer"] == "cus_1"


def test_a_stream_without_is_deleted_never_reads_the_frozen_table():
    connection = RecordingConnection()
    assert read_frozen_rows(connection, "catalog", "charges") == {}
    assert connection.statements == []


def test_an_empty_relist_over_landed_rows_fails_instead_of_tombstoning_everything():
    """A wrong key or account returns an empty list without an error; that must not wipe the stream."""
    gone = _landed_row("subscriptions", {"id": "sub_1", "created": 1, "status": "active"})
    connection = RecordingConnection(
        previous_rows=[tuple(gone[name] for name, _t in landing_columns("subscriptions"))]
    )
    inserts = []
    markers = []
    with (
        patch("include.custom_functions.stripe_api.iter_stream_records", lambda *a, **k: iter([])),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            lambda conn, catalog, schema, stream, rows: inserts.extend(rows),
        ),
        patch(
            "include.custom_functions.stripe_api.write_completion_marker",
            lambda *a, **k: markers.append(a),
        ),
        pytest.raises(StripeApiError, match="refusing to tombstone the whole stream"),
    ):
        extract_stream(connection, FakeSession([]), _config(), "subscriptions")

    assert inserts == []
    assert markers == []


def test_missing_more_than_half_of_a_large_stream_fails_instead_of_tombstoning():
    previous_rows = [
        tuple(
            _landed_row("customers", {"id": f"cus_{i}", "created": 1})[name]
            for name, _t in landing_columns("customers")
        )
        for i in range(10)
    ]
    connection = RecordingConnection(previous_rows=previous_rows)
    inserts = []
    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([{"id": f"cus_{i}", "created": 1} for i in range(3)]),
        ),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            lambda conn, catalog, schema, stream, rows: inserts.extend(rows),
        ),
        patch("include.custom_functions.stripe_api.write_completion_marker", lambda *a, **k: None),
        pytest.raises(StripeApiError, match="omitted 7 of 10 live ids"),
    ):
        extract_stream(connection, FakeSession([]), _config(), "customers")

    assert [row for row in inserts if row.get("is_deleted")] == []


def test_already_tombstoned_ids_do_not_count_against_the_guard():
    """Tombstones stay in the landed history forever; they must not look like a mass delete."""
    rows = []
    for i in range(10):
        rows.append(_landed_row("customers", {"id": f"cus_{i}", "created": 1, "is_deleted": i >= 3}))
    connection = RecordingConnection(
        previous_rows=[tuple(row[name] for name, _t in landing_columns("customers")) for row in rows]
    )
    inserts = []
    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([{"id": f"cus_{i}", "created": 1} for i in range(3)]),
        ),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            lambda conn, catalog, schema, stream, rows: inserts.extend(rows),
        ),
        patch("include.custom_functions.stripe_api.write_completion_marker", lambda *a, **k: None),
    ):
        result = extract_stream(connection, FakeSession([]), _config(), "customers")

    # Ids 0-2 came back live, so they land as live rows; none of the 7 tombstones is rewritten.
    assert sorted(row["id"] for row in inserts) == ["cus_0", "cus_1", "cus_2"]
    assert all(row["is_deleted"] is None for row in inserts)
    assert result["rows_landed"] == 3


def test_a_few_missing_ids_still_tombstone():
    previous_rows = [
        tuple(
            _landed_row("customers", {"id": f"cus_{i}", "created": 1})[name]
            for name, _t in landing_columns("customers")
        )
        for i in range(10)
    ]
    connection = RecordingConnection(previous_rows=previous_rows)
    inserts = []
    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([{"id": f"cus_{i}", "created": 1} for i in range(8)]),
        ),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            lambda conn, catalog, schema, stream, rows: inserts.extend(rows),
        ),
        patch("include.custom_functions.stripe_api.write_completion_marker", lambda *a, **k: None),
    ):
        extract_stream(connection, FakeSession([]), _config(), "customers")

    assert sorted(row["id"] for row in inserts if row.get("is_deleted")) == ["cus_8", "cus_9"]


def test_a_stream_without_is_deleted_lands_no_tombstone_for_a_missing_id():
    gone = _landed_row("charges", {"id": "ch_gone", "created": 1})
    connection = RecordingConnection(
        previous_rows=[tuple(gone[name] for name, _t in landing_columns("charges"))]
    )
    inserts = []
    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([{"id": "ch_new", "created": 2}]),
        ),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            lambda conn, catalog, schema, stream, rows: inserts.extend(rows),
        ),
        patch("include.custom_functions.stripe_api.write_completion_marker", lambda *a, **k: None),
    ):
        extract_stream(connection, FakeSession([]), _config(), "charges")

    assert [row["id"] for row in inserts] == ["ch_new"]


def test_a_tombstone_does_not_rewrite_on_every_later_run():
    """A tombstoned id keeps its previous row, so the hash matches and nothing lands again."""
    gone = _landed_row(
        "subscriptions",
        {"id": "sub_gone", "created": 1, "status": "active", "customer": "cus_1", "is_deleted": True},
    )
    kept = _landed_row(
        "subscriptions",
        {"id": "sub_kept", "created": 2, "status": "active", "customer": "cus_2"},
    )
    connection = RecordingConnection(
        previous_rows=[
            tuple(gone[name] for name, _t in landing_columns("subscriptions")),
            tuple(kept[name] for name, _t in landing_columns("subscriptions")),
        ]
    )
    inserts = []
    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([{"id": "sub_kept", "created": 2, "status": "active", "customer": "cus_2"}]),
        ),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            lambda conn, catalog, schema, stream, rows: inserts.extend(rows),
        ),
        patch("include.custom_functions.stripe_api.write_completion_marker", lambda *a, **k: None),
    ):
        result = extract_stream(connection, FakeSession([]), _config(), "subscriptions")

    assert inserts == []
    assert result["rows_landed"] == 0


def test_a_live_relist_clears_a_previous_tombstone():
    """The newest row decides `is_deleted`, so an id that comes back is live again."""
    gone = _landed_row(
        "subscriptions",
        {"id": "sub_gone", "created": 1, "status": "active", "is_deleted": True},
    )
    connection = RecordingConnection(
        previous_rows=[tuple(gone[name] for name, _t in landing_columns("subscriptions"))]
    )
    inserts = []
    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([{"id": "sub_gone", "created": 1, "status": "active"}]),
        ),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            lambda conn, catalog, schema, stream, rows: inserts.extend(rows),
        ),
        patch("include.custom_functions.stripe_api.write_completion_marker", lambda *a, **k: None),
    ):
        result = extract_stream(connection, FakeSession([]), _config(), "subscriptions")

    assert result["rows_landed"] == 1
    assert inserts[0]["id"] == "sub_gone"
    assert inserts[0]["is_deleted"] is None


def test_the_completion_marker_is_the_last_write_and_records_both_counts():
    writes = []

    def fake_insert(conn, catalog, schema, stream, rows):
        writes.append(("rows", stream, len(rows)))

    def fake_marker(conn, catalog, schema, run_id, stream, started_at, record_count, rows_landed):
        writes.append(("marker", stream, record_count, rows_landed))

    row_hit = {"id": "ch_1", "created": 1}
    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([row_hit, {"id": "ch_2", "created": 2}]),
        ),
        patch("include.custom_functions.stripe_api.insert_rows", fake_insert),
        patch("include.custom_functions.stripe_api.write_completion_marker", fake_marker),
    ):
        extract_stream(RecordingConnection(), FakeSession([]), _config(), "charges")

    assert writes == [("rows", "charges", 2), ("marker", "charges", 2, 2)]


def test_an_empty_stream_still_marks_completion_with_zero_records():
    """A legitimate empty stream (accounts, application fees, transfers) must publish as empty."""
    writes = []
    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([]),
        ),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            lambda *a, **k: writes.append("rows"),
        ),
        patch(
            "include.custom_functions.stripe_api.write_completion_marker",
            lambda *a, **k: writes.append(("marker", a[4], a[6], a[7])),
        ),
    ):
        result = extract_stream(RecordingConnection(), FakeSession([]), _config(), "accounts")

    assert writes == [("marker", "accounts", 0, 0)]
    assert result["records"] == 0


def test_a_run_that_fails_while_inserting_writes_no_marker():
    writes = []
    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([{"id": "ch_1", "created": 1}]),
        ),
        patch(
            "include.custom_functions.stripe_api.insert_rows",
            MagicMock(side_effect=RuntimeError("insert failed")),
        ),
        patch(
            "include.custom_functions.stripe_api.write_completion_marker",
            lambda *a, **k: writes.append("marker"),
        ),
        pytest.raises(RuntimeError, match="insert failed"),
    ):
        extract_stream(RecordingConnection(), FakeSession([]), _config(), "charges")

    assert writes == []


def test_a_dry_run_reads_the_stream_and_writes_nothing_and_opens_no_cursor():
    connection = MagicMock()
    with patch(
        "include.custom_functions.stripe_api.iter_stream_records",
        lambda *a, **k: iter([{"id": "ch_1"}, {"id": "ch_2"}]),
    ):
        result = extract_stream(connection, FakeSession([]), _config(dry_run=True), "charges")

    assert result == {"stream": "charges", "records": 2, "dry_run": True}
    connection.cursor.assert_not_called()


def test_the_completion_marker_sql_binds_the_stream_and_is_not_duplicated():
    connection = RecordingConnection()

    write_completion_marker(
        connection,
        "raw",
        "stripe",
        "run-1",
        "charges",
        "2026-12-01T22:00:00+00:00",
        12,
        4,
    )

    sql, parameters = connection.statements[-1]
    assert f"`raw`.`stripe`.`{RUNS_TABLE}`" in sql
    assert "NOT EXISTS" in sql
    assert parameters["run_id_0"] == "run-1"
    assert parameters["stream_0"] == "charges"
    assert parameters["record_count_0"] == 12
    assert parameters["rows_landed_0"] == 4


def extract_with_epoch(stream, record, epoch):
    inserts = []
    connection = RecordingConnection()

    def fake_insert(conn, catalog, schema, s, rows):
        inserts.extend(rows)

    with (
        patch(
            "include.custom_functions.stripe_api.iter_stream_records",
            lambda *a, **k: iter([record]),
        ),
        patch("include.custom_functions.stripe_api.insert_rows", fake_insert),
        patch("include.custom_functions.stripe_api.write_completion_marker", lambda *a, **k: None),
        patch("include.custom_functions.stripe_api.datetime") as fake_datetime,
    ):
        fake_datetime.now.return_value.timestamp.return_value = epoch
        fake_datetime.now.return_value.isoformat.return_value = "2026-12-01T22:00:00+00:00"
        result = extract_stream(connection, FakeSession([]), _config(), stream)
    result["rows"] = inserts
    result["digest"] = inserts[0]["payload_hash"] if inserts else None
    return result


def _landed_row(stream, record, *, extracted_epoch=100):
    row = normalize_row(stream, record, extracted_epoch=extracted_epoch)
    return {
        "run_id": "run-1",
        "extracted_at": "2026-12-01T22:00:00+00:00",
        "payload_hash": payload_hash(row),
        **row,
        "loaded_at": "2026-12-01 22:00:05",
    }


def _previous_tuple(stream, record_id, row):
    """A landed row tuple in landing_columns order, as read_previous_rows returns one."""
    landed = _landed_row(stream, row, extracted_epoch=100)
    return tuple(landed[name] for name, _type in landing_columns(stream))


def test_an_insert_chunks_rows_by_batch_size_and_casts_typed_columns():
    connection = RecordingConnection()
    row = _landed_row(
        "application_fees",
        {"id": "fee_1", "amount": 1000, "created": 1719153637},
    )
    rows = [row for _ in range(INSERT_BATCH_ROWS + 1)]

    insert_rows(connection, "raw", "stripe", "application_fees", rows)

    inserts = [sql for sql, _ in connection.statements if sql.startswith("INSERT INTO")]
    assert len(inserts) == 2
    first_sql, first_params = connection.statements[0]
    assert "`raw`.`stripe`.`application_fees`" in first_sql
    assert "cast(:amount_0 AS DECIMAL(38,10)) AS `amount`" in first_sql
    assert "cast(:loaded_at_0 AS TIMESTAMP)" not in first_sql
    assert "current_timestamp() AS `loaded_at`" in first_sql
    assert first_params["amount_0"] == "1000"
    assert first_params["run_id_0"] == "run-1"
    assert first_params["extracted_at_0"] == "2026-12-01T22:00:00+00:00"


def test_an_insert_with_no_rows_executes_nothing():
    connection = RecordingConnection()
    insert_rows(connection, "raw", "stripe", "charges", [])
    assert connection.statements == []


# --- session and run identity ---------------------------------------------------------


def test_make_session_mounts_an_adapter_for_both_schemes():
    session = make_session()
    assert session.get_adapter("https://api.stripe.com") is not None
    assert session.get_adapter("http://api.stripe.com") is not None
    session.close()


def test_attempt_run_id_identifies_one_attempt_not_one_dag_run():
    context = {
        "dag_run": MagicMock(run_id="scheduled__2026-12-01T22:00:00+00:00"),
        "ti": MagicMock(try_number=2),
    }
    assert attempt_run_id(context) == "scheduled__2026-12-01T22:00:00+00:00.2"


def test_split_landing_schema_requires_two_valid_identifiers():
    assert split_landing_schema("raw.stripe") == ("raw", "stripe")
    with pytest.raises(ValueError, match="catalog.schema"):
        split_landing_schema("raw")
    with pytest.raises(ValueError, match="not a valid SQL identifier"):
        split_landing_schema("raw.str-ipe")
