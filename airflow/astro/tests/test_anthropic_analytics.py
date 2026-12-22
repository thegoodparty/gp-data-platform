"""Behavior tests for the Anthropic Enterprise Analytics loader helper.

All responses are synthetic fixtures. No test calls Anthropic or Databricks; only the HTTP
transport and the Databricks connection are faked.
"""

import json
from datetime import UTC, date, datetime, timedelta
from email.utils import format_datetime

import pytest
import requests
from include.custom_functions import anthropic_analytics as aa
from include.custom_functions.anthropic_analytics import (
    AnthropicApiError,
    AnthropicDataError,
    AnthropicError,
    analytics_windows,
    iter_feed_rows,
    load_analytics_windows,
    make_session,
    parse_manual_bounds,
    scheduled_analytics_windows,
)

FEED_NAMES = (
    "cost_report",
    "usage_report",
    "user_cost_report",
    "users",
    "summaries",
)

SUMMARY_FIELDS = (
    "assigned_seat_count",
    "pending_invite_count",
    "daily_active_user_count",
    "weekly_active_user_count",
    "monthly_active_user_count",
    "daily_adoption_rate",
    "weekly_adoption_rate",
    "monthly_adoption_rate",
    "chat_daily_active_user_count",
    "chat_weekly_active_user_count",
    "chat_monthly_active_user_count",
    "claude_code_daily_active_user_count",
    "claude_code_weekly_active_user_count",
    "claude_code_monthly_active_user_count",
    "cowork_daily_active_user_count",
    "cowork_weekly_active_user_count",
    "cowork_monthly_active_user_count",
    "claude_design_daily_active_user_count",
    "claude_design_weekly_active_user_count",
    "claude_design_monthly_active_user_count",
    "office_agent_daily_active_user_count",
    "office_agent_weekly_active_user_count",
    "office_agent_monthly_active_user_count",
    "science_daily_active_user_count",
    "science_weekly_active_user_count",
    "science_monthly_active_user_count",
    "science_entitled_user_count",
)


def _days(start, end_exclusive):
    current = start
    while current < end_exclusive:
        yield current
        current += timedelta(days=1)


def _ts(day):
    return f"{day.isoformat()}T00:00:00Z"


def _summary(day, *, seats=44):
    body = {name: None for name in SUMMARY_FIELDS}
    body.update(
        {
            "starting_at": _ts(day),
            "ending_at": _ts(day + timedelta(days=1)),
            "assigned_seat_count": seats,
            "daily_active_user_count": 7,
            "daily_adoption_rate": 15.9,
            "chat_daily_active_user_count": 3,
            "claude_code_daily_active_user_count": 2,
            "science_entitled_user_count": None,
        }
    )
    return body


def _cost_bucket(day):
    return {
        "starting_at": _ts(day),
        "ending_at": _ts(day + timedelta(days=1)),
        "results": [
            {
                "product": "chat",
                "model": "claude-synthetic",
                "cost_type": "tokens",
                "token_type": "input",
                "amount": "41280.000000",
                "list_amount": "50000.500000",
                "currency": "USD",
                "requests": None,
            }
        ],
    }


def _usage_bucket(day):
    return {
        "starting_at": _ts(day),
        "ending_at": _ts(day + timedelta(days=1)),
        "results": [
            {
                "product": "chat",
                "model": "claude-synthetic",
                "uncached_input_tokens": 10,
                "cache_read_input_tokens": 2,
                "cache_creation": {
                    "ephemeral_5m_input_tokens": 1,
                    "ephemeral_1h_input_tokens": 1,
                },
                "output_tokens": 5,
                "requests": 3,
                "server_tool_use": {"web_search_requests": 1},
            }
        ],
    }


def _user_cost_row(day, *, user_id="user-synthetic-1", actor=None, requests_count=4, currency="USD"):
    return {
        "starting_at": _ts(day),
        "ending_at": _ts(day + timedelta(days=1)),
        "actor": actor
        if actor is not None
        else {
            "user_id": user_id,
            "email": "synthetic@example.invalid",
            "name": "Synthetic User",
            "deleted": False,
        },
        "amount": "123.450000",
        "list_amount": "200.000000",
        "currency": currency,
        "requests": requests_count,
    }


def _user_row(day, *, user_id="user-synthetic-1"):
    return {
        "user": {"id": user_id, "email_address": "synthetic@example.invalid"},
        "chat_metrics": {"distinct_conversation_count": 1, "message_count": 4},
        "claude_code_metrics": {"core_metrics": {"commit_count": 2}},
        "cowork_metrics": {"message_count": 0},
        "design_metrics": {"message_count": 0},
        "office_metrics": {"excel": {"message_count": 0}},
        "web_search_count": 2,
        "last_activity_date": (day - timedelta(days=1)).isoformat(),
    }


class FakeResponse:
    def __init__(self, body=None, status_code=200, headers=None):
        self._body = body if body is not None else {}
        self.status_code = status_code
        self.headers = headers or {}

    def json(self):
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


class FakeSession:
    """Synthetic transport boundary: records each request and delegates to a handler."""

    def __init__(self, handler, headers=None):
        self.handler = handler
        self.requests = []
        self.headers = headers or {}

    def request(self, method, url, params=None, headers=None, timeout=None, allow_redirects=None):
        recorded = {
            "method": method,
            "url": url,
            "params": {
                key: list(value) if isinstance(value, list) else value
                for key, value in dict(params or {}).items()
            },
            "headers": headers,
            "timeout": timeout,
            "allow_redirects": allow_redirects,
        }
        self.requests.append(recorded)
        result = self.handler(method, url, recorded["params"])
        if isinstance(result, Exception):
            raise result
        return result

    def close(self):
        pass


class FixtureApi:
    """Builds synthetic responses for a requested date window."""

    def __init__(self, start, end_exclusive):
        self.start = start
        self.end_exclusive = end_exclusive
        self.overrides = {}
        self.empty_user_days = set()
        self.skip_days = {feed: set() for feed in FEED_NAMES}
        self.include_exclusive_end_bucket = False

    def handle(self, method, url, params):
        feed = url.rsplit("/", 1)[-1]
        if feed in self.overrides:
            override = self.overrides[feed]
            result = override(params, lambda: self.default(feed, params))
            if result is not None:
                return result
        return self.default(feed, params)

    def default(self, feed, params):
        if feed in ("cost_report", "usage_report"):
            slice_start = date.fromisoformat(params["starting_at"][:10])
            slice_end = date.fromisoformat(params["ending_at"][:10])
            days = list(_days(slice_start, slice_end))
            if self.include_exclusive_end_bucket:
                days.append(slice_end)
            make = _cost_bucket if feed == "cost_report" else _usage_bucket
            data = [make(day) for day in days if day not in self.skip_days[feed]]
            return FakeResponse({"data": data, "has_more": False, "next_page": None})
        if feed == "user_cost_report":
            slice_start = date.fromisoformat(params["starting_at"][:10])
            slice_end = date.fromisoformat(params["ending_at"][:10])
            data = [
                _user_cost_row(day)
                for day in _days(slice_start, slice_end)
                if day not in self.skip_days[feed] and day not in self.empty_user_days
            ]
            return FakeResponse({"data": data, "has_more": False, "next_page": None})
        if feed == "users":
            day = date.fromisoformat(params["date"])
            data = [] if day in self.skip_days[feed] or day in self.empty_user_days else [_user_row(day)]
            return FakeResponse({"data": data, "next_page": None})
        if feed == "summaries":
            slice_start = date.fromisoformat(params["starting_date"])
            slice_end = date.fromisoformat(params["ending_date"])
            days = list(_days(slice_start, slice_end))
            if self.include_exclusive_end_bucket:
                days.append(slice_end)
            data = [_summary(day) for day in days if day not in self.skip_days[feed]]
            return FakeResponse({"data": data})
        raise AssertionError(f"unexpected feed {feed}")


class FakeBoundaryCursor:
    def __init__(self, connection):
        self.connection = connection

    def execute(self, query, parameters=None):
        recorded = dict(parameters or {})
        self.connection.calls.append(recorded)
        if self.connection.fail_when is not None and self.connection.fail_when(recorded):
            raise RuntimeError("storage write failed")

    def fetchone(self):
        return (1,) if self.connection.schema_present else None

    def close(self):
        pass


class FakeConnection:
    """Boundary fake that records executed parameter dicts, not SQL text."""

    def __init__(self, *, schema_present=True, fail_when=None):
        self.schema_present = schema_present
        self.fail_when = fail_when
        self.calls = []

    def cursor(self):
        return FakeBoundaryCursor(self)

    def close(self):
        pass


def _windows(start, end):
    return {feed: (start, end) for feed in FEED_NAMES}


def _insert_calls(connection):
    return [
        parameters
        for parameters in connection.calls
        if "extracted_at_0" in parameters and "attempt_id_0" in parameters
    ]


def _marker_calls(connection):
    return [
        parameters
        for parameters in connection.calls
        if "coverage_0" in parameters and "bounds_0" in parameters
    ]


def _bad_interval_page(feed, day, start_text, end_text):
    if feed in ("cost_report", "usage_report", "summaries"):
        bucket = (
            _cost_bucket(day)
            if feed == "cost_report"
            else _usage_bucket(day)
            if feed == "usage_report"
            else _summary(day)
        )
        bucket["starting_at"] = start_text
        bucket["ending_at"] = end_text
        if feed == "summaries":
            return FakeResponse({"data": [bucket]})
        return FakeResponse({"data": [bucket], "has_more": False, "next_page": None})
    row = _user_cost_row(day)
    row["starting_at"] = start_text
    row["ending_at"] = end_text
    return FakeResponse({"data": [row], "has_more": False, "next_page": None})


@pytest.fixture(autouse=True)
def fast_clock(monkeypatch):
    sleeps = []
    monkeypatch.setattr(aa, "_sleep", lambda seconds: sleeps.append(seconds))
    monkeypatch.setattr(aa, "_monotonic", lambda: 0.0)
    return sleeps


# --- manual bounds and the five feed windows ------------------------------------------


def test_manual_bounds_accept_a_closed_forward_range():
    assert parse_manual_bounds("2026-10-01", "2026-10-03", today=date(2026, 10, 3)) == (
        date(2026, 10, 1),
        date(2026, 10, 3),
    )


@pytest.mark.parametrize(
    "start_text, end_text, today",
    [
        ("", "2026-10-03", date(2026, 10, 3)),
        ("2026-10-01", "", date(2026, 10, 3)),
        ("not-a-date", "2026-10-03", date(2026, 10, 3)),
        ("2026-10-03", "2026-10-01", date(2026, 10, 3)),
        ("2026-10-01", "2026-10-01", date(2026, 10, 3)),
        ("2025-12-31", "2026-01-02", date(2026, 1, 2)),
        ("2026-10-01", "2026-10-04", date(2026, 10, 3)),
    ],
)
def test_manual_bounds_reject_bad_windows(start_text, end_text, today):
    with pytest.raises(ValueError):
        parse_manual_bounds(start_text, end_text, today=today)


def test_analytics_windows_bounds_all_five_feeds_to_the_manual_range():
    windows = analytics_windows(date(2026, 12, 1), backfill_start=date(2026, 10, 1))

    assert windows == {feed: (date(2026, 10, 1), date(2026, 12, 1)) for feed in FEED_NAMES}


def test_analytics_windows_rejects_missing_reversed_pre_floor_and_equal_windows():
    with pytest.raises(ValueError):
        analytics_windows(date(2026, 12, 1))
    with pytest.raises(ValueError):
        analytics_windows(date(2026, 10, 1), backfill_start=date(2026, 10, 3))
    with pytest.raises(ValueError):
        analytics_windows(date(2026, 1, 2), backfill_start=date(2025, 12, 31))
    with pytest.raises(ValueError):
        analytics_windows(date(2026, 10, 1), backfill_start=date(2026, 10, 1))


def test_scheduled_windows_use_thirty_days_for_reporting_and_three_for_users_and_summaries():
    windows = scheduled_analytics_windows(date(2026, 10, 3))

    reporting = (date(2026, 9, 3), date(2026, 10, 3))
    engagement = (date(2026, 9, 30), date(2026, 10, 3))
    assert windows == {
        "cost_report": reporting,
        "usage_report": reporting,
        "user_cost_report": reporting,
        "users": engagement,
        "summaries": engagement,
    }


def test_scheduled_reporting_windows_request_the_full_range_in_one_slice():
    start = date(2026, 9, 3)
    end = date(2026, 10, 3)
    for feed in ("cost_report", "usage_report", "user_cost_report"):
        session = FakeSession(FixtureApi(start, end).handle)

        list(iter_feed_rows(session, feed, start, end))

        for request in session.requests:
            assert request["params"]["starting_at"] == _ts(start)
            assert request["params"]["ending_at"] == _ts(end)


def test_scheduled_windows_clamp_each_feed_to_the_source_floor_and_reject_an_invalid_end():
    windows = scheduled_analytics_windows(date(2026, 1, 2))

    assert windows["cost_report"] == (date(2026, 1, 1), date(2026, 1, 2))
    assert windows["users"] == (date(2026, 1, 1), date(2026, 1, 2))
    assert all(window == (date(2026, 1, 1), date(2026, 1, 2)) for window in windows.values())
    for end in (date(2026, 1, 1), date(2025, 12, 31)):
        with pytest.raises(ValueError):
            scheduled_analytics_windows(end)


def test_a_missing_closed_day_in_a_later_feed_writes_no_rows_or_marker():
    end = date(2026, 10, 3)
    api = FixtureApi(date(2026, 9, 30), end)
    api.skip_days["summaries"].add(date(2026, 10, 2))
    session = FakeSession(api.handle)
    connection = FakeConnection()

    with pytest.raises(AnthropicDataError):
        load_analytics_windows(
            session,
            connection,
            "raw.anthropic",
            "attempt-1",
            scheduled_analytics_windows(end),
        )

    assert _insert_calls(connection) == []
    assert _marker_calls(connection) == []


def test_load_rejects_bad_windows_before_fetching():
    session = FakeSession(FixtureApi(date(2026, 10, 1), date(2026, 10, 2)).handle)
    connection = FakeConnection()

    bad_windows = [
        {feed: (date(2026, 10, 1), date(2026, 10, 2)) for feed in FEED_NAMES[:-1]},
        {
            **{feed: (date(2026, 10, 1), date(2026, 10, 2)) for feed in FEED_NAMES[:-1]},
            "unexpected": (date(2026, 10, 1), date(2026, 10, 2)),
        },
        {feed: (date(2026, 10, 2), date(2026, 10, 1)) for feed in FEED_NAMES},
        {feed: (date(2025, 12, 31), date(2026, 1, 2)) for feed in FEED_NAMES},
        {feed: (date(2026, 10, 1), date(2026, 10, 1)) for feed in FEED_NAMES},
        {feed: (date(2026, 10, 1), datetime.now(UTC).date() + timedelta(days=1)) for feed in FEED_NAMES},
    ]

    for windows in bad_windows:
        with pytest.raises(ValueError):
            load_analytics_windows(session, connection, "raw.anthropic", "attempt-1", windows, dry_run=True)

    assert session.requests == []
    assert connection.calls == []


# --- request contract, ranges and pagination ------------------------------------------


@pytest.mark.parametrize("feed", ("cost_report", "usage_report", "user_cost_report", "summaries"))
def test_the_second_range_begins_at_the_first_ranges_exclusive_end(feed):
    start = date(2026, 1, 1)
    end = date(2026, 2, 2)
    api = FixtureApi(start, end)
    session = FakeSession(api.handle)

    rows = list(iter_feed_rows(session, feed, start, end))

    assert len(session.requests) == 2
    first = session.requests[0]["params"]
    second = session.requests[1]["params"]
    if feed == "summaries":
        assert first["starting_date"] == "2026-01-01"
        assert first["ending_date"] == "2026-02-01"
        assert second["starting_date"] == first["ending_date"]
        assert second["ending_date"] == "2026-02-02"
    else:
        assert first["starting_at"] == "2026-01-01T00:00:00Z"
        assert first["ending_at"] == "2026-02-01T00:00:00Z"
        assert second["starting_at"] == first["ending_at"]
        assert second["ending_at"] == "2026-02-02T00:00:00Z"

    returned_days = {
        date.fromisoformat(row.get("starting_at", row.get("activity_date", ""))[:10]) for row in rows
    }
    assert returned_days == set(_days(start, end))
    assert all(row["extracted_at"] for row in rows)


@pytest.mark.parametrize("feed", ("cost_report", "usage_report", "summaries"))
def test_an_extra_bucket_at_the_exclusive_end_fails_even_with_expected_buckets(feed):
    start = date(2026, 10, 1)
    end = date(2026, 10, 3)
    api = FixtureApi(start, end)
    api.include_exclusive_end_bucket = True
    session = FakeSession(api.handle)

    with pytest.raises(AnthropicDataError, match="outside"):
        list(iter_feed_rows(session, feed, start, end))


@pytest.mark.parametrize("feed", ("cost_report", "usage_report", "summaries"))
def test_a_missing_daily_bucket_fails(feed):
    start = date(2026, 10, 1)
    end = date(2026, 10, 3)
    api = FixtureApi(start, end)
    api.skip_days[feed].add(date(2026, 10, 2))
    session = FakeSession(api.handle)

    with pytest.raises(AnthropicDataError, match="daily bucket"):
        list(iter_feed_rows(session, feed, start, end))


def test_reporting_requests_use_repeated_group_by_parameters_and_expected_shape():
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    session = FakeSession(FixtureApi(start, end).handle)

    list(iter_feed_rows(session, "cost_report", start, end))

    request = session.requests[0]
    assert request["method"] == "GET"
    assert request["url"] == "https://api.anthropic.com/v1/organizations/analytics/cost_report"
    assert request["params"]["group_by[]"] == ["product", "model", "cost_type", "token_type"]
    assert request["params"]["bucket_width"] == "1d"
    assert request["params"]["limit"] == "31"
    assert "page" not in request["params"]
    assert request["allow_redirects"] is False

    session = FakeSession(FixtureApi(start, end).handle)
    list(iter_feed_rows(session, "user_cost_report", start, end))
    user_cost_params = session.requests[0]["params"]
    assert user_cost_params["limit"] == "1000"
    assert "group_by[]" not in user_cost_params
    assert "page" not in user_cost_params


def test_users_takes_a_second_page_and_stamps_the_requested_date():
    requested_day = date(2026, 10, 1)
    responses = [
        FakeResponse({"data": [_user_row(requested_day, user_id="user-b")], "next_page": "page-2"}),
        FakeResponse({"data": [_user_row(requested_day, user_id="user-a")], "next_page": None}),
    ]

    api = FixtureApi(requested_day, requested_day + timedelta(days=1))
    api.overrides["users"] = lambda params, default: responses.pop(0)
    session = FakeSession(api.handle)

    rows = list(iter_feed_rows(session, "users", requested_day, requested_day + timedelta(days=1)))

    assert {row["user_id"] for row in rows} == {"user-a", "user-b"}
    assert {row["activity_date"] for row in rows} == {"2026-10-01"}
    assert all(row["last_activity_date"] == "2026-09-30" for row in rows)
    assert "page" not in session.requests[0]["params"]
    assert session.requests[1]["params"]["page"] == "page-2"
    assert session.requests[0]["params"]["date"] == "2026-10-01"
    assert session.requests[0]["params"]["limit"] == "1000"


def test_summaries_follows_a_cursor_from_data_and_reads_a_legacy_summaries_page():
    start = date(2026, 10, 1)
    end = date(2026, 10, 3)
    page_one = FakeResponse(
        {
            "data": [_summary(date(2026, 10, 1), seats=44)],
            "summaries": [_summary(date(2026, 10, 1), seats=999)],
            "next_page": "summary-cursor",
        }
    )
    page_two = FakeResponse(
        {
            "summaries": [_summary(date(2026, 10, 2), seats=45)],
        }
    )
    responses = [page_one, page_two]

    api = FixtureApi(start, end)
    api.overrides["summaries"] = lambda params, default: responses.pop(0)
    session = FakeSession(api.handle)

    rows = list(iter_feed_rows(session, "summaries", start, end))

    by_day = {row["starting_at"][:10]: row for row in rows}
    assert by_day["2026-10-01"]["assigned_seat_count"] == 44
    assert by_day["2026-10-02"]["assigned_seat_count"] == 45
    assert by_day["2026-10-01"]["pending_invite_count"] is None
    assert "page" not in session.requests[0]["params"]
    assert session.requests[1]["params"]["page"] == "summary-cursor"


def test_an_empty_data_list_does_not_fall_back_to_summaries():
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    api = FixtureApi(start, end)
    api.overrides["summaries"] = lambda params, default: FakeResponse(
        {"data": [], "summaries": [_summary(date(2026, 10, 1))], "next_page": None}
    )
    session = FakeSession(api.handle)

    with pytest.raises(AnthropicDataError):
        list(iter_feed_rows(session, "summaries", start, end))


# --- retries, redirects, pacing and redaction ----------------------------------------


def test_a_429_honors_numeric_retry_after_and_retries_the_same_request(fast_clock):
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    calls = []
    api = FixtureApi(start, end)

    def override(params, default):
        calls.append(dict(params))
        if len(calls) == 1:
            return FakeResponse(status_code=429, headers={"Retry-After": "7"})
        return default()

    api.overrides["cost_report"] = override
    session = FakeSession(api.handle)

    rows = list(iter_feed_rows(session, "cost_report", start, end))

    assert [row["starting_at"][:10] for row in rows] == ["2026-10-01"]
    assert len(session.requests) == 2
    assert session.requests[0]["params"] == session.requests[1]["params"]
    assert "page" not in session.requests[1]["params"]
    assert any(seconds == pytest.approx(7.0) for seconds in fast_clock)


def test_a_429_honors_an_http_date_retry_after_within_the_budget(monkeypatch, fast_clock):
    fixed_now = datetime(2026, 12, 18, 12, 0, 0, tzinfo=UTC)
    monkeypatch.setattr(aa, "_utc_now", lambda: fixed_now)
    retry_at = fixed_now + timedelta(seconds=9)
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    calls = []
    api = FixtureApi(start, end)

    def override(params, default):
        calls.append(dict(params))
        if len(calls) == 1:
            return FakeResponse(
                status_code=429,
                headers={"Retry-After": format_datetime(retry_at, usegmt=True)},
            )
        return default()

    api.overrides["cost_report"] = override
    session = FakeSession(api.handle)

    rows = list(iter_feed_rows(session, "cost_report", start, end))

    assert [row["starting_at"][:10] for row in rows] == ["2026-10-01"]
    assert len(session.requests) == 2
    assert session.requests[0]["params"] == session.requests[1]["params"]
    assert any(seconds == pytest.approx(9.0) for seconds in fast_clock)


def test_retry_after_beyond_the_retry_budget_fails_without_retrying(fast_clock):
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    api = FixtureApi(start, end)
    api.overrides["cost_report"] = lambda params, default: FakeResponse(
        status_code=429, headers={"Retry-After": "9999"}
    )
    session = FakeSession(api.handle)

    with pytest.raises(AnthropicApiError):
        list(iter_feed_rows(session, "cost_report", start, end))

    assert len(session.requests) == 1
    assert fast_clock == []


def test_a_redirect_is_rejected_without_following_and_without_leaking_diagnostics():
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    secret = "synthetic-secret-key"
    api = FixtureApi(start, end)
    api.overrides["cost_report"] = lambda params, default: FakeResponse(
        status_code=302,
        headers={"Location": f"https://redirect.invalid/{secret}"},
    )
    session = FakeSession(api.handle, headers={"x-api-key": secret})

    with pytest.raises(AnthropicApiError) as raised:
        list(iter_feed_rows(session, "cost_report", start, end))

    assert len(session.requests) == 1
    assert session.requests[0]["allow_redirects"] is False
    assert "302" in str(raised.value)
    assert secret not in str(raised.value)
    assert "redirect.invalid" not in str(raised.value)


def test_bad_credentials_are_not_retried():
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    api = FixtureApi(start, end)
    api.overrides["cost_report"] = lambda params, default: FakeResponse(status_code=403)
    session = FakeSession(api.handle)

    with pytest.raises(AnthropicApiError):
        list(iter_feed_rows(session, "cost_report", start, end))

    assert len(session.requests) == 1


def test_transport_errors_are_redacted():
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    secret = "synthetic-secret-key"

    def handler(method, url, params):
        raise requests.exceptions.ConnectionError(f"connection failed with {secret}")

    session = FakeSession(handler, headers={"x-api-key": secret})

    with pytest.raises(AnthropicApiError) as raised:
        list(iter_feed_rows(session, "cost_report", start, end))

    assert secret not in str(raised.value)


def test_the_session_sets_the_manifest_headers_and_refuses_a_blank_key():
    session = make_session("  synthetic-key \n")
    try:
        assert session.headers["x-api-key"] == "synthetic-key"
        assert session.headers["anthropic-version"] == "2023-06-01"
    finally:
        session.close()

    with pytest.raises(AnthropicApiError):
        make_session("   ")


# --- continuation flags and markers ---------------------------------------------------


@pytest.mark.parametrize(
    "body",
    [
        {"data": [], "next_page": None},
        {"data": [], "has_more": "false", "next_page": None},
        {"data": [], "has_more": 0, "next_page": None},
        {"data": [], "has_more": True, "next_page": None},
        {"data": [], "has_more": False, "next_page": "still-more"},
    ],
)
def test_bad_reporting_continuation_never_writes_a_marker(body):
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    api = FixtureApi(start, end)
    api.overrides["cost_report"] = lambda params, default: FakeResponse(body)
    session = FakeSession(api.handle)
    connection = FakeConnection()

    with pytest.raises(AnthropicDataError):
        load_analytics_windows(session, connection, "raw.anthropic", "attempt-1", _windows(start, end))

    assert _marker_calls(connection) == []


def test_a_missing_valid_page_with_data_and_bad_flag_never_writes_a_marker():
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    api = FixtureApi(start, end)
    api.overrides["cost_report"] = lambda params, default: FakeResponse(
        {"data": [_cost_bucket(start)], "next_page": "cursor-hit"}
    )
    session = FakeSession(api.handle)
    connection = FakeConnection()

    with pytest.raises(AnthropicDataError):
        load_analytics_windows(session, connection, "raw.anthropic", "attempt-1", _windows(start, end))

    assert _marker_calls(connection) == []


def test_a_later_page_failure_writes_no_completion_marker():
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    responses = [
        FakeResponse(
            {
                "data": [_cost_bucket(start)],
                "has_more": True,
                "next_page": "page-2",
            }
        ),
        FakeResponse(status_code=400),
    ]
    api = FixtureApi(start, end)
    api.overrides["cost_report"] = lambda params, default: responses.pop(0)
    session = FakeSession(api.handle)
    connection = FakeConnection()

    with pytest.raises(AnthropicApiError):
        load_analytics_windows(session, connection, "raw.anthropic", "attempt-1", _windows(start, end))

    assert _marker_calls(connection) == []


def test_repeated_and_missing_cursors_write_no_completion_marker():
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    for responses in (
        [
            FakeResponse({"data": [], "has_more": True, "next_page": "c1"}),
            FakeResponse({"data": [], "has_more": True, "next_page": "c1"}),
        ],
        [
            FakeResponse({"data": [], "has_more": True, "next_page": None}),
        ],
    ):
        api = FixtureApi(start, end)
        api.overrides["cost_report"] = lambda params, default, queue=responses: queue.pop(0)
        session = FakeSession(api.handle)
        connection = FakeConnection()

        with pytest.raises(AnthropicDataError):
            load_analytics_windows(session, connection, "raw.anthropic", "attempt-1", _windows(start, end))

        assert _marker_calls(connection) == []


def test_a_repeated_users_cursor_produces_no_completion_marker():
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    responses = [
        FakeResponse({"data": [_user_row(start)], "next_page": "same"}),
        FakeResponse({"data": [_user_row(start, user_id="user-2")], "next_page": "same"}),
    ]
    api = FixtureApi(start, end)
    api.overrides["users"] = lambda params, default: responses.pop(0)
    session = FakeSession(api.handle)
    connection = FakeConnection()

    with pytest.raises(AnthropicDataError, match="cursor"):
        load_analytics_windows(session, connection, "raw.anthropic", "attempt-1", _windows(start, end))

    assert _marker_calls(connection) == []


# --- bucket bounds, normalization and shape validation --------------------------------


@pytest.mark.parametrize("feed", ("cost_report", "usage_report", "user_cost_report", "summaries"))
@pytest.mark.parametrize(
    "start_text, end_text",
    [
        ("2026-10-01T06:00:00Z", "2026-10-02T00:00:00Z"),
        ("2026-10-01T00:00:00Z", "2026-10-02T00:15:00Z"),
        ("2026-10-01T00:00:00Z", "2026-10-01T00:00:00Z"),
    ],
)
def test_daily_buckets_must_be_utc_midnight_and_at_most_one_day(feed, start_text, end_text):
    day = date(2026, 10, 1)
    api = FixtureApi(day, day + timedelta(days=1))
    api.overrides[feed] = lambda params, default: _bad_interval_page(feed, day, start_text, end_text)
    session = FakeSession(api.handle)

    with pytest.raises(AnthropicDataError):
        list(iter_feed_rows(session, feed, day, day + timedelta(days=1)))


@pytest.mark.parametrize("feed", ("cost_report", "usage_report", "user_cost_report", "summaries"))
@pytest.mark.parametrize(
    "end_text",
    ["2026-10-01T12:00:00Z", "2026-10-02T00:00:00Z"],
)
def test_daily_bucket_end_may_be_at_or_before_next_midnight(feed, end_text):
    """1d and historical UTC day grain are known; the exact vendor end convention is not."""
    day = date(2026, 10, 1)
    api = FixtureApi(day, day + timedelta(days=1))
    api.overrides[feed] = lambda params, default: _bad_interval_page(
        feed, day, "2026-10-01T00:00:00Z", end_text
    )
    session = FakeSession(api.handle)

    rows = list(iter_feed_rows(session, feed, day, day + timedelta(days=1)))

    assert len(rows) == 1


def test_user_cost_keeps_requests_and_nullable_actor_leaf():
    day = date(2026, 10, 1)
    actor = {"user_id": "user-synthetic-1", "email": None, "name": None, "deleted": True}
    row = _user_cost_row(day, actor=actor, requests_count=12)
    api = FixtureApi(day, day + timedelta(days=1))
    api.overrides["user_cost_report"] = lambda params, default: FakeResponse(
        {"data": [row], "has_more": False, "next_page": None}
    )

    rows = list(iter_feed_rows(FakeSession(api.handle), "user_cost_report", day, day + timedelta(days=1)))

    assert len(rows) == 1
    landed = rows[0]
    assert landed["user_id"] == "user-synthetic-1"
    assert landed["requests"] == 12
    assert landed["actor"] == actor
    assert landed["actor"]["email"] is None
    assert landed["actor"]["deleted"] is True
    assert landed["amount"] == "123.450000"
    assert landed["list_amount"] == "200.000000"
    assert landed["currency"] == "USD"


@pytest.mark.parametrize("feed", ("cost_report", "user_cost_report"))
def test_non_usd_currency_is_rejected_without_the_raw_value_in_the_error(feed):
    day = date(2026, 10, 1)
    currency = "EUR-secret-like"
    if feed == "cost_report":
        bucket = _cost_bucket(day)
        bucket["results"][0]["currency"] = currency
        body = {"data": [bucket], "has_more": False, "next_page": None}
    else:
        body = {
            "data": [_user_cost_row(day, currency=currency)],
            "has_more": False,
            "next_page": None,
        }
    api = FixtureApi(day, day + timedelta(days=1))
    api.overrides[feed] = lambda params, default: FakeResponse(body)

    with pytest.raises(AnthropicDataError) as raised:
        list(iter_feed_rows(FakeSession(api.handle), feed, day, day + timedelta(days=1)))

    assert "USD" in str(raised.value)
    assert currency not in str(raised.value)


def test_missing_required_parent_blocks_fail():
    day = date(2026, 10, 1)
    end = day + timedelta(days=1)

    bucket_missing_results = {"starting_at": _ts(day), "ending_at": _ts(end)}
    api = FixtureApi(day, end)
    api.overrides["cost_report"] = lambda params, default: FakeResponse(
        {"data": [bucket_missing_results], "has_more": False, "next_page": None}
    )
    with pytest.raises(AnthropicDataError, match="results"):
        list(iter_feed_rows(FakeSession(api.handle), "cost_report", day, end))

    user_cost_missing_actor = {
        "starting_at": _ts(day),
        "ending_at": _ts(end),
        "amount": "1.0",
        "list_amount": "1.0",
        "currency": "USD",
        "requests": 1,
    }
    api = FixtureApi(day, end)
    api.overrides["user_cost_report"] = lambda params, default: FakeResponse(
        {"data": [user_cost_missing_actor], "has_more": False, "next_page": None}
    )
    with pytest.raises(AnthropicDataError, match="actor"):
        list(iter_feed_rows(FakeSession(api.handle), "user_cost_report", day, end))

    user_row_missing_user = {"chat_metrics": {}, "web_search_count": 0}
    api = FixtureApi(day, end)
    api.overrides["users"] = lambda params, default: FakeResponse(
        {"data": [user_row_missing_user], "next_page": None}
    )
    with pytest.raises(AnthropicDataError, match="user"):
        list(iter_feed_rows(FakeSession(api.handle), "users", day, end))


def test_conflicting_duplicate_keys_fail_but_identical_duplicates_are_skipped():
    day = date(2026, 10, 1)
    end = day + timedelta(days=1)
    row = _user_cost_row(day)
    conflicting = _user_cost_row(day, requests_count=99)

    api = FixtureApi(day, end)
    api.overrides["user_cost_report"] = lambda params, default: FakeResponse(
        {"data": [row, row], "has_more": False, "next_page": None}
    )
    rows = list(iter_feed_rows(FakeSession(api.handle), "user_cost_report", day, end))
    assert len(rows) == 1

    api = FixtureApi(day, end)
    api.overrides["user_cost_report"] = lambda params, default: FakeResponse(
        {"data": [row, conflicting], "has_more": False, "next_page": None}
    )
    with pytest.raises(AnthropicDataError, match="duplicate"):
        list(iter_feed_rows(FakeSession(api.handle), "user_cost_report", day, end))


def test_invalid_returned_dates_fail():
    day = date(2026, 10, 1)
    end = day + timedelta(days=1)
    bucket = _cost_bucket(day)
    bucket["starting_at"] = "not-a-date"

    api = FixtureApi(day, end)
    api.overrides["cost_report"] = lambda params, default: FakeResponse(
        {"data": [bucket], "has_more": False, "next_page": None}
    )
    with pytest.raises(AnthropicDataError):
        list(iter_feed_rows(FakeSession(api.handle), "cost_report", day, end))


def test_an_unexpectedly_empty_feed_fails_for_single_day_windows():
    day = date(2026, 10, 1)
    end = day + timedelta(days=1)
    for feed in ("users", "user_cost_report"):
        api = FixtureApi(day, end)
        api.empty_user_days.add(day)
        with pytest.raises(AnthropicDataError, match="empty"):
            list(iter_feed_rows(FakeSession(api.handle), feed, day, end))

    for feed in ("cost_report", "usage_report", "summaries"):
        api = FixtureApi(day, end)
        api.skip_days[feed].add(day)
        with pytest.raises(AnthropicDataError):
            list(iter_feed_rows(FakeSession(api.handle), feed, day, end))


# --- landing, coverage and dry run ----------------------------------------------------


def test_a_successful_load_returns_aggregate_coverage_and_writes_the_marker_last():
    start = date(2026, 10, 1)
    end = date(2026, 10, 3)
    api = FixtureApi(start, end)
    api.empty_user_days.add(date(2026, 10, 2))
    session = FakeSession(api.handle)
    connection = FakeConnection()

    result = load_analytics_windows(session, connection, "raw.anthropic", "attempt-1", _windows(start, end))

    assert result["dry_run"] is False
    assert result["attempt_id"] == "attempt-1"
    assert result["coverage"]["user_cost_report"]["empty_days"] == ["2026-10-02"]
    assert result["coverage"]["users"]["empty_days"] == ["2026-10-02"]
    assert result["coverage"]["cost_report"]["empty_days"] == []
    assert result["coverage"]["usage_report"]["empty_days"] == []
    assert result["coverage"]["summaries"]["empty_days"] == []
    assert result["coverage"]["cost_report"]["days_covered"] == ["2026-10-01", "2026-10-02"]
    assert json.dumps(result).find("user-synthetic-1") == -1
    assert json.dumps(result).find("synthetic@example.invalid") == -1

    insert_calls = _insert_calls(connection)
    marker_calls = _marker_calls(connection)
    assert insert_calls
    assert all(params["attempt_id_0"] == "attempt-1" for params in insert_calls)
    assert all(params["extracted_at_0"] for params in insert_calls)
    assert all(params["attempt_id_0"] == "attempt-1" for params in marker_calls)
    assert len(marker_calls) == 1
    assert connection.calls[-1] is marker_calls[0]
    bounds = json.loads(marker_calls[0]["bounds_0"])
    coverage = json.loads(marker_calls[0]["coverage_0"])
    assert bounds["cost_report"] == {
        "start_date": "2026-10-01",
        "end_date_exclusive": "2026-10-03",
    }
    assert coverage["users"]["empty_days"] == ["2026-10-02"]


def test_a_missing_landing_schema_fails_before_any_write():
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    session = FakeSession(FixtureApi(start, end).handle)
    connection = FakeConnection(schema_present=False)

    with pytest.raises(AnthropicError, match="missing or inaccessible"):
        load_analytics_windows(session, connection, "raw.anthropic", "attempt-1", _windows(start, end))

    assert _insert_calls(connection) == []
    assert _marker_calls(connection) == []


def test_a_storage_failure_writes_no_completion_marker():
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    session = FakeSession(FixtureApi(start, end).handle)
    connection = FakeConnection(
        fail_when=lambda params: "extracted_at_0" in params and "attempt_id_0" in params
    )

    with pytest.raises(RuntimeError, match="details suppressed"):
        load_analytics_windows(session, connection, "raw.anthropic", "attempt-1", _windows(start, end))

    assert _marker_calls(connection) == []


def test_dry_run_runs_validation_and_cannot_write():
    start = date(2026, 10, 1)
    end = date(2026, 10, 2)
    session = FakeSession(FixtureApi(start, end).handle)
    connection = FakeConnection()

    result = load_analytics_windows(
        session, connection, "raw.anthropic", "attempt-1", _windows(start, end), dry_run=True
    )

    assert result["dry_run"] is True
    assert result["coverage"]["cost_report"]["row_count"] == 1
    assert connection.calls == []
    assert "user-synthetic-1" not in json.dumps(result)

    bad_session = FakeSession(FakeApiWithBadShape(start, end).handle)
    with pytest.raises(AnthropicDataError):
        load_analytics_windows(
            bad_session,
            connection,
            "raw.anthropic",
            "attempt-1",
            _windows(start, end),
            dry_run=True,
        )
    assert connection.calls == []


class FakeApiWithBadShape(FixtureApi):
    def default(self, feed, params):
        if feed == "cost_report":
            return FakeResponse(
                {
                    "data": [
                        {
                            "starting_at": _ts(self.start),
                            "ending_at": _ts(self.end_exclusive),
                            "results": [],
                        },
                        _cost_bucket(self.end_exclusive),
                    ],
                    "has_more": False,
                    "next_page": None,
                }
            )
        return super().default(feed, params)


def test_landing_schema_must_be_catalog_dot_schema():
    session = FakeSession(FixtureApi(date(2026, 10, 1), date(2026, 10, 2)).handle)
    with pytest.raises(ValueError):
        load_analytics_windows(
            session,
            FakeConnection(),
            "raw",
            "attempt-1",
            _windows(date(2026, 10, 1), date(2026, 10, 2)),
            dry_run=True,
        )


def test_write_retry_logs_and_raises_without_raw_error_details(monkeypatch, caplog):
    """A transient write failure retries, and neither the warning log nor a final
    surfaced error carries synthetic payload text embedded in the driver exception."""
    import logging as _logging

    from include.custom_functions import databricks_utils as _dbx

    monkeypatch.setattr(_dbx.time, "sleep", lambda seconds: None)
    secret = "synthetic-sensitive-token-123"

    class FailingCursor(FakeBoundaryCursor):
        def __init__(self, connection):
            super().__init__(connection)
            self.attempts = 0

        def execute(self, query, parameters=None):
            self.attempts += 1
            if self.attempts < 2:
                raise RuntimeError(f"transient status code 503 for {secret}")
            return super().execute(query, parameters)

    class RetryConnection(FakeConnection):
        def cursor(self):
            return FailingCursor(self)

    day = date(2026, 10, 1)
    end = day + timedelta(days=1)
    session = FakeSession(FixtureApi(day, end).handle)
    connection = RetryConnection()
    caplog.set_level(_logging.WARNING)

    load_analytics_windows(session, connection, "raw.anthropic", "attempt-1", _windows(day, end))

    assert connection.calls, "the write must eventually run"
    assert secret not in caplog.text
    assert _marker_calls(connection), "a successful retry still completes the attempt"

    class AlwaysFailingCursor(FakeBoundaryCursor):
        def execute(self, query, parameters=None):
            raise RuntimeError(f"status code 503 for {secret}")

    class AlwaysFailingConnection(FakeConnection):
        def cursor(self):
            return AlwaysFailingCursor(self)

    caplog.clear()
    connection = AlwaysFailingConnection()
    with pytest.raises(RuntimeError) as raised:
        load_analytics_windows(session, connection, "raw.anthropic", "attempt-1", _windows(day, end))

    assert secret not in str(raised.value)
    assert secret not in caplog.text
    assert _marker_calls(connection) == []


def test_nontransient_write_failure_raises_without_raw_error_details(caplog):
    import logging as _logging

    secret = "synthetic-sensitive-token-456"

    class FailingCursor(FakeBoundaryCursor):
        def execute(self, query, parameters=None):
            raise RuntimeError(f"bad request for {secret}")

    class FailingConnection(FakeConnection):
        def cursor(self):
            return FailingCursor(self)

    day = date(2026, 10, 1)
    end = day + timedelta(days=1)
    session = FakeSession(FixtureApi(day, end).handle)
    connection = FailingConnection()
    caplog.set_level(_logging.WARNING)

    with pytest.raises(RuntimeError) as raised:
        load_analytics_windows(session, connection, "raw.anthropic", "attempt-1", _windows(day, end))

    assert secret not in str(raised.value)
    assert secret not in caplog.text
    assert _marker_calls(connection) == []
