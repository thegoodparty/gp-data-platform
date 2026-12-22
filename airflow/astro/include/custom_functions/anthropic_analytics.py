"""Fetch and land the five Anthropic Enterprise Analytics feeds.

The loader is append-only: rows carry the task attempt id and the UTC time each API response was
read, and a completion marker is written only after every feed and page has been validated and
landed. dbt ignores rows whose attempt has no marker.
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from datetime import time as dt_time
from email.utils import parsedate_to_datetime
from typing import Any

import requests
from include.custom_functions.databricks_utils import execute_with_retry

logger = logging.getLogger("airflow.task")

API_BASE = "https://api.anthropic.com/v1/organizations/analytics"
API_VERSION = "2023-06-01"
SOURCE_FLOOR = date(2026, 1, 1)
SCHEDULED_LOOKBACK_DAYS_BY_FEED = {
    "cost_report": 30,
    "usage_report": 30,
    "user_cost_report": 30,
    "users": 3,
    "summaries": 3,
}
MAX_SLICE_DAYS = 31
REQUEST_TIMEOUT_SECONDS = 60
MAX_ATTEMPTS = 5
MAX_BACKOFF_SECONDS = 30.0
MAX_RETRY_AFTER_SECONDS = 120.0
MAX_PAGES = 2_000
REQUESTS_PER_MINUTE = 20
MIN_REQUEST_INTERVAL_SECONDS = 60.0 / REQUESTS_PER_MINUTE
INSERT_BATCH_ROWS = 200
MAX_INSERT_PARAM_CHARS = 800_000

FEEDS: tuple[str, ...] = (
    "cost_report",
    "usage_report",
    "user_cost_report",
    "users",
    "summaries",
)
DAILY_BUCKET_FEEDS = frozenset({"cost_report", "usage_report", "summaries"})
EMPTY_DAY_FEEDS = frozenset({"user_cost_report", "users"})
GROUP_BY = {
    "cost_report": ("product", "model", "cost_type", "token_type"),
    "usage_report": ("product", "model"),
}

SUMMARY_COUNT_FIELDS = (
    "assigned_seat_count",
    "pending_invite_count",
    "daily_active_user_count",
    "weekly_active_user_count",
    "monthly_active_user_count",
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
SUMMARY_RATE_FIELDS = (
    "daily_adoption_rate",
    "weekly_adoption_rate",
    "monthly_adoption_rate",
)
SUMMARY_FIELDS = SUMMARY_COUNT_FIELDS + SUMMARY_RATE_FIELDS
USER_METRIC_BLOCKS = (
    "chat_metrics",
    "claude_code_metrics",
    "cowork_metrics",
    "design_metrics",
    "office_metrics",
    "science_metrics",
)

TABLE_FOR_FEED = {
    "cost_report": "anthropic_api_cost_report",
    "usage_report": "anthropic_api_usage_report",
    "user_cost_report": "anthropic_api_user_cost_report",
    "users": "anthropic_api_users",
    "summaries": "anthropic_api_summaries",
}
RUNS_TABLE = "anthropic_analytics_runs"

NATURAL_KEY_COLUMNS = {
    "cost_report": ("starting_at",),
    "usage_report": ("starting_at",),
    "user_cost_report": ("starting_at", "user_id"),
    "users": ("activity_date", "user_id"),
    "summaries": ("starting_at",),
}

# Column order is the insert order.
TABLE_COLUMNS: dict[str, tuple[tuple[str, str], ...]] = {
    "anthropic_api_cost_report": (
        ("attempt_id", "STRING"),
        ("starting_at", "STRING"),
        ("ending_at", "STRING"),
        ("results", "STRING"),
        ("extracted_at", "TIMESTAMP"),
    ),
    "anthropic_api_usage_report": (
        ("attempt_id", "STRING"),
        ("starting_at", "STRING"),
        ("ending_at", "STRING"),
        ("results", "STRING"),
        ("extracted_at", "TIMESTAMP"),
    ),
    "anthropic_api_user_cost_report": (
        ("attempt_id", "STRING"),
        ("starting_at", "STRING"),
        ("ending_at", "STRING"),
        ("user_id", "STRING"),
        ("actor", "VARIANT"),
        ("amount", "STRING"),
        ("list_amount", "STRING"),
        ("currency", "STRING"),
        ("requests", "BIGINT"),
        ("extracted_at", "TIMESTAMP"),
    ),
    "anthropic_api_users": (
        ("attempt_id", "STRING"),
        ("activity_date", "DATE"),
        ("user_id", "STRING"),
        ("user", "VARIANT"),
        ("chat_metrics", "VARIANT"),
        ("claude_code_metrics", "VARIANT"),
        ("cowork_metrics", "VARIANT"),
        ("design_metrics", "VARIANT"),
        ("office_metrics", "VARIANT"),
        ("science_metrics", "VARIANT"),
        ("web_search_count", "BIGINT"),
        ("last_activity_date", "DATE"),
        ("extracted_at", "TIMESTAMP"),
    ),
    "anthropic_api_summaries": (
        ("attempt_id", "STRING"),
        ("starting_at", "STRING"),
        ("ending_at", "STRING"),
        *((name, "BIGINT") for name in SUMMARY_COUNT_FIELDS),
        *((name, "DOUBLE") for name in SUMMARY_RATE_FIELDS),
        ("extracted_at", "TIMESTAMP"),
    ),
    RUNS_TABLE: (
        ("attempt_id", "STRING"),
        ("completed_at", "TIMESTAMP"),
        ("bounds", "STRING"),
        ("coverage", "STRING"),
    ),
}

_TIMESTAMP_COLUMNS = frozenset({"extracted_at"})
_DATE_COLUMNS = frozenset({"activity_date", "last_activity_date"})
_VARIANT_COLUMNS = frozenset(
    {
        "actor",
        "user",
        *USER_METRIC_BLOCKS,
    }
)


class AnthropicError(RuntimeError):
    """Base error for the loader. Never carries the API key or a raw payload."""


class AnthropicApiError(AnthropicError):
    """A request the loader cannot use."""


class AnthropicDataError(AnthropicError):
    """A response whose shape or dates cannot be trusted."""


def _sleep(seconds: float) -> None:
    time.sleep(seconds)


def _monotonic() -> float:
    return time.monotonic()


def _redact(message: str, secret: str | None) -> str:
    if not secret:
        return message
    return message.replace(secret, "***")


def _as_date(value: Any, name: str) -> date:
    if type(value) is not date:
        raise ValueError(f"{name} must be a date, got {value!r}")
    return value


def _validate_identifier(name: str, value: str) -> str:
    if not value or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"{name} is not a valid SQL identifier: {value!r}")
    return value


def split_landing_schema(value: str) -> tuple[str, str]:
    """Split a `catalog.schema` Variable into validated parts."""
    parts = (value or "").strip().split(".")
    if len(parts) != 2 or not all(parts):
        raise ValueError(f"landing schema must be `catalog.schema`, got {value!r}")
    return (
        _validate_identifier("catalog", parts[0]),
        _validate_identifier("schema", parts[1]),
    )


def landing_relation(catalog: str, schema: str, table: str) -> str:
    _validate_identifier("catalog", catalog)
    _validate_identifier("schema", schema)
    return f"`{catalog}`.`{schema}`.`{table}`"


def _days(start: date, end_exclusive: date) -> list[date]:
    return [start + timedelta(days=offset) for offset in range((end_exclusive - start).days)]


def _date_slices(start: date, end_exclusive: date) -> list[tuple[date, date]]:
    slices: list[tuple[date, date]] = []
    current = start
    while current < end_exclusive:
        slice_end = min(current + timedelta(days=MAX_SLICE_DAYS), end_exclusive)
        slices.append((current, slice_end))
        current = slice_end
    return slices


def analytics_windows(
    end_date_exclusive: date, *, backfill_start: date | None = None
) -> dict[str, tuple[date, date]]:
    """The five feed bounds for one explicit manual window."""
    end = _as_date(end_date_exclusive, "end_date_exclusive")
    if end <= SOURCE_FLOOR:
        raise ValueError(f"end_date_exclusive must be after {SOURCE_FLOOR}, got {end}")
    if backfill_start is None:
        raise ValueError("manual runs require an explicit backfill_start")
    start = _as_date(backfill_start, "backfill_start")
    if start < SOURCE_FLOOR:
        raise ValueError(f"backfill_start must be on or after {SOURCE_FLOOR}, got {start}")
    if start >= end:
        raise ValueError(f"backfill_start {start} must be before end {end}")
    return {feed: (start, end) for feed in FEEDS}


def scheduled_analytics_windows(
    end_date_exclusive: date,
) -> dict[str, tuple[date, date]]:
    """Scheduled feed bounds: 30 closed UTC days for the reporting feeds, 3 for users and summaries."""
    end = _as_date(end_date_exclusive, "end_date_exclusive")
    if end <= SOURCE_FLOOR:
        raise ValueError(f"end_date_exclusive must be after {SOURCE_FLOOR}, got {end}")
    return {
        feed: (max(SOURCE_FLOOR, end - timedelta(days=SCHEDULED_LOOKBACK_DAYS_BY_FEED[feed])), end)
        for feed in FEEDS
    }


def parse_manual_bounds(start_text: str, end_text: str, *, today: date) -> tuple[date, date]:
    """Validate explicit closed UTC dates `[start, end)` for a manual trigger."""
    if not isinstance(start_text, str) or not isinstance(end_text, str):
        raise ValueError("start_date and end_date must be YYYY-MM-DD strings")
    pattern = re.compile(r"^\d{4}-\d{2}-\d{2}$")
    if not pattern.match(start_text.strip()) or not pattern.match(end_text.strip()):
        raise ValueError("start_date and end_date must be YYYY-MM-DD")
    start = date.fromisoformat(start_text.strip())
    end = date.fromisoformat(end_text.strip())
    if end <= start:
        raise ValueError(f"end_date {end} must be after start_date {start}")
    if start < SOURCE_FLOOR:
        raise ValueError(f"start_date {start} is before the source floor {SOURCE_FLOOR}")
    if end > today:
        raise ValueError(f"end_date {end} includes an open day; today is {today}")
    return start, end


def make_session(api_key: str) -> requests.Session:
    """A session carrying the manifest headers. The key is never logged."""
    key = (api_key or "").strip()
    if not key:
        raise AnthropicApiError("the Anthropic analytics API key is empty or missing")
    session = requests.Session()
    session.headers.update(
        {
            "x-api-key": key,
            "anthropic-version": API_VERSION,
            "Accept": "application/json",
        }
    )
    return session


def _pace(session) -> None:
    last = getattr(session, "_anthropic_last_request_at", None)
    if last is not None:
        wait = MIN_REQUEST_INTERVAL_SECONDS - (_monotonic() - last)
        if wait > 0:
            _sleep(wait)
    session._anthropic_last_request_at = _monotonic()


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _retry_wait(headers: Mapping[str, str], attempt: int) -> float:
    retry_after = (headers or {}).get("Retry-After") or (headers or {}).get("retry-after")
    if retry_after:
        try:
            return max(0.0, float(retry_after))
        except (TypeError, ValueError):
            pass
        try:
            retry_at = parsedate_to_datetime(retry_after)
        except (TypeError, ValueError, IndexError):
            retry_at = None
        if retry_at is not None:
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=UTC)
            return max(0.0, (retry_at - _utc_now()).total_seconds())
    return min(2.0**attempt, MAX_BACKOFF_SECONDS)


def _api_key(session) -> str | None:
    headers = getattr(session, "headers", None) or {}
    return headers.get("x-api-key")


def _request_json(session, feed: str, params: Mapping[str, Any]) -> dict[str, Any]:
    """One GET, paced, retrying 429/5xx/transport faults with a bounded wait."""
    url = f"{API_BASE}/{feed}"
    headers = dict(getattr(session, "headers", None) or {})
    secret = _api_key(session)

    for attempt in range(MAX_ATTEMPTS):
        _pace(session)
        try:
            response = session.request(
                "GET",
                url,
                params=params,
                headers=headers,
                timeout=REQUEST_TIMEOUT_SECONDS,
                allow_redirects=False,
            )
        except requests.exceptions.RequestException as exc:
            if attempt == MAX_ATTEMPTS - 1:
                raise AnthropicApiError(
                    f"GET {feed} failed after {MAX_ATTEMPTS} attempts: "
                    f"{type(exc).__name__}: {_redact(str(exc), secret)}"
                ) from None
            _sleep(_retry_wait({}, attempt))
            continue

        status = response.status_code
        if status == 429 or status >= 500:
            if attempt == MAX_ATTEMPTS - 1:
                raise AnthropicApiError(f"GET {feed} answered {status} after {MAX_ATTEMPTS} attempts")
            wait = _retry_wait(response.headers or {}, attempt)
            if wait > MAX_RETRY_AFTER_SECONDS:
                raise AnthropicApiError(
                    f"GET {feed} answered {status} with retry wait {wait:.0f}s beyond the retry budget"
                )
            logger.warning(
                "GET %s answered %s (attempt %d/%d); retrying in %.1fs",
                feed,
                status,
                attempt + 1,
                MAX_ATTEMPTS,
                wait,
            )
            _sleep(max(0.0, wait))
            continue

        if 300 <= status < 400:
            raise AnthropicApiError(f"GET {feed} answered redirect status {status}; refusing to follow")
        if status >= 400:
            raise AnthropicApiError(f"GET {feed} answered {status}")

        try:
            body = response.json()
        except ValueError:
            raise AnthropicApiError(f"GET {feed} answered {status} with a non-JSON body") from None
        if not isinstance(body, dict):
            raise AnthropicDataError(f"GET {feed} answered with a non-object JSON body")
        return body

    raise AnthropicApiError(f"GET {feed} exhausted retries without a result")


def _parse_utc_timestamp(value: Any, *, field: str, feed: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise AnthropicDataError(f"{feed}: {field} is missing or not a timestamp string")
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise AnthropicDataError(f"{feed}: {field} is not a valid timestamp") from None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _iso_utc(value: datetime) -> str:
    return value.astimezone(UTC).isoformat()


def _parse_date_only(value: Any, *, field: str, feed: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise AnthropicDataError(f"{feed}: {field} is not a date string")
    try:
        date.fromisoformat(value)
    except ValueError:
        raise AnthropicDataError(f"{feed}: {field} is not a valid date") from None
    return value


def _require_mapping(value: Any, *, field: str, feed: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise AnthropicDataError(f"{feed}: missing required {field} object")
    return value


def _require_list(value: Any, *, field: str, feed: str) -> list[Any]:
    if not isinstance(value, list):
        raise AnthropicDataError(f"{feed}: missing required {field} array")
    return value


def _now_utc_iso() -> str:
    return datetime.now(UTC).isoformat()


def _iter_reporting_pages(session, feed: str, query: dict[str, Any]) -> Iterator[tuple[dict, str]]:
    params = dict(query)
    seen_cursors: set[str] = set()
    for _ in range(MAX_PAGES):
        body = _request_json(session, feed, params)
        extracted_at = _now_utc_iso()
        _require_list(body.get("data"), field="data", feed=feed)
        has_more = body.get("has_more")
        if type(has_more) is not bool:
            raise AnthropicDataError(f"{feed}: has_more is missing or not a boolean")
        cursor = body.get("next_page")
        if not has_more:
            if cursor is not None:
                raise AnthropicDataError(f"{feed}: terminal page carried a continuation cursor")
            yield body, extracted_at
            return
        if not isinstance(cursor, str) or not cursor:
            raise AnthropicDataError(f"{feed}: has_more is true without a continuation cursor")
        if cursor in seen_cursors:
            raise AnthropicDataError(f"{feed}: continuation cursor repeated")
        seen_cursors.add(cursor)
        yield body, extracted_at
        params["page"] = cursor
    raise AnthropicDataError(f"{feed}: still paging after {MAX_PAGES} pages")


def _iter_next_page(session, feed: str, query: dict[str, Any]) -> Iterator[tuple[dict, str]]:
    params = dict(query)
    seen_cursors: set[str] = set()
    for _ in range(MAX_PAGES):
        body = _request_json(session, feed, params)
        extracted_at = _now_utc_iso()
        yield body, extracted_at
        cursor = body.get("next_page")
        if cursor is None:
            return
        if not isinstance(cursor, str) or not cursor:
            raise AnthropicDataError(f"{feed}: invalid continuation cursor")
        if cursor in seen_cursors:
            raise AnthropicDataError(f"{feed}: continuation cursor repeated")
        seen_cursors.add(cursor)
        params["page"] = cursor
    raise AnthropicDataError(f"{feed}: still paging after {MAX_PAGES} pages")


def _validate_daily_bucket(
    feed: str,
    starting_at: datetime,
    ending_at: datetime,
    *,
    requested_days: set[date],
    slice_start: date,
    slice_end: date,
) -> date:
    """Require UTC-midnight starts on a requested day and an end within one day."""
    day = starting_at.date()
    if day not in requested_days:
        raise AnthropicDataError(
            f"{feed}: returned starting_at {day} outside requested slice " f"[{slice_start}, {slice_end})"
        )
    midnight = datetime.combine(day, dt_time.min, tzinfo=UTC)
    if starting_at != midnight:
        raise AnthropicDataError(f"{feed}: starting_at is not UTC midnight for requested day {day}")
    next_midnight = midnight + timedelta(days=1)
    if ending_at <= starting_at or ending_at > next_midnight:
        raise AnthropicDataError(f"{feed}: ending_at is outside the one-day interval for {day}")
    return day


def _iter_bucket_feed(session, feed: str, start: date, end_exclusive: date) -> Iterator[dict[str, Any]]:
    """Cost, usage and summaries: validate every bucket lies in its exact slice and cover every day."""
    seen_keys: dict[str, dict[str, Any]] = {}
    for slice_start, slice_end in _date_slices(start, end_exclusive):
        if feed == "summaries":
            query: dict[str, Any] = {
                "starting_date": slice_start.isoformat(),
                "ending_date": slice_end.isoformat(),
            }
            page_iter = _iter_next_page(session, feed, query)
        else:
            query = {
                "starting_at": _ts(slice_start),
                "ending_at": _ts(slice_end),
                "bucket_width": "1d",
                "limit": "31",
                "group_by[]": list(GROUP_BY[feed]),
            }
            page_iter = _iter_reporting_pages(session, feed, query)

        requested_days = set(_days(slice_start, slice_end))
        found_days: set[date] = set()
        for body, extracted_at in page_iter:
            if feed == "summaries":
                if "data" in body:
                    buckets = _require_list(body.get("data"), field="data", feed=feed)
                elif "summaries" in body:
                    buckets = _require_list(body.get("summaries"), field="summaries", feed=feed)
                else:
                    raise AnthropicDataError("summaries: response has neither data nor summaries")
            else:
                buckets = _require_list(body.get("data"), field="data", feed=feed)

            for bucket in buckets:
                bucket = _require_mapping(bucket, field="bucket", feed=feed)
                starting_at = _parse_utc_timestamp(bucket.get("starting_at"), field="starting_at", feed=feed)
                ending_at = _parse_utc_timestamp(bucket.get("ending_at"), field="ending_at", feed=feed)
                day = _validate_daily_bucket(
                    feed,
                    starting_at,
                    ending_at,
                    requested_days=requested_days,
                    slice_start=slice_start,
                    slice_end=slice_end,
                )
                if feed == "summaries":
                    row = {
                        "starting_at": _iso_utc(starting_at),
                        "ending_at": _iso_utc(ending_at),
                        **{name: bucket.get(name) for name in SUMMARY_FIELDS},
                        "extracted_at": extracted_at,
                    }
                else:
                    results = _require_list(bucket.get("results"), field="results", feed=feed)
                    for result in results:
                        result = _require_mapping(result, field="result", feed=feed)
                        currency = result.get("currency")
                        if currency is not None and currency != "USD":
                            raise AnthropicDataError(f"{feed}: non-USD currency is not supported")
                    row = {
                        "starting_at": _iso_utc(starting_at),
                        "ending_at": _iso_utc(ending_at),
                        "results": json.dumps(results),
                        "extracted_at": extracted_at,
                    }
                _store_unique(seen_keys, (feed, row["starting_at"]), row, feed=feed)
                found_days.add(day)
        missing = requested_days - found_days
        if missing:
            raise AnthropicDataError(
                f"{feed}: missing daily bucket for {min(missing)} in [{slice_start}, {slice_end})"
            )

    # Yield in deterministic day order.
    for row in sorted(seen_keys.values(), key=lambda r: r["starting_at"]):
        yield row


def _ts(day: date) -> str:
    return f"{day.isoformat()}T00:00:00Z"


def _store_unique(seen: dict, key, row: dict[str, Any], *, feed: str) -> None:
    if key in seen:
        if _comparable(seen[key]) != _comparable(row):
            raise AnthropicDataError(f"{feed}: conflicting duplicate rows for one natural key")
        return
    seen[key] = row


def _comparable(row: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in row.items() if key != "extracted_at"}


def _iter_user_cost(session, start: date, end_exclusive: date) -> Iterator[dict[str, Any]]:
    feed = "user_cost_report"
    seen: dict[tuple[str, str], dict[str, Any]] = {}
    for slice_start, slice_end in _date_slices(start, end_exclusive):
        query = {
            "starting_at": _ts(slice_start),
            "ending_at": _ts(slice_end),
            "bucket_width": "1d",
            "limit": "1000",
        }
        slice_days = set(_days(slice_start, slice_end))
        for body, extracted_at in _iter_reporting_pages(session, feed, query):
            data = body.get("data")
            data = _require_list(data, field="data", feed=feed)
            for item in data:
                item = _require_mapping(item, field="row", feed=feed)
                starting_at = _parse_utc_timestamp(item.get("starting_at"), field="starting_at", feed=feed)
                ending_at = _parse_utc_timestamp(item.get("ending_at"), field="ending_at", feed=feed)
                _validate_daily_bucket(
                    feed,
                    starting_at,
                    ending_at,
                    requested_days=slice_days,
                    slice_start=slice_start,
                    slice_end=slice_end,
                )
                actor = _require_mapping(item.get("actor"), field="actor", feed=feed)
                user_id = actor.get("user_id")
                if not isinstance(user_id, str) or not user_id:
                    raise AnthropicDataError(f"{feed}: missing actor.user_id")
                if "amount" not in item or "list_amount" not in item:
                    raise AnthropicDataError(f"{feed}: missing amount fields")
                if not isinstance(item.get("amount"), str) or not isinstance(item.get("list_amount"), str):
                    raise AnthropicDataError(f"{feed}: amount fields must be strings")
                if item.get("currency") != "USD":
                    raise AnthropicDataError(f"{feed}: non-USD currency is not supported")
                if "requests" not in item:
                    raise AnthropicDataError(f"{feed}: missing requests")
                requests_count = item.get("requests")
                if requests_count is not None and not isinstance(requests_count, int):
                    raise AnthropicDataError(f"{feed}: requests is not an integer or null")
                row = {
                    "starting_at": _iso_utc(starting_at),
                    "ending_at": _iso_utc(ending_at),
                    "user_id": user_id,
                    "actor": actor,
                    "amount": item["amount"],
                    "list_amount": item["list_amount"],
                    "currency": item["currency"],
                    "requests": requests_count,
                    "extracted_at": extracted_at,
                }
                _store_unique(seen, (row["starting_at"], user_id), row, feed=feed)

    if not seen:
        raise AnthropicDataError(f"{feed}: feed returned no rows (empty feed)")
    for key in sorted(seen):
        yield seen[key]


def _iter_users(session, start: date, end_exclusive: date) -> Iterator[dict[str, Any]]:
    feed = "users"
    yielded = 0
    for day in _days(start, end_exclusive):
        query = {"date": day.isoformat(), "limit": "1000"}
        day_rows: dict[str, dict[str, Any]] = {}
        for body, extracted_at in _iter_next_page(session, feed, query):
            data = _require_list(body.get("data"), field="data", feed=feed)
            for item in data:
                item = _require_mapping(item, field="row", feed=feed)
                user = _require_mapping(item.get("user"), field="user", feed=feed)
                user_id = user.get("id")
                if not isinstance(user_id, str) or not user_id:
                    raise AnthropicDataError(f"{feed}: missing user.id")
                row = {
                    "activity_date": day.isoformat(),
                    "user_id": user_id,
                    "user": user,
                    **{name: item.get(name) for name in USER_METRIC_BLOCKS},
                    "web_search_count": item.get("web_search_count"),
                    "last_activity_date": _parse_date_only(
                        item.get("last_activity_date"), field="last_activity_date", feed=feed
                    ),
                    "extracted_at": extracted_at,
                }
                _store_unique(day_rows, user_id, row, feed=feed)
        for user_id in sorted(day_rows):
            yielded += 1
            yield day_rows[user_id]
    if yielded == 0:
        raise AnthropicDataError(f"{feed}: feed returned no rows (empty feed)")


def iter_feed_rows(
    session, feed: str, start_date: date, end_date_exclusive: date
) -> Iterator[dict[str, Any]]:
    """Yield normalized rows for one feed window, stamped with the response read time."""
    if feed not in FEEDS:
        raise ValueError(f"unknown Anthropic feed {feed!r}")
    start = _as_date(start_date, "start_date")
    end = _as_date(end_date_exclusive, "end_date_exclusive")
    if end <= start:
        raise ValueError(f"end {end} must be after start {start}")
    if start < SOURCE_FLOOR:
        raise ValueError(f"start {start} is before the source floor {SOURCE_FLOOR}")

    if feed in DAILY_BUCKET_FEEDS:
        yield from _iter_bucket_feed(session, feed, start, end)
    elif feed == "user_cost_report":
        yield from _iter_user_cost(session, start, end)
    elif feed == "users":
        yield from _iter_users(session, start, end)


def _select_row(columns: Sequence[tuple[str, str]], index: int) -> str:
    values = []
    for column, _ in columns:
        if column in _TIMESTAMP_COLUMNS or column in _DATE_COLUMNS:
            cast_type = "TIMESTAMP" if column in _TIMESTAMP_COLUMNS else "DATE"
            expr = f"cast(:{column}_{index} AS {cast_type})"
        elif column in _VARIANT_COLUMNS:
            expr = f"parse_json(:{column}_{index})"
        else:
            expr = f":{column}_{index}"
        values.append(f"{expr} AS `{column}`")
    return "SELECT " + ", ".join(values)


def _chunk_rows(rows: Sequence[dict[str, Any]], max_chars: int = MAX_INSERT_PARAM_CHARS):
    chunk: list[dict[str, Any]] = []
    chunk_chars = 0
    for row in rows:
        row_chars = sum(
            len(json.dumps(value, separators=(",", ":")) if isinstance(value, dict | list) else str(value))
            for value in row.values()
            if value is not None
        )
        if chunk and (chunk_chars + row_chars > max_chars or len(chunk) >= INSERT_BATCH_ROWS):
            yield chunk
            chunk, chunk_chars = [], 0
        chunk.append(row)
        chunk_chars += row_chars
    if chunk:
        yield chunk


def _insert_rows(
    connection,
    catalog: str,
    schema: str,
    table: str,
    rows: Sequence[dict[str, Any]],
    *,
    natural_keys: Sequence[str] | None = None,
) -> None:
    if not rows:
        return
    columns = TABLE_COLUMNS[table]
    insert_columns = [name for name, _ in columns]
    relation = landing_relation(catalog, schema, table)
    column_sql = ", ".join(f"`{name}`" for name in insert_columns)

    with closing(connection.cursor()) as cursor:
        for chunk in _chunk_rows(rows):
            row_selects = []
            parameters: dict[str, Any] = {}
            for index, row in enumerate(chunk):
                row_selects.append(_select_row(columns, index))
                for column in insert_columns:
                    value = row.get(column)
                    if column in _VARIANT_COLUMNS and value is not None:
                        value = json.dumps(value, separators=(",", ":"))
                    parameters[f"{column}_{index}"] = value
            source_sql = " UNION ALL ".join(row_selects)
            sql = f"INSERT INTO {relation} ({column_sql}) " f"SELECT {column_sql} FROM ({source_sql}) AS src"
            if natural_keys:
                key_match = " AND ".join(f"existing.`{key}` = src.`{key}`" for key in natural_keys)
                sql += (
                    f" WHERE NOT EXISTS (SELECT 1 FROM {relation} AS existing "
                    f"WHERE existing.`attempt_id` = src.`attempt_id` AND {key_match})"
                )
            execute_with_retry(cursor, sql, parameters=parameters, redact_error_details=True)
    logger.info("%s: landed %d rows", table, len(rows))


def _require_schema(cursor, catalog: str, schema: str) -> None:
    """The operator provisions the landing schema; fail rather than create it."""
    execute_with_retry(
        cursor,
        "select 1 from system.information_schema.schemata "
        "where catalog_name = :catalog and schema_name = :schema",
        {"catalog": catalog, "schema": schema},
        redact_error_details=True,
    )
    if cursor.fetchone() is None:
        raise AnthropicError(f"landing schema {catalog}.{schema} is missing or inaccessible to the loader")


def ensure_landing_tables(connection, catalog: str, schema: str) -> None:
    _validate_identifier("catalog", catalog)
    _validate_identifier("schema", schema)
    with closing(connection.cursor()) as cursor:
        _require_schema(cursor, catalog, schema)
        for table, columns in TABLE_COLUMNS.items():
            column_sql = ", ".join(f"`{name}` {column_type}" for name, column_type in columns)
            execute_with_retry(
                cursor,
                f"CREATE TABLE IF NOT EXISTS {landing_relation(catalog, schema, table)} "
                f"({column_sql}) CLUSTER BY AUTO",
                redact_error_details=True,
            )


def write_completion_marker(
    connection,
    catalog: str,
    schema: str,
    attempt_id: str,
    bounds: Mapping[str, Mapping[str, str]],
    coverage: Mapping[str, Mapping[str, Any]],
) -> None:
    """Idempotent marker for one fully validated and landed attempt."""
    relation = landing_relation(catalog, schema, RUNS_TABLE)
    with closing(connection.cursor()) as cursor:
        sql = (
            f"INSERT INTO {relation} (`attempt_id`, `completed_at`, `bounds`, `coverage`) "
            "SELECT :attempt_id_0, current_timestamp(), :bounds_0, :coverage_0 "
            "FROM (SELECT 1) AS one "
            f"WHERE NOT EXISTS (SELECT 1 FROM {relation} WHERE `attempt_id` = :attempt_id_0)"
        )
        execute_with_retry(
            cursor,
            sql,
            parameters={
                "attempt_id_0": attempt_id,
                "bounds_0": json.dumps(bounds, sort_keys=True),
                "coverage_0": json.dumps(coverage, sort_keys=True),
            },
            redact_error_details=True,
        )
    logger.info("anthropic_analytics_runs: marker written for attempt %s", attempt_id)


def _row_day(feed: str, row: Mapping[str, Any]) -> date:
    if feed == "users":
        return date.fromisoformat(row["activity_date"])
    return date.fromisoformat(row["starting_at"][:10])


def _coverage(feed: str, rows: Sequence[Mapping[str, Any]], start: date, end: date) -> dict[str, Any]:
    requested = _days(start, end)
    covered = {_row_day(feed, row) for row in rows}
    days_covered = [day.isoformat() for day in requested if day in covered]
    empty_days = (
        [day.isoformat() for day in requested if day not in covered] if feed in EMPTY_DAY_FEEDS else []
    )
    return {
        "row_count": len(rows),
        "days_covered": days_covered,
        "empty_days": empty_days,
    }


def load_analytics_windows(
    session,
    connection,
    landing_schema: str,
    attempt_id: str,
    windows_by_feed: Mapping[str, tuple[date, date]],
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Validate and land all five feed windows, marker last. Returns aggregate coverage only."""
    catalog, schema = split_landing_schema(landing_schema)
    if set(windows_by_feed) != set(FEEDS):
        raise ValueError(f"windows_by_feed must name exactly {FEEDS}")
    if not attempt_id:
        raise ValueError("attempt_id must not be empty")

    today = datetime.now(UTC).date()
    validated_windows: dict[str, tuple[date, date]] = {}
    for feed in FEEDS:
        pair = windows_by_feed[feed]
        if not isinstance(pair, tuple) or len(pair) != 2:
            raise ValueError(f"{feed}: window must be a (start, end_exclusive) pair")
        start = _as_date(pair[0], f"{feed} start")
        end = _as_date(pair[1], f"{feed} end")
        if end <= start:
            raise ValueError(f"{feed}: end {end} must be after start {start}")
        if start < SOURCE_FLOOR:
            raise ValueError(f"{feed}: start {start} is before the source floor {SOURCE_FLOOR}")
        if end > today:
            raise ValueError(f"{feed}: end {end} includes the open UTC day ({today})")
        validated_windows[feed] = (start, end)

    rows_by_feed: dict[str, list[dict[str, Any]]] = {}
    coverage: dict[str, dict[str, Any]] = {}
    for feed in FEEDS:
        start, end = validated_windows[feed]
        rows = [dict(row, attempt_id=attempt_id) for row in iter_feed_rows(session, feed, start, end)]
        rows_by_feed[feed] = rows
        coverage[feed] = _coverage(feed, rows, start, end)

    bounds = {
        feed: {
            "start_date": start.isoformat(),
            "end_date_exclusive": end.isoformat(),
        }
        for feed, (start, end) in validated_windows.items()
    }
    result = {
        "attempt_id": attempt_id,
        "dry_run": dry_run,
        "bounds": bounds,
        "coverage": coverage,
    }

    if dry_run:
        logger.info("dry run: validated five feeds; nothing written")
        return result

    ensure_landing_tables(connection, catalog, schema)
    for feed in FEEDS:
        _insert_rows(
            connection,
            catalog,
            schema,
            TABLE_FOR_FEED[feed],
            rows_by_feed[feed],
            natural_keys=NATURAL_KEY_COLUMNS[feed],
        )
    write_completion_marker(connection, catalog, schema, attempt_id, bounds, coverage)
    return result
