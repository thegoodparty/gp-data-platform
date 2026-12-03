"""Reads HubSpot feedback survey submissions and lands one complete snapshot per run.

A full sweep every run, not a cursor: the object is small, and only a full read sees a submission
removed in HubSpot or a response whose text changed without moving the modified date.

The completion marker is written last, so a run that dies partway leaves the previous snapshot in
force. An empty read raises rather than marking, because that is the shape a broken token takes.
"""

import logging
import time
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import requests
from include.custom_functions.databricks_utils import execute_with_retry

logger = logging.getLogger("airflow.task")

HUBSPOT_API_BASE = "https://api.hubapi.com"

OBJECT_TYPE = "0-19"  # HubSpot's "Feedback submissions"

PAGE_LIMIT = 100
REQUEST_TIMEOUT_SECONDS = 60
MAX_RETRIES = 5
MAX_BACKOFF_SECONDS = 30.0
MAX_PAGES = 500  # a read is ~8 pages; this fails a stuck loop instead of spinning to timeout

LANDING_TABLE = "companion_feedback_submissions"
RUNS_TABLE = "companion_feedback_submissions_runs"

# The object's 24 properties, every key the frozen Airbyte table's `properties` JSON carries.
# Requested by name: a property omitted from the request comes back as a null column rather than an
# error, so a silent omission reads downstream as empty data.
PROPERTIES: tuple[str, ...] = (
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
)

# One column per property, plus the record id, the run id, the two top-level object timestamps and the
# loader stamps. `hs_created_at`/`hs_updated_at` carry HubSpot's top-level `createdAt`/`updatedAt`,
# which are not properties: they are absent from `properties` and non-null on every frozen row, so
# landing only the properties would leave them null.
LANDING_COLUMNS: tuple[tuple[str, str], ...] = (
    ("record_id", "STRING"),
    ("run_id", "STRING"),
    *((name, "STRING") for name in PROPERTIES),
    ("hs_created_at", "STRING"),
    ("hs_updated_at", "STRING"),
    ("extracted_at", "TIMESTAMP"),
    ("loaded_at", "TIMESTAMP"),
)

# Server-set, so no row value backs them.
_SERVER_SET_COLUMNS = {"loaded_at": "current_timestamp()", "completed_at": "current_timestamp()"}
_TIMESTAMP_COLUMNS = frozenset({"extracted_at", "started_at"})

RUNS_COLUMNS: tuple[tuple[str, str], ...] = (
    ("run_id", "STRING"),
    ("started_at", "TIMESTAMP"),
    ("completed_at", "TIMESTAMP"),
    ("record_count", "INT"),
)

# The bound columns are the server's own excluded: a bound parameter the SQL never names fails the
# INSERT.
INSERT_COLUMNS: tuple[str, ...] = tuple(
    name for name, _ in LANDING_COLUMNS if name not in _SERVER_SET_COLUMNS
)
RUNS_INSERT_COLUMNS: tuple[str, ...] = tuple(
    name for name, _ in RUNS_COLUMNS if name not in _SERVER_SET_COLUMNS
)

# The server caps combined parameter characters, not row count.
MAX_INSERT_PARAM_CHARS = 800_000
INSERT_BATCH_ROWS = 200


class HubSpotError(RuntimeError):
    """A HubSpot call failed in a way that should fail the task."""


@dataclass(frozen=True)
class FeedbackExtractionConfig:
    """Per-run values, resolved by the DAG at runtime."""

    catalog: str
    schema: str
    token: str = field(repr=False)
    run_id: str
    dry_run: bool = False


def _redact(message: str, secret: str | None) -> str:
    if not secret:
        return message
    return message.replace(secret, "***")


def is_retryable_status(status: int) -> bool:
    return status == 429 or 500 <= status < 600


def retry_wait_seconds(headers: Mapping[str, str], attempt: int) -> float:
    """`Retry-After` when the server sends one, else exponential backoff."""
    raw = (headers or {}).get("Retry-After")
    if raw:
        try:
            return min(float(raw), MAX_BACKOFF_SECONDS)
        except ValueError:
            pass
    return min(2.0**attempt, MAX_BACKOFF_SECONDS)


def request_json(
    session,
    method: str,
    path: str,
    token: str,
    *,
    query: Mapping[str, Any] | None = None,
    sleep=time.sleep,
) -> dict[str, Any]:
    """One HubSpot call, retrying 429, 5xx and transport errors.

    The token is stripped (a Variable can carry a trailing newline) and redacted from errors, since
    requests embeds header values in some of its messages and task logs persist.
    """
    token = token.strip()
    if not token:
        raise HubSpotError("the loader token is empty or missing")

    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    url = f"{HUBSPOT_API_BASE}{path}"

    for attempt in range(MAX_RETRIES):
        try:
            response = session.request(
                method, url, headers=headers, params=query, timeout=REQUEST_TIMEOUT_SECONDS
            )
        except requests.exceptions.RequestException as exc:
            # A timeout or a reset is retryable in the same way a 5xx is: without this, the first
            # transport error fails the attempt and Airflow has to re-sweep from page one. The
            # token is redacted because requests can embed header values in its exception text.
            if attempt == MAX_RETRIES - 1:
                raise HubSpotError(
                    f"{method} {path} failed after {MAX_RETRIES} attempts: "
                    f"{type(exc).__name__}: {_redact(str(exc), token)}"
                ) from None
            sleep(retry_wait_seconds({}, attempt))
            continue
        if is_retryable_status(response.status_code):
            if attempt == MAX_RETRIES - 1:
                raise HubSpotError(
                    f"HubSpot returned {response.status_code} for {path} after " f"{MAX_RETRIES} attempts"
                )
            wait = retry_wait_seconds(response.headers, attempt)
            logger.warning(
                "HubSpot returned %s for %s (attempt %d/%d); retrying in %.1fs",
                response.status_code,
                path,
                attempt + 1,
                MAX_RETRIES,
                wait,
            )
            sleep(wait)
            continue
        if response.status_code != 200:
            # Status and path only. A non-JSON body (a proxy 403, an HTML error page) would turn
            # `response.json()` into a decode error that hides the status, which is the one fact
            # worth having when a scope is missing.
            raise HubSpotError(f"HubSpot returned {response.status_code} for {path}")
        return response.json()

    raise HubSpotError(f"HubSpot call to {path} exhausted its retries")


def list_submissions(
    session,
    token: str,
    *,
    page_limit: int = PAGE_LIMIT,
    max_pages: int = MAX_PAGES,
    sleep=time.sleep,
) -> Iterator[dict[str, Any]]:
    """Every feedback submission, following the `after` cursor."""
    after: str | None = None

    for _ in range(max_pages):
        query: dict[str, Any] = {"limit": page_limit, "properties": ",".join(PROPERTIES)}
        if after:
            query["after"] = after
        body = request_json(session, "GET", f"/crm/v3/objects/{OBJECT_TYPE}", token, query=query, sleep=sleep)
        yield from body.get("results") or []

        after = ((body.get("paging") or {}).get("next") or {}).get("after")
        if not after:
            return

    raise HubSpotError(f"the list endpoint was still paging after {max_pages} pages")


def submission_row_values(record: Mapping[str, Any], *, run_id: str) -> tuple:
    """One row in bound-column order; an omitted property lands null, not a narrower row."""
    properties = record.get("properties") or {}
    values: list[Any] = [str(record["id"]), run_id]
    values.extend(properties.get(name) for name in PROPERTIES)
    values.extend(
        [
            record.get("createdAt"),
            record.get("updatedAt"),
            datetime.now(UTC).isoformat(),
        ]
    )
    return tuple(values)


def _value_group(columns: Sequence[tuple[str, str]], index: int) -> str:
    parts = []
    for column, _ in columns:
        if column in _SERVER_SET_COLUMNS:
            parts.append(_SERVER_SET_COLUMNS[column])
        elif column in _TIMESTAMP_COLUMNS:
            parts.append(f"cast(:{column}_{index} AS TIMESTAMP)")
        else:
            parts.append(f":{column}_{index}")
    return "(" + ", ".join(parts) + ")"


def _chunk_rows(rows: Sequence[tuple], max_chars: int = MAX_INSERT_PARAM_CHARS):
    chunk: list[tuple] = []
    chunk_chars = 0
    for row in rows:
        row_chars = sum(len(str(value)) for value in row if value is not None)
        if chunk and (chunk_chars + row_chars > max_chars or len(chunk) >= INSERT_BATCH_ROWS):
            yield chunk
            chunk, chunk_chars = [], 0
        chunk.append(row)
        chunk_chars += row_chars
    if chunk:
        yield chunk


def _insert(connection, relation: str, columns, insert_columns, rows, entity: str) -> None:
    if not rows:
        return
    column_sql = ", ".join(name for name, _ in columns)
    with closing(connection.cursor()) as cursor:
        for chunk in _chunk_rows(rows):
            value_groups = []
            parameters: dict[str, Any] = {}
            for index, row in enumerate(chunk):
                value_groups.append(_value_group(columns, index))
                parameters.update(
                    {f"{column}_{index}": value for column, value in zip(insert_columns, row, strict=True)}
                )
            sql = f"INSERT INTO {relation} ({column_sql}) VALUES " + ", ".join(value_groups)
            execute_with_retry(cursor, sql, parameters=parameters)
    logger.info("%s: landed %d rows", entity, len(rows))


def landing_relation(catalog: str, schema: str, table: str) -> str:
    for name, value in (("catalog", catalog), ("schema", schema)):
        if not value.isidentifier():
            raise ValueError(f"{name} is not a valid SQL identifier: {value!r}")
    return f"`{catalog}`.`{schema}`.`{table}`"


def ensure_landing_tables(connection, catalog: str, schema: str) -> None:
    """Create both tables if absent, and the schema only when it is missing.

    A query rather than `CREATE SCHEMA IF NOT EXISTS`: the loader holds `CREATE_SCHEMA` on no catalog,
    and Unity Catalog needs it even when the schema exists, so the statement would fail rather than
    no-op.
    """
    with closing(connection.cursor()) as cursor:
        execute_with_retry(
            cursor,
            "select 1 from system.information_schema.schemata "
            "where catalog_name = :catalog and schema_name = :schema",
            {"catalog": catalog, "schema": schema},
        )
        if cursor.fetchone() is None:
            execute_with_retry(cursor, f"CREATE SCHEMA `{catalog}`.`{schema}`")
        for table, columns in ((LANDING_TABLE, LANDING_COLUMNS), (RUNS_TABLE, RUNS_COLUMNS)):
            column_sql = ", ".join(f"`{name}` {column_type}" for name, column_type in columns)
            execute_with_retry(
                cursor,
                f"CREATE TABLE IF NOT EXISTS {landing_relation(catalog, schema, table)} "
                f"({column_sql}) CLUSTER BY AUTO",
            )


def insert_landing_rows(connection, catalog: str, schema: str, rows: Sequence[tuple]) -> None:
    """Append one run's snapshot."""
    _insert(
        connection,
        landing_relation(catalog, schema, LANDING_TABLE),
        LANDING_COLUMNS,
        INSERT_COLUMNS,
        rows,
        LANDING_TABLE,
    )


def write_completion_marker(
    connection, catalog: str, schema: str, run_id: str, started_at: str, record_count: int
) -> None:
    """The run's completion marker. Must be the run's last write, or a partial sweep shrinks the
    live set."""
    _insert(
        connection,
        landing_relation(catalog, schema, RUNS_TABLE),
        RUNS_COLUMNS,
        RUNS_INSERT_COLUMNS,
        [(run_id, started_at, record_count)],
        RUNS_TABLE,
    )


def extract_feedback_submissions(
    connection,
    session: requests.Session,
    config: FeedbackExtractionConfig,
    *,
    records: Iterable[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Sweep the object and land one complete snapshot, marker last.

    `records` is injectable so a test can drive the landing without a session.
    """
    started_at = datetime.now(UTC).isoformat()

    if not config.dry_run:
        ensure_landing_tables(connection, config.catalog, config.schema)

    source = list_submissions(session, config.token) if records is None else iter(records)
    rows = [submission_row_values(record, run_id=config.run_id) for record in source]

    if not rows:
        raise HubSpotError(
            "the feedback submissions sweep returned no records; refusing to write a completion "
            "marker over an empty snapshot"
        )

    if config.dry_run:
        logger.info("dry run: %d feedback submissions read, nothing written", len(rows))
        return {"records": len(rows), "dry_run": True}

    insert_landing_rows(connection, config.catalog, config.schema, rows)
    write_completion_marker(connection, config.catalog, config.schema, config.run_id, started_at, len(rows))
    logger.info("feedback submissions: %d records landed, marker written", len(rows))
    return {"records": len(rows), "dry_run": False}
