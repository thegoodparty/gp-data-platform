"""Extraction helpers for the extract_hubspot_feedback_submissions DAG.

Reads HubSpot feedback survey submissions (CRM object type `0-19`) and lands one complete snapshot per
run in `raw.hubspot.companion_feedback_submissions`, append-only, with a completion marker in
`companion_feedback_submissions_runs` written last.

Three decisions shape the module.

**A full sweep every run, not a modified-since cursor.** `hs_lastmodifieddate` exists on this object,
so an incremental read is possible, and it is not used: the object is small (754 submissions in the
frozen history, a few more a day) and a full read is about 8 list pages twice a day. A full read also
sees two things a cursor cannot, a submission removed in HubSpot and a response whose free text changed
without moving the modified date. The Office Holder loader made the same call for related reasons.

**A partial run must never shrink the live set.** Rows are append-only under one run id, and the
completion marker is written only after every record has landed. Staging reads the newest run that has
a marker, so a run that dies halfway leaves the previous complete snapshot in force. A marker is needed
because the landing spans a page loop, so there is no single atomic statement to rely on.

**All 24 properties land, including the ones dbt does not read yet.** A property omitted from the
request comes back null rather than raising, so the request names every one of them and the landing has
a fixed column per property. `pmf_score` is not read by any model today and it lands anyway: it is in
the frozen table, and adding a column later costs a backfill.

The HTTP plumbing is intentionally a copy of the office-holder loader's shape rather than a shared
client. Factoring a shared HubSpot client out is worth doing when a third entity lands; doing it inside
this change would make the diff about two things.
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

# HubSpot's object-type table: "Feedback submissions" is `0-19`. A wrong id here reads as an empty or
# 404 response rather than a type error, which is why a test pins it.
OBJECT_TYPE = "0-19"

PAGE_LIMIT = 100
REQUEST_TIMEOUT_SECONDS = 60
MAX_RETRIES = 5
MAX_BACKOFF_SECONDS = 30.0
# A full read is about 8 pages today. The cap turns a paging loop that stops advancing into a failed
# run rather than a task that spins until its timeout.
MAX_PAGES = 500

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

# Set server-side rather than bound, so no row value backs them.
_SERVER_SET_COLUMNS = {"loaded_at": "current_timestamp()", "completed_at": "current_timestamp()"}
_TIMESTAMP_COLUMNS = frozenset({"extracted_at", "started_at"})

RUNS_COLUMNS: tuple[tuple[str, str], ...] = (
    ("run_id", "STRING"),
    ("started_at", "TIMESTAMP"),
    ("completed_at", "TIMESTAMP"),
    ("record_count", "INT"),
)

# The bound columns are the ones the server does not set. Two lists rather than one because a bound
# parameter that the SQL never references is at best dead weight and at worst a rejected INSERT, and
# the sibling loader keeps them apart for the same reason.
INSERT_COLUMNS: tuple[str, ...] = tuple(
    name for name, _ in LANDING_COLUMNS if name not in _SERVER_SET_COLUMNS
)
RUNS_INSERT_COLUMNS: tuple[str, ...] = tuple(
    name for name, _ in RUNS_COLUMNS if name not in _SERVER_SET_COLUMNS
)

# Bound-parameter ceiling, the same reason the sibling loaders chunk: it is a property of the server,
# not of the row count.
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
    """429 and 5xx are worth another try; a 4xx that is not 429 is not."""
    return status == 429 or 500 <= status < 600


def retry_wait_seconds(headers: Mapping[str, str], attempt: int) -> float:
    """Honour `Retry-After` when the server sends one, else back off exponentially."""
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
    """One HubSpot call, retrying 429 and 5xx, returning the decoded body.

    `token` is stripped so a trailing newline from an Airflow Variable cannot reach the header, and it
    is redacted out of any exception text, because task logs persist.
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
    """Every feedback submission, one page at a time, following the `after` cursor.

    Yields records, so the caller never holds the whole object. A cursor that fails to advance raises
    instead of repeating the same page: a server that keeps returning the same token would otherwise
    spin until the task timed out, which reads as a slow run rather than a broken one.
    """
    after: str | None = None
    seen_tokens: set[str] = set()

    for _ in range(max_pages):
        query: dict[str, Any] = {"limit": page_limit, "properties": ",".join(PROPERTIES)}
        if after:
            query["after"] = after
        body = request_json(session, "GET", f"/crm/v3/objects/{OBJECT_TYPE}", token, query=query, sleep=sleep)
        yield from body.get("results") or []

        after = ((body.get("paging") or {}).get("next") or {}).get("after")
        if not after:
            return
        if after in seen_tokens:
            raise HubSpotError(f"the page cursor did not advance: it returned {after!r} twice")
        seen_tokens.add(after)

    raise HubSpotError(f"the list endpoint was still paging after {max_pages} pages")


def submission_row_values(record: Mapping[str, Any], *, run_id: str, loaded_at: str | None = None) -> tuple:
    """One row, in `LANDING_COLUMNS` order.

    A property the record omits lands as None rather than being skipped: the landing has a fixed column
    list, so a missing key must produce a null in its column, never a narrower row.

    A record with no `id` raises rather than landing the string `"None"`: HubSpot's contract always
    sends one, and a fabricated key would be worse than a failed run.
    """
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
    """Create both tables if absent, creating the schema only when it is missing.

    The schema check is a query rather than `CREATE SCHEMA IF NOT EXISTS` because the loader's
    principal holds `CREATE_SCHEMA` on no catalog it writes: `raw.hubspot` belongs to
    `hubspot_ingestor` and exists before the loader ever runs. Unity Catalog needs `CREATE_SCHEMA` on
    the catalog for the statement even when the schema exists, so issuing it would fail the run rather
    than no-op. A dev deployment still creates its own schema this way, and then owns it.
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
    """Append one run's snapshot. Always an INSERT: staging reads the newest complete run."""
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
    """Write the run's completion marker. Must be the run's last write.

    Staging reads only runs that have one, so a run that dies before this leaves the previous complete
    snapshot in force and a partial sweep can never shrink the live set.
    """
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

    `records` is injectable so a test can drive the landing without a session; production always reads
    through `list_submissions`.

    A sweep that returns nothing raises rather than writing a marker: a marker over zero records would
    publish an empty live set, and an empty read is the shape a broken token or a missing scope takes.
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
