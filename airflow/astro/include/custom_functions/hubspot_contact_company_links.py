"""Reads each HubSpot contact's linked company ids and lands one complete snapshot per contact.

Two properties of the grain are deliberate, and they are the activity loader's:

- **One complete snapshot per contact**, carrying every linked company id, with an explicit empty
  array when it has none. A link-per-row append cannot represent the removal of a contact's last
  company link: the removed company would survive forever as its latest recorded link.
- **The newest complete snapshot per contact wins.** A merge moves a secondary contact's company
  links onto the survivor rather than dropping them, so nothing a contact once linked to needs
  keeping across runs to be recovered. An append-only union read twice daily would be about 240M
  rows a year for no reader.

**Every run reads every live contact.** Whether a contact's `lastmodifieddate` moves when only a
company link changes has never been measured, and a cursor that missed it would keep a stale list
until a sweep caught up. Reading every contact makes the question irrelevant: a link change,
including a removal, is seen within one run. That is also why contacts need no full-sweep DAG of
the kind the activities have.

**Only contacts whose company set changed are landed.** The read is the cost, not the write, and
re-landing every contact each run would roughly triple the run time for no reader. A removal is a
change like any other, which is what makes a removed last link land as an empty array.

**One worklist page at a time, nothing carried across pages.** The shared worker ran out of memory
holding a 713,000-row worklist (#1456), and holding every contact's company set would repeat it.
Each page is read, compared against the newest published snapshot for its contact ids, and
inserted before the next page is read, so peak memory is one page.

**No labels, and no primary company.** `toObjectId` is all that lands. Nothing reads a label,
`typeId` differs per portal so a comparison by id silently matches nothing (DATA-2646), and the
primary company already reaches the warehouse as Lakeflow's `associatedcompanyid`.

**Attempt-scoped.** The snapshot rows and the completion marker both carry the dag run id plus the
try number, so a retry cannot publish rows a failed attempt left behind. The marker is written
last, and a snapshot row counts for a reader only when its attempt has a marker.

Batch width is the activity loader's `ASSOCIATION_BATCH_SIZE` of 1,000 ids per request. The
`2026-09` reference page states no maximum for `inputs`, so 1,000 is not a documented ceiling for
this route: it is the constant that already ships and works against the v4 route, and the first run
proves it here. A rejection fails the run loudly rather than truncating a snapshot.
"""

from __future__ import annotations

import contextlib
import json
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from itertools import batched
from typing import Any, NamedTuple

import requests
from include.custom_functions.databricks_utils import execute_with_retry
from include.custom_functions.hubspot_api import (
    ASSOCIATION_BATCH_SIZE,
    WORKLIST_FETCH_CHUNK,
    _paged_ids,
    _post,
    chunk_rows_for_insert,
    format_cursor_ts,
    parse_association_batch,
    split_qualified_name,
    validate_identifier,
)

logger = logging.getLogger("airflow.task")

# The v4 successor route for contact-to-company links. v4 goes unsupported on 2027-03-30.
ASSOCIATION_PATH = "/crm/associations/2026-09/contacts/companies/batch/read"

# The `catalog.schema` Variable the activity worklist already reads. Contacts and activities sit
# in one Lakeflow schema, so a second Variable could only drift from the first.
WORKLIST_SOURCE_VARIABLE = "hubspot_companion_activity_source"

CONTACTS_TABLE = "contacts"
ASSOCIATION_TABLE = "companion_contact_company_associations"
RUNS_TABLE = "companion_contact_company_associations_runs"

# One row per contact per landing, plus loaded_at, which the INSERT stamps server-side.
LANDING_COLUMNS: tuple[tuple[str, str], ...] = (
    ("contact_id", "STRING"),
    ("company_ids_json", "STRING"),
    ("source_changed_at", "TIMESTAMP"),
    ("extracted_at", "TIMESTAMP"),
    ("loaded_at", "TIMESTAMP"),
    ("run_id", "STRING"),
)

RUNS_COLUMNS: tuple[tuple[str, str], ...] = (
    ("run_id", "STRING"),
    ("started_at", "TIMESTAMP"),
    ("completed_at", "TIMESTAMP"),
    ("contacts_read", "BIGINT"),
    ("rows_landed", "BIGINT"),
    ("contacts_with_links", "BIGINT"),
)

# Set server-side, so no row field backs them.
_SERVER_SET_COLUMNS = {"loaded_at": "current_timestamp()", "completed_at": "current_timestamp()"}
_TIMESTAMP_COLUMNS = frozenset({"source_changed_at", "extracted_at", "started_at"})

INSERT_COLUMNS: tuple[str, ...] = tuple(
    name for name, _ in LANDING_COLUMNS if name not in _SERVER_SET_COLUMNS
)
RUNS_INSERT_COLUMNS: tuple[str, ...] = tuple(
    name for name, _ in RUNS_COLUMNS if name not in _SERVER_SET_COLUMNS
)


class LandedContactSnapshot(NamedTuple):
    """One landing row, in `INSERT_COLUMNS` order."""

    contact_id: str
    company_ids_json: str
    source_changed_at: str | None
    extracted_at: str
    run_id: str


# A field that stopped lining up with its column would bind every later value one position off,
# which no test of either alone would catch. Raised rather than asserted so the check survives
# python -O.
if LandedContactSnapshot._fields != INSERT_COLUMNS:
    raise RuntimeError(
        f"LandedContactSnapshot fields {LandedContactSnapshot._fields} must match the landing "
        f"columns {INSERT_COLUMNS}, in order"
    )


@dataclass(frozen=True)
class ContactCompanyLinksConfig:
    """Per-run values threaded through the extraction, resolved by the DAG at runtime."""

    catalog: str
    schema: str
    source_prefix: str
    # Not repr'd: a dataclass repr reaches the task log, and the log persists.
    api_token: str = field(repr=False)
    run_id: str
    extracted_at: str


@dataclass(frozen=True)
class DrainResult:
    """What one drained worklist reports: counts, and where its last page ended.

    Deliberately not the rows. A first load covers 333,000 contacts, so keeping their company sets
    in a list would cost the memory the paging exists to save.
    """

    contacts_read: int
    pages: int
    batches: int
    rows_landed: int
    contacts_with_links: int
    last_contact_id: str | None


def relation(catalog: str, schema: str, table: str) -> str:
    """A fully qualified, backtick-quoted relation.

    Identifiers cannot be bound as statement parameters, so each part is validated instead.
    """
    return (
        f"`{validate_identifier('catalog', catalog)}`."
        f"`{validate_identifier('schema', schema)}`."
        f"`{validate_identifier('table', table)}`"
    )


def landing_relation(catalog: str, schema: str) -> str:
    return relation(catalog, schema, ASSOCIATION_TABLE)


def runs_relation(catalog: str, schema: str) -> str:
    return relation(catalog, schema, RUNS_TABLE)


def worklist_page_sql(
    source_prefix: str,
    after_contact_id: str | None = None,
    limit: int = WORKLIST_FETCH_CHUNK,
) -> tuple[str, dict]:
    """One page of live contacts, for a read that must not materialise the whole set.

    Paged by the contact id alone, ascending, which is a total order over distinct ids even when
    their widths differ, so no contact is skipped or repeated between pages. No timestamp is
    involved: this read is not incremental, so there is no cursor to page by.

    The worklist is Lakeflow's contacts table, which mirrors HubSpot's current state: a
    merged-away or deleted contact is absent from it, so `live only` is a property of the source
    rather than a predicate here. That is what keeps a frozen-only contact, which HubSpot no
    longer has, out of the read.

    `lastmodifieddate`, not `hs_lastmodifieddate`: Lakeflow flattens HubSpot's properties to their
    internal names, which is why the contacts history model reads the same column.
    """
    catalog, schema = split_qualified_name(source_prefix, WORKLIST_SOURCE_VARIABLE)
    source = relation(catalog, schema, CONTACTS_TABLE)
    floor = ""
    params: dict = {}
    if after_contact_id is not None:
        params["after_contact_id"] = str(after_contact_id)
        floor = " AND contact_id > :after_contact_id"
    return (
        "SELECT contact_id, source_changed_at FROM ("
        "SELECT cast(hs_object_id AS STRING) AS contact_id, "
        "cast(lastmodifieddate AS TIMESTAMP) AS source_changed_at "
        f"FROM {source} WHERE hs_object_id IS NOT NULL"
        f") scanned WHERE contact_id IS NOT NULL{floor} "
        f"ORDER BY contact_id ASC LIMIT {int(limit)}"
    ), params


def newest_snapshot_sql(catalog: str, schema: str) -> str:
    """The newest published snapshot per contact, over one worklist page's id range.

    Only attempts carrying a completion marker count. An unpublished attempt's rows are not part
    of the snapshot a reader sees, so diffing against them would let a contact whose set a failed
    attempt had already recorded go unlanded by the retry, and the contact would leave the set.

    The range is the page's own id bounds, so the statement is bounded by a page rather than by
    the table, and the page is already ordered by the same key.
    """
    return (
        "SELECT contact_id, company_ids_json FROM ("
        "SELECT landing.contact_id, landing.company_ids_json, "
        "row_number() OVER (PARTITION BY landing.contact_id "
        "ORDER BY landing.loaded_at DESC, landing.run_id DESC) AS rn "
        f"FROM {landing_relation(catalog, schema)} AS landing "
        "WHERE landing.contact_id >= :min_contact_id "
        "AND landing.contact_id <= :max_contact_id "
        f"AND landing.run_id IN (SELECT run_id FROM {runs_relation(catalog, schema)})"
        ") WHERE rn = 1"
    )


def read_newest_snapshots(
    connection, catalog: str, schema: str, min_contact_id: str, max_contact_id: str
) -> dict[str, str]:
    """The newest published `company_ids_json` per contact in an id range."""
    with contextlib.closing(connection.cursor()) as cursor:
        execute_with_retry(
            cursor,
            newest_snapshot_sql(catalog, schema),
            {"min_contact_id": str(min_contact_id), "max_contact_id": str(max_contact_id)},
        )
        return {str(row[0]): row[1] for row in cursor.fetchall()}


def same_company_set(landed_json: str | None, company_ids: Sequence[str]) -> bool:
    """Whether a landed snapshot already holds exactly this set of company ids.

    Ordering does not matter: the ids are stored sorted, but a set comparison is what the
    decision means, and it keeps a re-serialisation from reading as a change. An absent row, or a
    value that will not parse, counts as changed, because re-landing one snapshot is cheap next
    to a contact silently keeping a stale list.
    """
    if landed_json is None:
        return False
    try:
        landed_ids = json.loads(landed_json)
    except (TypeError, ValueError):
        return False
    if not isinstance(landed_ids, list):
        return False
    return {str(value) for value in landed_ids} == set(company_ids)


def fetch_company_ids(
    session: requests.Session,
    contact_ids: Sequence[str],
    api_token: str,
    batch_size: int = ASSOCIATION_BATCH_SIZE,
    max_pages: int = 20,
) -> dict[str, list[str]]:
    """Read contact-to-company links for `contact_ids`, one batch call per 1,000 ids.

    Returns one entry per requested id in every case, so the caller can land a complete snapshot
    without consulting the response again. An id whose links do not fit one response is
    re-requested with its continuation token until it stops paging.

    `max_pages` bounds that loop: a server that kept returning a continuation token would
    otherwise loop forever, and the failure it should produce is a loud one.
    """
    if not contact_ids:
        return {}
    if batch_size < 1 or batch_size > ASSOCIATION_BATCH_SIZE:
        raise ValueError(f"batch_size must be between 1 and {ASSOCIATION_BATCH_SIZE}")

    associations: dict[str, list[str]] = {}
    # strict=False: the final batch is expected to be short.
    for batch in batched(contact_ids, batch_size, strict=False):
        merged: dict[str, set[str]] = {}
        # Only the ids still paging are re-requested. Re-sending the whole batch would restart
        # page one for every id that had already finished, which never clears the bound.
        to_read: Sequence[str] = list(batch)
        pending: dict[str, str] = {}
        for _ in range(max_pages):
            inputs = []
            for contact_id in to_read:
                entry: dict[str, Any] = {"id": contact_id}
                if contact_id in pending:
                    entry["after"] = pending[contact_id]
                inputs.append(entry)
            body = _post(
                session,
                ASSOCIATION_PATH,
                {"inputs": inputs},
                api_token,
                f"{len(to_read)} contact company association ids",
            )
            for contact_id, company_ids in parse_association_batch(body, to_read, label="contact").items():
                merged.setdefault(contact_id, set()).update(company_ids)
            pending = _paged_ids(body)
            if not pending:
                break
            to_read = [contact_id for contact_id in to_read if contact_id in pending]
        else:
            raise RuntimeError(
                f"HubSpot kept returning a continuation token for {len(pending)} contacts "
                f"after {max_pages} pages"
            )
        for contact_id in batch:
            # Sorted, so the same set serialises the same way and a stored array is stable.
            associations[contact_id] = sorted(merged.get(contact_id, set()))
    return associations


def changed_rows(
    associations: Mapping[str, Sequence[str]],
    changed_at_by_contact: Mapping[str, Any],
    landed: Mapping[str, str],
    run_id: str,
    extracted_at: str,
) -> list[LandedContactSnapshot]:
    """Snapshot rows for the contacts whose company set differs from their published snapshot.

    A contact with no published row is a change, and so is one whose set shrank: a removal is how
    a link HubSpot dropped stops being the newest snapshot, and an empty list is how it stops
    being one when the removed link was the contact's last.
    """
    rows = []
    for contact_id, company_ids in associations.items():
        if same_company_set(landed.get(contact_id), company_ids):
            continue
        # Subscript, not .get(): a missing key would land a null source_changed_at silently, and
        # the caller builds this map from the same ids it requested.
        changed_at = changed_at_by_contact[contact_id]
        rows.append(
            LandedContactSnapshot(
                contact_id=contact_id,
                company_ids_json=json.dumps(list(company_ids), separators=(",", ":")),
                source_changed_at=format_cursor_ts(changed_at) if changed_at is not None else None,
                extracted_at=extracted_at,
                run_id=run_id,
            )
        )
    # Ordered by id so a re-read produces the same statements in the same order.
    rows.sort(key=lambda row: row.contact_id)
    return rows


def _value_group(columns: Sequence[tuple[str, str]], index: int) -> str:
    """One row's VALUES group, in table column order."""
    values = []
    for column, _ in columns:
        if column in _SERVER_SET_COLUMNS:
            values.append(_SERVER_SET_COLUMNS[column])
        elif column in _TIMESTAMP_COLUMNS:
            values.append(f"cast(:{column}_{index} AS TIMESTAMP)")
        else:
            values.append(f":{column}_{index}")
    return "(" + ", ".join(values) + ")"


def _insert(
    connection,
    target: str,
    columns: Sequence[tuple[str, str]],
    insert_columns: Sequence[str],
    rows: Sequence[tuple],
    entity: str,
) -> None:
    if not rows:
        return
    column_sql = ", ".join(name for name, _ in columns)
    with contextlib.closing(connection.cursor()) as cursor:
        for chunk in chunk_rows_for_insert(rows):
            value_groups = []
            parameters: dict[str, Any] = {}
            for index, row in enumerate(chunk):
                value_groups.append(_value_group(columns, index))
                parameters.update(
                    {f"{column}_{index}": value for column, value in zip(insert_columns, row, strict=True)}
                )
            sql = f"INSERT INTO {target} ({column_sql}) VALUES " + ", ".join(value_groups)
            execute_with_retry(cursor, sql, parameters=parameters)
    logger.info("%s: landed %d rows", entity, len(rows))


def ensure_landing_tables(connection, catalog: str, schema: str) -> None:
    """Create both tables if absent.

    The schema is never created here. `raw.hubspot` is a production securable its owner creates,
    and a schema created implicitly by this job would belong to whatever identity it ran as.
    """
    for table, columns in ((ASSOCIATION_TABLE, LANDING_COLUMNS), (RUNS_TABLE, RUNS_COLUMNS)):
        column_sql = ", ".join(f"`{name}` {column_type}" for name, column_type in columns)
        with contextlib.closing(connection.cursor()) as cursor:
            execute_with_retry(
                cursor,
                f"CREATE TABLE IF NOT EXISTS {relation(catalog, schema, table)} "
                f"({column_sql}) CLUSTER BY AUTO",
            )


def insert_snapshot_rows(
    connection, catalog: str, schema: str, rows: Sequence[LandedContactSnapshot]
) -> None:
    """Append this attempt's snapshot rows. Always an INSERT: a reader keeps the newest per contact."""
    _insert(
        connection,
        landing_relation(catalog, schema),
        LANDING_COLUMNS,
        INSERT_COLUMNS,
        list(rows),
        ASSOCIATION_TABLE,
    )


def write_completion_marker(
    connection,
    catalog: str,
    schema: str,
    run_id: str,
    started_at: str,
    contacts_read: int,
    rows_landed: int,
    contacts_with_links: int,
) -> None:
    """The attempt's completion marker. Must be its last write, or a partial read publishes."""
    _insert(
        connection,
        runs_relation(catalog, schema),
        RUNS_COLUMNS,
        RUNS_INSERT_COLUMNS,
        [(run_id, started_at, contacts_read, rows_landed, contacts_with_links)],
        RUNS_TABLE,
    )


def _drain_pages(
    connection,
    config: ContactCompanyLinksConfig,
    http_session: requests.Session,
) -> DrainResult:
    """Read the worklist a page at a time, landing each page's changes before the next read.

    Returns counts and the last contact id, never the rows. The read-close-insert cycle lives here
    once: a page is fetched, its cursor is closed, and only then do the HTTP read and the INSERT
    run, because a single connection is shared and an open result set would hold the page for the
    duration of the batch.
    """
    contacts_read = 0
    pages = 0
    batches = 0
    rows_landed = 0
    contacts_with_links = 0
    last_contact_id: str | None = None
    after_contact_id: str | None = None

    # One page size for the statement, the server fetch and the short-page check, so all three
    # move together. Peak memory is this page's ids and timestamps, and both die with the
    # iteration: no route through this loop accumulates a page.
    page_size = WORKLIST_FETCH_CHUNK
    while True:
        sql, params = worklist_page_sql(config.source_prefix, after_contact_id, limit=page_size)
        with contextlib.closing(connection.cursor(arraysize=page_size)) as cursor:
            execute_with_retry(cursor, sql, parameters=params if params else None)
            page = cursor.fetchall()
        if not page:
            break
        pages += 1
        page_ids = [str(row[0]) for row in page]
        changed_at = dict(zip(page_ids, [row[1] for row in page], strict=True))
        contacts_read += len(page_ids)
        last_contact_id = page_ids[-1]

        # This page's published snapshots, read once per page and dropped with it.
        landed = read_newest_snapshots(connection, config.catalog, config.schema, page_ids[0], page_ids[-1])

        for start in range(0, len(page_ids), ASSOCIATION_BATCH_SIZE):
            batch = page_ids[start : start + ASSOCIATION_BATCH_SIZE]
            associations = fetch_company_ids(http_session, batch, config.api_token)
            contacts_with_links += sum(1 for company_ids in associations.values() if company_ids)
            rows = changed_rows(associations, changed_at, landed, config.run_id, config.extracted_at)
            insert_snapshot_rows(connection, config.catalog, config.schema, rows)
            rows_landed += len(rows)
            batches += 1

        after_contact_id = page_ids[-1]
        # A short page is the last one. Compared against the size this loop asked for, not the
        # module default, so a different page size cannot end the read on page one.
        if len(page) < page_size:
            break

    return DrainResult(
        contacts_read=contacts_read,
        pages=pages,
        batches=batches,
        rows_landed=rows_landed,
        contacts_with_links=contacts_with_links,
        last_contact_id=last_contact_id,
    )


def extract_contact_company_links(
    connection,
    config: ContactCompanyLinksConfig,
    session: requests.Session | None = None,
) -> dict:
    """Read every live contact's company links and land the changed snapshots, marker last.

    The worklist is drained one page at a time rather than materialised, so peak memory is a page
    and does not grow with the contacts table. A run that dies part way leaves its rows under an
    attempt with no marker, which no reader counts.
    """
    started_at = datetime.now(UTC).isoformat()
    ensure_landing_tables(connection, config.catalog, config.schema)

    owned_session = session is None
    http_session = session or requests.Session()
    try:
        result = _drain_pages(connection, config, http_session)
    finally:
        if owned_session:
            http_session.close()

    if result.contacts_read == 0:
        # An empty worklist is a broken Lakeflow read, not an empty contact table: the pipeline
        # holds every live contact and this loader reads all of them. A marker over it would claim
        # a complete snapshot of nobody and a reader would publish it.
        raise RuntimeError("the contacts worklist returned no contacts; refusing to land a completion marker")

    write_completion_marker(
        connection,
        config.catalog,
        config.schema,
        config.run_id,
        started_at,
        result.contacts_read,
        result.rows_landed,
        result.contacts_with_links,
    )
    logger.info(
        "contact company links: %d contacts read over %d page(s); %d changed snapshot(s) landed, "
        "%d with links, %d with none; marker written under run %s",
        result.contacts_read,
        result.pages,
        result.rows_landed,
        result.contacts_with_links,
        result.contacts_read - result.contacts_with_links,
        config.run_id,
    )
    return {
        "run_id": config.run_id,
        "contacts_read": result.contacts_read,
        "rows_landed": result.rows_landed,
        # Counts only. A landing that reported zero of one half is the shape a broken read takes,
        # so both halves are in the summary rather than only the total.
        "contacts_with_links": result.contacts_with_links,
        "contacts_without_links": result.contacts_read - result.contacts_with_links,
        "batches": result.batches,
        "worklist_pages": result.pages,
        "last_contact_id": result.last_contact_id,
    }
