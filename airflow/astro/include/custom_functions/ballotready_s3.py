"""Land BallotReady's weekly S3 CSV exports in ``raw.ballotready``.

BallotReady writes one full export per stream to ``s3://goodparty-ballotready`` every Monday, so a
file holds the whole universe rather than a delta. Airbyte used to land these until it was paused
after the security incident; its last load was the 2026-11-16 file, and the frozen
``airbyte_source.ballotready_s3_*`` tables stop there.

**Airflow only orchestrates.** Every statement runs server-side in Databricks as
``sp_ballotready_loader`` through its own connection, and ``COPY INTO`` reads S3 through the Unity
Catalog storage credential, so no data and no S3 credential passes through Airflow.

**Why ``COPY INTO`` and not a listing task.** It is retryable and idempotent: a file it has already
loaded is skipped on later runs, so a re-run loads nothing, a retry after a partial failure is safe,
and the loader needs no cursor, no watermark and no file bookkeeping of its own.

**The cutoff never moves.** ``modifiedAfter`` is a literal at the 2026-11-16 freeze, so every later
Monday's file loads and every earlier one stays out of the weekly statement. COPY INTO's own
bookkeeping is what makes the same file load once.

**One-time statements catch up ten deliveries missing from Airbyte's tables.** Ten files between
2025-07 and 2026-11 have no rows there, and each runs once after its stream's weekly statement and is a
no-op afterwards. Office holders needs three of them because its nine files carry three header
shapes; a column a shape lacks is projected as a typed NULL, since the target table has the column
and ``FAILFAST`` rejects a row whose field count disagrees with the projection.

**CSV options are not optional.** The exports contain quoted fields holding newlines and doubled
quotes, and COPY INTO's CSV defaults (``multiLine`` false, a backslash escape, PERMISSIVE) split
those rows and mangle values without reporting a corrupt file. ``multiLine``, ``escape = '"'`` and
``mode = FAILFAST`` are set on every statement, so a row whose field count disagrees fails the task
rather than landing wrong.
"""

from __future__ import annotations

import logging
from typing import NamedTuple

logger = logging.getLogger("airflow.task")

# The instant Airbyte's last load was taken. Every older file is excluded from the weekly
# statement by `modifiedAfter`, and the one-time statements name theirs explicitly.
CUTOFF = "2026-11-16T10:16:56.000Z"
BUCKET = "s3://goodparty-ballotready/"

# The five columns the loader adds. `_source_filename_date` is parsed from the file name rather
# than read from its metadata, because object modification time is when the object was written,
# not which Monday's export it is: a late re-delivery of an old vintage would otherwise rank above
# a newer one.
METADATA_COLUMNS: tuple[tuple[str, str], ...] = (
    ("_source_file_path", "STRING"),
    ("_source_filename_date", "DATE"),
    ("_source_file_modified_at", "TIMESTAMP"),
    ("_loaded_at", "TIMESTAMP"),
    ("_airbyte_extracted_at", "TIMESTAMP"),
)

# The projection's tail, one expression per metadata column, in the same order.
METADATA_PROJECTION: tuple[str, ...] = (
    "_metadata.file_path AS _source_file_path",
    "CAST(try_to_timestamp(regexp_extract(_metadata.file_name, "
    "'([0-9]{4}_[0-9]{2}_[0-9]{2})', 1), 'yyyy_MM_dd') AS DATE) AS _source_filename_date",
    "_metadata.file_modification_time AS _source_file_modified_at",
    "current_timestamp() AS _loaded_at",
    "CAST(_metadata.file_modification_time AS TIMESTAMP) AS _airbyte_extracted_at",
)


class CopyStatement(NamedTuple):
    """One COPY INTO: which columns it projects, which of those are typed NULLs, which files.

    Held as data rather than as SQL so the tests can check relationships between a statement and
    its table's DDL. A text comparison would pass a statement whose projection had drifted.
    """

    vendor_columns: tuple[str, ...]
    null_columns: tuple[str, ...]
    files: tuple[str, ...]
    description: str


class Stream(NamedTuple):
    """One BallotReady export: its landing table, its DDL, and the statements that fill it."""

    name: str
    vendor_columns: tuple[str, ...]
    statements: tuple[CopyStatement, ...]

    @property
    def ddl_columns(self) -> tuple[tuple[str, str], ...]:
        return tuple((c, "STRING") for c in self.vendor_columns) + METADATA_COLUMNS

    @property
    def weekly(self) -> CopyStatement:
        return self.statements[0]


def _candidacies_columns() -> tuple[str, ...]:
    return (
        "id",
        "tier",
        "urls",
        "email",
        "level",
        "mtfcc",
        "phone",
        "state",
        "geo_id",
        "suffix",
        "parties",
        "race_id",
        "nickname",
        "image_url",
        "is_runoff",
        "last_name",
        "first_name",
        "is_primary",
        "election_id",
        "geofence_id",
        "is_judicial",
        "middle_name",
        "position_id",
        "candidacy_id",
        "candidate_id",
        "election_day",
        "is_retention",
        "is_unexpired",
        "election_name",
        "position_name",
        "sub_area_name",
        "sub_area_value",
        "election_result",
        "number_of_seats",
        "candidacy_created_at",
        "candidacy_updated_at",
        "geofence_is_not_exact",
        "normalized_position_id",
        "sub_area_name_secondary",
        "normalized_position_name",
        "sub_area_value_secondary",
    )


def _office_holders_columns() -> tuple[str, ...]:
    return (
        "id",
        "tier",
        "urls",
        "level",
        "mtfcc",
        "state",
        "end_at",
        "geo_id",
        "suffix",
        "bio_text",
        "contacts",
        "nickname",
        "start_at",
        "appointed",
        "image_url",
        "is_vacant",
        "last_name",
        "first_name",
        "geofence_id",
        "is_judicial",
        "middle_name",
        "party_names",
        "position_id",
        "candidacy_id",
        "candidate_id",
        "is_off_cycle",
        "office_title",
        "position_name",
        "sub_area_name",
        "sub_area_value",
        "number_of_seats",
        "office_holder_id",
        "graphql_person_id",
        "term_date_specificity",
        "normalized_position_id",
        "sub_area_name_secondary",
        "normalized_position_name",
        "office_holder_created_at",
        "office_holder_updated_at",
        "sub_area_value_secondary",
        "office_holder_mailing_zip",
        "office_holder_mailing_city",
        "office_holder_mailing_state",
        "office_holder_mailing_address_line_1",
        "office_holder_mailing_address_line_2",
    )


def _recruitment_columns() -> tuple[str, ...]:
    return (
        "id",
        "tier",
        "level",
        "mtfcc",
        "state",
        "geo_id",
        "salary",
        "race_id",
        "frequency",
        "is_runoff",
        "is_primary",
        "election_id",
        "geofence_id",
        "is_judicial",
        "position_id",
        "election_day",
        "is_retention",
        "is_unexpired",
        "election_name",
        "partisan_type",
        "position_name",
        "sub_area_name",
        "filing_periods",
        "reference_year",
        "sub_area_value",
        "employment_type",
        "number_of_seats",
        "race_created_at",
        "race_updated_at",
        "filing_phone_number",
        "filing_requirements",
        "has_blanket_primary",
        "position_description",
        "filing_office_address",
        "normalized_position_id",
        "paperwork_instructions",
        "sub_area_name_secondary",
        "eligibility_requirements",
        "normalized_position_name",
        "sub_area_value_secondary",
        "has_majority_vote_primary",
    )


# Office holders ships in three header shapes; each one-time statement covers exactly one of them.
_OH_ALL = _office_holders_columns()
_OH_EARLY_NULLS = ("bio_text", "graphql_person_id", "image_url")


def _oh_statement(nulls: tuple[str, ...], files: tuple[str, ...], description: str) -> CopyStatement:
    return CopyStatement(_OH_ALL, nulls, files, description)


CANDIDACIES = Stream(
    name="candidacies_v3",
    vendor_columns=_candidacies_columns(),
    statements=(
        CopyStatement(_candidacies_columns(), (), (), "weekly export, after the cutoff"),
        CopyStatement(
            _candidacies_columns(),
            (),
            ("candidacies_v3_good_party_dbV88_2025_08_04_08_30_08.csv",),
            "one-time: the 2025-08-04 delivery, missing from Airbyte's tables",
        ),
    ),
)

OFFICE_HOLDERS = Stream(
    name="office_holders_v3",
    vendor_columns=_OH_ALL,
    statements=(
        CopyStatement(_OH_ALL, (), (), "weekly export, after the cutoff"),
        _oh_statement(
            _OH_EARLY_NULLS,
            (
                "office_holders_v3_good_party_fBdZR_2025_07_21_08_00_08.csv",
                "office_holders_v3_good_party_PacTL_2025_09_01_08_00_33.csv",
                "office_holders_v3_good_party_Rcq1o_2025_09_08_08_00_33.csv",
                "office_holders_v3_good_party_kfTR5_2025_10_27_08_00_21.csv",
                "office_holders_v3_good_party_XpZNi_2025_11_03_08_00_29.csv",
                "office_holders_v3_good_party_Qcjr5_2025_11_10_08_00_27.csv",
            ),
            "one-time: the six 2025 deliveries, which predate bio_text, graphql_person_id " "and image_url",
        ),
        _oh_statement(
            ("bio_text", "image_url"),
            ("office_holders_v3_good_party_ZWZWl_2026_03_09_08_30_05.csv",),
            "one-time: the 2026-03-09 delivery, which predates bio_text and image_url",
        ),
        _oh_statement(
            (),
            (
                "office_holders_v3_good_party_5EHSD_2026_05_25_08_00_07.csv",
                "office_holders_v3_good_party_ywsT1_2026_11_02_08_00_07.csv",
            ),
            "one-time: the 2026-05-25 and 2026-11-02 deliveries, which carry every column",
        ),
    ),
)

RECRUITMENT = Stream(
    name="recruitment_v1",
    vendor_columns=_recruitment_columns(),
    statements=(CopyStatement(_recruitment_columns(), (), (), "weekly export, after the cutoff"),),
)

STREAMS: tuple[Stream, ...] = (CANDIDACIES, OFFICE_HOLDERS, RECRUITMENT)


def qualified_name(catalog: str, schema: str, stream: Stream) -> str:
    """The landing table's fully qualified name.

    Identifiers cannot be bound as parameters in DDL, so they are validated rather than
    interpolated raw.
    """
    return f"`{_identifier('catalog', catalog)}`.`{_identifier('schema', schema)}`.`{stream.name}`"


def _identifier(name: str, value: str) -> str:
    if not value or not value.replace("_", "").isalnum():
        raise ValueError(f"{name} is not a valid SQL identifier: {value!r}")
    return value


def build_ddl(catalog: str, schema: str, stream: Stream) -> str:
    """`CREATE TABLE IF NOT EXISTS` for a stream.

    The DAG owns the table rather than Terraform: the loader creates it, so the loader's principal
    owns it and needs no grant on it afterwards. That is how the Bifrost and HubSpot companion
    loaders already work, and it keeps a table's shape beside the statements that fill it.
    """
    columns = ", ".join(f"`{name}` {column_type}" for name, column_type in stream.ddl_columns)
    return f"CREATE TABLE IF NOT EXISTS {qualified_name(catalog, schema, stream)} " f"({columns})"


def build_copy(catalog: str, schema: str, stream: Stream, statement: CopyStatement) -> str:
    """One `COPY INTO`, with an explicit projection.

    The projection is explicit rather than `select *` so a new vendor column is ignored and a
    dropped one fails loudly, naming the column. `mergeSchema` is safe for the same reason: with an
    explicit projection it can only widen the table by a column a later revision names on purpose.
    """
    selects = []
    for column in statement.vendor_columns:
        if column in statement.null_columns:
            selects.append(f"CAST(NULL AS STRING) AS `{column}`")
        else:
            selects.append(f"CAST(`{column}` AS STRING) AS `{column}`")
    selects.extend(METADATA_PROJECTION)

    options = ["'header' = 'true'", "'multiLine' = 'true'", "'escape' = '\"'", "'mode' = 'FAILFAST'"]
    if statement.files:
        clause = "FILES = (\n" + ",\n".join(f"    '{name}'" for name in statement.files) + "\n)"
    else:
        # `modifiedAfter` belongs only to the weekly statement; the one-time files predate it.
        options.insert(1, f"'modifiedAfter' = '{CUTOFF}'")
        # `_good_party_` rather than the bare stream prefix, which excludes BallotReady's `_test`
        # files. If it ever renames the exports this loads nothing, and the source's freshness
        # warn is what catches that.
        clause = f"PATTERN = '{stream.name}_good_party_*'"

    return (
        f"COPY INTO {qualified_name(catalog, schema, stream)}\n"
        f"FROM (\n  SELECT\n    " + ",\n    ".join(selects) + f"\n  FROM '{BUCKET}'\n)\n"
        f"FILEFORMAT = CSV\n"
        f"{clause}\n"
        f"FORMAT_OPTIONS ({', '.join(options)})\n"
        f"COPY_OPTIONS ('mergeSchema' = 'true')"
    )


def build_statements(catalog: str, schema: str, stream: Stream) -> list[str]:
    """Every statement for one stream, in the order they must run.

    The DDL first, then the weekly statement, then the one-time ones. That order is the point: a
    bad older file must never block the Monday load, which is the one that keeps the data current.
    """
    return [build_ddl(catalog, schema, stream)] + [
        build_copy(catalog, schema, stream, statement) for statement in stream.statements
    ]


def land_stream(connection, catalog: str, schema: str, stream: Stream, dry_run: bool = False) -> int:
    """Run one stream's statements in order, returning the rows inserted.

    Each statement is executed separately, so a failure names the statement that failed rather than
    a script. `COPY INTO` results are summed because a run over a `FILES` list returns one row per
    statement, and a re-run reports zero, which is the normal steady state rather than an error.
    """
    statements = build_statements(catalog, schema, stream)
    if dry_run:
        for statement in statements:
            logger.info("ballotready dry run [%s]:\n%s", stream.name, statement)
        return 0

    total = 0
    with connection.cursor() as cursor:
        for index, statement in enumerate(statements):
            logger.info(
                "ballotready [%s] statement %d/%d: %s",
                stream.name,
                index + 1,
                len(statements),
                statement.split("\n", 1)[0],
            )
            cursor.execute(statement)
            if index > 0:
                total += _rows_inserted(cursor)
    logger.info("ballotready [%s]: %d row(s) landed", stream.name, total)
    return total


def _rows_inserted(cursor) -> int:
    """The `num_inserted_rows` total for the COPY INTO just executed.

    Read by column name, never by position: the result also carries `num_skipped_corrupt_files` and
    the order is not ours to depend on. A missing count column raises rather than reporting zero,
    because a result shape we do not recognise is a change to the contract.
    """
    rows = cursor.fetchall() or []
    if not rows:
        return 0
    columns = [str(description[0]).lower() for description in (cursor.description or [])]
    for name in ("num_inserted_rows", "rows_inserted"):
        if name in columns:
            index = columns.index(name)
            return sum(int(row[index] or 0) for row in rows)
    raise ValueError(f"COPY INTO returned columns {columns} with no inserted-row count")
