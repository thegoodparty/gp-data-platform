"""Land BallotReady's weekly S3 CSV exports in ``raw.ballotready``.

BallotReady writes one full export per stream every Monday, so a file holds the whole universe
rather than a delta. Each run issues `CREATE TABLE IF NOT EXISTS` then `COPY INTO` server-side in
Databricks as ``sp_ballotready_loader``, so no data and no S3 credential passes through Airflow.
See `astro/docs/ballotready_s3.md` for identity, Variables and activation.
"""

from __future__ import annotations

import logging
from typing import NamedTuple

logger = logging.getLogger("airflow.task")

# The instant Airbyte's last load was taken. Pinned, so a late re-delivery of an old vintage cannot
# slip in later, and no per-run state is needed to know what is new.
CUTOFF = "2026-11-16T10:16:56.000Z"
BUCKET = "s3://goodparty-ballotready/"

# `_source_filename_date` comes from the file name, not the metadata: modification time is when the
# object was written, not which Monday's export it is, so a late re-delivery of an old vintage would
# otherwise outrank a newer one.
METADATA_COLUMNS: tuple[tuple[str, str], ...] = (
    ("_source_file_path", "STRING"),
    ("_source_filename_date", "DATE"),
    ("_source_file_modified_at", "TIMESTAMP"),
    ("_loaded_at", "TIMESTAMP"),
    ("_airbyte_extracted_at", "TIMESTAMP"),
)

METADATA_PROJECTION: tuple[str, ...] = (
    "_metadata.file_path AS _source_file_path",
    "CAST(try_to_timestamp(regexp_extract(_metadata.file_name, "
    "'([0-9]{4}_[0-9]{2}_[0-9]{2})', 1), 'yyyy_MM_dd') AS DATE) AS _source_filename_date",
    "_metadata.file_modification_time AS _source_file_modified_at",
    "current_timestamp() AS _loaded_at",
    "CAST(_metadata.file_modification_time AS TIMESTAMP) AS _airbyte_extracted_at",
)


class CopyStatement(NamedTuple):
    """One COPY INTO: the columns it projects, which of those are typed NULLs, and its files."""

    vendor_columns: tuple[str, ...]
    null_columns: tuple[str, ...]
    files: tuple[str, ...]
    description: str


class Stream(NamedTuple):
    """One export: its landing table, its DDL, and the statements that fill it in order."""

    name: str
    vendor_columns: tuple[str, ...]
    statements: tuple[CopyStatement, ...]

    @property
    def ddl_columns(self) -> tuple[tuple[str, str], ...]:
        return tuple((c, "STRING") for c in self.vendor_columns) + METADATA_COLUMNS

    @property
    def weekly(self) -> CopyStatement:
        return self.statements[0]


def _cols(names: str) -> tuple[str, ...]:
    """The vendor's header order, which the projection and the DDL both follow."""
    return tuple(names.split())


_CANDIDACIES_COLUMNS = _cols(
    "id tier urls email level mtfcc phone state geo_id suffix parties race_id nickname image_url "
    "is_runoff last_name first_name is_primary election_id geofence_id is_judicial middle_name "
    "position_id candidacy_id candidate_id election_day is_retention is_unexpired election_name "
    "position_name sub_area_name sub_area_value election_result number_of_seats "
    "candidacy_created_at candidacy_updated_at geofence_is_not_exact normalized_position_id "
    "sub_area_name_secondary normalized_position_name sub_area_value_secondary "
)

_OFFICE_HOLDERS_COLUMNS = _cols(
    "id tier urls level mtfcc state end_at geo_id suffix bio_text contacts nickname start_at "
    "appointed image_url is_vacant last_name first_name geofence_id is_judicial middle_name "
    "party_names position_id candidacy_id candidate_id is_off_cycle office_title position_name "
    "sub_area_name sub_area_value number_of_seats office_holder_id graphql_person_id "
    "term_date_specificity normalized_position_id sub_area_name_secondary "
    "normalized_position_name office_holder_created_at office_holder_updated_at "
    "sub_area_value_secondary office_holder_mailing_zip office_holder_mailing_city "
    "office_holder_mailing_state office_holder_mailing_address_line_1 "
    "office_holder_mailing_address_line_2 "
)

_RECRUITMENT_COLUMNS = _cols(
    "id tier level mtfcc state geo_id salary race_id frequency is_runoff is_primary election_id "
    "geofence_id is_judicial position_id election_day is_retention is_unexpired election_name "
    "partisan_type position_name sub_area_name filing_periods reference_year sub_area_value "
    "employment_type number_of_seats race_created_at race_updated_at filing_phone_number "
    "filing_requirements has_blanket_primary position_description filing_office_address "
    "normalized_position_id paperwork_instructions sub_area_name_secondary "
    "eligibility_requirements normalized_position_name sub_area_value_secondary "
    "has_majority_vote_primary "
)

PRE = "office_holders_v3_good_party_"

# Office holders ships in three header shapes. A shape that lacks a column gets a typed NULL,
# because the table has the column and FAILFAST rejects a row whose field count disagrees.
_OH_SHAPES: tuple[tuple[tuple[str, ...], tuple[str, ...]], ...] = (
    (
        ("bio_text", "graphql_person_id", "image_url"),
        (
            f"{PRE}fBdZR_2025_07_21_08_00_08.csv",
            f"{PRE}PacTL_2025_09_01_08_00_33.csv",
            f"{PRE}Rcq1o_2025_09_08_08_00_33.csv",
            f"{PRE}kfTR5_2025_10_27_08_00_21.csv",
            f"{PRE}XpZNi_2025_11_03_08_00_29.csv",
            f"{PRE}Qcjr5_2025_11_10_08_00_27.csv",
        ),
    ),
    (
        ("bio_text", "image_url"),
        (f"{PRE}ZWZWl_2026_03_09_08_30_05.csv",),
    ),
    ((), (f"{PRE}5EHSD_2026_05_25_08_00_07.csv", f"{PRE}ywsT1_2026_11_02_08_00_07.csv")),
)


def _weekly(columns: tuple[str, ...]) -> CopyStatement:
    return CopyStatement(columns, (), (), "weekly export, after the cutoff")


# The later statements name files that predate the cutoff, so they carry FILES rather than a bound.
_OLDER_CANDIDACIES = ("candidacies_v3_good_party_dbV88_2025_08_04_08_30_08.csv",)

CANDIDACIES = Stream(
    name="candidacies_v3",
    vendor_columns=_CANDIDACIES_COLUMNS,
    statements=(
        _weekly(_CANDIDACIES_COLUMNS),
        CopyStatement(
            _CANDIDACIES_COLUMNS,
            (),
            _OLDER_CANDIDACIES,
            "one-time: 2025-08-04, missing from Airbyte's tables",
        ),
    ),
)

OFFICE_HOLDERS = Stream(
    name="office_holders_v3",
    vendor_columns=_OFFICE_HOLDERS_COLUMNS,
    statements=(
        _weekly(_OFFICE_HOLDERS_COLUMNS),
        *(
            CopyStatement(
                _OFFICE_HOLDERS_COLUMNS,
                nulls,
                files,
                f"one-time: {len(files)} older delivery(ies)",
            )
            for nulls, files in _OH_SHAPES
        ),
    ),
)

RECRUITMENT = Stream(
    name="recruitment_v1",
    vendor_columns=_RECRUITMENT_COLUMNS,
    statements=(_weekly(_RECRUITMENT_COLUMNS),),
)

STREAMS: tuple[Stream, ...] = (CANDIDACIES, OFFICE_HOLDERS, RECRUITMENT)


def _identifier(name: str, value: str) -> str:
    # Identifiers cannot be bound as parameters in DDL, so they are validated before interpolation.
    if not value or not value.replace("_", "").isalnum():
        raise ValueError(f"{name} is not a valid SQL identifier: {value!r}")
    return value


def qualified_name(catalog: str, schema: str, stream: Stream) -> str:
    return f"`{_identifier('catalog', catalog)}`.`{_identifier('schema', schema)}`.`{stream.name}`"


def build_ddl(catalog: str, schema: str, stream: Stream) -> str:
    """`CREATE TABLE IF NOT EXISTS`, because the loader owns the table it writes."""
    columns = ", ".join(f"`{name}` {kind}" for name, kind in stream.ddl_columns)
    return f"CREATE TABLE IF NOT EXISTS {qualified_name(catalog, schema, stream)} ({columns})"


def build_copy(catalog: str, schema: str, stream: Stream, statement: CopyStatement) -> str:
    """One `COPY INTO` with an explicit projection, so a new vendor column is ignored and a dropped
    one fails naming the column. `mergeSchema` is safe for the same reason."""
    selects = [
        f"CAST(NULL AS STRING) AS `{c}`" if c in statement.null_columns else f"CAST(`{c}` AS STRING) AS `{c}`"
        for c in statement.vendor_columns
    ]
    # Harness quoting, so a CSV with quoted newlines and doubled quotes cannot be split silently.
    options = ["'header' = 'true'", "'multiLine' = 'true'", "'escape' = '\"'", "'mode' = 'FAILFAST'"]
    if statement.files:
        clause = "FILES = (\n" + ",\n".join(f"    '{n}'" for n in statement.files) + "\n)"
    else:
        options.insert(1, f"'modifiedAfter' = '{CUTOFF}'")
        # `_good_party_` rather than the bare prefix, which keeps BallotReady's `_test` files out.
        clause = f"PATTERN = '{stream.name}_good_party_*'"

    projection = ",\n    ".join(selects + list(METADATA_PROJECTION))
    return (
        f"COPY INTO {qualified_name(catalog, schema, stream)}\n"
        f"FROM (\n  SELECT\n    {projection}\n  FROM '{BUCKET}'\n)\n"
        f"FILEFORMAT = CSV\n{clause}\n"
        f"FORMAT_OPTIONS ({', '.join(options)})\n"
        f"COPY_OPTIONS ('mergeSchema' = 'true')"
    )


def build_statements(catalog: str, schema: str, stream: Stream) -> list[str]:
    """DDL, then the weekly statement, then the one-time ones: a bad older file must never block the
    Monday load that keeps the data current."""
    return [build_ddl(catalog, schema, stream)] + [
        build_copy(catalog, schema, stream, statement) for statement in stream.statements
    ]


def land_stream(connection, catalog: str, schema: str, stream: Stream, dry_run: bool = False) -> int:
    """Run one stream's statements, returning the rows inserted. A re-run returns zero, which is the
    steady state rather than an error."""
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
    """The inserted-row count for the COPY INTO just executed.

    Read by name, never by position: the result also carries a corrupt-file count and its order is
    not ours to depend on. An unrecognised shape raises, since reporting zero would turn a contract
    change into a green run that landed nothing.
    """
    rows = cursor.fetchall() or []
    if not rows:
        return 0
    columns = [str(description[0]).lower() for description in (cursor.description or [])]
    for name in ("num_inserted_rows", "rows_inserted"):
        if name in columns:
            return sum(int(row[columns.index(name)] or 0) for row in rows)
    raise ValueError(f"COPY INTO returned columns {columns} with no inserted-row count")
