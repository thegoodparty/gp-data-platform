"""The election-api table set: one declarative `MartSync` per Postgres table.

Shared by the `sync_election_api` DAG and the in-VPC step CLI
(`election_api_steps`), so both run against one definition. Imports nothing
from Airflow's DAG layer, so the step container can load it.
"""

from collections.abc import Callable
from dataclasses import dataclass

from include.custom_functions.election_api_utils import (
    ForeignKey,
    Index,
    QualityGate,
    TableSyncSpec,
)


@dataclass(frozen=True)
class MartSync:
    """One mart-to-table sync: everything the task-group factory needs."""

    group_id: str
    spec: TableSyncSpec
    source_model: str
    gate: QualityGate
    partition_column: str | None = None
    # Extra per-table checks run after the generic gate: (conn, spec, loaded).
    extra_checks: Callable[..., None] | None = None
    # group_ids of the tables this table's staging FKs reference; wired as
    # parent.build_indexes_and_fk >> this.build_indexes_and_fk (the FK add
    # needs the referenced staging table loaded with its PK in place).
    parents: tuple[str, ...] = ()


# ---------------------------------------------------------------------------
# Per-table extra quality checks (beyond the generic gate)
# ---------------------------------------------------------------------------


# Mirrors `voter_density_k` in dbt/project/dbt_project.yml, the value the marts
# suppress at. Duplicated because the DAG has no dbt context. Lowered in dbt and
# not here, this fails the swap closed; raised in dbt and not here it quietly
# stops enforcing at the intended floor, which is what the test guards.
VOTER_DENSITY_K = 10


def _dvd_extra_checks(conn, spec: TableSyncSpec, loaded_count: int) -> None:
    """Refuse to publish a cell holding fewer than K voters.

    The generic gate cannot see this: dropping the suppression filter upstream
    raises the row count, so the ratio check reads it as a healthy load.
    """
    cur = conn.cursor()
    try:
        cur.execute(
            f'SELECT COUNT(*) FROM "{spec.staging_schema}"."{spec.new_table}" '
            f"WHERE voter_count < {VOTER_DENSITY_K}"
        )
        under_k = cur.fetchone()[0]
    finally:
        cur.close()
    if under_k > 0:
        raise ValueError(f"{under_k} cells below K={VOTER_DENSITY_K} in staging — refusing to swap")


def _ztp_extra_checks(conn, spec: TableSyncSpec, loaded_count: int) -> None:
    """Statewide coverage: a partial load can pass the count ratio while
    silently dropping whole states."""
    cur = conn.cursor()
    try:
        cur.execute(f'SELECT COUNT(DISTINCT state) FROM "{spec.staging_schema}"."{spec.new_table}"')
        distinct_states = cur.fetchone()[0]
    finally:
        cur.close()
    if distinct_states < 30:
        raise ValueError(f"Only {distinct_states} distinct states — refusing to swap")


def _pt_extra_checks(conn, spec: TableSyncSpec, loaded_count: int) -> None:
    """The election-api consumer does not disambiguate model_version, so a
    duplicate (district_id, election_year, election_code) key would make it
    serve an arbitrary row — the invariant the swap delivery exists to
    guarantee (the legacy upsert writer could not)."""
    cur = conn.cursor()
    try:
        cur.execute(
            f"SELECT COUNT(*) FROM ("
            f"SELECT district_id, election_year, election_code "
            f'FROM "{spec.staging_schema}"."{spec.new_table}" '
            f"GROUP BY district_id, election_year, election_code "
            f"HAVING COUNT(*) > 1"
            f") AS dupe_keys"
        )
        dup_keys = cur.fetchone()[0]
    finally:
        cur.close()
    if dup_keys > 0:
        raise ValueError(
            f"{dup_keys} duplicate (district_id, election_year, "
            f"election_code) keys in staging — refusing to swap"
        )


# ---------------------------------------------------------------------------
# Table declarations
# ---------------------------------------------------------------------------

# Staged-vs-live id overlap floor for the Prisma-graph tables, whose minted
# ids are deterministic and may be held by external consumers. 0.90 leaves
# headroom for the first enabled run, which prunes rows the legacy writer
# could never delete.
_GRAPH_ID_OVERLAP = 0.90

TABLES: tuple[MartSync, ...] = (
    MartSync(
        group_id="place",
        spec=TableSyncSpec(
            target_table="Place",
            indexes=(
                Index("Place_slug_key", "(slug)", unique=True),
                Index("Place_geoid_key", "(geoid)", unique=True),
            ),
            fkeys=(ForeignKey("Place_parent_id_fkey", "parent_id", "Place"),),
        ),
        source_model="m_election_api__place",
        gate=QualityGate(cold_start_floor=40_000, min_id_overlap=_GRAPH_ID_OVERLAP),
    ),
    MartSync(
        group_id="district",
        spec=TableSyncSpec(
            target_table="District",
            indexes=(
                Index(
                    "District_state_l2_district_type_l2_district_name_key",
                    "(state, l2_district_type, l2_district_name)",
                    unique=True,
                ),
            ),
        ),
        source_model="m_election_api__district",
        gate=QualityGate(cold_start_floor=100_000, min_id_overlap=_GRAPH_ID_OVERLAP),
        partition_column="state",
    ),
    MartSync(
        group_id="issue",
        spec=TableSyncSpec(
            target_table="Issue",
            fkeys=(ForeignKey("Issue_parent_id_fkey", "parent_id", "Issue"),),
        ),
        source_model="m_election_api__issue",
        # The BR issue taxonomy is ~20 rows; the ratio gate does the real work.
        gate=QualityGate(cold_start_floor=10, min_id_overlap=_GRAPH_ID_OVERLAP),
    ),
    MartSync(
        group_id="person",
        spec=TableSyncSpec(
            target_table="Person",
            indexes=(
                Index("Person_slug_idx", "(slug)"),
                Index("Person_gp_api_user_id_idx", "(gp_api_user_id)"),
            ),
        ),
        source_model="m_election_api__person",
        partition_column="state",
        gate=QualityGate(cold_start_floor=200_000, min_id_overlap=_GRAPH_ID_OVERLAP),
    ),
    MartSync(
        group_id="person_merge",
        spec=TableSyncSpec(
            target_table="PersonMerge",
            # One row per retired person id. No FKs by design: retired_id names
            # a Person row that is gone, and surviving_id may itself retire
            # later. No parents for the same reason; the set-wise swap already
            # lands these rows in the same transaction as the Person delete.
            pk_columns=("retired_id",),
            indexes=(
                Index("PersonMerge_retired_at_idx", "(retired_at)"),
                Index("PersonMerge_surviving_id_idx", "(surviving_id)"),
            ),
        ),
        source_model="m_election_api__person_merge",
        # The first load carries every id retired since Person went live, so a
        # near-empty cold start means the mart came up empty. Retired ids are
        # held by gp-api once it drains the merge feed, hence the overlap floor.
        gate=QualityGate(cold_start_floor=1_000, min_id_overlap=_GRAPH_ID_OVERLAP),
    ),
    MartSync(
        group_id="position",
        spec=TableSyncSpec(
            target_table="Position",
            indexes=(Index("Position_br_position_id_key", "(br_position_id)", unique=True),),
            fkeys=(ForeignKey("Position_district_id_fkey", "district_id", "District"),),
        ),
        source_model="m_election_api__position",
        partition_column="state",
        gate=QualityGate(cold_start_floor=200_000, min_id_overlap=_GRAPH_ID_OVERLAP),
        parents=("district",),
    ),
    MartSync(
        group_id="race",
        spec=TableSyncSpec(
            target_table="Race",
            indexes=(
                Index("Race_br_hash_id_idx", "(br_hash_id)"),
                Index("Race_place_id_idx", "(place_id)"),
                Index("Race_position_id_idx", "(position_id)"),
                Index("Race_slug_idx", "(slug)"),
            ),
            fkeys=(
                ForeignKey("Race_place_id_fkey", "place_id", "Place"),
                ForeignKey("Race_position_id_fkey", "position_id", "Position"),
            ),
        ),
        source_model="m_election_api__race",
        # ~1M rows; one state at a time keeps each server-side result small.
        partition_column="state",
        gate=QualityGate(cold_start_floor=100_000, min_id_overlap=_GRAPH_ID_OVERLAP),
        parents=("place", "position"),
    ),
    MartSync(
        group_id="candidacy",
        spec=TableSyncSpec(
            target_table="Candidacy",
            indexes=(
                Index("Candidacy_slug_key", "(slug)", unique=True),
                Index("Candidacy_person_id_idx", "(person_id)"),
                Index("Candidacy_race_id_idx", "(race_id)"),
            ),
            fkeys=(
                ForeignKey("Candidacy_person_id_fkey", "person_id", "Person"),
                ForeignKey("Candidacy_race_id_fkey", "race_id", "Race"),
            ),
        ),
        source_model="m_election_api__candidacy",
        partition_column="state",
        gate=QualityGate(cold_start_floor=150_000, min_id_overlap=_GRAPH_ID_OVERLAP),
        parents=("person", "race"),
    ),
    MartSync(
        group_id="office_holder",
        spec=TableSyncSpec(
            target_table="OfficeHolder",
            indexes=(
                Index("OfficeHolder_person_id_idx", "(person_id)"),
                Index("OfficeHolder_position_id_idx", "(position_id)"),
            ),
            fkeys=(
                ForeignKey("OfficeHolder_person_id_fkey", "person_id", "Person", on_delete="CASCADE"),
                ForeignKey("OfficeHolder_position_id_fkey", "position_id", "Position"),
            ),
        ),
        source_model="m_election_api__office_holder",
        partition_column="state",
        gate=QualityGate(cold_start_floor=100_000, min_id_overlap=_GRAPH_ID_OVERLAP),
        parents=("person", "position"),
    ),
    MartSync(
        group_id="stance",
        spec=TableSyncSpec(
            target_table="Stance",
            indexes=(
                Index("Stance_candidacy_id_idx", "(candidacy_id)"),
                Index("Stance_issue_id_idx", "(issue_id)"),
            ),
            fkeys=(
                ForeignKey("Stance_issue_id_fkey", "issue_id", "Issue", on_delete="RESTRICT"),
                ForeignKey("Stance_candidacy_id_fkey", "candidacy_id", "Candidacy"),
            ),
        ),
        source_model="m_election_api__stance",
        partition_column="issue_id",
        gate=QualityGate(cold_start_floor=50_000, min_id_overlap=_GRAPH_ID_OVERLAP),
        parents=("issue", "candidacy"),
    ),
    MartSync(
        group_id="zip_to_position",
        spec=TableSyncSpec(
            target_table="ZipToPosition",
            indexes=(
                Index("ZipToPosition_zip_code_idx", "(zip_code)"),
                Index("ZipToPosition_position_id_idx", "(position_id)"),
                Index(
                    "ZipToPosition_zip_code_pct_districtzip_to_zip_idx",
                    "(zip_code, pct_districtzip_to_zip)",
                ),
                Index(
                    "ZipToPosition_zip_code_position_id_election_date_key",
                    "(zip_code, position_id, election_date) NULLS NOT DISTINCT",
                    unique=True,
                ),
            ),
            fkeys=(
                ForeignKey(
                    "ZipToPosition_position_id_fkey",
                    "position_id",
                    "Position",
                    on_delete="RESTRICT",
                ),
            ),
        ),
        source_model="m_election_api__zip_to_position",
        # Statewide coverage added ~260k rows; read one state at a time so each
        # server-side result set stays small as the mart grows.
        partition_column="state",
        # No id-overlap floor: nothing references ZipToPosition ids (PK only;
        # the API reads by zip/position), and this change re-mints them (the
        # mart now derives them from the natural key).
        gate=QualityGate(cold_start_floor=1_000),
        extra_checks=_ztp_extra_checks,
        parents=("position",),
    ),
    MartSync(
        group_id="district_top_issues",
        spec=TableSyncSpec(
            target_table="DistrictTopIssue",
            indexes=(Index("DistrictTopIssue_district_id_issue_key", "(district_id, issue)", unique=True),),
            fkeys=(
                ForeignKey(
                    "DistrictTopIssue_district_id_fkey",
                    "district_id",
                    "District",
                    on_delete="RESTRICT",
                ),
            ),
        ),
        source_model="m_election_api__district_top_issues",
        # ~5.1M rows; read one issue at a time (~68 partitions) so no single
        # server-side result set holds the whole mart.
        partition_column="issue",
        gate=QualityGate(
            cold_start_floor=100_000,
            # The mart's LEFT JOIN to haystaq_issue_tags only emits NULL flags
            # on drift; belt-and-suspenders over the dbt-side tests.
            not_null_columns=("is_local", "is_regional", "is_state", "is_federal"),
        ),
        parents=("district",),
    ),
    MartSync(
        group_id="elected_official_support",
        spec=TableSyncSpec(
            target_table="Elected_Office_Support",
            # elected_office_id is the gp-api elected_office instance; it is
            # not an enforced FK (elected_office lives in gp-api, not the
            # Election API), so the table has only a primary key.
            pk_columns=("elected_office_id",),
        ),
        source_model="m_election_api__elected_official_support",
        # ~1.1k rows; coverage is intentionally low (the support score needs
        # an election vote tally). The ratio gate does the real work; the PK
        # added in build_indexes enforces elected_office_id unique + non-null.
        gate=QualityGate(cold_start_floor=500),
    ),
    MartSync(
        group_id="projected_turnout",
        spec=TableSyncSpec(
            target_table="Projected_Turnout",
            indexes=(
                Index(
                    "Projected_Turnout_district_id_election_year_idx",
                    "(district_id, election_year)",
                ),
            ),
            fkeys=(
                ForeignKey(
                    "Projected_Turnout_district_id_fkey",
                    "district_id",
                    "District",
                    on_delete="RESTRICT",
                ),
            ),
        ),
        source_model="m_election_api__projected_turnout",
        partition_column="election_year",
        # No id-overlap floor: rows legitimately re-key on model-version
        # supersessions.
        gate=QualityGate(
            cold_start_floor=100_000,
            not_null_columns=("district_id", "election_year", "election_code"),
        ),
        extra_checks=_pt_extra_checks,
        parents=("district",),
    ),
    MartSync(
        group_id="district_voter_density",
        spec=TableSyncSpec(
            # Prisma model DistrictVoterDensity, @@map'd to this table name.
            target_table="District_Voter_Density",
            # The mart grain.
            pk_columns=("district_id", "resolution", "h3_index"),
            indexes=(
                Index(
                    "District_Voter_Density_district_id_resolution_idx",
                    "(district_id, resolution)",
                ),
            ),
            fkeys=(
                ForeignKey(
                    "District_Voter_Density_district_id_fkey",
                    "district_id",
                    "District",
                    on_delete="RESTRICT",
                    # These marts rebuild monthly while District rebuilds
                    # nightly, so a district an L2 rename dropped is a stale
                    # row, not a bad one. Failing here would take the whole
                    # swap set down, not just density.
                    on_missing_parent="skip",
                ),
            ),
        ),
        source_model="m_people_api__district_voter_density",
        # ~59.3M rows, the largest table in the set by an order of magnitude;
        # read one state at a time so no single server-side result set holds
        # the whole mart. Unpartitioned is what OOM-kills these tasks.
        partition_column="state",
        # No id-overlap floor: the key is composite and natural, with no minted
        # id an external consumer could hold.
        gate=QualityGate(
            cold_start_floor=40_000_000,
            not_null_columns=("lat", "lng", "voter_count"),
        ),
        extra_checks=_dvd_extra_checks,
        parents=("district",),
    ),
    MartSync(
        group_id="district_voter_density_meta",
        spec=TableSyncSpec(
            # Prisma model DistrictVoterDensityMeta, @@map'd to this table name.
            target_table="District_Voter_Density_Meta",
            # One row per district per published resolution.
            pk_columns=("district_id", "resolution"),
            fkeys=(
                ForeignKey(
                    "District_Voter_Density_Meta_district_id_fkey",
                    "district_id",
                    "District",
                    on_delete="RESTRICT",
                    on_missing_parent="skip",
                ),
            ),
        ),
        source_model="m_people_api__district_voter_density_meta",
        # ~512k rows across four resolutions; small enough to read in one pass.
        gate=QualityGate(
            cold_start_floor=400_000,
            # coverage drives the app's resolution choice; a NULL there hides
            # the map for that district.
            not_null_columns=("coverage", "total_voters"),
        ),
        parents=("district",),
    ),
)


TABLES_BY_GROUP: dict[str, MartSync] = {t.group_id: t for t in TABLES}
