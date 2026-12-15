"""Tests for election-api sync utilities (bulk insert and quality gates)."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import pytest
from include.custom_functions import election_api_utils
from include.custom_functions.election_api_utils import (
    ForeignKey,
    QualityGate,
    TableSyncSpec,
    apply_constraints,
    bulk_insert_from_databricks,
    check_counts,
    check_id_overlap,
    check_nulls,
    run_quality_checks,
)


def _spec():
    return SimpleNamespace(staging_schema="staging", new_table="ZipToPosition_new")


class TestQualityGates:
    """Pure pre-swap gate logic (the swap is destructive; these fail it closed)."""

    GATE = QualityGate(cold_start_floor=100_000)

    def test_counts_pass_on_healthy_ratio(self):
        check_counts(950_000, 1_000_000, self.GATE, "Race")

    def test_counts_refuse_coverage_collapse(self):
        with pytest.raises(ValueError, match="ratio"):
            check_counts(400_000, 1_000_000, self.GATE, "Race")

    def test_counts_boundary_ratio_passes(self):
        check_counts(500_000, 1_000_000, self.GATE, "Race")

    def test_counts_cold_start_floor(self):
        with pytest.raises(ValueError, match="cold-start"):
            check_counts(99_999, 0, self.GATE, "Race")
        check_counts(100_000, 0, self.GATE, "Race")

    def test_id_overlap_refuses_wholesale_rekey(self):
        gate = QualityGate(cold_start_floor=100_000, min_id_overlap=0.90)
        check_id_overlap(900, 1_000, gate, "Person")  # exactly at the floor passes
        with pytest.raises(ValueError, match="re-key"):
            check_id_overlap(899, 1_000, gate, "Person")

    def test_id_overlap_skipped_where_ids_re_mint(self):
        """ZipToPosition and Projected_Turnout declare no floor because their
        ids legitimately re-mint, so even zero overlap must pass. A floor added
        there would refuse every run."""
        check_id_overlap(0, 1_000, QualityGate(cold_start_floor=1_000), "ZipToPosition")

    def test_nulls_refuse_when_probe_finds_any(self):
        gate = QualityGate(cold_start_floor=100_000, not_null_columns=("is_local",))
        check_nulls(0, gate, "DistrictTopIssue")
        with pytest.raises(ValueError, match="is_local"):
            check_nulls(1, gate, "DistrictTopIssue")


class TestCompositePrimaryKey:
    """The density tables key on (district_id, resolution, h3_index) and
    (district_id, resolution); every other synced table keys on a single id."""

    def test_single_column_pk_ddl_unchanged(self):
        (pk_ddl,) = TableSyncSpec(target_table="Race").constraint_ddl()
        assert 'PRIMARY KEY ("id")' in pk_ddl

    def test_composite_pk_emits_every_column_in_key_order(self):
        spec = TableSyncSpec(
            target_table="District_Voter_Density",
            pk_columns=("district_id", "resolution", "h3_index"),
        )
        (pk_ddl,) = spec.constraint_ddl()
        assert 'PRIMARY KEY ("district_id", "resolution", "h3_index")' in pk_ddl

    def test_id_overlap_join_uses_every_pk_column(self):
        """Joining on only the first column would overcount overlap on a key
        whose first column repeats."""
        spec = TableSyncSpec(
            target_table="District_Voter_Density",
            pk_columns=("district_id", "resolution", "h3_index"),
        )
        cur = MagicMock()
        # to_regclass -> exists, COUNT(*) -> prior rows, then the overlap count.
        cur.fetchone.side_effect = [("live",), (1_000,), (1_000,)]
        conn = MagicMock()
        conn.cursor.return_value = cur

        run_quality_checks(
            conn,
            spec,
            QualityGate(cold_start_floor=10, min_id_overlap=0.90),
            1_000,
        )

        overlap_sql = cur.execute.call_args.args[0]
        for column in ("district_id", "resolution", "h3_index"):
            assert f'live."{column}" = stg."{column}"' in overlap_sql


class TestPruneMissingParents:
    """`on_missing_parent="skip"` exists so a stale child vintage cannot fail
    the FK add and take the whole swap set down. What it must not do is hide
    how much it removed."""

    def _spec(self, share=0.01):
        return TableSyncSpec(
            target_table="District_Voter_Density",
            pk_columns=("district_id", "resolution", "h3_index"),
            fkeys=(
                ForeignKey(
                    "District_Voter_Density_district_id_fkey",
                    "district_id",
                    "District",
                    on_missing_parent="skip",
                    max_missing_share=share,
                ),
            ),
        )

    def _conn(self, rowcounts):
        cur = MagicMock()
        cur.rowcount = 0
        counts = iter(rowcounts)
        # A fresh staging table: the re-run check finds no PK yet.
        cur.fetchone.return_value = (False,)

        def execute(stmt, params=None):
            if params is not None:  # the re-run check's catalog query
                return
            cur.rowcount = next(counts, 0)

        cur.execute.side_effect = execute
        conn = MagicMock()
        conn.cursor.return_value = cur
        return conn

    def test_the_gate_is_given_the_count_that_survived_the_prune(self):
        """quality_checks reads this, not the load's XCom. Handed the pre-prune
        count it compares 59.3M against a prior 59.3M and passes while the
        table it is about to publish holds far fewer rows."""
        # prune deletes 300k, then the PK and FK statements report 0.
        staged = apply_constraints(self._conn([300_000, 0, 0]), self._spec(), 59_300_000)
        assert staged == 59_000_000

    def test_a_wholesale_prune_refuses_the_swap(self):
        """The degenerate case is a re-keyed mart: every parent lookup misses,
        the prune empties the table, and every other gate reads zero rows as
        zero problems."""
        with pytest.raises(ValueError, match="have no District"):
            apply_constraints(self._conn([59_300_000, 0, 0]), self._spec(), 59_300_000)

    def test_a_handful_of_late_districts_pass(self):
        with pytest.raises(ValueError):
            apply_constraints(self._conn([600_000, 0, 0]), self._spec(), 59_300_000)
        assert apply_constraints(self._conn([500_000, 0, 0]), self._spec(), 59_300_000)

    def test_the_prune_leaves_rows_whose_fk_column_is_null(self):
        """NOT EXISTS is true for a NULL column, so an unguarded predicate
        deletes every unparented row. Harmless where the FK column is in the
        PK, but `skip` on a nullable FK would delete every root row."""
        (delete_sql, *_) = self._spec().constraint_ddl()
        assert delete_sql.startswith("DELETE FROM")
        assert 'stg."district_id" IS NOT NULL' in delete_sql

    def test_an_unrecognised_policy_is_rejected_at_declaration(self):
        """Silently degrading to "fail" produces exactly the swap-wide outage
        the flag exists to prevent."""
        with pytest.raises(ValueError, match="on_missing_parent"):
            ForeignKey("x_fkey", "x_id", "X", on_missing_parent="SKIP")


def _gen(batches):
    """A real generator (supports .close(), which the loader calls)."""

    def g():
        yield from batches

    return g()


class TestBulkInsert:
    """bulk_insert routes partitioned reads through read_databricks_partitioned
    (single connection, bounded memory) and preserves single-commit
    retry-safety."""

    def test_no_partition_reads_whole_table_once(self):
        """Without partition_column, the source query is read via read_databricks_table."""
        conn = MagicMock()
        conn.cursor.return_value = MagicMock()

        with (
            patch.object(
                election_api_utils,
                "read_databricks_table",
                return_value=(["a"], _gen([[(1,), (2,)]])),
            ) as mock_read,
            patch.object(election_api_utils.psycopg2.extras, "execute_values") as ev,
        ):
            total = bulk_insert_from_databricks(conn, _spec(), "SELECT a FROM t", ["a"])

        assert total == 2
        mock_read.assert_called_once()
        assert ev.call_count == 1
        conn.commit.assert_called_once()

    def test_partition_uses_partitioned_reader(self):
        """With partition_column, batches come from read_databricks_partitioned and
        all are inserted under a single end-of-load commit."""
        conn = MagicMock()
        conn.cursor.return_value = MagicMock()

        with (
            patch.object(
                election_api_utils,
                "read_databricks_partitioned",
                return_value=_gen([[(1,)], [(2,), (3,)]]),
            ) as mock_part,
            patch.object(election_api_utils, "read_databricks_table") as mock_whole,
            patch.object(election_api_utils.psycopg2.extras, "execute_values"),
        ):
            total = bulk_insert_from_databricks(
                conn,
                _spec(),
                "SELECT a, state FROM t",
                ["a"],
                partition_column="state",
            )

        assert total == 3
        mock_part.assert_called_once()
        assert mock_part.call_args.args[1] == "state"
        mock_whole.assert_not_called()  # partitioned path does not read the whole table
        conn.commit.assert_called_once()

    def test_a_rerun_load_empties_staging_first_in_the_same_transaction(self):
        """A load whose commit Airflow never recorded (a cut-off, a retry, a
        hand clear) runs again; it must replace the rows, not append a second
        copy, and the emptying must commit only with the inserts."""
        conn = MagicMock()
        cur = MagicMock()
        conn.cursor.return_value = cur
        order = []
        cur.execute.side_effect = lambda sql, *a: order.append(("execute", sql))
        conn.commit.side_effect = lambda: order.append(("commit", None))

        def ev(c, sql, rows, page_size):
            order.append(("insert", None))

        with (
            patch.object(
                election_api_utils,
                "read_databricks_table",
                return_value=(["a"], _gen([[(1,), (2,)]])),
            ),
            patch.object(election_api_utils.psycopg2.extras, "execute_values", side_effect=ev),
        ):
            bulk_insert_from_databricks(conn, _spec(), "SELECT a FROM t", ["a"])

        kinds = [k for k, _ in order]
        assert kinds == ["execute", "insert", "commit"]
        assert order[0][1].startswith("TRUNCATE ") and "_new" in order[0][1]

    def test_load_failure_rolls_back(self):
        """A mid-load error rolls the staging transaction back and does not commit."""
        conn = MagicMock()
        conn.cursor.return_value = MagicMock()

        with (
            patch.object(
                election_api_utils,
                "read_databricks_table",
                return_value=(["a"], _gen([[(1,)]])),
            ),
            patch.object(
                election_api_utils.psycopg2.extras,
                "execute_values",
                side_effect=RuntimeError("boom"),
            ),
            pytest.raises(RuntimeError, match="boom"),
        ):
            bulk_insert_from_databricks(conn, _spec(), "SELECT a FROM t", ["a"])

        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()

    def test_numpy_arrays_from_arrow_reads_become_python_lists(self):
        """The arrow-backed Databricks connector returns ARRAY columns as
        numpy arrays whose elements are numpy scalars; psycopg2 can only
        adapt Python lists of native values, so the loader must normalize
        every value before execute_values sees it."""
        conn = MagicMock()
        conn.cursor.return_value = MagicMock()
        batch = [(1, np.array([2, 4], dtype=np.int64), np.array(["Mayor", "Clerk"]))]

        with (
            patch.object(
                election_api_utils,
                "read_databricks_table",
                return_value=(["id", "frequency", "position_names"], _gen([batch])),
            ),
            patch.object(election_api_utils.psycopg2.extras, "execute_values") as ev,
        ):
            total = bulk_insert_from_databricks(
                conn,
                _spec(),
                "SELECT id, frequency, position_names FROM t",
                ["id", "frequency", "position_names"],
            )

        assert total == 1
        (row,) = ev.call_args.args[2]
        assert type(row[1]) is list
        assert type(row[2]) is list
        assert row[1] == [2, 4]
        assert row[2] == ["Mayor", "Clerk"]
        assert all(type(v) is int for v in row[1])
        assert all(type(v) is str for v in row[2])

    def test_object_dtype_arrays_and_null_arrays_normalize(self):
        """Object-dtype arrays (numpy's shape for mixed/null-bearing lists)
        keep numpy scalars inside — .tolist() alone would pass them through.
        Whole-NULL arrays arrive as None and must survive as SQL NULL; empty
        arrays stay empty lists. All shapes the mart schema permits."""
        conn = MagicMock()
        conn.cursor.return_value = MagicMock()
        batch = [
            (1, np.array([np.int64(2), None], dtype=object), None),
            (2, np.array([], dtype=np.int64), np.array(["Mayor"])),
        ]

        with (
            patch.object(
                election_api_utils,
                "read_databricks_partitioned",
                return_value=_gen([batch]),
            ),
            patch.object(election_api_utils.psycopg2.extras, "execute_values") as ev,
        ):
            total = bulk_insert_from_databricks(
                conn,
                _spec(),
                "SELECT id, frequency, position_names FROM t",
                ["id", "frequency", "position_names"],
                partition_column="state",
            )

        assert total == 2
        row1, row2 = ev.call_args.args[2]
        assert row1[1] == [2, None]
        assert type(row1[1][0]) is int
        assert row1[2] is None
        assert row2[1] == []
        assert row2[2] == ["Mayor"]


class TestSkipIdOverlap:
    """The overlap query is skipped only when asked; the other gates still run."""

    def _conn(self, prior=607966):
        cur = MagicMock()
        cur.fetchone.side_effect = [(0,)]
        conn = MagicMock()
        conn.cursor.return_value = cur
        return conn, cur

    def test_skip_runs_counts_and_nulls_but_not_the_overlap_join(self, monkeypatch):
        from include.custom_functions import election_api_utils as u

        monkeypatch.setattr(u, "prior_live_state", lambda cur, spec: (True, 607966))
        conn, cur = self._conn()
        gate = u.QualityGate(cold_start_floor=1, min_id_overlap=0.9, not_null_columns=("id",))
        spec = u.TableSyncSpec(target_table="Person")
        u.run_quality_checks(conn, spec, gate, 570566, skip_id_overlap=True)
        sql = " ".join(str(c.args[0]) for c in cur.execute.call_args_list)
        assert " JOIN " not in sql
        assert "IS NULL" in sql

    def test_without_skip_the_overlap_gate_still_refuses(self, monkeypatch):
        from include.custom_functions import election_api_utils as u

        monkeypatch.setattr(u, "prior_live_state", lambda cur, spec: (True, 607966))
        cur = MagicMock()
        cur.fetchone.side_effect = [(479238,)]
        conn = MagicMock()
        conn.cursor.return_value = cur
        gate = u.QualityGate(cold_start_floor=1, min_id_overlap=0.9)
        with pytest.raises(ValueError, match="staged id overlap 479238/607966"):
            u.run_quality_checks(conn, u.TableSyncSpec(target_table="Person"), gate, 570566)


class TestRerunSafeConstraints:
    """A re-run after a committed constraint build (a lost result, a resumed
    run) must not try to add the primary key a second time."""

    def _conn(self, fetches):
        cur = MagicMock()
        cur.fetchone.side_effect = fetches
        cur.rowcount = 0
        conn = MagicMock()
        conn.cursor.return_value = cur
        return conn, cur

    def test_an_already_built_table_returns_its_rows_and_runs_no_ddl(self):
        from include.custom_functions import election_api_utils as u

        conn, cur = self._conn([(True,), (610025,)])
        spec = u.TableSyncSpec(target_table="OfficeHolder")
        assert u.apply_constraints(conn, spec, 610025) == 610025
        sql = " ".join(str(c.args[0]) for c in cur.execute.call_args_list)
        assert "ADD CONSTRAINT" not in sql and "DELETE FROM" not in sql and "CREATE " not in sql

    def test_the_count_is_the_tables_not_the_one_passed_in(self):
        """A committed prune already removed rows; the gate must weigh what is there."""
        from include.custom_functions import election_api_utils as u

        conn, _ = self._conn([(True,), (608000,)])
        spec = u.TableSyncSpec(target_table="OfficeHolder")
        assert u.apply_constraints(conn, spec, 610025) == 608000

    def test_a_fresh_table_still_gets_its_constraints(self):
        from include.custom_functions import election_api_utils as u

        conn, cur = self._conn([(False,)])
        spec = u.TableSyncSpec(target_table="OfficeHolder")
        u.apply_constraints(conn, spec, 610025)
        sql = " ".join(str(c.args[0]) for c in cur.execute.call_args_list)
        assert 'ADD CONSTRAINT "OfficeHolder_new_pkey" PRIMARY KEY' in sql


class TestStagingReadyForSwap:
    """Before the swap renames anything, every staging table must exist and
    carry its PK; otherwise fail naming the tables, not on a rename halfway."""

    def _conn(self, present):
        cur = MagicMock()
        cur.fetchall.return_value = [(name,) for name in present]
        conn = MagicMock()
        conn.cursor.return_value = cur
        return conn

    def test_all_ready_passes(self):
        from include.custom_functions import election_api_utils as u

        specs = [u.TableSyncSpec(target_table=t) for t in ("Race", "Candidacy")]
        u.assert_staging_ready_for_swap(self._conn(["Race_new", "Candidacy_new"]), specs)

    def test_a_table_without_its_pk_is_named(self):
        from include.custom_functions import election_api_utils as u

        specs = [u.TableSyncSpec(target_table=t) for t in ("Race", "Candidacy", "Stance")]
        with pytest.raises(ValueError) as exc:
            u.assert_staging_ready_for_swap(self._conn(["Race_new"]), specs)
        assert "Candidacy" in str(exc.value) and "Stance" in str(exc.value)
        assert "build_indexes_and_fk" in str(exc.value)
