"""Tests for the one-step election sync CLI the in-VPC container runs."""

from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from include.custom_functions import election_api_steps as steps
from include.custom_functions.election_api_tables import TABLES, TABLES_BY_GROUP


@pytest.fixture(autouse=True)
def staging_ready(monkeypatch):
    """Every staging table has its PK unless a test says otherwise."""
    monkeypatch.setattr(steps, "assert_staging_ready_for_swap", lambda conn, specs: None)


@pytest.fixture(autouse=True)
def matching_fingerprint(monkeypatch):
    """As the DAG sets it: the same code on both sides."""
    monkeypatch.setenv(steps.FINGERPRINT_ENV, steps.code_fingerprint())


@pytest.fixture
def pg(monkeypatch):
    """Stub the Postgres connection; closing it writes to stdout, the worst case
    for the last-line contract."""
    conn = MagicMock(name="conn")
    opened = []

    @contextmanager
    def fake_open_pg():
        opened.append(conn)
        try:
            yield conn
        finally:
            print("PostgreSQL connection closed", flush=True)

    monkeypatch.setattr(steps, "open_pg", fake_open_pg)
    conn.opened = opened
    return conn


@pytest.fixture
def variables(monkeypatch):
    """Airflow Variables as the container sees them. Stubbed, not read from the
    environment, because another test module replaces `airflow` in sys.modules."""
    values: dict[str, str] = {}

    def get(key, default=None):
        return values.get(key, default)

    monkeypatch.setattr(steps, "Variable", MagicMock(get=get))
    return values


def _last_line(capsys) -> str:
    """The step's result: the value of its last RESULT line on stdout."""
    lines = [ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("RESULT ")]
    assert lines, "the step printed no RESULT line"
    return lines[-1].removeprefix("RESULT ")


def test_load_staging_prints_the_loaded_count_last(pg, variables, monkeypatch, capsys):
    monkeypatch.setattr(steps, "staging_columns", lambda conn, spec: ["id", "name"])
    monkeypatch.setattr(steps, "bulk_insert_from_databricks", MagicMock(return_value=1234))
    variables["databricks_catalog"] = "cat"

    assert steps.main(["load-staging", "--table", "district"]) == 0
    assert _last_line(capsys) == "1234"
    query = steps.bulk_insert_from_databricks.call_args.kwargs["source_query"]
    assert "FROM `cat`.`dbt`." in query


def test_load_staging_reads_the_source_schema_override(pg, variables, monkeypatch, capsys):
    monkeypatch.setattr(steps, "staging_columns", lambda conn, spec: ["id"])
    monkeypatch.setattr(steps, "bulk_insert_from_databricks", MagicMock(return_value=1))
    variables.update(databricks_catalog="cat", election_api_source_schema="dbt_dev")

    steps.main(["load-staging", "--table", "district"])
    query = steps.bulk_insert_from_databricks.call_args.kwargs["source_query"]
    assert "FROM `cat`.`dbt_dev`." in query


def test_build_indexes_passes_the_count_and_prints_what_remains(pg, monkeypatch, capsys):
    apply = MagicMock(return_value=1200)
    monkeypatch.setattr(steps, "apply_constraints", apply)

    assert steps.main(["build-indexes-and-fk", "--table", "district", "--count", "1234"]) == 0
    assert apply.call_args.args[2] == 1234
    assert apply.call_args.args[1] is TABLES_BY_GROUP["district"].spec
    assert _last_line(capsys) == "1200"


def test_quality_checks_runs_the_extra_checks(pg, variables, monkeypatch, capsys):
    table = next(t for t in TABLES if t.extra_checks is not None)
    run = MagicMock()
    extra = MagicMock()
    monkeypatch.setattr(steps, "run_quality_checks", run)
    monkeypatch.setitem(
        steps.TABLES_BY_GROUP,
        table.group_id,
        type(table)(**{**table.__dict__, "extra_checks": extra}),
    )

    assert steps.main(["quality-checks", "--table", table.group_id, "--count", "900"]) == 0
    assert run.call_args.args[3] == 900
    assert extra.call_args.args[2] == 900
    assert _last_line(capsys) == "ok"


@pytest.mark.parametrize("bad", ["None", "", "12.5", "abc"])
def test_count_that_is_not_a_number_fails(pg, bad):
    with pytest.raises(SystemExit) as exc:
        steps.main(["build-indexes-and-fk", "--table", "district", "--count", bad])
    assert exc.value.code != 0
    assert pg.opened == []


def test_count_is_required_where_a_step_consumes_one(pg):
    with pytest.raises(SystemExit) as exc:
        steps.main(["quality-checks", "--table", "district"])
    assert exc.value.code != 0
    assert pg.opened == []


def test_unknown_table_fails(pg):
    with pytest.raises(SystemExit) as exc:
        steps.main(["build-staging", "--table", "nope"])
    assert exc.value.code != 0


def test_table_required_for_table_steps(pg):
    with pytest.raises(SystemExit) as exc:
        steps.main(["build-staging"])
    assert exc.value.code != 0


def test_swap_runs_every_spec_in_table_order(pg, monkeypatch, capsys):
    swap = MagicMock()
    monkeypatch.setattr(steps, "swap_staging_into_target", swap)

    assert steps.main(["swap"]) == 0
    assert swap.call_args.args[1] == [t.spec for t in TABLES]
    assert _last_line(capsys) == "ok"


def test_drop_old_runs_every_spec(pg, monkeypatch, capsys):
    drop = MagicMock()
    monkeypatch.setattr(steps, "drop_old_tables", drop)

    assert steps.main(["drop-old"]) == 0
    assert drop.call_args.args[1] == [t.spec for t in TABLES]


def test_open_pg_connects_directly(monkeypatch):
    """Inside the VPC there is no bastion to tunnel through."""
    seen = {}

    @contextmanager
    def fake(bastion_conn_id, pg_conn_id):
        seen.update(bastion=bastion_conn_id, pg=pg_conn_id)
        yield MagicMock()

    monkeypatch.setattr(steps, "get_postgres_via_ssh", fake)
    with steps.open_pg():
        pass
    assert seen == {"bastion": None, "pg": "election_api_db"}


def test_logs_and_the_result_share_one_stream():
    """awslogs reads stdout and stderr on separate pipes with no relative order,
    and the operator takes the newest line as the result. Run as the container
    does, a step must write nothing to stderr, so the result's place as the
    last line is decided by write order alone."""
    import subprocess
    import sys

    probe = (
        "import logging, sys\n"
        "from include.custom_functions import election_api_steps as s\n"
        "s.configure_logging()\n"
        "logging.getLogger('airflow.task').info('PostgreSQL connection closed')\n"
        "print('1234', flush=True)\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", probe],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stderr == ""
    assert result.stdout.strip().splitlines()[-1] == "1234"


def test_fingerprint_is_the_image_digest():
    from include.vpc_jobs.image_tag import image_tag

    assert steps.code_fingerprint() == image_tag()


def test_a_step_refuses_to_run_code_the_dag_did_not_gate(pg, monkeypatch):
    """The DAG (Astro's copy) and the step (the pinned image's copy) deploy
    separately. A step whose code differs from the DAG's must not run."""
    monkeypatch.setenv(steps.FINGERPRINT_ENV, "0" * 64)
    with pytest.raises(SystemExit) as exc:
        steps.main(["swap"])
    assert "not be pushed yet" in str(exc.value.code)
    assert pg.opened == []


def test_a_matching_fingerprint_runs(pg, monkeypatch, capsys):
    monkeypatch.setenv(steps.FINGERPRINT_ENV, steps.code_fingerprint())
    monkeypatch.setattr(steps, "swap_staging_into_target", MagicMock())
    assert steps.main(["swap"]) == 0


def test_a_missing_fingerprint_refuses_to_run(pg, monkeypatch):
    monkeypatch.delenv(steps.FINGERPRINT_ENV, raising=False)
    with pytest.raises(SystemExit):
        steps.main(["swap"])
    assert pg.opened == []


def test_the_result_is_printed_with_its_marker(pg, monkeypatch, capsys):
    monkeypatch.setattr(steps, "swap_staging_into_target", MagicMock())
    steps.main(["swap"])
    assert "RESULT ok" in capsys.readouterr().out.splitlines()


# --- the one-time id-overlap override -------------------------------------


@pytest.fixture
def gate_calls(pg, monkeypatch):
    calls = []

    def fake_run(conn, spec, gate, count, skip_id_overlap=False):
        calls.append({"table": spec.target_table, "skip_id_overlap": skip_id_overlap})

    monkeypatch.setattr(steps, "run_quality_checks", fake_run)
    return calls


def _quality(table, *extra):
    steps.main(["quality-checks", "--table", table, "--count", "570566", *extra])


def test_the_id_overlap_runs_unless_this_run_was_named(gate_calls, variables, monkeypatch):
    monkeypatch.setenv(steps.RUN_ID_ENV, "manual__2026-12-15")
    _quality("person")
    assert gate_calls == [{"table": "Person", "skip_id_overlap": False}]


def test_the_named_run_skips_only_the_named_tables_overlap(gate_calls, variables, monkeypatch):
    variables[steps.OVERRIDE_VARIABLE] = '{"run_id": "manual__2026-12-15", "tables": ["person"]}'
    monkeypatch.setenv(steps.RUN_ID_ENV, "manual__2026-12-15")
    _quality("person")
    _quality("district")
    assert gate_calls == [
        {"table": "Person", "skip_id_overlap": True},
        {"table": "District", "skip_id_overlap": False},
    ]


def test_any_other_run_ignores_a_stale_override(gate_calls, variables, monkeypatch):
    """Left set by mistake, the override must not reach the next nightly run."""
    variables[steps.OVERRIDE_VARIABLE] = '{"run_id": "manual__2026-12-15", "tables": ["person"]}'
    monkeypatch.setenv(steps.RUN_ID_ENV, "scheduled__2026-12-16T22:00:00+00:00")
    _quality("person")
    assert gate_calls == [{"table": "Person", "skip_id_overlap": False}]


@pytest.mark.parametrize(
    "value",
    ["not json", '{"tables": ["person"]}', '{"run_id": "manual__x"}', '{"run_id": "", "tables": ["person"]}'],
)
def test_a_malformed_override_fails_the_step(gate_calls, variables, monkeypatch, value):
    variables[steps.OVERRIDE_VARIABLE] = value
    monkeypatch.setenv(steps.RUN_ID_ENV, "manual__x")
    with pytest.raises(SystemExit):
        _quality("person")
    assert gate_calls == []


def test_an_override_naming_an_unknown_table_fails_the_step(gate_calls, variables, monkeypatch):
    variables[steps.OVERRIDE_VARIABLE] = '{"run_id": "manual__x", "tables": ["persn"]}'
    monkeypatch.setenv(steps.RUN_ID_ENV, "manual__x")
    with pytest.raises(SystemExit):
        _quality("person")


def test_swap_checks_every_staging_table_is_ready_first(pg, monkeypatch, capsys):
    order = []
    monkeypatch.setattr(steps, "assert_staging_ready_for_swap", lambda conn, specs: order.append("ready"))
    monkeypatch.setattr(steps, "swap_staging_into_target", lambda conn, specs: order.append("swap"))
    assert steps.main(["swap"]) == 0
    assert order == ["ready", "swap"]


def test_swap_does_not_start_when_a_table_is_not_ready(pg, monkeypatch):
    def not_ready(conn, specs):
        raise ValueError("staging not ready for the swap: Candidacy")

    swap = MagicMock()
    monkeypatch.setattr(steps, "assert_staging_ready_for_swap", not_ready)
    monkeypatch.setattr(steps, "swap_staging_into_target", swap)
    with pytest.raises(ValueError, match="Candidacy"):
        steps.main(["swap"])
    swap.assert_not_called()
