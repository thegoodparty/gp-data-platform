"""Each test names the bug in promote_models.py that would make it fail."""

from __future__ import annotations

import promote_models as pm
import pytest
from fake_registry import FakeRegistry, Model, Version

TARGET = "goodparty_data_catalog.model_predictions"
SANDBOX = "goodparty_data_catalog.sandbox"


def entry(name: str, source: str, version: int, alias: str = "production") -> pm.Entry:
    return pm.Entry(name=f"{TARGET}.{name}", source=source, version=version, alias=alias)


def in_place(name: str, version: int) -> pm.Entry:
    return entry(name, f"{TARGET}.{name}", version)


def test_in_place_entry_moves_the_alias():
    """A stale alias left pointing at the old version would fail this."""
    registry = FakeRegistry(
        {
            f"{TARGET}.turnout": Model(
                f"{TARGET}.turnout",
                versions={"1": Version("1"), "2": Version("2")},
                aliases={"production": "1"},
            )
        }
    )
    pm.run([in_place("turnout", 2)], registry, dry_run=False)
    assert registry.models[f"{TARGET}.turnout"].aliases["production"] == "2"
    assert [w for w in registry.writes if w[0] == "copy_model_version"] == []


def test_already_copied_version_is_realiased_not_copied_again():
    """Copying a second time on every run would fail this: a re-run must not add a version."""
    source_uri = f"models:/{SANDBOX}.viability/4"
    registry = FakeRegistry(
        {
            f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability", versions={"4": Version("4")}),
            f"{TARGET}.viability": Model(
                f"{TARGET}.viability",
                versions={"1": Version("1"), "2": Version("2", {pm.PROMOTED_FROM: source_uri})},
            ),
        }
    )
    pm.run([entry("viability", f"{SANDBOX}.viability", 4)], registry, dry_run=False)
    assert registry.models[f"{TARGET}.viability"].aliases["production"] == "2"
    assert [w for w in registry.writes if w[0] == "copy_model_version"] == []


def test_fresh_copy_carries_model_and_version_tags():
    """Dropping the source tags would fail this; the turnout scorers fail without them."""
    version_tags = {"lightgbm_version": "4.3.0", "prediction_interval_params": '{"q25": -1, "q95": 1}'}
    registry = FakeRegistry(
        {
            f"{SANDBOX}.viability": Model(
                f"{SANDBOX}.viability",
                tags={"model_family": "precinct_level_lgbm"},
                versions={"4": Version("4", version_tags)},
            )
        }
    )
    pm.run([entry("viability", f"{SANDBOX}.viability", 4)], registry, dry_run=False)

    copied = registry.models[f"{TARGET}.viability"]
    assert copied.tags == {"model_family": "precinct_level_lgbm"}
    assert copied.versions["1"].tags == {**version_tags, pm.PROMOTED_FROM: f"models:/{SANDBOX}.viability/4"}
    assert copied.aliases["production"] == "1"


def test_dry_run_reports_the_plan_and_writes_nothing(capsys):
    """Any write during a dry run would fail this."""
    registry = FakeRegistry(
        {
            f"{TARGET}.turnout": Model(
                f"{TARGET}.turnout",
                versions={"1": Version("1"), "2": Version("2")},
                aliases={"production": "1"},
            )
        }
    )
    pm.run([in_place("turnout", 2)], registry, dry_run=True)
    assert registry.writes == []
    assert "dry run, nothing written: 1 alias, 0 copy, 0 no-op" in capsys.readouterr().out


def test_bad_manifest_fails_before_the_registry_is_opened(tmp_path, monkeypatch):
    """Validating after building the client, or after the first write, would fail this."""
    manifest = tmp_path / "models.yaml"
    manifest.write_text(
        f"models:\n"
        f"  - name: {TARGET}.turnout\n"
        f"    source: {TARGET}.turnout\n"
        f"    version: '2'\n"
        f"    alias: production\n",
        encoding="utf-8",
    )

    def explode(*args, **kwargs):
        raise AssertionError("registry opened before the manifest was validated")

    monkeypatch.setattr(pm.mlflow, "MlflowClient", explode)
    assert pm.main(["--manifest", str(manifest)]) == 2


def test_second_run_is_a_noop():
    """A run that keeps writing would fail this."""
    registry = FakeRegistry(
        {
            f"{TARGET}.turnout": Model(
                f"{TARGET}.turnout", versions={"1": Version("1")}, aliases={"production": "1"}
            )
        }
    )
    entries = [in_place("turnout", 1)]
    pm.run(entries, registry, dry_run=False)
    assert registry.writes == []


def test_second_run_after_a_copy_is_a_noop():
    """Copying on every run, which adds a version each time, would fail this."""
    registry = FakeRegistry(
        {f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability", versions={"4": Version("4")})}
    )
    entries = [entry("viability", f"{SANDBOX}.viability", 4)]
    pm.run(entries, registry, dry_run=False)
    registry.writes.clear()
    pm.run(entries, registry, dry_run=False)
    assert registry.writes == []
    assert len(registry.models[f"{TARGET}.viability"].versions) == 1


def test_interrupted_copy_is_finished_rather_than_copied_again():
    """A copy that failed before tagging would add a version on every retry without this."""
    source_uri = f"models:/{SANDBOX}.viability/4"
    registry = FakeRegistry(
        {
            f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability", versions={"4": Version("4", {"k": "v"})}),
            f"{TARGET}.viability": Model(
                f"{TARGET}.viability", versions={"3": Version("3", source=source_uri)}
            ),
        }
    )
    pm.run([entry("viability", f"{SANDBOX}.viability", 4)], registry, dry_run=False)
    copied = registry.models[f"{TARGET}.viability"]
    assert [w for w in registry.writes if w[0] == "copy_model_version"] == []
    assert copied.versions["3"].tags == {"k": "v", pm.PROMOTED_FROM: source_uri}
    assert copied.aliases["production"] == "3"


def test_interrupted_copy_that_never_finished_is_reported_not_repeated():
    """Aliasing a copy whose registration never finished would point a scorer at an unusable version."""
    source_uri = f"models:/{SANDBOX}.viability/4"
    registry = FakeRegistry(
        {
            f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability", versions={"4": Version("4")}),
            f"{TARGET}.viability": Model(
                f"{TARGET}.viability",
                versions={"1": Version("1", source=source_uri, status="PENDING_REGISTRATION")},
            ),
        }
    )
    with pytest.raises(pm.PromoteError):
        pm.run([entry("viability", f"{SANDBOX}.viability", 4)], registry, dry_run=False)
    assert registry.writes == []


def test_target_missing_model_tags_gets_them_back():
    """A run that created the model and died before tagging would leave a turnout scorer unable to read it."""
    registry = FakeRegistry(
        {
            f"{SANDBOX}.viability": Model(
                f"{SANDBOX}.viability", tags={"model_family": "f"}, versions={"4": Version("4")}
            ),
            f"{TARGET}.viability": Model(f"{TARGET}.viability", versions={}),
        }
    )
    pm.run([entry("viability", f"{SANDBOX}.viability", 4)], registry, dry_run=False)
    assert registry.models[f"{TARGET}.viability"].tags == {"model_family": "f"}
    assert registry.models[f"{TARGET}.viability"].aliases["production"] == "1"


def test_duplicate_copies_of_one_source_pick_the_highest_version():
    """Aliasing whichever copy the registry listed first would let the alias move between runs."""
    source_uri = f"models:/{SANDBOX}.viability/4"
    registry = FakeRegistry(
        {
            f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability", versions={"4": Version("4")}),
            f"{TARGET}.viability": Model(
                f"{TARGET}.viability",
                versions={
                    "2": Version("2", {pm.PROMOTED_FROM: source_uri}, source_uri),
                    "7": Version("7", {pm.PROMOTED_FROM: source_uri}, source_uri),
                },
            ),
        }
    )
    pm.run([entry("viability", f"{SANDBOX}.viability", 4)], registry, dry_run=False)
    assert registry.models[f"{TARGET}.viability"].aliases["production"] == "7"
    assert [w for w in registry.writes if w[0] == "copy_model_version"] == []


def test_a_copy_beyond_the_first_page_is_found():
    """Reading only the first page of search results would copy a version that already exists."""
    source_uri = f"models:/{SANDBOX}.viability/4"
    registry = FakeRegistry(
        {
            f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability", versions={"4": Version("4")}),
            f"{TARGET}.viability": Model(
                f"{TARGET}.viability",
                versions={str(n): Version(str(n)) for n in range(1, 5)}
                | {"5": Version("5", {pm.PROMOTED_FROM: source_uri}, source_uri)},
            ),
        },
        page_size=2,
    )
    pm.run([entry("viability", f"{SANDBOX}.viability", 4)], registry, dry_run=False)
    assert registry.models[f"{TARGET}.viability"].aliases["production"] == "5"
    assert [w for w in registry.writes if w[0] == "copy_model_version"] == []


def test_unregistered_source_version_fails_before_any_write():
    """Copying from a version that is not there would fail mid-run, after earlier entries applied."""
    registry = FakeRegistry(
        {f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability", versions={"1": Version("1")})}
    )
    with pytest.raises(pm.PromoteError):
        pm.run([entry("viability", f"{SANDBOX}.viability", 9)], registry, dry_run=False)
    assert registry.writes == []


@pytest.mark.parametrize(
    "raw",
    [
        {"models": []},
        {
            "models": [
                {"name": f"{TARGET}.a", "source": f"{TARGET}.a", "version": True, "alias": "production"}
            ]
        },
        {
            "models": [
                {
                    "name": "goodparty_data_catalog.sandbox.a",
                    "source": f"{TARGET}.a",
                    "version": 1,
                    "alias": "production",
                }
            ]
        },
        {"models": [{"name": "not_qualified", "source": f"{TARGET}.a", "version": 1, "alias": "production"}]},
        {
            "models": [
                {"name": f"{TARGET}.a", "source": f"{TARGET}.a", "version": 1, "alias": "production"},
                {"name": f"{TARGET}.a", "source": f"{TARGET}.a", "version": 2, "alias": "production"},
            ]
        },
    ],
)
def test_validate_rejects_bad_manifests(raw):
    """Accepting any of these would let a run write to the wrong schema or duplicate a name."""
    with pytest.raises(pm.ManifestError):
        pm.validate(raw)
