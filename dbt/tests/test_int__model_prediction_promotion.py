"""Unit tests for the registry promotion model's plan logic.

The model runs in prod builds only, and its writes go to the MLflow registry, so
these tests stand a fake client in for it. Each names a failure the shipped code
could have.
"""

from __future__ import annotations

from typing import Any

import dbt.project.models.intermediate.model_predictions.int__model_prediction_promotion as pm
import pytest
from dbt.project.models.intermediate.model_predictions.int__model_prediction_promotion import (
    Entry,
    ManifestError,
    PromoteError,
    plan,
    run,
    validate,
)

TARGET = "goodparty_data_catalog.model_predictions"
SANDBOX = "goodparty_data_catalog.sandbox"
PROMOTED_FROM = "promoted_from"


class NotFound(Exception):
    error_code = "RESOURCE_DOES_NOT_EXIST"


class Version:
    def __init__(
        self, version: str, tags: dict[str, str] | None = None, source: str = "", status: str = "READY"
    ):
        self.version = version
        self.tags = tags or {}
        self.source = source
        self.status = status


class Model:
    def __init__(self, name: str, tags: dict[str, str] | None = None, aliases: dict[str, str] | None = None):
        self.name = name
        self.tags = tags or {}
        self.aliases = aliases or {}
        self.versions: dict[str, Version] = {}


class Paged(list):
    token: str | None = None


class FakeRegistry:
    """Only the calls the model makes; every write appends to `writes`."""

    def __init__(self, models: dict[str, Model] | None = None, page_size: int | None = None):
        self.models = models or {}
        self.writes: list[tuple[str, tuple[Any, ...]]] = []
        self.page_size = page_size

    def _model(self, name: str) -> Model:
        if name not in self.models:
            raise NotFound(name)
        return self.models[name]

    def get_registered_model(self, name: str) -> Model:
        return self._model(name)

    def get_model_version(self, name: str, version: str) -> Version:
        model = self._model(name)
        if str(version) not in model.versions:
            raise NotFound(f"{name} v{version}")
        return model.versions[str(version)]

    def search_model_versions(self, filter_string: str, page_token: str | None = None) -> Any:
        name = filter_string.split("'")[1]
        found = sorted(self._model(name).versions.values(), key=lambda v: int(v.version))
        if self.page_size is None:
            return found
        start = int(page_token or 0)
        page = Paged(found[start : start + self.page_size])
        page.token = str(start + self.page_size) if start + self.page_size < len(found) else None
        return page

    def create_registered_model(self, name: str) -> Model:
        self.writes.append(("create_registered_model", (name,)))
        return self.models.setdefault(name, Model(name))

    def set_registered_model_tag(self, name: str, key: str, value: str) -> None:
        self.writes.append(("set_registered_model_tag", (name, key, value)))
        self._model(name).tags[key] = value

    def set_model_version_tag(self, name: str, version: str, key: str, value: str) -> None:
        self.writes.append(("set_model_version_tag", (name, str(version), key, value)))
        self.get_model_version(name, version).tags[key] = value

    def copy_model_version(self, src_model_uri: str, dst_name: str) -> Version:
        self.writes.append(("copy_model_version", (src_model_uri, dst_name)))
        _, source, source_version = src_model_uri.split("/")
        src = self.get_model_version(source, source_version)
        model = self.models.setdefault(dst_name, Model(dst_name))
        version = str(max((int(v) for v in model.versions), default=0) + 1)
        model.versions[version] = Version(version, dict(src.tags), source=src_model_uri)
        return model.versions[version]

    def set_registered_model_alias(self, name: str, alias: str, version: str) -> None:
        self.writes.append(("set_registered_model_alias", (name, alias, str(version))))
        self._model(name).aliases[alias] = str(version)


def entry(name: str, source: str, version: int, alias: str = "production") -> Entry:
    return Entry(name=f"{TARGET}.{name}", source=source, version=version, alias=alias)


def in_place(name: str, version: int) -> Entry:
    return entry(name, f"{TARGET}.{name}", version)


def test_in_place_entry_moves_the_alias():
    """Leaving a stale alias on the old version would fail this."""
    model = Model(f"{TARGET}.turnout", aliases={"production": "1"})
    model.versions = {"1": Version("1"), "2": Version("2")}
    registry = FakeRegistry({f"{TARGET}.turnout": model})

    run([in_place("turnout", 2)], registry, write=True)

    assert registry.models[f"{TARGET}.turnout"].aliases["production"] == "2"
    assert [w for w in registry.writes if w[0] == "copy_model_version"] == []


def test_already_copied_version_is_realiased_not_copied_again():
    """Copying on every build would add a version per build."""
    source_uri = f"models:/{SANDBOX}.viability/4"
    target = Model(f"{TARGET}.viability")
    target.versions = {"2": Version("2", {PROMOTED_FROM: source_uri}, source_uri)}
    registry = FakeRegistry(
        {
            f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability"),
            f"{TARGET}.viability": target,
        }
    )
    registry.models[f"{SANDBOX}.viability"].versions = {"4": Version("4")}

    run([entry("viability", f"{SANDBOX}.viability", 4)], registry, write=True)

    assert registry.models[f"{TARGET}.viability"].aliases["production"] == "2"
    assert [w for w in registry.writes if w[0] == "copy_model_version"] == []


def test_fresh_copy_carries_model_and_version_tags():
    """Dropping the source tags would fail this; the turnout scorers fail without them."""
    version_tags = {"lightgbm_version": "4.3.0", "prediction_interval_params": '{"q25": -1, "q95": 1}'}
    registry = FakeRegistry(
        {f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability", tags={"model_family": "precinct_level_lgbm"})}
    )
    registry.models[f"{SANDBOX}.viability"].versions = {"4": Version("4", version_tags)}

    run([entry("viability", f"{SANDBOX}.viability", 4)], registry, write=True)

    copied = registry.models[f"{TARGET}.viability"]
    assert copied.tags == {"model_family": "precinct_level_lgbm"}
    assert copied.versions["1"].tags == {**version_tags, PROMOTED_FROM: f"models:/{SANDBOX}.viability/4"}
    assert copied.aliases["production"] == "1"


def test_plan_only_target_writes_nothing():
    """A dev or CI build writing to the registry would fail this."""
    model = Model(f"{TARGET}.turnout", aliases={"production": "1"})
    model.versions = {"1": Version("1"), "2": Version("2")}
    registry = FakeRegistry({f"{TARGET}.turnout": model})

    rows = run([in_place("turnout", 2)], registry, write=False)

    assert registry.writes == []
    assert rows == [
        {
            "model": f"{TARGET}.turnout",
            "alias": "production",
            "version": "2",
            "action": "alias",
            "mode": "planned",
        }
    ]


def test_second_run_is_a_noop():
    """A build that keeps writing would fail this."""
    model = Model(f"{TARGET}.turnout", aliases={"production": "1"})
    model.versions = {"1": Version("1")}
    registry = FakeRegistry({f"{TARGET}.turnout": model})

    rows = run([in_place("turnout", 1)], registry, write=True)

    assert registry.writes == []
    assert [r["action"] for r in rows] == ["noop"]


def test_second_run_after_a_copy_is_a_noop():
    """Re-copying every build, which adds a version each time, would fail this."""
    registry = FakeRegistry({f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability")})
    registry.models[f"{SANDBOX}.viability"].versions = {"4": Version("4")}
    entries = [entry("viability", f"{SANDBOX}.viability", 4)]

    run(entries, registry, write=True)
    registry.writes.clear()
    rows = run(entries, registry, write=True)

    assert registry.writes == []
    assert [r["action"] for r in rows] == ["noop"]
    assert len(registry.models[f"{TARGET}.viability"].versions) == 1


def test_interrupted_copy_is_finished_rather_than_copied_again():
    """A copy that died before tagging would add a version on every build without this."""
    source_uri = f"models:/{SANDBOX}.viability/4"
    target = Model(f"{TARGET}.viability")
    target.versions = {"3": Version("3", source=source_uri)}
    registry = FakeRegistry(
        {f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability"), f"{TARGET}.viability": target}
    )
    registry.models[f"{SANDBOX}.viability"].versions = {"4": Version("4", {"k": "v"})}

    run([entry("viability", f"{SANDBOX}.viability", 4)], registry, write=True)

    copied = registry.models[f"{TARGET}.viability"]
    assert [w for w in registry.writes if w[0] == "copy_model_version"] == []
    assert copied.versions["3"].tags == {"k": "v", PROMOTED_FROM: source_uri}
    assert copied.aliases["production"] == "3"


def test_interrupted_copy_that_never_finished_is_reported_not_aliased():
    """Aliasing a version whose registration never finished would point a scorer at it."""
    source_uri = f"models:/{SANDBOX}.viability/4"
    target = Model(f"{TARGET}.viability")
    target.versions = {"1": Version("1", source=source_uri, status="PENDING_REGISTRATION")}
    registry = FakeRegistry(
        {f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability"), f"{TARGET}.viability": target}
    )
    registry.models[f"{SANDBOX}.viability"].versions = {"4": Version("4")}

    with pytest.raises(PromoteError):
        run([entry("viability", f"{SANDBOX}.viability", 4)], registry, write=True)

    assert registry.writes == []


def test_target_missing_model_tags_gets_them_back():
    """A build that created the model and died before tagging would leave turnout unable to read it."""
    target = Model(f"{TARGET}.viability")
    registry = FakeRegistry(
        {
            f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability", tags={"model_family": "f"}),
            f"{TARGET}.viability": target,
        }
    )
    registry.models[f"{SANDBOX}.viability"].versions = {"4": Version("4")}

    run([entry("viability", f"{SANDBOX}.viability", 4)], registry, write=True)

    assert registry.models[f"{TARGET}.viability"].tags == {"model_family": "f"}
    assert registry.models[f"{TARGET}.viability"].aliases["production"] == "1"


def test_duplicate_copies_of_one_source_pick_the_highest_version():
    """Aliasing whichever copy the registry listed first would let the alias move between builds."""
    source_uri = f"models:/{SANDBOX}.viability/4"
    target = Model(f"{TARGET}.viability")
    target.versions = {
        "2": Version("2", {PROMOTED_FROM: source_uri}, source_uri),
        "7": Version("7", {PROMOTED_FROM: source_uri}, source_uri),
    }
    registry = FakeRegistry(
        {f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability"), f"{TARGET}.viability": target}
    )
    registry.models[f"{SANDBOX}.viability"].versions = {"4": Version("4")}

    run([entry("viability", f"{SANDBOX}.viability", 4)], registry, write=True)

    assert registry.models[f"{TARGET}.viability"].aliases["production"] == "7"
    assert [w for w in registry.writes if w[0] == "copy_model_version"] == []


def test_a_copy_beyond_the_first_page_is_found():
    """Reading only the first page of search results would copy a version that already exists."""
    source_uri = f"models:/{SANDBOX}.viability/4"
    target = Model(f"{TARGET}.viability")
    target.versions = {str(n): Version(str(n)) for n in range(1, 5)}
    target.versions["5"] = Version("5", {PROMOTED_FROM: source_uri}, source_uri)
    registry = FakeRegistry(
        {f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability"), f"{TARGET}.viability": target},
        page_size=2,
    )
    registry.models[f"{SANDBOX}.viability"].versions = {"4": Version("4")}

    run([entry("viability", f"{SANDBOX}.viability", 4)], registry, write=True)

    assert registry.models[f"{TARGET}.viability"].aliases["production"] == "5"
    assert [w for w in registry.writes if w[0] == "copy_model_version"] == []


def test_unregistered_source_version_fails_before_any_write():
    """Copying from a version that is not there would fail mid-run, after earlier entries applied."""
    model = Model(f"{TARGET}.turnout", aliases={"production": "1"})
    model.versions = {"1": Version("1"), "2": Version("2")}
    registry = FakeRegistry(
        {f"{TARGET}.turnout": model, f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability")}
    )
    registry.models[f"{SANDBOX}.viability"].versions = {"1": Version("1")}

    with pytest.raises(PromoteError):
        run([in_place("turnout", 2), entry("viability", f"{SANDBOX}.viability", 9)], registry, write=True)

    assert registry.writes == []


@pytest.mark.parametrize(
    "raw",
    [
        [],
        "not a list",
        [{"name": f"{TARGET}.a", "source": f"{TARGET}.a", "version": True, "alias": "production"}],
        [
            {
                "name": "goodparty_data_catalog.sandbox.a",
                "source": f"{TARGET}.a",
                "version": 1,
                "alias": "production",
            }
        ],
        [{"name": "not_qualified", "source": f"{TARGET}.a", "version": 1, "alias": "production"}],
        [{"name": f"{TARGET}.a", "source": f"{TARGET}.a", "version": 1}],
        [
            {"name": f"{TARGET}.a", "source": f"{TARGET}.a", "version": 1, "alias": "production"},
            {"name": f"{TARGET}.a", "source": f"{TARGET}.a", "version": 2, "alias": "production"},
        ],
    ],
)
def test_validate_rejects_bad_entries(raw):
    """Accepting any of these would let a build write to the wrong schema or duplicate a name."""
    with pytest.raises(ManifestError):
        validate(raw)


def test_planned_copy_reports_no_version_rather_than_null():
    """A null version in the preview would break the column's single type and its test."""
    registry = FakeRegistry({f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability")})
    registry.models[f"{SANDBOX}.viability"].versions = {"4": Version("4")}

    rows = run([entry("viability", f"{SANDBOX}.viability", 4)], registry, write=False)

    assert rows[0]["action"] == "copy"
    assert rows[0]["version"] == ""
    assert registry.writes == []


def test_planned_copy_beside_a_noop_keeps_one_column_type():
    """A mixed plan mixing None and a string would make Spark infer two types."""
    model = Model(f"{TARGET}.turnout", aliases={"production": "1"})
    model.versions = {"1": Version("1")}
    registry = FakeRegistry(
        {f"{TARGET}.turnout": model, f"{SANDBOX}.viability": Model(f"{SANDBOX}.viability")}
    )
    registry.models[f"{SANDBOX}.viability"].versions = {"4": Version("4")}

    rows = run([in_place("turnout", 1), entry("viability", f"{SANDBOX}.viability", 4)], registry, write=False)

    assert all(isinstance(r["version"], str) for r in rows)


def test_lost_source_still_converges_to_the_existing_copy():
    """A dropped dev schema would turn every scheduled build red without this."""
    source_uri = f"models:/{SANDBOX}.viability/4"
    target = Model(f"{TARGET}.viability", aliases={"production": "2"})
    target.versions = {"2": Version("2", {PROMOTED_FROM: source_uri}, source_uri)}
    registry = FakeRegistry({f"{TARGET}.viability": target})

    rows = run([entry("viability", f"{SANDBOX}.viability", 4)], registry, write=True)

    assert registry.writes == []
    assert [r["action"] for r in rows] == ["noop"]
    assert registry.models[f"{TARGET}.viability"].aliases["production"] == "2"


def test_lost_source_with_no_copy_still_fails():
    """Skipping the source check when nothing was ever copied would alias a missing version."""
    registry = FakeRegistry({f"{TARGET}.viability": Model(f"{TARGET}.viability")})

    with pytest.raises(PromoteError):
        run([entry("viability", f"{SANDBOX}.viability", 4)], registry, write=True)

    assert registry.writes == []


class FakeConfig:
    """`dbt.config` as the model uses it: meta reads, nothing else."""

    def __init__(self, meta: dict[str, Any]):
        self.meta = meta

    def meta_get(self, key: str, default: Any = None) -> Any:
        return self.meta.get(key, default)

    def __call__(self, **kwargs: Any) -> None:
        return None


class FakeDbt:
    def __init__(self, meta: dict[str, Any]):
        self.config = FakeConfig(meta)


class FakeSession:
    """Stands in for the Spark session, returning the rows the model would build."""

    def createDataFrame(self, pdf: Any) -> list[dict[str, Any]]:
        return pdf.to_dict("records")


def test_prod_build_writes_nothing_while_apply_is_off(monkeypatch: Any):
    """The first prod build would attempt five alias moves it has no rights for, and go red."""
    model = Model(f"{TARGET}.turnout", aliases={"production": "1"})
    model.versions = {"1": Version("1"), "2": Version("2")}
    registry = FakeRegistry({f"{TARGET}.turnout": model})
    monkeypatch.setattr(pm, "_mlflow", lambda: type("M", (), {"MlflowClient": lambda: registry}))

    entries = [
        {"name": f"{TARGET}.turnout", "source": f"{TARGET}.turnout", "version": 2, "alias": "production"}
    ]
    rows = pm.model(
        FakeDbt({"target_name": "prod", "ml_promotion_apply": False, "ml_model_promotions": entries}),
        FakeSession(),
    )

    assert registry.writes == []
    assert [r["mode"] for r in rows] == ["planned"]


def test_prod_build_writes_when_apply_is_on(monkeypatch: Any):
    """A gate that never opens would leave the manifest unable to apply anything."""
    model = Model(f"{TARGET}.turnout", aliases={"production": "1"})
    model.versions = {"1": Version("1"), "2": Version("2")}
    registry = FakeRegistry({f"{TARGET}.turnout": model})
    monkeypatch.setattr(pm, "_mlflow", lambda: type("M", (), {"MlflowClient": lambda: registry}))

    entries = [
        {"name": f"{TARGET}.turnout", "source": f"{TARGET}.turnout", "version": 2, "alias": "production"}
    ]
    rows = pm.model(
        FakeDbt({"target_name": "prod", "ml_promotion_apply": True, "ml_model_promotions": entries}),
        FakeSession(),
    )

    assert registry.models[f"{TARGET}.turnout"].aliases["production"] == "2"
    assert [r["mode"] for r in rows] == ["applied"]


def test_plan_leaves_the_registry_untouched():
    """A plan that wrote would make the CI preview change prod."""
    model = Model(f"{TARGET}.turnout", aliases={"production": "1"})
    model.versions = {"1": Version("1"), "2": Version("2")}
    registry = FakeRegistry({f"{TARGET}.turnout": model})

    action = plan(registry, in_place("turnout", 2))

    assert action.kind == "alias"
    assert action.target_version == "2"
    assert registry.writes == []
