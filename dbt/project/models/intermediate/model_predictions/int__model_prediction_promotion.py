"""Converge the MLflow registry to the manifest in this model's config.

Every build plans all entries before it writes any, so a manifest the registry
cannot satisfy fails without a partial apply. Only the prod target writes; every
other target plans and reports, so CI and dev runs preview the promotion.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Protocol

TARGET_SCHEMA = "model_predictions"
PROD_TARGET = "prod"
PROMOTED_FROM = "promoted_from"

_FULL_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$")
_ENTRY_KEYS = {"name", "source", "version", "alias"}


class ManifestError(Exception):
    """The manifest is malformed. Raised before the registry is touched."""


class PromoteError(Exception):
    """The registry is in a state this manifest cannot be applied to."""


class RegistryClient(Protocol):
    """The slice of mlflow's client this model uses, so tests can stand in a fake."""

    def get_registered_model(self, name: str) -> Any: ...
    def get_model_version(self, name: str, version: str) -> Any: ...
    def search_model_versions(
        self,
        filter_string: str | None = None,
        max_results: int = 10000,
        order_by: list[str] | None = None,
        page_token: str | None = None,
    ) -> Any: ...
    def create_registered_model(self, name: str) -> Any: ...
    def set_registered_model_tag(self, name: str, key: str, value: str) -> None: ...
    def set_model_version_tag(self, name: str, version: str, key: str, value: str) -> None: ...
    def copy_model_version(self, src_model_uri: str, dst_name: str) -> Any: ...
    def set_registered_model_alias(self, name: str, alias: str, version: str) -> None: ...


@dataclass(frozen=True)
class Entry:
    name: str
    source: str
    version: int
    alias: str

    @property
    def in_place(self) -> bool:
        """Registered directly in the target, so there is nothing to copy."""
        return self.source == self.name

    @property
    def source_uri(self) -> str:
        return f"models:/{self.source}/{self.version}"


@dataclass(frozen=True)
class Action:
    """What one entry needs, worked out from the registry before anything is written."""

    entry: Entry
    kind: str  # "noop", "alias" or "copy"
    target_version: str | None = None
    create_model: bool = False
    model_tags: dict[str, str] | None = None
    version_tags: dict[str, str] | None = None


def validate(raw: Any) -> list[Entry]:
    if not isinstance(raw, list) or not raw:
        raise ManifestError("the model list must be a non-empty YAML list")
    entries: list[Entry] = []
    seen: set[str] = set()
    for i, item in enumerate(raw):
        where = f"entry {i}"
        if not isinstance(item, dict):
            raise ManifestError(f"{where} must be a mapping")
        if set(item) != _ENTRY_KEYS:
            raise ManifestError(f"{where} must have exactly {sorted(_ENTRY_KEYS)}, got {sorted(item)}")
        for key in ("name", "source"):
            if not isinstance(item[key], str) or not _FULL_NAME.match(item[key]):
                raise ManifestError(f"{where}.{key} must be a catalog.schema.name: {item[key]!r}")
        schema = item["name"].split(".")[1]
        if schema != TARGET_SCHEMA:
            raise ManifestError(f"{where}.name must be in {TARGET_SCHEMA}, not {schema}")
        version = item["version"]
        if not isinstance(version, int) or isinstance(version, bool):
            raise ManifestError(f"{where}.version must be an integer: {version!r}")
        if not isinstance(item["alias"], str) or not item["alias"]:
            raise ManifestError(f"{where}.alias must be a non-empty string")
        if item["name"] in seen:
            raise ManifestError(f"{where}.name appears twice: {item['name']}")
        seen.add(item["name"])
        entries.append(Entry(item["name"], item["source"], item["version"], item["alias"]))
    return entries


def _not_found(e: Any) -> bool:
    return getattr(e, "error_code", None) == "RESOURCE_DOES_NOT_EXIST"


def _mlflow() -> Any:
    # Imported inside functions so the plan helpers stay importable in the dbt
    # test env, which has pyspark and pandas but not mlflow.
    import mlflow

    mlflow.set_registry_uri("databricks-uc")
    return mlflow


def _lookup(read: Any) -> Any | None:
    """A registry read, with a missing object reported as None rather than raised."""
    try:
        return read()
    except Exception as e:
        # Matched on the error code rather than the mlflow exception type, so the
        # plan helpers never have to import mlflow.
        if _not_found(e):
            return None
        raise


def _model_or_none(client: RegistryClient, name: str) -> Any | None:
    return _lookup(lambda: client.get_registered_model(name))


def _version_or_none(client: RegistryClient, name: str, version: str) -> Any | None:
    return _lookup(lambda: client.get_model_version(name, version))


def _copied_from(version: Any, source_uri: str) -> bool:
    """Whether this target version came from source_uri.

    The tag is the record, but a copy interrupted before tagging is still a copy,
    and copying it again would add a version per failed run. A UC copy carries the
    source URI as its source path, so that catches it.
    """
    return version.tags.get(PROMOTED_FROM) == source_uri or version.source == source_uri


def _missing(expected: dict[str, str], existing: dict[str, str]) -> dict[str, str]:
    return {k: v for k, v in expected.items() if k not in existing}


def _existing_copy(client: RegistryClient, entry: Entry) -> Any | None:
    """The newest finished version of the target that this model copied from the entry's source."""
    if _model_or_none(client, entry.name) is None:
        return None
    # Tag filters are not reliable under Unity Catalog, and search results carry
    # no tags, so read each version back and match client side.
    matches = []
    page_token = None
    while True:
        page = client.search_model_versions(f"name='{entry.name}'", page_token=page_token)
        for candidate in page:
            version = _version_or_none(client, entry.name, str(candidate.version))
            if version is not None and _copied_from(version, entry.source_uri):
                matches.append(version)
        # UC answers in pages; stopping at the first one can miss an older copy.
        page_token = getattr(page, "token", None)
        if not page_token:
            break
    ready = [v for v in matches if v.status == "READY"]
    if ready:
        # Highest wins, so a duplicate copy made by hand cannot make the alias jump.
        return max(ready, key=lambda v: int(v.version))
    if matches:
        # An unfinished copy holds a version number; copying again would add more.
        raise PromoteError(
            f"{entry.name} version {matches[0].version} is a copy of {entry.source_uri} that never "
            "finished registering. Delete it, then build again."
        )
    return None


def plan(client: RegistryClient, entry: Entry) -> Action:
    """Say what this entry needs. Reads the registry, writes nothing."""
    model = _model_or_none(client, entry.name)
    current = dict(model.aliases).get(entry.alias) if model is not None else None

    if entry.in_place:
        if _version_or_none(client, entry.name, str(entry.version)) is None:
            raise PromoteError(f"{entry.name}: version {entry.version} is not registered")
        if current == str(entry.version):
            return Action(entry, "noop", target_version=str(entry.version))
        return Action(entry, "alias", target_version=str(entry.version))

    # An existing copy is checked before the source, because a dev or PR schema
    # that held the source can be dropped after a successful promotion. Failing
    # the whole build over a source nothing needs any more would turn every
    # scheduled run red.
    existing = _existing_copy(client, entry)
    source_version = _version_or_none(client, entry.source, str(entry.version))
    if source_version is None and existing is None:
        raise PromoteError(f"{entry.source_uri} is not registered")
    source_tags = dict(source_version.tags) if source_version is not None else {}
    expected_tags = {**source_tags, PROMOTED_FROM: entry.source_uri}
    # The turnout scorers read their required tags off the registered model, so a
    # target that exists without them gets them too: a run that created the model
    # and then died would otherwise leave the target permanently untagged.
    source_model = _model_or_none(client, entry.source)
    source_model_tags = dict(source_model.tags) if source_model is not None else {}
    model_tags = _missing(source_model_tags, dict(model.tags)) if model is not None else source_model_tags

    if existing is not None:
        version = str(existing.version)
        existing_tags = dict(existing.tags)
        # With the source gone, the copy is the only record of its own tags.
        missing = _missing(expected_tags, existing_tags) if source_version is not None else {}
        if not missing and current == version:
            return Action(entry, "noop", target_version=version)
        return Action(entry, "alias", version, model_tags=model_tags, version_tags=missing)

    return Action(
        entry,
        "copy",
        create_model=model is None,
        model_tags=model_tags,
        version_tags=expected_tags,
    )


def apply(client: RegistryClient, action: Action) -> str:
    """Write one action and return the version the alias now points at."""
    entry = action.entry
    if action.kind == "noop":
        return str(action.target_version)
    if action.create_model:
        client.create_registered_model(entry.name)
    for key, value in (action.model_tags or {}).items():
        client.set_registered_model_tag(entry.name, key, value)
    if action.kind == "copy":
        copied = client.copy_model_version(entry.source_uri, entry.name)
        version = str(copied.version)
        # The copy carries the source tags, so only top up what it did not bring.
        version_tags = _missing(
            action.version_tags or {}, dict(client.get_model_version(entry.name, version).tags)
        )
    else:
        version = str(action.target_version)
        version_tags = action.version_tags or {}
    for key, value in version_tags.items():
        client.set_model_version_tag(entry.name, version, key, value)
    client.set_registered_model_alias(entry.name, entry.alias, version)
    return version


def run(entries: list[Entry], client: RegistryClient, write: bool) -> list[dict[str, Any]]:
    """Plan every entry, then apply them all if writing. One result row per entry."""
    actions = [plan(client, entry) for entry in entries]
    rows = []
    for action in actions:
        version = apply(client, action) if write else action.target_version
        rows.append(
            {
                "model": action.entry.name,
                "alias": action.entry.alias,
                # A planned copy has no version yet: the registry assigns it. Empty
                # rather than null so the column keeps one type across a mixed plan.
                "version": version if version is not None else "",
                "action": action.kind,
                "mode": "applied" if write else "planned",
            }
        )
    return rows


def model(dbt, session):
    dbt.config(
        # Serverless ships no mlflow, and rejects `packages` (the adapter maps it
        # to the task's `libraries`), so it is declared here.
        environment_key="ml_model_promotion",
        environment_dependencies=["mlflow-skinny[databricks]==3.18.1"],
        materialized="table",
        tags=["intermediate", "model_prediction"],
    )

    import pandas as pd

    mlflow = _mlflow()
    entries = validate(dbt.config.meta_get("ml_model_promotions"))
    # Writes stay off until ownership of the 12 models and CREATE_MODEL on the
    # schema reach the build principal: until then any alias move it attempts
    # fails and takes the whole build, and the scorers with it. Turn
    # `ml_promotion_apply` on in this model's config when those grants land.
    # The same prod gate the sensitive-tag hook uses keeps dev and CI reporting.
    write = dbt.config.meta_get("target_name") == PROD_TARGET and bool(
        dbt.config.meta_get("ml_promotion_apply")
    )
    rows = run(entries, mlflow.MlflowClient(), write)
    return session.createDataFrame(pd.DataFrame(rows))
