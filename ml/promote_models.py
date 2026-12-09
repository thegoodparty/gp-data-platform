"""Copy the models named in models.yaml into the target schema and point their alias.

Run by a job as the transformer service principal: it needs CREATE_MODEL on the
target schema, EXECUTE (and artifact read) on the sources, and ownership of the
target models. Every entry is planned before anything is written, so a manifest
the registry cannot satisfy fails without a partial apply.
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, Sequence

import mlflow
import yaml

TARGET_SCHEMA = "model_predictions"
PROMOTED_FROM = "promoted_from"
DEFAULT_MANIFEST = Path(__file__).with_name("models.yaml")

_FULL_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$")
_ENTRY_KEYS = {"name", "source", "version", "alias"}


class ManifestError(Exception):
    """The manifest is malformed. Raised before the registry is touched."""


class PromoteError(Exception):
    """The registry is in a state this manifest cannot be applied to."""


class RegistryClient(Protocol):
    """The slice of mlflow's client this script uses, so tests can stand in a fake."""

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


def load_manifest(path: Path) -> list[Entry]:
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except OSError as e:
        raise ManifestError(f"cannot read {path}: {e}") from e
    except yaml.YAMLError as e:
        raise ManifestError(f"{path} is not valid YAML: {e}") from e
    return validate(raw)


def validate(raw: Any) -> list[Entry]:
    if not isinstance(raw, dict) or not isinstance(raw.get("models"), list):
        raise ManifestError("manifest must be a mapping with a `models` list")
    entries: list[Entry] = []
    seen: set[str] = set()
    for i, item in enumerate(raw["models"]):
        where = f"models[{i}]"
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
    if not entries:
        raise ManifestError("manifest lists no models")
    return entries


def _not_found(e: mlflow.exceptions.MlflowException) -> bool:
    return e.error_code == "RESOURCE_DOES_NOT_EXIST"


def _model_or_none(client: RegistryClient, name: str) -> Any | None:
    try:
        return client.get_registered_model(name)
    except mlflow.exceptions.MlflowException as e:
        if _not_found(e):
            return None
        raise


def _version_or_none(client: RegistryClient, name: str, version: str) -> Any | None:
    try:
        return client.get_model_version(name, version)
    except mlflow.exceptions.MlflowException as e:
        if _not_found(e):
            return None
        raise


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
    """The newest finished version of the target that this job copied from the entry's source."""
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
        # Highest wins, so a duplicate copy made outside this job cannot make the alias jump.
        return max(ready, key=lambda v: int(v.version))
    if matches:
        # An unfinished copy holds a version number; copying again would add more.
        raise PromoteError(
            f"{entry.name} version {matches[0].version} is a copy of {entry.source_uri} that never "
            f"finished registering. Delete it, then run again."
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

    source_version = _version_or_none(client, entry.source, str(entry.version))
    if source_version is None:
        raise PromoteError(f"{entry.source_uri} is not registered")
    expected_tags = {**dict(source_version.tags), PROMOTED_FROM: entry.source_uri}
    # The turnout scorers read their required tags off the registered model, so a
    # target that exists without them gets them too: a run that created the model
    # and then died would otherwise leave the target permanently untagged.
    source_model = _model_or_none(client, entry.source)
    source_model_tags = dict(source_model.tags) if source_model is not None else {}
    model_tags = {} if model is None else _missing(source_model_tags, dict(model.tags))
    if model is None:
        model_tags = source_model_tags

    existing = _existing_copy(client, entry)
    if existing is not None:
        version = str(existing.version)
        missing = _missing(expected_tags, dict(existing.tags))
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


def describe(action: Action) -> str:
    entry = action.entry
    if action.kind == "noop":
        return f"OK     {entry.name}@{entry.alias} is already version {action.target_version}"
    model_tags = ", ".join(sorted(action.model_tags or {}))
    version_tags = ", ".join(sorted(action.version_tags or {}))
    if action.kind == "copy":
        created = "create the model" if action.create_model else "reuse the model"
        model_note = f" and tag it {model_tags}" if model_tags else ""
        return (
            f"COPY   {entry.source_uri} -> {entry.name} ({created}{model_note}), "
            f"then tag the version {version_tags} and set {entry.alias}"
        )
    tagged = f", tag {version_tags} first" if version_tags else ""
    model_note = f", tag the model {model_tags}" if model_tags else ""
    return f"ALIAS  {entry.name}@{entry.alias} -> {action.target_version}{tagged}{model_note}"


def apply(client: RegistryClient, action: Action) -> None:
    entry = action.entry
    if action.kind == "noop":
        print(describe(action))
        return
    if action.create_model:
        print(f"CREATE {entry.name}")
        client.create_registered_model(entry.name)
    for key, value in (action.model_tags or {}).items():
        print(f"TAG    {entry.name} model {key}={value}")
        client.set_registered_model_tag(entry.name, key, value)
    if action.kind == "copy":
        print(f"COPY   {entry.source_uri} -> {entry.name}")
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
        print(f"TAG    {entry.name} v{version} {key}={value}")
        client.set_model_version_tag(entry.name, version, key, value)
    print(f"ALIAS  {entry.name}@{entry.alias} -> {version}")
    client.set_registered_model_alias(entry.name, entry.alias, version)


def run(entries: Sequence[Entry], client: RegistryClient, dry_run: bool) -> int:
    actions = [plan(client, entry) for entry in entries]
    counts = {kind: sum(a.kind == kind for a in actions) for kind in ("noop", "alias", "copy")}
    summary = f"{counts['alias']} alias, {counts['copy']} copy, {counts['noop']} no-op"
    if dry_run:
        for action in actions:
            print(describe(action))
        print(f"\ndry run, nothing written: {summary}")
        return 0
    for action in actions:
        apply(client, action)
    print(f"\ndone: {summary}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Promote the models named in models.yaml.")
    parser.add_argument(
        "--manifest", type=Path, default=DEFAULT_MANIFEST, help="default: models.yaml beside this script"
    )
    parser.add_argument("--dry-run", action="store_true", help="print the planned actions and write nothing")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        entries = load_manifest(args.manifest)
    except ManifestError as e:
        print(f"manifest error: {e}", file=sys.stderr)
        return 2

    # Ambient Databricks auth of the runtime; registration lives in Unity Catalog.
    mlflow.set_tracking_uri("databricks")
    mlflow.set_registry_uri("databricks-uc")
    try:
        return run(entries, mlflow.MlflowClient(), dry_run=args.dry_run)
    except PromoteError as e:
        print(f"cannot apply {args.manifest}: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
