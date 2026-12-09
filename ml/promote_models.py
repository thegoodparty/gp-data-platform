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
    def search_model_versions(self, filter_string: str) -> Any: ...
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
        entries.append(Entry(item["name"], item["source"], version, item["alias"]))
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


def _copied_from(client: RegistryClient, name: str, version: str, source_uri: str) -> bool:
    """Whether this target version came from source_uri.

    The tag is the record, but a copy interrupted before tagging is still a copy,
    and copying it again would add a version per failed run. A UC copy carries the
    source URI as its source path, so that catches it.
    """
    existing = _version_or_none(client, name, version)
    if existing is None:
        return False
    return existing.tags.get(PROMOTED_FROM) == source_uri or existing.source == source_uri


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
    source_tags = dict(source_version.tags)

    if model is not None:
        # Tag filters are not reliable under Unity Catalog, and search results
        # carry no tags, so read each version back and match client side.
        for candidate in client.search_model_versions(f"name='{entry.name}'"):
            version = str(candidate.version)
            if _copied_from(client, entry.name, version, entry.source_uri):
                existing = dict(_version_or_none(client, entry.name, version).tags)
                expected = {**source_tags, PROMOTED_FROM: entry.source_uri}
                missing = {k: v for k, v in expected.items() if k not in existing}
                if not missing and current == version:
                    return Action(entry, "noop", target_version=version)
                return Action(entry, "alias", target_version=version, version_tags=missing)

    source_model = _model_or_none(client, entry.source)
    model_tags = dict(source_model.tags) if model is None and source_model is not None else {}
    # The scorers read required tags off the promoted version, so the source
    # version's tags travel with the copy; promoted_from goes last so an
    # interrupted run is not mistaken for a finished copy.
    return Action(
        entry,
        "copy",
        create_model=model is None,
        model_tags=model_tags,
        version_tags={**source_tags, PROMOTED_FROM: entry.source_uri},
    )


def describe(action: Action) -> str:
    entry = action.entry
    if action.kind == "noop":
        return f"OK     {entry.name}@{entry.alias} is already version {action.target_version}"
    version_tags = action.version_tags or {}
    if action.kind == "copy":
        tags = ", ".join(sorted(version_tags))
        created = " (creating the registered model)" if action.create_model else ""
        return f"COPY   {entry.source_uri} -> {entry.name} then tag {tags} and set {entry.alias}{created}"
    tagged = f", tag {', '.join(sorted(version_tags))} first" if version_tags else ""
    return f"ALIAS  {entry.name}@{entry.alias} -> {action.target_version}{tagged}"


def apply(client: RegistryClient, action: Action) -> None:
    entry = action.entry
    if action.kind == "noop":
        print(describe(action))
        return
    if action.kind == "copy":
        if action.create_model:
            print(f"CREATE {entry.name}")
            client.create_registered_model(entry.name)
            for key, value in (action.model_tags or {}).items():
                print(f"TAG    {entry.name} model {key}={value}")
                client.set_registered_model_tag(entry.name, key, value)
        print(f"COPY   {entry.source_uri} -> {entry.name}")
        version = str(client.copy_model_version(entry.source_uri, entry.name).version)
    else:
        version = str(action.target_version)
    for key, value in (action.version_tags or {}).items():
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
