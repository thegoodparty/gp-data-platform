"""An in-memory stand-in for the mlflow registry, recording every write it receives."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from mlflow.exceptions import MlflowException
from mlflow.protos.databricks_pb2 import RESOURCE_DOES_NOT_EXIST


class Paged(list):
    """mlflow's PagedList: a list that carries the next page's token."""

    token: str | None = None


def not_found(message: str) -> MlflowException:
    return MlflowException(message, error_code=RESOURCE_DOES_NOT_EXIST)


@dataclass
class Version:
    version: str
    tags: dict[str, str] = field(default_factory=dict)
    source: str = ""
    status: str = "READY"


@dataclass
class Model:
    name: str
    tags: dict[str, str] = field(default_factory=dict)
    aliases: dict[str, str] = field(default_factory=dict)
    versions: dict[str, Version] = field(default_factory=dict)


class FakeRegistry:
    """Only the calls promote_models makes; every write appends to `writes`."""

    def __init__(self, models: dict[str, Model] | None = None, page_size: int | None = None) -> None:
        self.models = models or {}
        self.writes: list[tuple[str, tuple[object, ...]]] = []
        self.page_size = page_size

    def _model(self, name: str) -> Model:
        if name not in self.models:
            raise not_found(f"Registered Model '{name}' does not exist")
        return self.models[name]

    def get_registered_model(self, name: str) -> Model:
        return self._model(name)

    def get_model_version(self, name: str, version: str) -> Version:
        model = self._model(name)
        if str(version) not in model.versions:
            raise not_found(f"Version '{version}' of model '{name}' does not exist")
        return model.versions[str(version)]

    # Unity Catalog supports only `name = '...'`, returns no tags, and pages its
    # answers. `page_size` forces a second page the tests can exercise.
    def search_model_versions(self, filter_string: str, page_token: str | None = None) -> Any:
        name = filter_string.split("'")[1]
        found = sorted(
            (Version(v.version) for v in self._model(name).versions.values()), key=lambda v: int(v.version)
        )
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
