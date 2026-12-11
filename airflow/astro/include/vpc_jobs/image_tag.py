"""The data-platform-jobs image tag: a digest of everything the image holds.

The image is `include/` plus the Dockerfile and requirements here, which live
inside `include/` so they deploy with the DAG. CI tags the image it builds on
main with this digest, and the DAG asks the launcher for the digest of the
`include/` Astro is running. So the image a step runs is always the one built
from the DAG's own code, with no Variable to bump: a merge that changes any of
it produces a new tag, and a run whose image has not been pushed yet cannot
start rather than running other code.

Standard library only: CI runs this file as a script in a bare Python.
"""

import hashlib
import sys
from pathlib import Path

INCLUDE = Path(__file__).resolve().parents[1]
_SKIP_DIRS = {"__pycache__", ".pytest_cache", ".mypy_cache"}
_SKIP_SUFFIXES = {".pyc", ".pyo"}
_SKIP_NAMES = {".DS_Store"}


def _files(root: Path) -> list[Path]:
    files = []
    for path in root.rglob("*"):
        rel = path.relative_to(root)
        if not path.is_file() or _SKIP_DIRS.intersection(rel.parts):
            continue
        if path.suffix in _SKIP_SUFFIXES or path.name in _SKIP_NAMES:
            continue
        files.append(rel)
    return sorted(files, key=lambda p: p.as_posix())


def image_tag(root: Path = INCLUDE) -> str:
    """sha256 over each file's path and bytes, in path order."""
    digest = hashlib.sha256()
    for rel in _files(root):
        digest.update(rel.as_posix().encode())
        digest.update(b"\0")
        digest.update((root / rel).read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


if __name__ == "__main__":
    sys.stdout.write(image_tag() + "\n")
