"""Tests for the image tag computed from the image's own contents."""

import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from include.vpc_jobs import image_tag as it

INCLUDE = Path(it.__file__).resolve().parents[1]


def _copy_include(tmp_path: Path) -> Path:
    dst = tmp_path / "include"
    shutil.copytree(INCLUDE, dst, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    return dst


def test_tag_is_a_64_hex_digest_and_stable():
    first = it.image_tag()
    assert first == it.image_tag()
    assert len(first) == 64
    assert all(c in "0123456789abcdef" for c in first)


@pytest.mark.parametrize(
    "rel",
    [
        "custom_functions/election_api_steps.py",
        "custom_functions/postgres_utils.py",
        "vpc_jobs/Dockerfile",
        "vpc_jobs/requirements.txt",
    ],
)
def test_any_file_the_image_holds_changes_the_tag(tmp_path, rel):
    copy = _copy_include(tmp_path)
    before = it.image_tag(copy)
    with open(copy / rel, "ab") as f:
        f.write(b"\n# changed\n")
    assert it.image_tag(copy) != before


def test_a_new_file_changes_the_tag(tmp_path):
    copy = _copy_include(tmp_path)
    before = it.image_tag(copy)
    (copy / "custom_functions" / "new_helper.py").write_text("x = 1\n")
    assert it.image_tag(copy) != before


def test_bytecode_and_caches_do_not_change_the_tag(tmp_path):
    copy = _copy_include(tmp_path)
    before = it.image_tag(copy)
    cache = copy / "custom_functions" / "__pycache__"
    cache.mkdir(exist_ok=True)
    (cache / "x.cpython-314.pyc").write_bytes(b"\x00")
    (copy / ".DS_Store").write_bytes(b"\x00")
    assert it.image_tag(copy) == before


def test_ci_and_the_dag_compute_the_same_tag_without_airflow():
    """CI runs this module as a script in a bare Python; it must import
    nothing from Airflow and agree with what the DAG computes."""
    result = subprocess.run(
        [sys.executable, "-I", str(Path(it.__file__))],
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.strip() == it.image_tag()
