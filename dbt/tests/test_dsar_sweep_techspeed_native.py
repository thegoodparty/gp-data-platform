"""The native TechSpeed Sheet landing holds person PII, so the DSAR sweep must reach it."""

import importlib.util
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SWEEP = REPO / ".claude" / "skills" / "dsar-deletion" / "scope_subject.py"
NATIVE_SOURCE = "raw.techspeed.candidates"


def _load_sweep():
    spec = importlib.util.spec_from_file_location("scope_subject", SWEEP)
    assert spec is not None and spec.loader is not None, f"no loader for {SWEEP}"
    module = importlib.util.module_from_spec(spec)
    sys.modules["scope_subject"] = module
    spec.loader.exec_module(module)
    return module


def test_the_dsar_sweep_probes_the_native_techspeed_landing():
    sweep = _load_sweep()
    probes = sweep.build_probes("First Last", "someone@example.com", "555-555-5555", "1 Example St")
    sources = [source for _group, source, _sql in probes]

    assert NATIVE_SOURCE in sources


def test_the_dsar_sweep_anchor_reaches_the_native_techspeed_landing():
    sweep = _load_sweep()
    anchors = sweep.build_anchors("First Last")

    assert NATIVE_SOURCE in anchors[0][2]
