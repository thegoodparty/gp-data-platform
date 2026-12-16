"""Suite-wide guards."""

import os

import pytest


@pytest.fixture(autouse=True)
def _no_hook_git_env(monkeypatch):
    # The pre-push hook exports GIT_DIR (absolute from a worktree), which would aim
    # every git call a test makes at the real repo instead of its tmp_path repo.
    for key in [k for k in os.environ if k.startswith("GIT_")]:
        monkeypatch.delenv(key)
