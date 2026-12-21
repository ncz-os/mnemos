"""The composition job runs the suite in shards; no test file may be dropped."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "ci" / "shard_tests.py"


@pytest.fixture(scope="module")
def shard_mod():
    spec = importlib.util.spec_from_file_location("shard_tests", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("total", [1, 3, 4, 7])
def test_every_test_file_lands_in_exactly_one_shard(shard_mod, total):
    ignore = ["tests/test_live_e2e.py"]
    files = shard_mod.test_files(ignore)
    parts = shard_mod.shards(files, total)
    assert len(parts) == total
    flat = [rel for part in parts for rel in part]
    assert sorted(flat) == files
    assert len(flat) == len(set(flat))
    assert "tests/test_live_e2e.py" not in flat


def test_sharding_is_deterministic(shard_mod):
    files = shard_mod.test_files([])
    assert shard_mod.shards(files, 4) == shard_mod.shards(files, 4)


def test_shards_are_balanced(shard_mod):
    files = shard_mod.test_files(["tests/test_live_e2e.py"])
    weight = shard_mod.weights(files)
    loads = [sum(weight[f] for f in part) for part in shard_mod.shards(files, 4)]
    assert max(loads) <= 1.25 * (sum(loads) / 4) + max(weight.values())


def test_index_bounds_are_enforced(shard_mod):
    with pytest.raises(SystemExit):
        shard_mod.main(["0", "4"])
    with pytest.raises(SystemExit):
        shard_mod.main(["5", "4"])


def test_the_ci_composition_job_uses_the_shards():
    text = (ROOT / ".gitlab-ci.yml").read_text(encoding="utf-8")
    block = text.split("\ntest:composition:", 1)[1].split("\n\n", 1)[0]
    assert "parallel:" in block
    assert "scripts/ci/shard_tests.py" in block
