"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from types import SimpleNamespace
from typing import List

import pytest

from tests.util.sharding import (
    _HAD_ITEMS_BEFORE_SHARD_KEY,
    _SELECTED_COUNT_KEY,
    PytestShardPlugin,
    parse_shard_spec,
    partition_items,
)


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        ("1/1", (1, 1)),
        ("1/2", (1, 2)),
        ("2/2", (2, 2)),
        (" 2 / 3 ", (2, 3)),
        ("5/5", (5, 5)),
    ],
)
def test_parse_shard_spec_valid(spec, expected):
    assert parse_shard_spec(spec) == expected


@pytest.mark.parametrize(
    "spec",
    [
        "",
        "1",
        "1/2/3",
        "0/2",
        "3/2",
        "-1/2",
        "1/0",
        "1/-2",
        "a/2",
        "1/b",
        "1/",
        "/2",
    ],
)
def test_parse_shard_spec_invalid(spec):
    with pytest.raises(ValueError, match="ARCTICDB_PYTEST_SHARD"):
        parse_shard_spec(spec)


@pytest.mark.parametrize("shard_count", [1, 2, 3, 5, 7])
def test_partition_items_is_exact_order_preserving_partition(shard_count):
    items: List[str] = [
        "tests/stress/test_a.py::test_single_1",
        "tests/stress/test_a.py::test_single_2",
        "tests/stress/test_b.py::test_pair[0-lmdb]",
        "tests/stress/test_b.py::test_pair[1-lmdb]",
        *[
            f"tests/integration/test_c.py::test_matrix[{b}-{e}]"
            for b in ("lmdb", "s3", "azurite", "mongo")
            for e in (0, 1)
        ],
        *[f"tests/integration/test_d.py::TestClass::test_method[{i}]" for i in range(11)],
    ]

    shards = []
    for shard_index in range(1, shard_count + 1):
        selected, deselected = partition_items(items, shard_index, shard_count, key=lambda x: x)
        assert len(selected) + len(deselected) == len(items)
        assert set(selected).isdisjoint(deselected)
        assert set(selected) | set(deselected) == set(items)
        # Relative order is preserved within each shard.
        positions = [items.index(x) for x in selected]
        assert positions == sorted(positions)
        shards.append(selected)

    union = [x for shard in shards for x in shard]
    assert len(union) == len(items)
    assert set(union) == set(items)


def test_partition_items_splits_parametrized_families_evenly():
    # Two-case slow parametrized test must always land on different shards for N=2.
    pair = [
        "tests/stress/arcticdb/version_store/test_stress_finalize_staged_data.py::test_finalize_monotonic_unique_chunks[0-lmdb]",
        "tests/stress/arcticdb/version_store/test_stress_finalize_staged_data.py::test_finalize_monotonic_unique_chunks[1-lmdb]",
    ]
    s1, _ = partition_items(pair, 1, 2, key=lambda x: x)
    s2, _ = partition_items(pair, 2, 2, key=lambda x: x)
    assert len(s1) == 1
    assert len(s2) == 1
    assert s1 != s2

    # Cartesian product (9 backends x 2 encodings x 2 flags = 36 cases) balances both total count and inner flag axis.
    matrix = [
        f"tests/integration/test_deletion.py::test_large[{backend}-{enc}-{flag}]"
        for backend in range(9)
        for enc in (0, 1)
        for flag in ("fast", "slow")
    ]
    m1, _ = partition_items(matrix, 1, 2, key=lambda x: x)
    m2, _ = partition_items(matrix, 2, 2, key=lambda x: x)
    assert len(m1) == 18
    assert len(m2) == 18
    slow_in_m1 = sum(1 for x in m1 if x.endswith("-slow]"))
    slow_in_m2 = sum(1 for x in m2 if x.endswith("-slow]"))
    assert slow_in_m1 == 9
    assert slow_in_m2 == 9


def test_partition_items_normalizes_windows_path_separators():
    posix_items = [
        "tests/integration/test_foo.py::test_bar[0]",
        "tests/integration/test_foo.py::test_bar[1]",
    ]
    win_items = [p.replace("/", "\\") for p in posix_items]

    p1, _ = partition_items(posix_items, 1, 2, key=lambda x: x)
    w1, _ = partition_items(win_items, 1, 2, key=lambda x: x)
    assert [x.replace("\\", "/") for x in w1] == p1


def test_partition_items_rejects_invalid_bounds():
    with pytest.raises(ValueError, match="shard_count"):
        partition_items(["a"], 1, 0, key=lambda x: x)
    with pytest.raises(ValueError, match="shard_index"):
        partition_items(["a"], 0, 2, key=lambda x: x)
    with pytest.raises(ValueError, match="shard_index"):
        partition_items(["a"], 3, 2, key=lambda x: x)


def test_shard_plugin_modifies_collection_and_handles_empty_shard():
    def _make_config():
        deselected = []

        class _FakeHook:
            def pytest_deselected(self, items):
                deselected.append(list(items))

        return SimpleNamespace(hook=_FakeHook(), workeroutput={}), deselected

    item_only = SimpleNamespace(nodeid="tests/unit/test_only.py::test_single")

    # Find which shard deselects the single item and verify it turns NO_TESTS_COLLECTED into OK.
    cfg1, deselected1 = _make_config()
    s1_items = [item_only]
    p1 = PytestShardPlugin(1, 2)
    p1.pytest_collection_modifyitems(cfg1, s1_items)

    cfg2, deselected2 = _make_config()
    s2_items = [item_only]
    p2 = PytestShardPlugin(2, 2)
    p2.pytest_collection_modifyitems(cfg2, s2_items)

    assert len(s1_items) + len(s2_items) == 1
    assert cfg1.workeroutput[_HAD_ITEMS_BEFORE_SHARD_KEY] is True
    assert cfg2.workeroutput[_HAD_ITEMS_BEFORE_SHARD_KEY] is True
    assert cfg1.workeroutput[_SELECTED_COUNT_KEY] == len(s1_items)
    assert cfg2.workeroutput[_SELECTED_COUNT_KEY] == len(s2_items)

    empty_plugin, empty_deselected, full_deselected = (
        (p1, deselected1, deselected2) if not s1_items else (p2, deselected2, deselected1)
    )
    assert empty_deselected == [[item_only]]
    assert full_deselected == []

    session = SimpleNamespace(exitstatus=pytest.ExitCode.NO_TESTS_COLLECTED)
    empty_plugin.pytest_sessionfinish(session, pytest.ExitCode.NO_TESTS_COLLECTED)
    assert session.exitstatus == pytest.ExitCode.OK

    # When zero items existed before sharding, NO_TESTS_COLLECTED must be preserved.
    zero_cfg, zero_deselected = _make_config()
    zero_plugin = PytestShardPlugin(1, 2)
    zero_plugin.pytest_collection_modifyitems(zero_cfg, [])
    assert zero_cfg.workeroutput[_HAD_ITEMS_BEFORE_SHARD_KEY] is False
    assert zero_cfg.workeroutput[_SELECTED_COUNT_KEY] == 0
    assert zero_deselected == []
    zero_session = SimpleNamespace(exitstatus=pytest.ExitCode.NO_TESTS_COLLECTED)
    zero_plugin.pytest_sessionfinish(zero_session, pytest.ExitCode.NO_TESTS_COLLECTED)
    assert zero_session.exitstatus == pytest.ExitCode.NO_TESTS_COLLECTED


def test_shard_plugin_xdist_controller_uses_workeroutput():
    controller_plugin = PytestShardPlugin(1, 2)
    node = SimpleNamespace(workeroutput={_HAD_ITEMS_BEFORE_SHARD_KEY: True, _SELECTED_COUNT_KEY: 0})
    controller_plugin.pytest_testnodedown(node, error=None)

    session = SimpleNamespace(exitstatus=pytest.ExitCode.NO_TESTS_COLLECTED)
    controller_plugin.pytest_sessionfinish(session, pytest.ExitCode.NO_TESTS_COLLECTED)
    assert session.exitstatus == pytest.ExitCode.OK


def test_shard_plugin_end_to_end_pytest_main(tmp_path, capsys):
    test_file = tmp_path / "test_sample.py"
    test_file.write_text(
        "import pytest\n\n"
        "@pytest.mark.parametrize('idx', [0, 1, 2, 3])\n"
        "def test_case(idx):\n"
        "    assert idx >= 0\n",
        encoding="utf-8",
    )

    class _Recorder:
        def __init__(self):
            self.ran = []

        def pytest_runtest_logreport(self, report):
            if report.when == "call":
                self.ran.append(report.nodeid)

    base_args = ["--noconftest", "-o", "addopts=", "-p", "no:cacheprovider", str(test_file)]

    rec1 = _Recorder()
    rc1 = pytest.main(base_args, plugins=[PytestShardPlugin(1, 2), rec1])
    out1 = capsys.readouterr().out

    rec2 = _Recorder()
    rc2 = pytest.main(base_args, plugins=[PytestShardPlugin(2, 2), rec2])
    out2 = capsys.readouterr().out

    assert rc1 == pytest.ExitCode.OK
    assert rc2 == pytest.ExitCode.OK
    assert "arcticdb-shard: 1/2" in out1
    assert "arcticdb-shard: 2/2" in out2
    assert len(rec1.ran) == 2
    assert len(rec2.ran) == 2
    assert set(rec1.ran).isdisjoint(rec2.ran)
    assert len(set(rec1.ran) | set(rec2.ran)) == 4

    # Filtering to a single test leaves one shard empty; that shard converts NO_TESTS_COLLECTED -> OK.
    narrow_args = ["--noconftest", "-o", "addopts=", "-p", "no:cacheprovider", "-k", "test_case[0]", str(test_file)]
    single_p1, single_rec1 = PytestShardPlugin(1, 2), _Recorder()
    single_p2, single_rec2 = PytestShardPlugin(2, 2), _Recorder()
    assert pytest.main(narrow_args, plugins=[single_p1, single_rec1]) == pytest.ExitCode.OK
    capsys.readouterr()
    assert pytest.main(narrow_args, plugins=[single_p2, single_rec2]) == pytest.ExitCode.OK
    capsys.readouterr()
    assert len(single_rec1.ran) + len(single_rec2.ran) == 1
    assert sorted([single_p1.selected_count, single_p2.selected_count]) == [0, 1]

    # When zero tests match before sharding, NO_TESTS_COLLECTED is preserved.
    miss_args = ["--noconftest", "-o", "addopts=", "-p", "no:cacheprovider", "-k", "does_not_exist", str(test_file)]
    assert pytest.main(miss_args, plugins=[PytestShardPlugin(1, 2)]) == pytest.ExitCode.NO_TESTS_COLLECTED
    capsys.readouterr()
