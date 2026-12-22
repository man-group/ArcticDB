"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file LICENSE.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import re
from types import SimpleNamespace

import tests.conftest as root_conftest


class _FakeItem:
    def __init__(self, existing_marks=(), module_file=None, fixturenames=()):
        self._existing = set(existing_marks)
        self.added = []
        self.module = SimpleNamespace(__file__=module_file)
        self.fixturenames = list(fixturenames)

    def get_closest_marker(self, name):
        return name if name in self._existing else None

    def add_marker(self, marker):
        mark_name = marker.name if hasattr(marker, "name") else str(marker)
        self.added.append(mark_name)
        self._existing.add(mark_name)


def _pattern_matches(pattern, value):
    return pattern.lower() in value.lower() if isinstance(pattern, str) else bool(pattern.search(value))


def _reference_apply_hybrid_marks(item, source_values, rules):
    for mark_name, patterns in rules.items():
        if not item.get_closest_marker(mark_name) and any(
            _pattern_matches(pattern, value) for pattern in patterns for value in source_values
        ):
            item.add_marker(mark_name)


def test_compile_mark_rules_returns_normalized_rule_set():
    rx_a = re.compile(r"^baz_\d+$")
    rx_a_dup = re.compile(r"^baz_\d+$")
    rx_b = re.compile(r"^baz_\d+$", re.I)

    compiled = root_conftest._compile_mark_rules(
        {
            "first": ["FooBar", "foobar", "QUX"],
            "second": [rx_a, rx_a_dup, rx_b],
        }
    )

    assert compiled == root_conftest.CompiledMarkRuleSet(
        rules=(
            root_conftest.CompiledMarkRule(
                mark_name="first",
                str_patterns=("foobar", "qux"),
                regex_patterns=(),
            ),
            root_conftest.CompiledMarkRule(
                mark_name="second",
                str_patterns=(),
                regex_patterns=(rx_a, rx_b),
            ),
        )
    )


def test_resolve_marks_helpers_return_resolved_marks():
    compiled = root_conftest._compile_mark_rules(
        {
            "first": ["alpha"],
            "second": [re.compile(r"^beta_\d+$")],
        }
    )

    assert root_conftest._marks_for_single_value("my_ALPHA_fixture", compiled) == root_conftest.ResolvedMarks(
        mark_names=("first",)
    )
    assert root_conftest._resolve_compiled_marks(["beta_7", "my_alpha"], compiled) == root_conftest.ResolvedMarks(
        mark_names=("first", "second")
    )
    assert root_conftest._resolve_compiled_marks(["unrelated"], compiled) == root_conftest.ResolvedMarks(mark_names=())


def test_apply_hybrid_marks_matches_reference_and_memoizes():
    fixture_sets = [
        ("lmdb_version_store_v1", "sym"),
        ("lmdb_version_store_dynamic_schema_v2", "encoding_version"),
        ("s3_version_store_v1", "lib_name"),
        ("nfs_backed_s3_version_store_dynamic_schema_v2",),
        ("object_and_mem_and_lmdb_version_store", "tmp_path"),
        ("arctic_client", "lib_name"),
        ("arctic_client_lmdb", "lib_name"),
        ("azure_version_store_dynamic_schema",),
        ("mongo_version_store",),
        ("basic_store_delayed_deletes_v1", "basic_store_prune_previous"),
        ("in_memory_library_tiny_segment_dynamic",),
        ("tmp_path", "monkeypatch"),
        (),
    ]

    for fixtures in fixture_sets:
        expected_item = _FakeItem()
        actual_item = _FakeItem()
        _reference_apply_hybrid_marks(expected_item, fixtures, root_conftest.FIXTURES_TO_MARK)
        root_conftest.apply_hybrid_marks(actual_item, fixtures, root_conftest.FIXTURES_TO_MARK)
        assert actual_item.added == expected_item.added

        cached_item = _FakeItem()
        fixture_key = frozenset(fixtures)
        root_conftest.apply_hybrid_marks(cached_item, fixture_key, root_conftest.FIXTURES_TO_MARK)
        assert cached_item.added == expected_item.added
        assert root_conftest._FIXTURESET_MARKS_CACHE[fixture_key] == root_conftest.ResolvedMarks(
            mark_names=tuple(expected_item.added)
        )


def test_apply_hybrid_marks_deduplicates_existing_and_handles_custom_rules():
    existing_item = _FakeItem(existing_marks={"lmdb"})
    root_conftest.apply_hybrid_marks(existing_item, ["lmdb_version_store_v1"], root_conftest.FIXTURES_TO_MARK)
    assert "lmdb" not in existing_item.added
    assert "dynamic_strings" in existing_item.added

    custom_rules = {
        "custom_str": ["FooBar"],
        "custom_rx": [re.compile(r"^baz_\d+$")],
    }
    custom_item = _FakeItem()
    root_conftest.apply_hybrid_marks(custom_item, ["my_foobar_fixture", "baz_42"], custom_rules)
    assert custom_item.added == ["custom_str", "custom_rx"]


def test_pytest_collection_modifyitems_applies_marks_and_memoizes(monkeypatch):
    monkeypatch.setattr(root_conftest, "EXTENDED_MARKS", True)
    monkeypatch.setattr(root_conftest, "ALL_FIXTURE_NAMES", set())

    items = [
        _FakeItem(
            module_file="/repo/python/tests/unit/arcticdb/version_store/test_a.py",
            fixturenames=("lmdb_version_store_v1", "sym"),
        ),
        _FakeItem(
            module_file="/repo/python/tests/unit/arcticdb/version_store/test_a.py",
            fixturenames=("lmdb_version_store_v1", "sym"),
        ),
        _FakeItem(
            module_file="/repo/python/tests/integration/arcticdb/toolbox/test_b.py",
            fixturenames=("s3_version_store_v1",),
        ),
    ]

    root_conftest.pytest_collection_modifyitems(None, items)

    assert "unit" in items[0].added
    assert "version_store" in items[0].added
    assert "lmdb" in items[0].added
    assert "dynamic_strings" in items[0].added
    assert items[1].added == items[0].added
    assert "integration" in items[2].added
    assert "toolbox" in items[2].added
    assert "s3" in items[2].added
    cached = root_conftest._FIXTURESET_MARKS_CACHE[frozenset(("lmdb_version_store_v1", "sym"))]
    assert isinstance(cached, root_conftest.ResolvedMarks)
    assert "lmdb" in cached.mark_names
    assert "dynamic_strings" in cached.mark_names
    assert {"lmdb_version_store_v1", "sym", "s3_version_store_v1"} <= root_conftest.ALL_FIXTURE_NAMES


def test_pytest_collection_modifyitems_respects_extended_marks_opt_out(monkeypatch):
    monkeypatch.setattr(root_conftest, "EXTENDED_MARKS", False)
    item = _FakeItem(
        module_file="/repo/python/tests/unit/arcticdb/version_store/test_a.py",
        fixturenames=("lmdb_version_store_v1",),
    )

    root_conftest.pytest_collection_modifyitems(None, [item])

    assert item.added == []
