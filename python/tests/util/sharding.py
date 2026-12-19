"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import hashlib
from typing import Callable, Dict, List, Sequence, Tuple, TypeVar

import pytest

SHARD_ENV_VAR = "ARCTICDB_PYTEST_SHARD"
_HAD_ITEMS_BEFORE_SHARD_KEY = "arcticdb_shard_had_items"
_SELECTED_COUNT_KEY = "arcticdb_shard_selected"

_T = TypeVar("_T")


def parse_shard_spec(spec: str) -> Tuple[int, int]:
    """Parse a 1-based '<index>/<total>' shard spec (e.g. '1/2', '2/2')."""
    parts = spec.split("/")
    if len(parts) != 2:
        raise ValueError(f"Invalid {SHARD_ENV_VAR} value {spec!r}: expected '<index>/<total>' (e.g. '1/2')")
    try:
        shard_index = int(parts[0].strip())
        shard_count = int(parts[1].strip())
    except ValueError as exc:
        raise ValueError(f"Invalid {SHARD_ENV_VAR} value {spec!r}: index and total must be integers") from exc
    if shard_count < 1:
        raise ValueError(f"Invalid {SHARD_ENV_VAR} value {spec!r}: total shards must be >= 1")
    if not (1 <= shard_index <= shard_count):
        raise ValueError(
            f"Invalid {SHARD_ENV_VAR} value {spec!r}: shard index must be between 1 and {shard_count} (inclusive)"
        )
    return shard_index, shard_count


def _base_nodeid(nodeid: str) -> str:
    return nodeid.split("[", 1)[0].replace("\\", "/")


def _group_start_shard(base_id: str, shard_count: int) -> int:
    digest = hashlib.blake2b(base_id.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % shard_count


def _base_n_digit_sum(value: int, base: int) -> int:
    total = 0
    while value:
        value, digit = divmod(value, base)
        total += digit
    return total


def partition_items(
    items: Sequence[_T],
    shard_index: int,
    shard_count: int,
    key: Callable[[_T], str],
) -> Tuple[List[_T], List[_T]]:
    """Deterministically partition items into shard_count disjoint shards.

    Items sharing a base test nodeid (the prefix before '[') are distributed with the Prouhet-Thue-Morse
    sequence (base-N digit sum) starting from a deterministic blake2b offset of that base nodeid. Every
    block of N consecutive parametrizations hits all N shards once while cancelling Cartesian-product axis
    resonance (e.g. boolean or encoding-version inner parameters), preserving original relative order.
    """
    if shard_count < 1:
        raise ValueError(f"shard_count must be >= 1, got {shard_count}")
    if not (1 <= shard_index <= shard_count):
        raise ValueError(f"shard_index must be between 1 and {shard_count}, got {shard_index}")
    if shard_count == 1:
        return list(items), []

    target = shard_index - 1
    group_offsets: Dict[str, int] = {}
    group_counts: Dict[str, int] = {}
    selected: List[_T] = []
    deselected: List[_T] = []

    for item in items:
        base_id = _base_nodeid(key(item))
        offset = group_offsets.get(base_id)
        if offset is None:
            offset = _group_start_shard(base_id, shard_count)
            group_offsets[base_id] = offset
            pos = 0
        else:
            pos = group_counts[base_id]
        group_counts[base_id] = pos + 1

        if (offset + _base_n_digit_sum(pos, shard_count)) % shard_count == target:
            selected.append(item)
        else:
            deselected.append(item)

    return selected, deselected


class PytestShardPlugin:
    """Pytest plugin implementing deterministic test sharding via ARCTICDB_PYTEST_SHARD."""

    def __init__(self, shard_index: int, shard_count: int) -> None:
        self.shard_index = shard_index
        self.shard_count = shard_count
        self.had_items_before_shard = False
        self.selected_count = 0

    def pytest_report_header(self, config: pytest.Config) -> str:
        return f"arcticdb-shard: {self.shard_index}/{self.shard_count}"

    @pytest.hookimpl(trylast=True)
    def pytest_collection_modifyitems(self, config: pytest.Config, items: List[pytest.Item]) -> None:
        self.had_items_before_shard = bool(items)
        selected, deselected = partition_items(
            items,
            self.shard_index,
            self.shard_count,
            key=lambda item: item.nodeid,
        )
        self.selected_count = len(selected)
        if hasattr(config, "workeroutput"):
            config.workeroutput[_HAD_ITEMS_BEFORE_SHARD_KEY] = self.had_items_before_shard
            config.workeroutput[_SELECTED_COUNT_KEY] = self.selected_count
        if deselected:
            items[:] = selected
            config.hook.pytest_deselected(items=deselected)

    @pytest.hookimpl(optionalhook=True)
    def pytest_testnodedown(self, node, error) -> None:
        workeroutput = getattr(node, "workeroutput", None)
        if not workeroutput:
            return
        if workeroutput.get(_HAD_ITEMS_BEFORE_SHARD_KEY):
            self.had_items_before_shard = True
        self.selected_count = max(self.selected_count, int(workeroutput.get(_SELECTED_COUNT_KEY, 0)))

    def pytest_sessionfinish(self, session: pytest.Session, exitstatus: int) -> None:
        # When a narrow filter (e.g. -k) matches fewer tests than shard_count, a shard that receives
        # zero of those tests should succeed rather than failing CI with ExitCode.NO_TESTS_COLLECTED.
        if (
            self.had_items_before_shard
            and self.selected_count == 0
            and exitstatus == pytest.ExitCode.NO_TESTS_COLLECTED
        ):
            session.exitstatus = pytest.ExitCode.OK
