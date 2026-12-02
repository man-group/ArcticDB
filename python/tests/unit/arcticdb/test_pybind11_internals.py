"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import json
import subprocess
import sys

import pytest

from tests.util.mark import ARCTICDB_USING_CONDA, WINDOWS

LIST_PYBIND11_INTERNALS_KEYS = """
import ctypes, json
import arcticdb
api = ctypes.pythonapi
api.PyInterpreterState_Get.restype = ctypes.c_void_p
api.PyInterpreterState_GetDict.restype = ctypes.c_void_p
api.PyInterpreterState_GetDict.argtypes = [ctypes.c_void_p]
state = ctypes.cast(api.PyInterpreterState_GetDict(api.PyInterpreterState_Get()), ctypes.py_object).value
print(json.dumps([k for k in state if "pybind11_internals" in str(k)]))
"""


@pytest.mark.skipif(not WINDOWS or ARCTICDB_USING_CONDA, reason="mimalloc is only linked into Windows wheel builds")
def test_arcticdb_ext_uses_own_pybind11_internals_id():
    # arcticdb_ext allocates with mimalloc, so sharing pybind11 internals with a module on the CRT heap
    # makes one module free the other's allocations. Relies on pybind11 storing its internals in the
    # interpreter state dict under a key containing "pybind11_internals".
    out = subprocess.run(
        [sys.executable, "-c", LIST_PYBIND11_INTERNALS_KEYS], capture_output=True, text=True, check=True
    )
    keys = json.loads(out.stdout.strip().splitlines()[-1])
    assert any("_arcticdb_mimalloc" in key for key in keys), keys
