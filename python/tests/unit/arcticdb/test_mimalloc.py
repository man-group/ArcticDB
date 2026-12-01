"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import os
import subprocess
import sys

import pytest

SCRIPT = """
import sys
import numpy as np
import pandas as pd
from arcticdb import Arctic
lib = Arctic("lmdb://" + sys.argv[1]).create_library("lib")
lib.write("sym", pd.DataFrame({"col": np.arange(100_000)}))
assert len(lib.read("sym").data) == 100_000
"""


@pytest.mark.skipif(sys.platform != "win32", reason="mimalloc is linked into arcticdb_ext on Windows only")
def test_arcticdb_ext_allocates_with_mimalloc(tmp_path):
    # mimalloc reports its own initialisation when MIMALLOC_VERBOSE is set. The C++ test Allocator.UsesMimalloc checks
    # the individual allocation paths, but does not run on Windows conda builds.
    env = dict(os.environ, MIMALLOC_VERBOSE="1")
    result = subprocess.run(
        [sys.executable, "-c", SCRIPT, str(tmp_path / "lmdb")], env=env, capture_output=True, text=True, timeout=300
    )
    assert result.returncode == 0, result.stderr
    assert "mimalloc: process init" in result.stderr + result.stdout
