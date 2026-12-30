"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import ast
from dataclasses import dataclass
import importlib.util
import os
import re
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - Python < 3.11
    import tomli as tomllib

REPO_ROOT = Path(__file__).resolve().parent.parent
DEBUG_INFO_CMAKE = (REPO_ROOT / "cpp/CMake/debug_info.cmake").as_posix()
COMPILER_CACHE_CMAKE = (REPO_ROOT / "cpp/CMake/compiler_cache.cmake").as_posix()
PDB_CMAKE = (REPO_ROOT / "cpp/CMake/pdb_generation.cmake").as_posix()

_STRIPPED_ENV_KEYS = (
    "ARCTICDB_DEBUG_INFO_MODE",
    "ARCTICDB_CODE_COVERAGE_BUILD",
    "ARCTICDB_ARCHIVE_DEBUG_SYMBOLS",
)


@pytest.fixture(scope="module")
def cmake_bin() -> str:
    cmake = shutil.which("cmake")
    if not cmake:
        pytest.skip("cmake not installed")
    return cmake


def _clean_env(**overrides: str) -> dict[str, str]:
    env = os.environ.copy()
    for key in _STRIPPED_ENV_KEYS:
        env.pop(key, None)
    env.update(overrides)
    return env


def _load_setup_module():
    spec = importlib.util.spec_from_file_location("arcticdb_setup_test", REPO_ROOT / "setup.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _extract_env_value(workflow_text: str, key: str) -> str:
    match = re.search(rf"^\s+{re.escape(key)}:\s*(.+)$", workflow_text, flags=re.MULTILINE)
    assert match is not None, f"Missing env key {key!r}"
    return match.group(1).strip()


def _eval_bool_op(node: ast.BoolOp, ctx: dict[str, str]):
    is_and = isinstance(node.op, ast.And)
    if not is_and and not isinstance(node.op, ast.Or):
        raise AssertionError(f"Unsupported BoolOp: {ast.dump(node)}")
    val = is_and
    for sub in node.values:
        val = _eval_restricted_ast(sub, ctx)
        if bool(val) != is_and:
            return val
    return val


def _eval_compare(node: ast.Compare, ctx: dict[str, str]) -> bool:
    assert len(node.ops) == 1 and len(node.comparators) == 1
    left = _eval_restricted_ast(node.left, ctx)
    right = _eval_restricted_ast(node.comparators[0], ctx)
    if isinstance(node.ops[0], ast.Eq):
        return left == right
    if isinstance(node.ops[0], ast.NotEq):
        return left != right
    raise AssertionError(f"Unsupported Compare op: {ast.dump(node)}")


def _eval_call(node: ast.Call, ctx: dict[str, str]) -> bool:
    assert isinstance(node.func, ast.Name) and node.func.id == "startsWith" and len(node.args) == 2
    s = _eval_restricted_ast(node.args[0], ctx)
    prefix = _eval_restricted_ast(node.args[1], ctx)
    return str(s).startswith(str(prefix))


def _eval_restricted_ast(node: ast.AST, ctx: dict[str, str]):
    if isinstance(node, ast.Expression):
        return _eval_restricted_ast(node.body, ctx)
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name):
        return ctx[node.id]
    if isinstance(node, ast.BoolOp):
        return _eval_bool_op(node, ctx)
    if isinstance(node, ast.Compare):
        return _eval_compare(node, ctx)
    if isinstance(node, ast.Call):
        return _eval_call(node, ctx)
    raise AssertionError(f"Unsupported AST node in GHA expression: {ast.dump(node)}")


def _eval_gha_expr(
    expr: str,
    *,
    github_ref: str,
    inputs_ref: str = "",
    job_type: str = "",
    matrix_os: str = "",
    runner_os: str = "",
) -> str:
    inner = expr.strip()
    assert inner.startswith("${{") and inner.endswith("}}"), f"Not a GHA expression: {expr!r}"
    body = inner[3:-2].strip()
    py_expr = body.replace("&&", " and ").replace("||", " or ")
    py_expr = (
        py_expr.replace("github.ref", "github_ref")
        .replace("inputs.ref", "inputs_ref")
        .replace("inputs.job_type", "job_type")
        .replace("matrix.os", "matrix_os")
        .replace("runner.os", "runner_os")
    )
    tree = ast.parse(py_expr, mode="eval")
    result = _eval_restricted_ast(
        tree,
        {
            "github_ref": github_ref,
            "inputs_ref": inputs_ref,
            "job_type": job_type,
            "matrix_os": matrix_os,
            "runner_os": runner_os,
        },
    )
    assert isinstance(result, str), f"Expected str result for {expr!r}, got {result!r}"
    return result


def test_build_steps_workflow_debug_info_matrix():
    workflow = (REPO_ROOT / ".github/workflows/build_steps.yml").read_text(encoding="utf-8")

    cibw_match = re.search(r"CIBW_ENVIRONMENT_PASS_LINUX:(.*?)(?=\n\s+#|\n\s+[A-Z_]+:)", workflow, flags=re.DOTALL)
    assert cibw_match is not None
    cibw_pass = cibw_match.group(1).split()
    assert "ARCTICDB_ARCHIVE_DEBUG_SYMBOLS" in cibw_pass
    assert "ARCTICDB_DEBUG_INFO_MODE" in cibw_pass

    archive_expr = _extract_env_value(workflow, "ARCTICDB_ARCHIVE_DEBUG_SYMBOLS")
    mode_expr = _extract_env_value(workflow, "ARCTICDB_DEBUG_INFO_MODE")

    for job_type in ("build-python-wheels", "cpp-tests"):
        for os_name in ("linux", "windows", "macos"):
            assert (
                _eval_gha_expr(archive_expr, github_ref="refs/tags/v7.7.0", job_type=job_type, matrix_os=os_name)
                == "ON"
            )
            assert (
                _eval_gha_expr(mode_expr, github_ref="refs/tags/v7.7.0", job_type=job_type, matrix_os=os_name) == "FULL"
            )

    for ref in ("refs/heads/master", "refs/pull/1234/merge"):
        for os_name in ("linux", "windows", "macos"):
            assert (
                _eval_gha_expr(archive_expr, github_ref=ref, job_type="build-python-wheels", matrix_os=os_name) == "OFF"
            )
            assert (
                _eval_gha_expr(mode_expr, github_ref=ref, job_type="build-python-wheels", matrix_os=os_name) == "NONE"
            )

        assert _eval_gha_expr(mode_expr, github_ref=ref, job_type="cpp-tests", matrix_os="windows") == "NONE"
        assert _eval_gha_expr(mode_expr, github_ref=ref, job_type="cpp-tests", matrix_os="linux") == "LINE_TABLES"
        assert _eval_gha_expr(mode_expr, github_ref=ref, job_type="cpp-tests", matrix_os="macos") == "LINE_TABLES"

    # Explicit inputs.ref targeting a release tag also keeps FULL / ON.
    assert (
        _eval_gha_expr(
            archive_expr,
            github_ref="refs/heads/master",
            inputs_ref="refs/tags/v7.7.0",
            job_type="build-python-wheels",
            matrix_os="linux",
        )
        == "ON"
    )
    assert (
        _eval_gha_expr(
            mode_expr,
            github_ref="refs/heads/master",
            inputs_ref="refs/tags/v7.7.0",
            job_type="build-python-wheels",
            matrix_os="linux",
        )
        == "FULL"
    )


def test_conda_workflow_debug_info_wiring():
    workflow = (REPO_ROOT / ".github/workflows/compile_and_test_with_conda.yml").read_text(encoding="utf-8")

    build_step = workflow.split("- name: Build ArcticDB with conda", 1)[1].split("- name:", 1)[0]
    assert _extract_env_value(build_step, "ARCTICDB_DEBUG_INFO_MODE").strip("'\"") == "NONE"
    assert _extract_env_value(build_step, "ARCTICDB_ARCHIVE_DEBUG_SYMBOLS").strip("'\"") == "OFF"

    configure_step = workflow.split("- name: Configure C++ Tests", 1)[1].split("- name:", 1)[0]
    assert '-DARCTICDB_DEBUG_INFO_MODE="${ARCTICDB_DEBUG_INFO_MODE}"' in configure_step
    assert "^ARCTICDB_DEBUG_INFO_MODE:STRING=${ARCTICDB_DEBUG_INFO_MODE}$" in configure_step
    assert _extract_env_value(configure_step, "ARCTICDB_DEBUG_INFO_MODE").strip("'\"") == "NONE"


def test_analysis_workflow_asv_debug_info_wiring():
    workflow = (REPO_ROOT / ".github/workflows/analysis_workflow.yml").read_text(encoding="utf-8")
    asv_build_step = workflow.split("- name: Build project for ASV", 1)[1].split("- name:", 1)[0]
    assert _extract_env_value(asv_build_step, "ARCTICDB_DEBUG_INFO_MODE").strip("'\"") == "NONE"
    assert _extract_env_value(asv_build_step, "ARCTICDB_ARCHIVE_DEBUG_SYMBOLS").strip("'\"") == "OFF"


def test_pyproject_cibuildwheel_environment_pass():
    with (REPO_ROOT / "pyproject.toml").open("rb") as f:
        data = tomllib.load(f)
    env_pass = data["tool"]["cibuildwheel"]["environment-pass"]
    assert isinstance(env_pass, list)
    assert "ARCTICDB_DEBUG_INFO_MODE" in env_pass
    assert "ARCTICDB_ARCHIVE_DEBUG_SYMBOLS" in env_pass


def test_setup_cmake_env_args(monkeypatch):
    setup_mod = _load_setup_module()
    for key in ("ARCTICDB_VCPKG_INSTALLED_DIR", "ARCTICDB_DEBUG_INFO_MODE", "ARCTICDB_ARCHIVE_DEBUG_SYMBOLS"):
        monkeypatch.delenv(key, raising=False)
    assert setup_mod._cmake_env_args() == []

    monkeypatch.setenv("ARCTICDB_VCPKG_INSTALLED_DIR", "/opt/vcpkg")
    monkeypatch.setenv("ARCTICDB_DEBUG_INFO_MODE", "NONE")
    monkeypatch.setenv("ARCTICDB_ARCHIVE_DEBUG_SYMBOLS", "OFF")
    assert setup_mod._cmake_env_args() == [
        "-DVCPKG_INSTALLED_DIR=/opt/vcpkg",
        "-DARCTICDB_DEBUG_INFO_MODE=NONE",
        "-DARCTICDB_ARCHIVE_DEBUG_SYMBOLS=OFF",
    ]


@dataclass(frozen=True)
class ModeCase:
    env_val: str | None = None
    d_val: str | None = None
    coverage_env: str | None = None
    sanitizer: bool = False
    expected_mode: str = "FULL"
    expected_flag: str = "-ggdb"
    expected_san_flag: str = "-g"
    expected_cov: str = "OFF"
    expected_archive: str = "ON"
    should_fail: bool = False


@pytest.mark.parametrize(
    "case",
    [
        ModeCase(),
        ModeCase(env_val="full"),
        ModeCase(env_val="line_tables", expected_mode="LINE_TABLES", expected_flag="-g1", expected_san_flag="-g1"),
        ModeCase(
            env_val="NONE", expected_mode="NONE", expected_flag="-g0", expected_san_flag="-g0", expected_archive="OFF"
        ),
        ModeCase(d_val="LINE_TABLES", expected_mode="LINE_TABLES", expected_flag="-g1", expected_san_flag="-g1"),
        ModeCase(
            env_val="NONE",
            d_val="LINE_TABLES",
            expected_mode="LINE_TABLES",
            expected_flag="-g1",
            expected_san_flag="-g1",
        ),
        ModeCase(env_val="NONE", coverage_env="1", expected_cov="ON"),
        ModeCase(env_val="LINE_TABLES", coverage_env="1", expected_cov="ON"),
        ModeCase(
            env_val="NONE",
            coverage_env="0",
            expected_mode="NONE",
            expected_flag="-g0",
            expected_san_flag="-g0",
            expected_archive="OFF",
        ),
        ModeCase(
            env_val="NONE",
            coverage_env="",
            expected_mode="NONE",
            expected_flag="-g0",
            expected_san_flag="-g0",
            expected_archive="OFF",
        ),
        ModeCase(
            env_val="NONE",
            coverage_env="disabled",
            expected_mode="NONE",
            expected_flag="-g0",
            expected_san_flag="-g0",
            expected_archive="OFF",
        ),
        ModeCase(
            env_val="NONE", sanitizer=True, expected_mode="LINE_TABLES", expected_flag="-g1", expected_san_flag="-g1"
        ),
        ModeCase(env_val="FULL", sanitizer=True),
        ModeCase(env_val="BOGUS", should_fail=True),
    ],
)
def test_cmake_debug_info_mode_validation_and_flags(cmake_bin, tmp_path, case: ModeCase):
    script_path = tmp_path / "check_debug_info.cmake"
    script_path.write_text(
        textwrap.dedent(f"""
            cmake_minimum_required(VERSION 3.25)
            set(ARCTICDB_USING_ADDRESS_SANITIZER {"ON" if case.sanitizer else "OFF"})
            set(ARCTICDB_USING_THREAD_SANITIZER OFF)
            set(ARCTICDB_USING_UB_SANITIZER OFF)
            include("{DEBUG_INFO_CMAKE}")
            message(STATUS "RESULT_MODE=${{ARCTICDB_DEBUG_INFO_MODE}}")
            message(STATUS "RESULT_FLAG=${{ARCTICDB_DEBUG_INFO_FLAG}}")
            message(STATUS "RESULT_SAN_FLAG=${{ARCTICDB_SANITIZER_DEBUG_FLAG}}")
            message(STATUS "RESULT_COV=${{ARCTICDB_CODE_COVERAGE_ENABLED}}")
            message(STATUS "RESULT_ARCHIVE=${{ARCTICDB_ARCHIVE_DEBUG_SYMBOLS}}")
            """),
        encoding="utf-8",
    )

    cmd = [cmake_bin]
    if case.d_val is not None:
        cmd.append(f"-DARCTICDB_DEBUG_INFO_MODE={case.d_val}")
    cmd.extend(["-P", str(script_path)])

    overrides = {}
    if case.env_val is not None:
        overrides["ARCTICDB_DEBUG_INFO_MODE"] = case.env_val
    if case.coverage_env is not None:
        overrides["ARCTICDB_CODE_COVERAGE_BUILD"] = case.coverage_env
    proc = subprocess.run(cmd, check=False, env=_clean_env(**overrides), capture_output=True, text=True)
    if case.should_fail:
        assert proc.returncode != 0
        assert "Invalid ARCTICDB_DEBUG_INFO_MODE='BOGUS'" in proc.stderr + proc.stdout
    else:
        assert proc.returncode == 0, proc.stderr + proc.stdout
        assert f"RESULT_MODE={case.expected_mode}" in proc.stdout
        assert f"RESULT_FLAG={case.expected_flag}" in proc.stdout
        assert f"RESULT_SAN_FLAG={case.expected_san_flag}" in proc.stdout
        assert f"RESULT_COV={case.expected_cov}" in proc.stdout
        assert f"RESULT_ARCHIVE={case.expected_archive}" in proc.stdout


@pytest.mark.parametrize(
    ("env_val", "d_val", "expected", "should_fail"),
    [
        (None, None, "ON", False),
        ("ON", None, "ON", False),
        ("true", None, "ON", False),
        ("OFF", None, "OFF", False),
        ("0", None, "OFF", False),
        ("ON", "OFF", "OFF", False),
        ("ONN", None, "", True),
        (None, "enabled", "", True),
    ],
)
def test_cmake_archive_debug_symbols_validation(cmake_bin, tmp_path, env_val, d_val, expected, should_fail):
    script_path = tmp_path / "check_archive.cmake"
    script_path.write_text(
        textwrap.dedent(f"""
            cmake_minimum_required(VERSION 3.25)
            set(ARCTICDB_USING_ADDRESS_SANITIZER OFF)
            set(ARCTICDB_USING_THREAD_SANITIZER OFF)
            set(ARCTICDB_USING_UB_SANITIZER OFF)
            include("{DEBUG_INFO_CMAKE}")
            message(STATUS "RESULT_ARCHIVE=${{ARCTICDB_ARCHIVE_DEBUG_SYMBOLS}}")
            """),
        encoding="utf-8",
    )

    cmd = [cmake_bin]
    if d_val is not None:
        cmd.append(f"-DARCTICDB_ARCHIVE_DEBUG_SYMBOLS={d_val}")
    cmd.extend(["-P", str(script_path)])
    overrides = {} if env_val is None else {"ARCTICDB_ARCHIVE_DEBUG_SYMBOLS": env_val}
    proc = subprocess.run(cmd, check=False, env=_clean_env(**overrides), capture_output=True, text=True)
    if should_fail:
        assert proc.returncode != 0
        assert "Invalid ARCTICDB_ARCHIVE_DEBUG_SYMBOLS=" in proc.stderr + proc.stdout
    else:
        assert proc.returncode == 0, proc.stderr + proc.stdout
        assert f"RESULT_ARCHIVE={expected}" in proc.stdout


def test_cmake_compiler_cache_and_pdb_helpers_msvc(cmake_bin, tmp_path):
    cache_exe = Path(sys.executable).as_posix()

    def _run(mode: str, pdb_mode: str, ubsan: bool = False) -> subprocess.CompletedProcess[str]:
        script = tmp_path / f"check_msvc_{mode}_{pdb_mode}_{ubsan}.cmake"
        script.write_text(
            textwrap.dedent(f"""
                cmake_minimum_required(VERSION 3.25)
                set(MSVC TRUE)
                set(ARCTICDB_USING_ADDRESS_SANITIZER OFF)
                set(ARCTICDB_USING_THREAD_SANITIZER OFF)
                set(ARCTICDB_USING_UB_SANITIZER {"ON" if ubsan else "OFF"})
                set(ARCTICDB_PDB_GENERATION_MODE "{pdb_mode}")
                set(ARCTICDB_COMPILER_CACHE "CUSTOM")
                set(ARCTICDB_COMPILER_CACHE_PATH "{cache_exe}")
                set(CMAKE_CXX_COMPILE_OBJECT "<CMAKE_CXX_COMPILER> /Fd<TARGET_COMPILE_PDB> /c <SOURCE>")
                set(CMAKE_C_COMPILE_OBJECT "<CMAKE_C_COMPILER> /Fd<TARGET_COMPILE_PDB> /c <SOURCE>")
                include("{DEBUG_INFO_CMAKE}")
                include("{COMPILER_CACHE_CMAKE}")
                include("{PDB_CMAKE}")
                set(CMAKE_MSVC_DEBUG_INFORMATION_FORMAT "ProgramDatabase")
                set_arcticdb_compiler_cache()
                set_pdb_name_per_translation_unit(foo.cpp)
                strip_fd_from_compile_object()
                message(STATUS "CXX_LAUNCHER=${{CMAKE_CXX_COMPILER_LAUNCHER}}")
                message(STATUS "C_LAUNCHER=${{CMAKE_C_COMPILER_LAUNCHER}}")
                message(STATUS "CXX_OBJ=${{CMAKE_CXX_COMPILE_OBJECT}}")
                message(STATUS "C_OBJ=${{CMAKE_C_COMPILE_OBJECT}}")
                """),
            encoding="utf-8",
        )
        return subprocess.run(
            [cmake_bin, f"-DARCTICDB_DEBUG_INFO_MODE={mode}", "-P", str(script)],
            check=False,
            env=_clean_env(),
            capture_output=True,
            text=True,
        )

    # NONE + TARGET: compiler cache succeeds and sets launchers; strip_fd strips /Fd.
    proc_none_target = _run("NONE", "TARGET")
    assert proc_none_target.returncode == 0, proc_none_target.stderr + proc_none_target.stdout
    assert f"CXX_LAUNCHER={cache_exe}" in proc_none_target.stdout
    assert f"C_LAUNCHER={cache_exe}" in proc_none_target.stdout
    assert "/Fd<TARGET_COMPILE_PDB>" not in proc_none_target.stdout

    # NONE + TU: early-return guard skips per-TU PDB generation (which otherwise prints to stderr).
    proc_none_tu = _run("NONE", "TU")
    assert proc_none_tu.returncode == 0, proc_none_tu.stderr + proc_none_tu.stdout
    assert "will generate one pdb per translation unit" not in (proc_none_tu.stdout + proc_none_tu.stderr).lower()
    assert "/Fd<TARGET_COMPILE_PDB>" not in proc_none_tu.stdout

    # FULL + TU control: enters the per-TU PDB body (printing to stderr) before failing on script-mode build type.
    proc_full_tu = _run("FULL", "TU")
    assert "will generate one pdb per translation unit" in (proc_full_tu.stdout + proc_full_tu.stderr).lower()

    # FULL + TARGET: must still FATAL_ERROR.
    proc_full_target = _run("FULL", "TARGET")
    assert proc_full_target.returncode != 0
    assert "ARCTICDB_DEBUG_INFO_MODE=NONE" in proc_full_target.stderr + proc_full_target.stdout

    # NONE + TARGET + sanitizer: sanitizer promotes NONE -> LINE_TABLES before cache check, so must FATAL_ERROR.
    proc_san_target = _run("NONE", "TARGET", ubsan=True)
    assert proc_san_target.returncode != 0
    assert "ARCTICDB_DEBUG_INFO_MODE=NONE" in proc_san_target.stderr + proc_san_target.stdout
