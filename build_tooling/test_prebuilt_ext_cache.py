"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from __future__ import annotations

import ast
import base64
import csv
import hashlib
import io
import json
import stat
import struct
import subprocess
import zipfile
from pathlib import Path

import pytest

import compute_cpp_hash as cch
import repack_wheel as rw

REPO_ROOT = Path(__file__).resolve().parent.parent


def _git(repo: Path, *args: str) -> str:
    proc = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"git {' '.join(args)} failed: {proc.stderr}"
    return proc.stdout


def _init_sample_git_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "ci-test@arcticdb.invalid")
    _git(repo, "config", "user.name", "CI Test")

    files = {
        "cpp/CMakeLists.txt": "cmake_minimum_required(VERSION 3.25)\n",
        "cpp/arcticdb/core.cpp": "int core() { return 1; }\n",
        "setup.py": "from setuptools import setup\n",
        "setup.cfg": "[metadata]\nname = arcticdb\n",
        "pyproject.toml": "[build-system]\nrequires = ['setuptools']\n",
        "environment-dev.yml": "name: arcticdb\ndependencies:\n  - python=3.11\n",
        ".gitmodules": '[submodule "cpp/vcpkg"]\n\tpath = cpp/vcpkg\n',
        ".github/actions/setup_conda_env/action.yml": "name: Setup Conda Environment\n",
        ".github/workflows/build_steps.yml": "name: __build_steps\n",
        ".github/workflows/compile_and_test_with_conda.yml": "name: Conda Build and Test\n",
        "docker/Dockerfile": "FROM centos:7\n",
        "docker/Dockerfile_clang": "FROM centos:7\n",
        "build_tooling/prep_cpp_build.sh": "#!/usr/bin/env bash\n",
        "build_tooling/vcpkg_caching.sh": "#!/usr/bin/env bash\n",
        "build_tooling/s3_archive_cache_lib.sh": "#!/usr/bin/env bash\n",
        "build_tooling/vcpkg_installed_cache.sh": "#!/usr/bin/env bash\n",
        "build_tooling/conda_env_cache.sh": "#!/usr/bin/env bash\n",
        "build_tooling/build_many_linux_image.sh": "#!/usr/bin/env bash\n",
        "build_tooling/run_gtest_sharded.sh": "#!/usr/bin/env bash\n",
        "build_tooling/run_benchmarks_sharded.py": "# run_benchmarks_sharded\n",
        "build_tooling/compute_cpp_hash.py": "# compute_cpp_hash\n",
        "build_tooling/repack_wheel.py": "# repack_wheel\n",
        "LICENSE.txt": "BSL 1.1\n",
        "NOTICE.txt": "Notice\n",
        "README.md": "# ArcticDB\n",
        "docs/index.md": "Docs\n",
        "python/arcticdb/__init__.py": "__version__ = 'dev'\n",
        "python/tests/unit/test_a.py": "def test_a(): pass\n",
    }
    for rel, content in files.items():
        path = repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")

    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", "initial")


def _commit_file(repo: Path, rel: str, content: str) -> None:
    path = repo / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    _git(repo, "add", rel)
    _git(repo, "commit", "-q", "-m", f"update {rel}")


def _write_conda_json(path: Path, packages: list[dict[str, str]]) -> Path:
    path.write_text(json.dumps(packages), encoding="utf-8")
    return path


def _make_python_source_tree(python_src: Path) -> None:
    files = {
        "arcticdb/__init__.py": "__version__ = 'dev-updated'\n",
        "arcticdb/mod.py": "VALUE = 42\n",
        "arcticdb/new_subpkg/__init__.py": "",
        "arcticdb/new_subpkg/feature.py": "def feat(): return 'new'\n",
        "arcticc/__init__.py": "",
        "arcticc/pb2/__init__.py": "# pb2 loader\n",
        "benchmarks/__init__.py": "",
        "benchmarks/bench_read.py": "def run(): pass\n",
        "tests/__init__.py": "",
        "tests/unit/__init__.py": "",
        "tests/unit/test_ignored.py": "assert True\n",
        ".hidden/__init__.py": "",
        ".hidden/secret.py": "X = 1\n",
        "__pycache__/__init__.py": "",
        "__pycache__/cached.py": "Y = 2\n",
        "not_a_package/nested/__init__.py": "",
        "not_a_package/nested/skipped.py": "Z = 3\n",
    }
    for rel, content in files.items():
        path = python_src / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")


def _build_synthetic_wheel(
    wheel_dir: Path,
    *,
    wheel_name: str,
    ext_name: str,
    ext_bytes: bytes = b"\x7fELFprebuilt-ext",
    ext_mode: int | None = 0o755,
    extra_native: dict[str, tuple[bytes, int | None]] | None = None,
    proto_versions: tuple[str, ...] = ("4", "5", "6", "7"),
    dist_info: str = "arcticdb-0.0.0.dev0.dist-info",
    include_metadata: bool = True,
    extra_entries: dict[str, bytes | tuple[bytes, int]] | None = None,
) -> Path:
    wheel_dir.mkdir(parents=True, exist_ok=True)
    wheel_path = wheel_dir / wheel_name
    rows: list[tuple[str, str, str]] = []

    def _add(
        zf: zipfile.ZipFile,
        name: str,
        data: bytes,
        mode: int | None = 0o644,
        raw_mode: int | None = None,
    ) -> None:
        info = zipfile.ZipInfo(filename=name, date_time=(2024, 1, 1, 0, 0, 0))
        info.compress_type = zipfile.ZIP_DEFLATED
        if raw_mode is not None:
            info.create_system = 3
            info.external_attr = raw_mode << 16
        elif mode is not None:
            info.create_system = 3
            info.external_attr = (stat.S_IFREG | mode) << 16
        zf.writestr(info, data)
        rows.append((name, rw.record_hash(data), str(len(data))))

    with zipfile.ZipFile(wheel_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("arcticdb/", b"")
        _add(zf, ext_name, ext_bytes, mode=ext_mode)
        for native_name, (native_bytes, native_mode) in (extra_native or {}).items():
            _add(zf, native_name, native_bytes, mode=native_mode)

        for ver in proto_versions:
            _add(zf, f"arcticdb/proto/{ver}/arcticc/pb2/storage_pb2.py", f"# generated proto v{ver}\n".encode("utf-8"))

        _add(zf, "arcticdb/__init__.py", b"__version__ = 'stale'\n")
        _add(zf, "arcticdb/removed_old.py", b"OLD = True\n")
        _add(zf, "arcticc/__init__.py", b"# stale arcticc\n")

        if include_metadata:
            _add(zf, f"{dist_info}/METADATA", b"Metadata-Version: 2.1\nName: arcticdb\nVersion: 0.0.0.dev0\n")
        _add(zf, f"{dist_info}/WHEEL", b"Wheel-Version: 1.0\nGenerator: bdist_wheel\nRoot-Is-Purelib: false\n")
        _add(
            zf,
            f"{dist_info}/entry_points.txt",
            b"[console_scripts]\narcticdb_update_storage = arcticdb.scripts.update_storage:main\n",
        )
        _add(zf, f"{dist_info}/licenses/LICENSE.txt", b"BSL 1.1\n")
        _add(zf, f"{dist_info}/top_level.txt", b"arcticdb\narcticdb_ext\n")

        for extra_name, extra_val in (extra_entries or {}).items():
            if isinstance(extra_val, tuple):
                extra_data, extra_raw_mode = extra_val
                _add(zf, extra_name, extra_data, mode=None, raw_mode=extra_raw_mode)
            else:
                _add(zf, extra_name, extra_val)

        record_bytes = rw.format_record(rows, dist_info)
        zf.writestr(rw.make_text_zip_info(f"{dist_info}/RECORD"), record_bytes)

    return wheel_path


def _run_repack(cached_dir: Path, python_src: Path, out_dir: Path, *, py3: int = 11, os_name: str = "linux") -> int:
    return rw.main(
        [
            "--cached-wheel-dir",
            str(cached_dir),
            "--python-src",
            str(python_src),
            "--output-dir",
            str(out_dir),
            "--expected-py3",
            str(py3),
            "--expected-os",
            os_name,
            "--verify",
        ]
    )


def _extract_setup_proto_keys(setup_py: Path) -> tuple[str, ...]:
    tree = ast.parse(setup_py.read_text(encoding="utf-8"))
    compile_proto = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "CompileProto")
    assign = next(
        s
        for s in compile_proto.body
        if isinstance(s, ast.Assign)
        and isinstance(s.targets[0], ast.Name)
        and s.targets[0].id == "_PROTOBUF_TO_GRPC_VERSION"
    )
    return tuple(ast.literal_eval(assign.value).keys())


def _assert_pep427_record(zf: zipfile.ZipFile, dist_info: str) -> None:
    names = set(zf.namelist())
    record_rows = list(csv.reader(io.StringIO(zf.read(f"{dist_info}/RECORD").decode("utf-8"))))
    assert {row[0] for row in record_rows} == names
    for arcname, hash_spec, size_str in record_rows:
        if arcname == f"{dist_info}/RECORD":
            assert hash_spec == ""
            assert size_str == ""
            continue
        payload = zf.read(arcname)
        expected_b64 = base64.urlsafe_b64encode(hashlib.sha256(payload).digest()).rstrip(b"=").decode("ascii")
        assert "=" not in expected_b64
        assert hash_spec == f"sha256={expected_b64}"
        assert size_str == str(len(payload))


# ---------------------------------------------------------------------------
# compute_cpp_hash tests
# ---------------------------------------------------------------------------


def test_compute_cpp_hash_is_deterministic_and_writes_github_output(tmp_path):
    repo = tmp_path / "repo"
    _init_sample_git_repo(repo)
    gh_out = tmp_path / "github_output.txt"

    r1 = cch.compute_cpp_hash("wheel", "prebuilt-wheel-v1-linux-cp311", extras=["b=2", "a=1"], repo_root=repo)
    r2 = cch.compute_cpp_hash("wheel", "prebuilt-wheel-v1-linux-cp311", extras=["a=1", "b=2"], repo_root=repo)
    assert r1 == r2
    assert r1.conda_env_hash is None
    assert r1.cache_key == f"prebuilt-wheel-v1-linux-cp311-{r1.cpp_hash[:32]}"

    rc = cch.main(
        [
            "--mode",
            "wheel",
            "--key-prefix",
            "prebuilt-wheel-v1-linux-cp311",
            "--extra",
            "a=1",
            "--extra",
            "b=2",
            "--repo-root",
            str(repo),
            "--github-output",
            str(gh_out),
        ]
    )
    assert rc == 0
    lines = dict(line.split("=", 1) for line in gh_out.read_text(encoding="utf-8").splitlines())
    assert lines == {"cpp_hash": r1.cpp_hash, "cache_key": r1.cache_key}


def test_compute_cpp_hash_invariant_to_python_tests_docs_and_readme(tmp_path):
    repo = tmp_path / "repo"
    _init_sample_git_repo(repo)
    conda_json = _write_conda_json(
        tmp_path / "conda.json",
        [{"name": "python", "version": "3.11.9", "build_string": "h1234_0"}],
    )

    before_wheel = cch.compute_cpp_hash("wheel", "w", repo_root=repo).cpp_hash
    before_conda = cch.compute_cpp_hash("conda", "c", conda_list_json=conda_json, repo_root=repo).cpp_hash
    before_tests = cch.compute_cpp_hash("cpp-tests", "t", repo_root=repo).cpp_hash
    before_conda_tests = cch.compute_cpp_hash("cpp-tests", "ct", conda_list_json=conda_json, repo_root=repo).cpp_hash

    _commit_file(repo, "python/arcticdb/__init__.py", "__version__ = 'changed'\n")
    _commit_file(repo, "python/arcticdb/new_module.py", "def f(): return 1\n")
    _commit_file(repo, "python/tests/unit/test_a.py", "def test_a(): assert 1 == 1\n")
    _commit_file(repo, "docs/index.md", "Updated docs\n")
    _commit_file(repo, "README.md", "# Updated README\n")

    assert cch.compute_cpp_hash("wheel", "w", repo_root=repo).cpp_hash == before_wheel
    assert cch.compute_cpp_hash("conda", "c", conda_list_json=conda_json, repo_root=repo).cpp_hash == before_conda
    assert cch.compute_cpp_hash("cpp-tests", "t", repo_root=repo).cpp_hash == before_tests
    assert (
        cch.compute_cpp_hash("cpp-tests", "ct", conda_list_json=conda_json, repo_root=repo).cpp_hash
        == before_conda_tests
    )


@pytest.mark.parametrize(
    "changed_path",
    [
        "cpp/arcticdb/core.cpp",
        "setup.py",
        "setup.cfg",
        "pyproject.toml",
        ".gitmodules",
        ".github/workflows/build_steps.yml",
        "build_tooling/prep_cpp_build.sh",
        "build_tooling/vcpkg_caching.sh",
        "build_tooling/s3_archive_cache_lib.sh",
        "build_tooling/vcpkg_installed_cache.sh",
        "build_tooling/build_many_linux_image.sh",
        "build_tooling/compute_cpp_hash.py",
        "build_tooling/repack_wheel.py",
        "LICENSE.txt",
        "NOTICE.txt",
    ],
)
def test_compute_cpp_hash_wheel_sensitive_to_cpp_and_build_inputs(tmp_path, changed_path):
    repo = tmp_path / "repo"
    _init_sample_git_repo(repo)
    before = cch.compute_cpp_hash("wheel", "w", repo_root=repo).cpp_hash

    _commit_file(repo, changed_path, "modified-content\n")
    after = cch.compute_cpp_hash("wheel", "w", repo_root=repo).cpp_hash
    assert after != before


@pytest.mark.parametrize(
    ("mode", "use_conda", "changed_path"),
    [
        ("cpp-tests", False, ".github/workflows/build_steps.yml"),
        ("cpp-tests", False, ".gitmodules"),
        ("cpp-tests", False, "docker/Dockerfile"),
        ("cpp-tests", False, "docker/Dockerfile_clang"),
        ("cpp-tests", False, "build_tooling/s3_archive_cache_lib.sh"),
        ("cpp-tests", False, "build_tooling/vcpkg_installed_cache.sh"),
        ("cpp-tests", False, "build_tooling/run_benchmarks_sharded.py"),
        ("cpp-tests", False, "build_tooling/compute_cpp_hash.py"),
        ("conda", True, ".github/actions/setup_conda_env/action.yml"),
        ("conda", True, ".github/workflows/compile_and_test_with_conda.yml"),
        ("conda", True, ".gitmodules"),
        ("conda", True, "build_tooling/s3_archive_cache_lib.sh"),
        ("conda", True, "build_tooling/conda_env_cache.sh"),
        ("conda", True, "build_tooling/compute_cpp_hash.py"),
        ("cpp-tests", True, ".github/actions/setup_conda_env/action.yml"),
        ("cpp-tests", True, ".github/workflows/compile_and_test_with_conda.yml"),
        ("cpp-tests", True, ".gitmodules"),
        ("cpp-tests", True, "build_tooling/s3_archive_cache_lib.sh"),
        ("cpp-tests", True, "build_tooling/conda_env_cache.sh"),
        ("cpp-tests", True, "build_tooling/compute_cpp_hash.py"),
    ],
)
def test_compute_cpp_hash_conda_and_cpp_tests_sensitive_to_workflow_and_docker_inputs(
    tmp_path, mode, use_conda, changed_path
):
    repo = tmp_path / "repo"
    _init_sample_git_repo(repo)
    conda_json = (
        _write_conda_json(tmp_path / "conda.json", [{"name": "python", "version": "3.11.9", "build_string": "h1_0"}])
        if use_conda
        else None
    )
    before = cch.compute_cpp_hash(mode, "k", conda_list_json=conda_json, repo_root=repo).cpp_hash
    _commit_file(repo, changed_path, "modified-content\n")
    after = cch.compute_cpp_hash(mode, "k", conda_list_json=conda_json, repo_root=repo).cpp_hash
    assert after != before


def test_compute_cpp_hash_sensitive_to_submodule_gitlink_change(tmp_path):
    repo = tmp_path / "repo"
    _init_sample_git_repo(repo)

    _git(repo, "update-index", "--add", "--cacheinfo", f"160000,{'1' * 40},cpp/third_party/mock_sub")
    _git(repo, "commit", "-q", "-m", "add submodule gitlink v1")
    res_v1 = cch.compute_cpp_hash("wheel", "w", repo_root=repo)
    assert res_v1.submodule_count == 1

    _git(repo, "update-index", "--add", "--cacheinfo", f"160000,{'2' * 40},cpp/third_party/mock_sub")
    _git(repo, "commit", "-q", "-m", "bump submodule gitlink v2")
    res_v2 = cch.compute_cpp_hash("wheel", "w", repo_root=repo)
    assert res_v2.submodule_count == 1
    assert res_v2.cpp_hash != res_v1.cpp_hash


def test_compute_cpp_hash_conda_sensitive_to_env_yml_and_conda_list_json(tmp_path):
    repo = tmp_path / "repo"
    _init_sample_git_repo(repo)

    pkgs_a = [
        {"name": "libprotobuf", "version": "5.28.2", "build_string": "h111_0"},
        {"name": "python", "version": "3.11.9", "build_string": "h222_0"},
    ]
    j_a = _write_conda_json(tmp_path / "a.json", pkgs_a)
    j_reordered = _write_conda_json(tmp_path / "reordered.json", list(reversed(pkgs_a)))
    j_ver = _write_conda_json(tmp_path / "ver.json", [{**pkgs_a[0], "version": "5.28.3"}, pkgs_a[1]])
    j_build = _write_conda_json(tmp_path / "build.json", [{**pkgs_a[0], "build_string": "h111_1"}, pkgs_a[1]])

    res_a = cch.compute_cpp_hash("conda", "c", conda_list_json=j_a, repo_root=repo)
    res_reordered = cch.compute_cpp_hash("conda", "c", conda_list_json=j_reordered, repo_root=repo)
    res_ver = cch.compute_cpp_hash("conda", "c", conda_list_json=j_ver, repo_root=repo)
    res_build = cch.compute_cpp_hash("conda", "c", conda_list_json=j_build, repo_root=repo)

    assert res_a.conda_env_hash == res_reordered.conda_env_hash
    assert res_a.cpp_hash == res_reordered.cpp_hash
    assert res_ver.conda_env_hash != res_a.conda_env_hash
    assert res_ver.cpp_hash != res_a.cpp_hash
    assert res_build.conda_env_hash != res_a.conda_env_hash
    assert res_build.cpp_hash != res_a.cpp_hash

    wheel_before = cch.compute_cpp_hash("wheel", "w", repo_root=repo).cpp_hash
    _commit_file(repo, "environment-dev.yml", "name: arcticdb\ndependencies:\n  - python=3.12\n")
    res_env_edit = cch.compute_cpp_hash("conda", "c", conda_list_json=j_a, repo_root=repo)
    assert res_env_edit.cpp_hash != res_a.cpp_hash
    assert cch.compute_cpp_hash("wheel", "w", repo_root=repo).cpp_hash == wheel_before

    gh_out = tmp_path / "conda_out.txt"
    cch.write_github_output(gh_out, res_a)
    written = dict(line.split("=", 1) for line in gh_out.read_text(encoding="utf-8").splitlines())
    assert written == {
        "cpp_hash": res_a.cpp_hash,
        "conda_env_hash": res_a.conda_env_hash,
        "cache_key": res_a.cache_key,
    }


def test_compute_cpp_hash_cpp_tests_mode_and_extras_sensitivity(tmp_path):
    repo = tmp_path / "repo"
    _init_sample_git_repo(repo)
    conda_json = _write_conda_json(
        tmp_path / "conda.json",
        [{"name": "python", "version": "3.11.9", "build_string": "h1234_0"}],
    )

    base = cch.compute_cpp_hash("cpp-tests", "t", extras=["bench_mode=pr", "os=linux"], repo_root=repo)
    assert base.variant == "cpp-tests-wheel"
    full_bench = cch.compute_cpp_hash("cpp-tests", "t", extras=["bench_mode=full", "os=linux"], repo_root=repo)
    assert base.cpp_hash != full_bench.cpp_hash

    conda_base = cch.compute_cpp_hash(
        "cpp-tests", "ct", extras=["platform=linux_64"], conda_list_json=conda_json, repo_root=repo
    )
    assert conda_base.variant == "cpp-tests-conda"
    assert conda_base.conda_env_hash is not None

    wheel_before = cch.compute_cpp_hash("wheel", "w", repo_root=repo).cpp_hash
    _commit_file(repo, "build_tooling/run_gtest_sharded.sh", "#!/usr/bin/env bash\necho changed\n")
    after_gtest_edit = cch.compute_cpp_hash("cpp-tests", "t", extras=["bench_mode=pr", "os=linux"], repo_root=repo)
    conda_after_gtest = cch.compute_cpp_hash(
        "cpp-tests", "ct", extras=["platform=linux_64"], conda_list_json=conda_json, repo_root=repo
    )
    assert after_gtest_edit.cpp_hash != base.cpp_hash
    assert conda_after_gtest.cpp_hash != conda_base.cpp_hash
    assert cch.compute_cpp_hash("wheel", "w", repo_root=repo).cpp_hash == wheel_before

    conda_bumped_json = _write_conda_json(
        tmp_path / "conda_bumped.json",
        [{"name": "python", "version": "3.11.10", "build_string": "h1234_0"}],
    )
    conda_after_pkg = cch.compute_cpp_hash(
        "cpp-tests", "ct", extras=["platform=linux_64"], conda_list_json=conda_bumped_json, repo_root=repo
    )
    assert conda_after_pkg.cpp_hash != conda_after_gtest.cpp_hash


def test_compute_cpp_hash_validation_errors(tmp_path):
    repo = tmp_path / "repo"
    _init_sample_git_repo(repo)
    conda_json = _write_conda_json(
        tmp_path / "conda.json",
        [{"name": "python", "version": "3.11.9", "build_string": "h1234_0"}],
    )

    with pytest.raises(ValueError, match="conda-list-json is required"):
        cch.compute_cpp_hash("conda", "c", repo_root=repo)
    with pytest.raises(ValueError, match="not supported in wheel mode"):
        cch.compute_cpp_hash("wheel", "w", conda_list_json=conda_json, repo_root=repo)
    with pytest.raises(ValueError, match="expected KEY=VALUE"):
        cch.compute_cpp_hash("wheel", "w", extras=["bad_extra"], repo_root=repo)
    with pytest.raises(ValueError, match="Duplicate --extra key"):
        cch.compute_cpp_hash("wheel", "w", extras=["a=1", "a=2"], repo_root=repo)
    with pytest.raises(ValueError, match="Invalid --key-prefix"):
        cch.compute_cpp_hash("wheel", "bad,prefix", repo_root=repo)
    with pytest.raises(ValueError, match="newlines are not allowed"):
        cch.compute_cpp_hash("wheel", "w", extras=["a=1\nb=2"], repo_root=repo)


def test_compute_cpp_hash_missing_git_path_and_git_failure(tmp_path):
    repo = tmp_path / "repo"
    _init_sample_git_repo(repo)
    _git(repo, "rm", "-q", "NOTICE.txt")
    _git(repo, "commit", "-q", "-m", "remove NOTICE.txt")
    with pytest.raises(RuntimeError, match="NOTICE.txt"):
        cch.compute_cpp_hash("wheel", "w", repo_root=repo)

    not_a_repo = tmp_path / "not_a_repo"
    not_a_repo.mkdir()
    with pytest.raises(RuntimeError, match="git ls-tree failed"):
        cch.compute_cpp_hash("wheel", "w", repo_root=not_a_repo)


def test_compute_cpp_hash_stamp_write_and_verify(tmp_path, capsys):
    stamp = tmp_path / "nested" / "stamp.json"
    expected_hash = "a" * 64

    assert (
        cch.main(
            [
                "--write-stamp",
                str(stamp),
                "--expected-hash",
                expected_hash,
                "--commit",
                "deadbeef1234",
                "--run-id",
                "987654",
            ]
        )
        == 0
    )
    assert json.loads(stamp.read_text(encoding="utf-8")) == {
        "commit": "deadbeef1234",
        "cpp_hash": expected_hash,
        "run_id": "987654",
    }

    assert cch.main(["--verify-stamp", str(stamp), "--expected-hash", expected_hash]) == 0
    out, err = capsys.readouterr()
    assert "deadbeef1234" in out
    assert "987654" in out
    assert err == ""

    assert cch.main(["--verify-stamp", str(stamp), "--expected-hash", "b" * 64]) == 1
    assert "hash mismatch" in capsys.readouterr().err

    stamp.write_text("{corrupt json", encoding="utf-8")
    assert cch.main(["--verify-stamp", str(stamp), "--expected-hash", expected_hash]) == 1
    assert "Invalid pass-sentinel stamp" in capsys.readouterr().err

    stamp.write_text('["not", "an", "object"]\n', encoding="utf-8")
    assert cch.main(["--verify-stamp", str(stamp), "--expected-hash", expected_hash]) == 1
    assert "expected JSON object" in capsys.readouterr().err

    missing_stamp = tmp_path / "missing_stamp.json"
    assert cch.main(["--verify-stamp", str(missing_stamp), "--expected-hash", expected_hash]) == 1
    assert "not found" in capsys.readouterr().err


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["--mode", "wheel"],
        ["--key-prefix", "w"],
        ["--mode", "wheel", "--key-prefix", "w", "--expected-hash", "a" * 64],
        ["--write-stamp", "s.json", "--verify-stamp", "s.json", "--expected-hash", "a" * 64],
        ["--write-stamp", "s.json", "--expected-hash", "a" * 64],
        ["--write-stamp", "s.json", "--expected-hash", "", "--commit", "c", "--run-id", "1"],
        ["--write-stamp", "s.json", "--expected-hash", "a" * 64, "--commit", "c", "--run-id", "1", "--mode", "wheel"],
        ["--verify-stamp", "s.json"],
        ["--verify-stamp", "s.json", "--expected-hash", ""],
        ["--verify-stamp", "s.json", "--expected-hash", "a" * 64, "--commit", "c"],
        ["--verify-stamp", "s.json", "--expected-hash", "a" * 64, "--key-prefix", "w"],
    ],
)
def test_compute_cpp_hash_invalid_cli_combinations(argv):
    with pytest.raises(SystemExit) as exc_info:
        cch.main(argv)
    assert exc_info.value.code == 2


def test_compute_cpp_hash_on_real_repo_captures_all_submodules(tmp_path):
    conda_json = _write_conda_json(
        tmp_path / "conda.json",
        [{"name": "python", "version": "3.11.9", "build_string": "h1234_0"}],
    )
    res_wheel = cch.compute_cpp_hash("wheel", "prebuilt-wheel-v1-test", extras=["schema=v1"], repo_root=REPO_ROOT)
    assert res_wheel.submodule_count >= 8
    assert res_wheel.tree_entries_count > 1000
    assert len(res_wheel.cpp_hash) == 64

    res_conda = cch.compute_cpp_hash("conda", "c", conda_list_json=conda_json, repo_root=REPO_ROOT)
    assert res_conda.submodule_count >= 8
    res_tests = cch.compute_cpp_hash("cpp-tests", "t", repo_root=REPO_ROOT)
    assert res_tests.submodule_count >= 8
    res_conda_tests = cch.compute_cpp_hash("cpp-tests", "ct", conda_list_json=conda_json, repo_root=REPO_ROOT)
    assert res_conda_tests.submodule_count >= 8


# ---------------------------------------------------------------------------
# repack_wheel tests
# ---------------------------------------------------------------------------


def test_repack_wheel_proto_versions_stay_in_sync_with_setup_py():
    assert rw.PROTOBUF_VERSIONS == _extract_setup_proto_keys(REPO_ROOT / "setup.py")
    assert rw.expected_proto_versions(9) == ("3", "4", "5", "6")
    assert rw.expected_proto_versions(10) == ("3", "4", "5", "6", "7")
    assert rw.expected_proto_versions(11) == ("4", "5", "6", "7")
    assert rw.expected_proto_versions(12) == ("4", "5", "6", "7")
    assert rw.expected_proto_versions(13) == ("5", "6", "7")
    assert rw.expected_proto_versions(14) == ("6", "7")


def test_discover_packages_matches_arcticdb_layout():
    pkgs = rw.discover_packages(REPO_ROOT / "python")
    assert "arcticdb" in pkgs
    assert "arcticdb.version_store" in pkgs
    assert "arcticc" in pkgs
    assert "arcticc.pb2" in pkgs
    assert "benchmarks" in pkgs
    assert not any(p == "tests" or p.startswith("tests.") for p in pkgs)


@pytest.mark.parametrize(
    ("expected_os", "expected_py3", "wheel_name", "ext_name", "ext_mode", "extra_native"),
    [
        (
            "linux",
            9,
            "arcticdb-0.0.0.dev0-cp39-cp39-manylinux_2_17_x86_64.whl",
            "arcticdb_ext.cpython-39-x86_64-linux-gnu.so",
            0o755,
            {"arcticdb.libs/libzstd-abcd.so.1": (b"\x7fELFlibzstd", 0o755)},
        ),
        (
            "linux",
            11,
            "arcticdb-0.0.0.dev0-cp311-cp311-manylinux_2_17_x86_64.manylinux2014_x86_64.whl",
            "arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
            0o755,
            {"arcticdb.libs/libzstd-abcd.so.1": (b"\x7fELFlibzstd", 0o755)},
        ),
        (
            "macos",
            12,
            "arcticdb-0.0.0.dev0-cp312-cp312-macosx_15_0_arm64.whl",
            "arcticdb_ext.cpython-312-darwin.so",
            0o755,
            {"arcticdb/.dylibs/libssl.3.dylib": (b"\xcf\xfa\xed\xfelibssl", 0o755)},
        ),
        (
            "macos",
            14,
            "arcticdb-0.0.0.dev0-cp314-cp314-macosx_15_0_arm64.whl",
            "arcticdb_ext.cpython-314-darwin.so",
            0o755,
            {"arcticdb/.dylibs/libssl.3.dylib": (b"\xcf\xfa\xed\xfelibssl", 0o755)},
        ),
        (
            "windows",
            11,
            "arcticdb-0.0.0.dev0-cp311-cp311-win_amd64.whl",
            "arcticdb_ext.cp311-win_amd64.pyd",
            None,
            {"vcruntime140.dll": (b"MZwin-dll", None)},
        ),
    ],
)
def test_repack_wheel_success_across_platforms(
    tmp_path, expected_os, expected_py3, wheel_name, ext_name, ext_mode, extra_native
):
    cached_dir = tmp_path / "cached"
    python_src = tmp_path / "python"
    out_dir = tmp_path / "wheelhouse"
    _make_python_source_tree(python_src)

    # Local stray proto file in python_src must never shadow cached wheel's generated protos.
    local_proto = python_src / "arcticdb" / "proto" / "4" / "arcticc" / "pb2" / "storage_pb2.py"
    local_proto.parent.mkdir(parents=True, exist_ok=True)
    (python_src / "arcticdb" / "proto" / "__init__.py").write_text("", encoding="utf-8")
    local_proto.write_text("# local stray\n", encoding="utf-8")

    expected_protos = rw.expected_proto_versions(expected_py3)
    ext_bytes = b"\x7fELFnative-binary-payload"
    _build_synthetic_wheel(
        cached_dir,
        wheel_name=wheel_name,
        ext_name=ext_name,
        ext_bytes=ext_bytes,
        ext_mode=ext_mode,
        extra_native=extra_native,
        proto_versions=expected_protos,
    )

    assert _run_repack(cached_dir, python_src, out_dir, py3=expected_py3, os_name=expected_os) == 0

    out_wheel = out_dir / wheel_name
    assert out_wheel.is_file()
    assert not (out_dir / f"{wheel_name}.tmp").exists()

    with zipfile.ZipFile(out_wheel, "r") as zf:
        assert zf.testzip() is None
        names = set(zf.namelist())

        assert zf.read("arcticdb/__init__.py") == (python_src / "arcticdb" / "__init__.py").read_bytes()
        assert zf.read("arcticdb/mod.py") == b"VALUE = 42\n"
        assert zf.read("arcticdb/new_subpkg/feature.py") == b"def feat(): return 'new'\n"
        assert zf.read("arcticc/pb2/__init__.py") == b"# pb2 loader\n"
        assert zf.read("benchmarks/bench_read.py") == b"def run(): pass\n"
        assert "arcticdb/removed_old.py" not in names
        assert not any(n.startswith(("tests/", ".hidden/", "__pycache__/", "not_a_package/")) for n in names)

        assert zf.read(ext_name) == ext_bytes
        if ext_mode is not None:
            ext_info = zf.getinfo(ext_name)
            assert ((ext_info.external_attr >> 16) & 0o777) == ext_mode
            assert ext_info.create_system == 3
        for native_name, (native_bytes, native_mode) in extra_native.items():
            assert zf.read(native_name) == native_bytes
            if native_mode is not None:
                assert ((zf.getinfo(native_name).external_attr >> 16) & 0o777) == native_mode
        for ver in expected_protos:
            assert zf.read(f"arcticdb/proto/{ver}/arcticc/pb2/storage_pb2.py") == f"# generated proto v{ver}\n".encode(
                "utf-8"
            )

        dist_info = "arcticdb-0.0.0.dev0.dist-info"
        assert zf.read(f"{dist_info}/licenses/LICENSE.txt") == b"BSL 1.1\n"
        assert zf.read(f"{dist_info}/top_level.txt").decode("utf-8").splitlines() == [
            "arcticc",
            "arcticdb",
            "arcticdb_ext",
            "benchmarks",
        ]
        _assert_pep427_record(zf, dist_info)


def test_repack_wheel_exit_2_on_abi_filename_and_permission_errors(tmp_path, capsys):
    python_src = tmp_path / "python"
    _make_python_source_tree(python_src)

    py_mismatch = tmp_path / "py_mismatch"
    out_py = tmp_path / "out_py"
    _build_synthetic_wheel(
        py_mismatch,
        wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
        ext_name="arcticdb_ext.cpython-312-x86_64-linux-gnu.so",
    )
    assert _run_repack(py_mismatch, python_src, out_py, py3=11, os_name="linux") == 2
    assert "does not match expected ABI" in capsys.readouterr().err
    assert not list(out_py.glob("*"))

    os_mismatch = tmp_path / "os_mismatch"
    _build_synthetic_wheel(
        os_mismatch,
        wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
        ext_name="arcticdb_ext.cpython-311-darwin.so",
    )
    assert _run_repack(os_mismatch, python_src, tmp_path / "out_os", py3=11, os_name="linux") == 2
    assert "does not match expected ABI" in capsys.readouterr().err

    no_exec = tmp_path / "no_exec"
    _build_synthetic_wheel(
        no_exec,
        wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
        ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
        ext_mode=0o644,
    )
    assert _run_repack(no_exec, python_src, tmp_path / "out_noexec", py3=11, os_name="linux") == 2
    assert "missing POSIX executable bit" in capsys.readouterr().err

    for case_name, bad_whl_name, expected_err in (
        ("bad_py_tag", "arcticdb-0.0.0.dev0-cp312-cp312-manylinux_x86_64.whl", "does not match expected Python tag"),
        ("bad_os_tag", "arcticdb-0.0.0.dev0-cp311-cp311-macosx_15_0_arm64.whl", "does not match expected OS tag"),
        ("bad_dist", "evilpkg-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl", "Unexpected distribution"),
        ("bad_format", "not_a_pep427_name.whl", "Unexpected wheel filename format"),
    ):
        case_dir = tmp_path / case_name
        _build_synthetic_wheel(
            case_dir,
            wheel_name=bad_whl_name,
            ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
        )
        assert _run_repack(case_dir, python_src, tmp_path / f"out_{case_name}", py3=11, os_name="linux") == 2
        assert expected_err in capsys.readouterr().err


def test_repack_wheel_exit_2_on_missing_proto_and_structural_errors(tmp_path, capsys):
    python_src = tmp_path / "python"
    _make_python_source_tree(python_src)

    missing_proto = tmp_path / "missing_proto"
    _build_synthetic_wheel(
        missing_proto,
        wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
        ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
        proto_versions=("4", "5", "6"),
    )
    assert _run_repack(missing_proto, python_src, tmp_path / "out_proto") == 2
    assert "Missing generated protobuf modules" in capsys.readouterr().err

    empty_ext = tmp_path / "empty_ext"
    _build_synthetic_wheel(
        empty_ext,
        wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
        ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
        ext_bytes=b"",
    )
    assert _run_repack(empty_ext, python_src, tmp_path / "out_empty") == 2
    assert "is empty" in capsys.readouterr().err

    no_meta = tmp_path / "no_meta"
    _build_synthetic_wheel(
        no_meta,
        wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
        ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
        include_metadata=False,
    )
    assert _run_repack(no_meta, python_src, tmp_path / "out_meta") == 2
    assert "missing required" in capsys.readouterr().err

    bad_dist_info = tmp_path / "bad_dist_info"
    _build_synthetic_wheel(
        bad_dist_info,
        wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
        ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
        dist_info="otherpkg-0.0.0.dev0.dist-info",
    )
    assert _run_repack(bad_dist_info, python_src, tmp_path / "out_dist_info") == 2
    assert "Unexpected .dist-info directory" in capsys.readouterr().err

    for case_name, bad_member in (
        ("slip", "../evil.so"),
        ("colon_nested", "arcticdb/bad:name.py"),
        ("newline_member", "arcticdb/bad\nname.py"),
    ):
        case_dir = tmp_path / case_name
        _build_synthetic_wheel(
            case_dir,
            wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
            ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
            extra_entries={bad_member: b"bad"},
        )
        assert _run_repack(case_dir, python_src, tmp_path / f"out_{case_name}") == 2
        assert "Unsafe zip member path" in capsys.readouterr().err

    symlink_dir = tmp_path / "symlink_entry"
    _build_synthetic_wheel(
        symlink_dir,
        wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
        ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
        extra_entries={"arcticdb.libs/link.so": (b"/etc/passwd", stat.S_IFLNK | 0o777)},
    )
    assert _run_repack(symlink_dir, python_src, tmp_path / "out_symlink") == 2
    assert "Non-regular file type" in capsys.readouterr().err

    setuid_dir = tmp_path / "setuid_entry"
    _build_synthetic_wheel(
        setuid_dir,
        wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
        ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
        extra_entries={"arcticdb.libs/helper.so": (b"\x7fELF", stat.S_IFREG | 0o4755)},
    )
    assert _run_repack(setuid_dir, python_src, tmp_path / "out_setuid") == 2
    assert "setuid/setgid" in capsys.readouterr().err


def test_repack_wheel_exit_2_on_corrupt_zip_deflate_crc_input_record_and_wrong_count(tmp_path, capsys):
    python_src = tmp_path / "python"
    _make_python_source_tree(python_src)

    corrupt_dir = tmp_path / "corrupt"
    corrupt_dir.mkdir()
    (corrupt_dir / "arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl").write_bytes(b"not-a-valid-zip")
    assert _run_repack(corrupt_dir, python_src, tmp_path / "out_corrupt") == 2
    assert "Failed to read cached wheel" in capsys.readouterr().err

    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    assert _run_repack(empty_dir, python_src, tmp_path / "out_empty_dir") == 2
    assert "Expected exactly 1 cached .whl" in capsys.readouterr().err

    two_dir = tmp_path / "two"
    for suffix in ("dev0", "dev1"):
        _build_synthetic_wheel(
            two_dir,
            wheel_name=f"arcticdb-0.0.0.{suffix}-cp311-cp311-manylinux_x86_64.whl",
            ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
        )
    assert _run_repack(two_dir, python_src, tmp_path / "out_two") == 2
    assert "Expected exactly 1 cached .whl" in capsys.readouterr().err

    crc_dir = tmp_path / "crc"
    wheel_path = _build_synthetic_wheel(
        crc_dir,
        wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
        ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
        ext_bytes=b"A" * 256,
    )
    stored_path = tmp_path / "crc_stored" / wheel_path.name
    stored_path.parent.mkdir()
    with (
        zipfile.ZipFile(wheel_path, "r") as src_zf,
        zipfile.ZipFile(stored_path, "w", compression=zipfile.ZIP_STORED) as dst_zf,
    ):
        for info in src_zf.infolist():
            cloned = rw.clone_zip_info(info)
            cloned.compress_type = zipfile.ZIP_STORED
            dst_zf.writestr(cloned, src_zf.read(info.filename))
    raw = bytearray(stored_path.read_bytes())
    raw[raw.index(b"A" * 256)] = ord("B")
    stored_path.write_bytes(bytes(raw))
    assert _run_repack(stored_path.parent, python_src, tmp_path / "out_crc") == 2
    assert "Corrupt zip member detected" in capsys.readouterr().err

    deflate_dir = tmp_path / "deflate_corrupt"
    deflate_wheel = _build_synthetic_wheel(
        deflate_dir,
        wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
        ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
        ext_bytes=b"0123456789abcdef" * 256,
    )
    with zipfile.ZipFile(deflate_wheel, "r") as zf:
        ext_info = zf.getinfo("arcticdb_ext.cpython-311-x86_64-linux-gnu.so")
        header_offset = ext_info.header_offset
    raw_deflate = bytearray(deflate_wheel.read_bytes())
    fname_len, extra_len = struct.unpack_from("<HH", raw_deflate, header_offset + 26)
    data_offset = header_offset + 30 + fname_len + extra_len
    # Set DEFLATE BTYPE bits (1..2) to reserved 0b11 to trigger zlib.error deterministically.
    raw_deflate[data_offset] |= 0b00000110
    deflate_wheel.write_bytes(bytes(raw_deflate))
    assert _run_repack(deflate_dir, python_src, tmp_path / "out_deflate") == 2
    assert "Failed to read cached wheel" in capsys.readouterr().err

    tampered_input_dir = tmp_path / "tampered_input"
    tampered_input = _build_synthetic_wheel(
        tampered_input_dir,
        wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
        ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
    )
    dist_info = "arcticdb-0.0.0.dev0.dist-info"
    rewritten_input = tmp_path / "tampered_input_rewritten" / tampered_input.name
    rewritten_input.parent.mkdir()
    with zipfile.ZipFile(tampered_input, "r") as src_zf, zipfile.ZipFile(rewritten_input, "w") as dst_zf:
        for info in src_zf.infolist():
            data = src_zf.read(info.filename)
            if info.filename == f"{dist_info}/RECORD":
                data = data.replace(b"sha256=", b"sha256=BAD", 1)
            dst_zf.writestr(rw.clone_zip_info(info), data)
    assert _run_repack(rewritten_input.parent, python_src, tmp_path / "out_tampered_input") == 2
    assert "RECORD mismatch" in capsys.readouterr().err


def test_verify_wheel_detects_tampered_record_and_mismatched_init(tmp_path, capsys):
    cached_dir = tmp_path / "cached"
    python_src = tmp_path / "python"
    out_dir = tmp_path / "wheelhouse"
    _make_python_source_tree(python_src)
    _build_synthetic_wheel(
        cached_dir,
        wheel_name="arcticdb-0.0.0.dev0-cp311-cp311-manylinux_x86_64.whl",
        ext_name="arcticdb_ext.cpython-311-x86_64-linux-gnu.so",
    )

    out_wheel = rw.repack_wheel(cached_dir, python_src, out_dir, expected_py3=11, expected_os="linux", verify=True)

    assert (
        rw.main(
            [
                "--cached-wheel-dir",
                str(out_dir),
                "--python-src",
                str(python_src),
                "--expected-py3",
                "11",
                "--expected-os",
                "linux",
                "--verify-only",
            ]
        )
        == 0
    )
    assert "Verified wheel" in capsys.readouterr().out

    (python_src / "arcticdb" / "__init__.py").write_text("__version__ = 'drifted'\n", encoding="utf-8")
    with pytest.raises(rw.CachedWheelIntegrityError, match="__init__.py"):
        rw.verify_wheel(out_wheel, python_src, expected_py3=11, expected_os="linux")

    (python_src / "arcticdb" / "__init__.py").write_text("__version__ = 'dev-updated'\n", encoding="utf-8")
    dist_info = "arcticdb-0.0.0.dev0.dist-info"

    tampered_dir = tmp_path / "tampered"
    tampered_dir.mkdir()
    tampered_wheel = tampered_dir / out_wheel.name
    with zipfile.ZipFile(out_wheel, "r") as src_zf, zipfile.ZipFile(tampered_wheel, "w") as dst_zf:
        for info in src_zf.infolist():
            data = src_zf.read(info.filename)
            if info.filename == f"{dist_info}/RECORD":
                data = data.replace(b"sha256=", b"sha256=BAD", 1)
            dst_zf.writestr(rw.clone_zip_info(info), data)
    with pytest.raises(rw.CachedWheelIntegrityError, match="RECORD mismatch"):
        rw.verify_wheel(tampered_wheel, python_src, expected_py3=11, expected_os="linux")
    assert (
        rw.main(
            [
                "--cached-wheel-dir",
                str(tampered_dir),
                "--python-src",
                str(python_src),
                "--expected-py3",
                "11",
                "--expected-os",
                "linux",
                "--verify-only",
            ]
        )
        == 2
    )
    assert "RECORD mismatch" in capsys.readouterr().err

    extra_row_dir = tmp_path / "extra_row"
    extra_row_dir.mkdir()
    extra_row_wheel = extra_row_dir / out_wheel.name
    with zipfile.ZipFile(out_wheel, "r") as src_zf, zipfile.ZipFile(extra_row_wheel, "w") as dst_zf:
        for info in src_zf.infolist():
            data = src_zf.read(info.filename)
            if info.filename == f"{dist_info}/RECORD":
                data += b"ghost.py,sha256=abc,3\n"
            dst_zf.writestr(rw.clone_zip_info(info), data)
    with pytest.raises(rw.CachedWheelIntegrityError, match="RECORD entry mismatch"):
        rw.verify_wheel(extra_row_wheel, python_src, expected_py3=11, expected_os="linux")


@pytest.mark.parametrize(
    "extra_args",
    [
        [],
        ["--output-dir", "out", "--verify-only"],
    ],
)
def test_repack_wheel_invalid_cli_combinations(tmp_path, extra_args):
    argv = [
        "--cached-wheel-dir",
        str(tmp_path),
        "--python-src",
        str(tmp_path),
        "--expected-py3",
        "11",
        "--expected-os",
        "linux",
        *extra_args,
    ]
    with pytest.raises(SystemExit) as exc_info:
        rw.main(argv)
    assert exc_info.value.code == 2
