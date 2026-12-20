"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from __future__ import annotations

import importlib.util
import os
import shutil
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import ModuleType

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
S3_LIB_SCRIPT = REPO_ROOT / "build_tooling" / "s3_archive_cache_lib.sh"
VCPKG_CACHE_SCRIPT = REPO_ROOT / "build_tooling" / "vcpkg_installed_cache.sh"
CONDA_CACHE_SCRIPT = REPO_ROOT / "build_tooling" / "conda_env_cache.sh"


def _run_git(repo: Path, args: list[str]) -> str:
    return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, check=True).stdout


def _init_vcpkg_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    for git_args in (["init", "-q"], ["config", "user.email", "t@example.invalid"], ["config", "user.name", "T"]):
        _run_git(repo, git_args)
    for rel, content in (
        ("cpp/vcpkg.json", '{"name": "arcticdb", "builtin-baseline": "aaaa"}\n'),
        ("cpp/custom-triplets/arm64-osx-15.cmake", "set(VCPKG_TARGET_ARCHITECTURE arm64)\n"),
        ("cpp/third_party/vcpkg_overlays/folly/vcpkg.json", '{"name": "folly"}\n'),
    ):
        p = repo / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content, encoding="utf-8")
    _run_git(repo, ["add", "."])
    _run_git(repo, ["update-index", "--add", "--cacheinfo", f"160000,{'1' * 40},cpp/vcpkg"])
    _run_git(repo, ["commit", "-q", "-m", "initial"])


def _commit_file(repo: Path, rel: str, content: str) -> None:
    p = repo / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content, encoding="utf-8")
    _run_git(repo, ["add", rel])
    _run_git(repo, ["commit", "-q", "-m", f"update {rel}"])


def _write_fake_aws(bin_dir: Path, s3_store: Path) -> None:
    """Create a minimal stub `aws` CLI supporting `s3api head-object` and `s3 cp` backed by s3_store."""
    bin_dir.mkdir(parents=True, exist_ok=True)
    s3_store.mkdir(parents=True, exist_ok=True)
    aws_script = bin_dir / "aws"
    aws_script.write_text(
        f"""#!{sys.executable}
import pathlib, shutil, sys

store = pathlib.Path({str(s3_store)!r})
args = sys.argv[1:]
if len(args) >= 2 and args[0] == "s3api" and args[1] == "head-object":
    bucket = args[args.index("--bucket") + 1]
    key = args[args.index("--key") + 1]
    target = store / bucket / key
    sys.exit(0 if target.is_file() else 1)

if len(args) >= 4 and args[0] == "s3" and args[1] == "cp":
    src, dst = args[2], args[3]
    if src.startswith("s3://"):
        rel = src[len("s3://"):]
        src_path = store / rel
        if not src_path.is_file():
            sys.exit(1)
        pathlib.Path(dst).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src_path, dst)
        sys.exit(0)
    if dst.startswith("s3://"):
        rel = dst[len("s3://"):]
        dst_path = store / rel
        dst_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst_path)
        sys.exit(0)

sys.exit(2)
""",
        encoding="utf-8",
    )
    aws_script.chmod(aws_script.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _make_executable(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _parse_github_env(env_file: Path) -> dict[str, str]:
    result: dict[str, str] = {}
    if not env_file.is_file():
        return result
    for line in env_file.read_text(encoding="utf-8").splitlines():
        if "=" in line:
            k, v = line.split("=", 1)
            result[k] = v
    return result


def _load_setup_module(monkeypatch):
    stubbed_setuptools = importlib.util.find_spec("setuptools") is None
    if stubbed_setuptools:
        setuptools_mod = ModuleType("setuptools")
        setuptools_mod.setup = lambda **kwargs: None
        setuptools_mod.Command = type("Command", (), {})
        setuptools_mod.Extension = type("Extension", (), {})
        setuptools_mod.find_packages = lambda *a, **kw: []
        setuptools_mod.find_namespace_packages = lambda *a, **kw: []
        build_ext_mod = ModuleType("setuptools.command.build_ext")
        build_ext_mod.build_ext = type("build_ext", (), {})
        build_py_mod = ModuleType("setuptools.command.build_py")
        build_py_mod.build_py = type("build_py", (), {})
        develop_mod = ModuleType("setuptools.command.develop")
        develop_mod.develop = type("develop", (), {})
        monkeypatch.setitem(sys.modules, "setuptools", setuptools_mod)
        monkeypatch.setitem(sys.modules, "setuptools.command", ModuleType("setuptools.command"))
        monkeypatch.setitem(sys.modules, "setuptools.command.build_ext", build_ext_mod)
        monkeypatch.setitem(sys.modules, "setuptools.command.build_py", build_py_mod)
        monkeypatch.setitem(sys.modules, "setuptools.command.develop", develop_mod)
    if stubbed_setuptools or importlib.util.find_spec("wheel") is None:
        wheel_mod = ModuleType("wheel")
        bdist_wheel_mod = ModuleType("wheel.bdist_wheel")
        bdist_wheel_mod.bdist_wheel = type("bdist_wheel", (), {})
        monkeypatch.setitem(sys.modules, "wheel", wheel_mod)
        monkeypatch.setitem(sys.modules, "wheel.bdist_wheel", bdist_wheel_mod)

    spec = importlib.util.spec_from_file_location("arcticdb_setup_under_test", REPO_ROOT / "setup.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_vcpkg_cache_key_determinism_and_sensitivity(tmp_path):
    repo = tmp_path / "repo"
    _init_vcpkg_repo(repo)
    os_release_22 = tmp_path / "os-release-22"
    os_release_22.write_text('ID=ubuntu\nVERSION_ID="22.04"\n', encoding="utf-8")
    os_release_24 = tmp_path / "os-release-24"
    os_release_24.write_text('ID=ubuntu\nVERSION_ID="24.04"\n', encoding="utf-8")

    def get_key(*extra: str, env_overrides: dict[str, str] | None = None) -> str:
        run_env = {**os.environ, "VCPKG_CACHE_OS_RELEASE_FILE": str(os_release_22), **(env_overrides or {})}
        proc = subprocess.run(
            [
                "bash",
                str(VCPKG_CACHE_SCRIPT),
                "key",
                "--os",
                "linux",
                "--triplet",
                "x64-linux",
                "--compiler",
                "clang-19.1.7",
                "--repo-root",
                str(repo),
                "--python",
                sys.executable,
                *extra,
            ],
            env=run_env,
            capture_output=True,
            text=True,
            check=True,
        )
        return proc.stdout.strip()

    k1 = get_key()
    assert k1 == get_key()
    assert k1.startswith("vcpkg-installed-v1-linux-x64-linux-clang-19.1.7-os-ubuntu-22.04-vcpkg_installed-")
    assert "-perfetto0-" in k1
    assert get_key("--perfetto", "1") != k1
    assert get_key("--compiler", "cibw-arcticdb_manylinux-3.1.4-abc12") != k1
    assert get_key("--host-dir", str(tmp_path / "vcpkg_installed_asan")) != k1
    assert get_key("--container-id", "ghcr.io/man-group/arcticdb-dev-clang:latest") != k1
    assert get_key(env_overrides={"VCPKG_CACHE_OS_RELEASE_FILE": str(os_release_24)}) != k1

    # Windows SDK version sensitivity
    win_k1 = subprocess.run(
        [
            "bash",
            str(VCPKG_CACHE_SCRIPT),
            "key",
            "--os",
            "windows",
            "--compiler",
            "msvc-14.41",
            "--repo-root",
            str(repo),
            "--python",
            sys.executable,
        ],
        env={**os.environ, "WindowsSDKVersion": "10.0.22621.0\\"},
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    win_k2 = subprocess.run(
        [
            "bash",
            str(VCPKG_CACHE_SCRIPT),
            "key",
            "--os",
            "windows",
            "--compiler",
            "msvc-14.41",
            "--repo-root",
            str(repo),
            "--python",
            sys.executable,
        ],
        env={**os.environ, "WindowsSDKVersion": "10.0.26100.0\\"},
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    assert "winsdk-10.0.22621.0" in win_k1
    assert win_k1 != win_k2

    _commit_file(repo, "cpp/vcpkg.json", '{"name": "arcticdb", "builtin-baseline": "bbbb"}\n')
    k2 = get_key()
    assert k2 != k1

    _commit_file(repo, "cpp/custom-triplets/arm64-osx-15.cmake", "set(VCPKG_TARGET_ARCHITECTURE arm64) # v2\n")
    k3 = get_key()
    assert k3 != k2

    _commit_file(repo, "cpp/third_party/vcpkg_overlays/folly/vcpkg.json", '{"name": "folly", "version": "2"}\n')
    k4 = get_key()
    assert k4 != k3

    _run_git(repo, ["update-index", "--add", "--cacheinfo", f"160000,{'2' * 40},cpp/vcpkg"])
    _run_git(repo, ["commit", "-q", "-m", "bump vcpkg submodule"])
    k5 = get_key()
    assert k5 != k4

    # Input token and argument validation
    for bad_args in (
        ["--os", "../evil"],
        ["--perfetto", "2"],
        ["--triplet", "x64/../evil"],
        ["--triplet", "x64/linux"],
        ["--compiler"],
    ):
        bad = subprocess.run(
            ["bash", str(VCPKG_CACHE_SCRIPT), "key", "--repo-root", str(repo), "--python", sys.executable, *bad_args],
            capture_output=True,
            text=True,
            check=False,
        )
        assert bad.returncode == 2, f"Expected exit 2 for {bad_args}, got {bad.returncode}"


def test_vcpkg_cache_unknown_compiler_fails_closed(tmp_path):
    repo = tmp_path / "repo"
    _init_vcpkg_repo(repo)
    gh_env = tmp_path / "gh_env.txt"
    env = {
        **os.environ,
        "CXX": "definitely_missing_cxx_compiler_binary",
        "AWS_ACCESS_KEY_ID": "test-key",
        "AWS_SECRET_ACCESS_KEY": "test-secret",
    }

    key_proc = subprocess.run(
        [
            "bash",
            str(VCPKG_CACHE_SCRIPT),
            "key",
            "--os",
            "linux",
            "--repo-root",
            str(repo),
            "--python",
            sys.executable,
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert key_proc.returncode != 0

    restore_proc = subprocess.run(
        [
            "bash",
            str(VCPKG_CACHE_SCRIPT),
            "restore",
            "--os",
            "linux",
            "--repo-root",
            str(repo),
            "--python",
            sys.executable,
            "--github-env",
            str(gh_env),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "failing closed to cache miss" in restore_proc.stdout
    exported = _parse_github_env(gh_env)
    assert exported["VCPKG_CACHE_HIT"] == "false"
    assert exported["ARCTICDB_VCPKG_MANIFEST_INSTALL"] == "ON"
    assert "VCPKG_CACHE_HOST_DIR" not in exported
    assert "ARCTICDB_VCPKG_INSTALLED_DIR" not in exported


def test_vcpkg_cache_restore_without_aws_creds_falls_back(tmp_path):
    repo = tmp_path / "repo"
    _init_vcpkg_repo(repo)
    gh_env = tmp_path / "github_env.txt"
    env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
    proc = subprocess.run(
        [
            "bash",
            str(VCPKG_CACHE_SCRIPT),
            "restore",
            "--os",
            "linux",
            "--triplet",
            "x64-linux",
            "--compiler",
            "clang-19.1.7",
            "--host-dir",
            str(tmp_path / "vcpkg_installed"),
            "--repo-root",
            str(repo),
            "--python",
            sys.executable,
            "--github-env",
            str(gh_env),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "AWS credentials not set" in proc.stdout
    exported = _parse_github_env(gh_env)
    assert exported["VCPKG_CACHE_HIT"] == "false"
    assert exported["ARCTICDB_VCPKG_MANIFEST_INSTALL"] == "ON"
    assert "ARCTICDB_VCPKG_INSTALLED_DIR" not in exported


def _make_stub_aws_env(tmp_path: Path) -> tuple[dict[str, str], Path]:
    fake_bin = tmp_path / "bin"
    s3_store = tmp_path / "s3"
    _write_fake_aws(fake_bin, s3_store)
    env = {
        **os.environ,
        "PATH": f"{fake_bin}{os.pathsep}{os.environ['PATH']}",
        "AWS_ACCESS_KEY_ID": "test-key",
        "AWS_SECRET_ACCESS_KEY": "test-secret",
    }
    return env, s3_store


def _populate_synthetic_vcpkg_tree(host_dir: Path) -> None:
    for rel, data in (
        ("x64-linux/lib/libfmt.a", b"fmt-release"),
        ("x64-linux/debug/lib/libfmtd.a", b"fmt-debug"),
        ("x64-linux/include/fmt.h", b"// fmt\n"),
    ):
        p = host_dir / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)


def _vcpkg_cli_args(repo: Path, host_dir: Path, cmake_dir: str) -> list[str]:
    return [
        "--os",
        "linux",
        "--triplet",
        "x64-linux",
        "--compiler",
        "cibw-arcticdb_manylinux-3.1.4-test",
        "--host-dir",
        str(host_dir),
        "--cmake-dir",
        cmake_dir,
        "--repo-root",
        str(repo),
        "--python",
        sys.executable,
    ]


def test_vcpkg_cache_round_trip(tmp_path):
    repo = tmp_path / "repo"
    _init_vcpkg_repo(repo)
    env, _ = _make_stub_aws_env(tmp_path)

    host_dir = tmp_path / "vcpkg_installed"
    cmake_dir = "/host/vcpkg_installed"
    gh_env_miss = tmp_path / "gh_env_miss.txt"
    common_args = _vcpkg_cli_args(repo, host_dir, cmake_dir)

    subprocess.run(
        ["bash", str(VCPKG_CACHE_SCRIPT), "restore", *common_args, "--github-env", str(gh_env_miss)],
        env=env,
        check=True,
    )
    miss_env = _parse_github_env(gh_env_miss)
    assert miss_env["VCPKG_CACHE_HIT"] == "false"
    assert miss_env["ARCTICDB_VCPKG_MANIFEST_INSTALL"] == "ON"
    assert miss_env["ARCTICDB_VCPKG_INSTALLED_DIR"] == cmake_dir
    assert miss_env["VCPKG_CACHE_HOST_DIR"] == str(host_dir)

    _populate_synthetic_vcpkg_tree(host_dir)
    up1 = subprocess.run(
        ["bash", str(VCPKG_CACHE_SCRIPT), "upload", *common_args],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "uploaded s3://" in up1.stdout
    up2 = subprocess.run(
        ["bash", str(VCPKG_CACHE_SCRIPT), "upload", *common_args],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "already exists" in up2.stdout

    shutil.rmtree(host_dir)
    gh_env_hit = tmp_path / "gh_env_hit.txt"
    restore_args = [*common_args, "--github-env", str(gh_env_hit)]
    subprocess.run(["bash", str(VCPKG_CACHE_SCRIPT), "restore", *restore_args], env=env, check=True)
    hit_env = _parse_github_env(gh_env_hit)
    assert hit_env["VCPKG_CACHE_HIT"] == "true"
    assert hit_env["ARCTICDB_VCPKG_MANIFEST_INSTALL"] == "OFF"
    assert hit_env["ARCTICDB_VCPKG_INSTALLED_DIR"] == cmake_dir
    assert (host_dir / "x64-linux" / "lib" / "libfmt.a").read_bytes() == b"fmt-release"
    assert (host_dir / "x64-linux" / "debug" / "lib" / "libfmtd.a").read_bytes() == b"fmt-debug"


def test_vcpkg_cache_corrupt_archive_falls_back(tmp_path):
    repo = tmp_path / "repo"
    _init_vcpkg_repo(repo)
    env, s3_store = _make_stub_aws_env(tmp_path)

    host_dir = tmp_path / "vcpkg_installed"
    _populate_synthetic_vcpkg_tree(host_dir)
    common_args = _vcpkg_cli_args(repo, host_dir, str(host_dir))
    subprocess.run(["bash", str(VCPKG_CACHE_SCRIPT), "upload", *common_args], env=env, check=True)
    archives = list(s3_store.rglob("*.tar.*"))
    assert len(archives) == 1
    archives[0].write_bytes(b"corrupted-not-an-archive")

    shutil.rmtree(host_dir)
    gh_env = tmp_path / "gh_env_corrupt.txt"
    proc = subprocess.run(
        ["bash", str(VCPKG_CACHE_SCRIPT), "restore", *common_args, "--github-env", str(gh_env)],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "falling back" in proc.stdout
    corrupt_env = _parse_github_env(gh_env)
    assert corrupt_env["VCPKG_CACHE_HIT"] == "false"
    assert corrupt_env["ARCTICDB_VCPKG_MANIFEST_INSTALL"] == "ON"
    assert not (host_dir / "x64-linux").exists()


def test_conda_cache_key_normalizes_crlf_and_falls_back_without_aws_creds(tmp_path):
    lf_file = tmp_path / "env_lf.yml"
    crlf_file = tmp_path / "env_crlf.yml"
    lf_file.write_bytes(b"name: arcticdb\ndependencies:\n  - python=3.12\n")
    crlf_file.write_bytes(b"name: arcticdb\r\ndependencies:\r\n  - python=3.12\r\n")

    base_env = {**os.environ, "CONDA_CACHE_EPOCH": "2026-W51"}
    k_lf = subprocess.run(
        ["bash", str(CONDA_CACHE_SCRIPT), "key", "dev", "win_64"],
        env={**base_env, "CONDA_ENV_FILE": str(lf_file)},
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    k_crlf = subprocess.run(
        ["bash", str(CONDA_CACHE_SCRIPT), "key", "dev", "win_64"],
        env={**base_env, "CONDA_ENV_FILE": str(crlf_file)},
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    assert k_lf == k_crlf
    assert k_lf.startswith("dev-win_64-2026-W51-")

    k_next_week = subprocess.run(
        ["bash", str(CONDA_CACHE_SCRIPT), "key", "dev", "win_64"],
        env={**os.environ, "CONDA_CACHE_EPOCH": "2026-W52", "CONDA_ENV_FILE": str(lf_file)},
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    assert k_next_week != k_lf

    k_test = subprocess.run(
        ["bash", str(CONDA_CACHE_SCRIPT), "key", "test", "win_64"],
        env={**base_env, "CONDA_ENV_FILE": str(lf_file)},
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    assert k_test.startswith("test-win_64-2026-W51-")
    # test key appends the 16-hex script hash segment beyond the 64-hex env hash
    assert len(k_test.split("-")[-1]) == 16

    for bad_platform in ("../evil", "linux/64", "win 64"):
        bad = subprocess.run(
            ["bash", str(CONDA_CACHE_SCRIPT), "key", "dev", bad_platform],
            env={**base_env, "CONDA_ENV_FILE": str(lf_file)},
            capture_output=True,
            text=True,
            check=False,
        )
        assert bad.returncode == 2

    gh_env = tmp_path / "gh_env.txt"
    no_aws_env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
    no_aws_env["CONDA_ENV_FILE"] = str(lf_file)
    no_aws_env["CONDA_CACHE_EPOCH"] = "2026-W51"
    no_aws_env["GITHUB_ENV"] = str(gh_env)
    subprocess.run(
        ["bash", str(CONDA_CACHE_SCRIPT), "restore", "test", "linux_64", str(tmp_path / "micromamba")],
        env=no_aws_env,
        check=True,
    )
    assert _parse_github_env(gh_env)["CONDA_S3_HIT"] == "false"


def test_conda_prune_windows_preserves_protobuf_and_ossl_modules(tmp_path):
    env_dir = tmp_path / "arcticdb"
    keep_files = [
        "python.exe",
        "conda-meta/python-3.12.json",
        "Library/include/google/protobuf/any.proto",
        "Library/include/google/protobuf/timestamp.proto",
        "Library/lib/ossl-modules/legacy.dll",
        "Library/bin/libcrypto-3-x64.dll",
        "Library/bin/openssl.exe",
    ]
    prune_files = [
        "Library/include/boost/version.hpp",
        "Library/include/google/glog/logging.h",
        "include/Python.h",
        "Library/lib/libprotobuf.lib",
        "Library/lib/cmake/fmt/fmt-config.cmake",
        "Library/lib/pkgconfig/fmt.pc",
        "Library/share/cmake/Modules/a.cmake",
        "Library/share/doc/readme.txt",
        "Library/share/man/man1/a.1",
        "Library/bin/cmake.exe",
        "Library/bin/ctest.exe",
        "Library/bin/cpack.exe",
        "Library/bin/doxygen.exe",
        "Library/bin/sccache.exe",
        "Library/bin/ccache.exe",
        "Library/bin/ninja.exe",
        "Library/bin/clang-cl.exe",
        "Library/bin/lld-link.exe",
    ]
    for rel in keep_files + prune_files:
        p = env_dir / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("x", encoding="utf-8")

    subprocess.run(["bash", str(CONDA_CACHE_SCRIPT), "prune-test-dir", "win_64", str(env_dir)], check=True)

    for rel in keep_files:
        assert (env_dir / rel).is_file(), f"Expected preserved file missing: {rel}"
    for rel in prune_files:
        assert not (env_dir / rel).exists(), f"Expected pruned file still present: {rel}"


@pytest.mark.parametrize("platform_name", ["linux_64", "linux_aarch64", "osx_arm64"])
def test_conda_prune_unix_preserves_protobuf_and_shared_libs(tmp_path, platform_name):
    env_dir = tmp_path / "arcticdb"
    keep_files = [
        "bin/python",
        "bin/openssl",
        "conda-meta/python-3.12.json",
        "include/google/protobuf/any.proto",
        "lib/libfmt.so.10",
        "lib/libfmt.dylib",
        "lib/ossl-modules/legacy.so",
        "lib/python3.12/site-packages/pytest_repeat.py",
    ]
    prune_files = [
        "include/boost/version.hpp",
        "include/google/glog/logging.h",
        "lib/libfmt.a",
        "lib/cmake/fmt/fmt-config.cmake",
        "lib/pkgconfig/fmt.pc",
        "share/cmake/Modules/a.cmake",
        "share/doc/readme.txt",
        "share/man/man1/a.1",
        "x86_64-conda-linux-gnu/sysroot/usr/lib/crt1.o",
        "aarch64-conda-linux-gnu/sysroot/usr/lib/crt1.o",
        "lib/gcc/x86_64-conda-linux-gnu/12.3.0/libgcc.a",
        "libexec/gcc/x86_64-conda-linux-gnu/12.3.0/cc1plus",
        "bin/cmake",
        "bin/ctest",
        "bin/cpack",
        "bin/doxygen",
        "bin/sccache",
        "bin/ccache",
        "bin/ninja",
        "bin/clang++",
        "bin/lld",
        "bin/x86_64-conda-linux-gnu-g++",
        "bin/aarch64-conda-linux-gnu-g++",
    ]
    for rel in keep_files + prune_files:
        p = env_dir / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("x", encoding="utf-8")

    subprocess.run(["bash", str(CONDA_CACHE_SCRIPT), "prune-test-dir", platform_name, str(env_dir)], check=True)

    for rel in keep_files:
        assert (env_dir / rel).is_file(), f"Expected preserved file missing: {rel}"
    for rel in prune_files:
        assert not (env_dir / rel).exists(), f"Expected pruned file still present: {rel}"


def test_conda_cache_dev_round_trip(tmp_path):
    env_file = tmp_path / "environment-dev.yml"
    env_file.write_text("name: arcticdb\ndependencies:\n  - python=3.12\n", encoding="utf-8")
    base_env, _ = _make_stub_aws_env(tmp_path)

    src_root = tmp_path / "src_mamba"
    src_env = src_root / "envs" / "arcticdb"
    (src_env / "bin").mkdir(parents=True)
    (src_env / "conda-meta").mkdir(parents=True)
    _make_executable(src_env / "bin" / "python", "#!/bin/sh\nexit 0\n")
    (src_env / "conda-meta" / "python.json").write_text("{}", encoding="utf-8")

    env = {
        **base_env,
        "CONDA_ENV_FILE": str(env_file),
        "CONDA_CACHE_EPOCH": "2026-W51",
    }

    up = subprocess.run(
        ["bash", str(CONDA_CACHE_SCRIPT), "upload-dev", "linux_64", str(src_root)],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "uploaded s3://" in up.stdout

    dst_root = tmp_path / "dst_mamba"
    gh_env = tmp_path / "gh_env.txt"
    subprocess.run(
        ["bash", str(CONDA_CACHE_SCRIPT), "restore", "dev", "linux_64", str(dst_root)],
        env={**env, "GITHUB_ENV": str(gh_env)},
        check=True,
    )
    assert _parse_github_env(gh_env)["CONDA_S3_HIT"] == "true"
    assert (dst_root / "envs" / "arcticdb" / "bin" / "python").is_file()
    assert (dst_root / "envs" / "arcticdb" / "conda-meta" / "python.json").is_file()


def test_conda_cache_test_round_trip_and_smoke_check_rejection(tmp_path):
    env_file = tmp_path / "environment-dev.yml"
    env_file.write_text("name: arcticdb\ndependencies:\n  - python=3.12\n", encoding="utf-8")
    base_env, s3_store = _make_stub_aws_env(tmp_path)

    src_root = tmp_path / "src_mamba"
    src_env = src_root / "envs" / "arcticdb"
    _make_executable(src_env / "bin" / "python", "#!/bin/sh\nexit 0\n")
    (src_env / "conda-meta").mkdir(parents=True)
    (src_env / "conda-meta" / "python.json").write_text("{}", encoding="utf-8")
    (src_env / "lib" / "python3.12" / "site-packages").mkdir(parents=True)
    (src_env / "lib" / "python3.12" / "site-packages" / "pytest_repeat.py").write_text("# stub\n", encoding="utf-8")
    (src_env / "include" / "google" / "protobuf").mkdir(parents=True)
    (src_env / "include" / "google" / "protobuf" / "any.proto").write_text("syntax = 'proto3';\n", encoding="utf-8")
    (src_env / "bin" / "cmake").write_text("fake-cmake", encoding="utf-8")
    (src_env / "lib" / "libfmt.a").write_text("fake-static-lib", encoding="utf-8")

    # Upload using gzip-only PATH (shadowing zstd with a non-working binary) to also test
    # restore fallback from .tar.zst miss to .tar.gz hit when zstd is available on the reader.
    no_zstd_bin = tmp_path / "no_zstd_bin"
    _make_executable(no_zstd_bin / "zstd", "#!/bin/sh\nexit 127\n")
    upload_env = {
        **base_env,
        "PATH": f"{no_zstd_bin}{os.pathsep}{base_env['PATH']}",
        "CONDA_ENV_FILE": str(env_file),
        "CONDA_CACHE_EPOCH": "2026-W51",
    }

    up = subprocess.run(
        ["bash", str(CONDA_CACHE_SCRIPT), "upload-test", "linux_64", str(src_root)],
        env=upload_env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "uploaded s3://" in up.stdout
    assert ".tar.gz" in up.stdout
    # Source dev env must not be pruned in place
    assert (src_env / "bin" / "cmake").is_file()

    # Restore with normal PATH (uses zstd if installed, falling back cleanly to .tar.gz)
    dst_root = tmp_path / "dst_mamba"
    gh_env = tmp_path / "gh_env_test.txt"
    restore_env = {
        **base_env,
        "CONDA_ENV_FILE": str(env_file),
        "CONDA_CACHE_EPOCH": "2026-W51",
        "GITHUB_ENV": str(gh_env),
    }
    subprocess.run(
        ["bash", str(CONDA_CACHE_SCRIPT), "restore", "test", "linux_64", str(dst_root)],
        env=restore_env,
        check=True,
    )
    assert _parse_github_env(gh_env)["CONDA_S3_HIT"] == "true"
    restored_env = dst_root / "envs" / "arcticdb"
    assert (restored_env / "include" / "google" / "protobuf" / "any.proto").is_file()
    assert (restored_env / "lib" / "python3.12" / "site-packages" / "pytest_repeat.py").is_file()
    assert not (restored_env / "bin" / "cmake").exists()
    assert not (restored_env / "lib" / "libfmt.a").exists()

    # Smoke-check failure must reject upload and never poison S3
    bad_root = tmp_path / "bad_mamba"
    bad_env = bad_root / "envs" / "arcticdb"
    _make_executable(bad_env / "bin" / "python", "#!/bin/sh\necho 'ImportError: ssl' >&2\nexit 1\n")
    (bad_env / "conda-meta").mkdir(parents=True)
    (bad_env / "conda-meta" / "python.json").write_text("{}", encoding="utf-8")
    (bad_env / "lib" / "python3.12" / "site-packages").mkdir(parents=True)
    (bad_env / "lib" / "python3.12" / "site-packages" / "pytest_repeat.py").write_text("# stub\n", encoding="utf-8")

    bad_run_env = {
        **base_env,
        "CONDA_ENV_FILE": str(env_file),
        "CONDA_CACHE_EPOCH": "2026-W52",
    }
    bad_proc = subprocess.run(
        ["bash", str(CONDA_CACHE_SCRIPT), "upload-test", "linux_64", str(bad_root)],
        env=bad_run_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad_proc.returncode != 0
    assert "failed smoke check" in bad_proc.stdout
    assert not list(s3_store.rglob("*2026-W52*"))


def test_s3_archive_cache_lib_write_env_var_rejects_newlines(tmp_path):
    env_file = tmp_path / "gh_env.txt"
    good = subprocess.run(
        ["bash", "-c", f'source "{S3_LIB_SCRIPT}" && write_env_var "FOO_BAR" "safe-value" "{env_file}"'],
        capture_output=True,
        text=True,
        check=True,
    )
    assert good.returncode == 0
    assert _parse_github_env(env_file) == {"FOO_BAR": "safe-value"}

    bad_nl = subprocess.run(
        ["bash", "-c", f'source "{S3_LIB_SCRIPT}" && write_env_var "FOO_BAR" $\'line1\\nINJECTED=1\' "{env_file}"'],
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad_nl.returncode != 0
    assert "INJECTED" not in env_file.read_text(encoding="utf-8")


def test_setup_cmake_env_args_and_parallel_compile_proto(monkeypatch, tmp_path):
    setup_mod = _load_setup_module(monkeypatch)
    installed_dir = str(tmp_path / "vcpkg_installed")

    monkeypatch.setenv("ARCTICDB_VCPKG_INSTALLED_DIR", installed_dir)
    monkeypatch.setenv("ARCTICDB_VCPKG_MANIFEST_INSTALL", "OFF")
    monkeypatch.setenv("ARCTICDB_VCPKG_APPLOCAL_DEPS", "OFF")
    monkeypatch.setenv("ARCTICDB_DEBUG_INFO_MODE", "NONE")
    assert setup_mod._cmake_env_args() == [
        f"-DVCPKG_INSTALLED_DIR={installed_dir}",
        "-DVCPKG_MANIFEST_INSTALL=OFF",
        "-DVCPKG_APPLOCAL_DEPS=OFF",
        "-DARCTICDB_DEBUG_INFO_MODE=NONE",
    ]

    monkeypatch.delenv("ARCTICDB_VCPKG_MANIFEST_INSTALL", raising=False)
    monkeypatch.delenv("ARCTICDB_VCPKG_APPLOCAL_DEPS", raising=False)
    assert "-DVCPKG_MANIFEST_INSTALL=OFF" not in setup_mod._cmake_env_args()
    assert "-DVCPKG_APPLOCAL_DEPS=OFF" not in setup_mod._cmake_env_args()

    # Verify CompileProto.run deduplicates proto_vers preserving order, fans out across threads,
    # and passes distinct output dirs.
    monkeypatch.setattr(setup_mod, "ARCTICDB_USING_CONDA", True)
    seen: list[tuple[str, str, int]] = []
    barrier = threading.Barrier(3, timeout=5)
    lock = threading.Lock()

    cmd = object.__new__(setup_mod.CompileProto)
    cmd.build_lib = str(tmp_path)
    cmd.proto_vers = "56576"

    def fake_compile_one(proto_ver: str, version_output_dir: str) -> None:
        barrier.wait()
        time.sleep(0.01)
        with lock:
            seen.append((proto_ver, version_output_dir, threading.get_ident()))

    cmd._compile_one_version = fake_compile_one
    cmd.run()

    assert sorted(ver for ver, _, _ in seen) == ["5", "6", "7"]
    assert len(seen) == 3
    assert len({out_dir for _, out_dir, _ in seen}) == 3
    assert len({tid for _, _, tid in seen}) == 3

    # Verify conda mode does NOT allocate mkdtemp()
    mkdtemp_calls: list[str] = []
    real_mkdtemp = setup_mod.mkdtemp

    def tracking_mkdtemp() -> str:
        d = real_mkdtemp()
        mkdtemp_calls.append(d)
        return d

    recorded_cmds: list[tuple[tuple[str, ...], dict]] = []

    def fake_log_and_run(*run_cmd, **kwargs) -> None:
        recorded_cmds.append((run_cmd, kwargs))

    monkeypatch.setattr(setup_mod, "mkdtemp", tracking_mkdtemp)
    monkeypatch.setattr(setup_mod, "_log_and_run", fake_log_and_run)
    cmd_conda = object.__new__(setup_mod.CompileProto)
    cmd_conda._compile_one_version("6", str(tmp_path / "out_conda"))
    assert mkdtemp_calls == []
    assert len(recorded_cmds) == 1

    # Verify non-conda mode allocates isolated temp dir and passes --cache-dir=<pythonpath>/pip-cache
    recorded_cmds.clear()
    monkeypatch.setattr(setup_mod, "ARCTICDB_USING_CONDA", False)
    cmd_wheel = object.__new__(setup_mod.CompileProto)
    cmd_wheel._compile_one_version("6", str(tmp_path / "out_wheel"))
    assert len(mkdtemp_calls) == 1
    temp_dir = mkdtemp_calls[0]
    assert not os.path.exists(temp_dir)
    pip_cmd = recorded_cmds[0][0]
    assert "--cache-dir=" + os.path.join(temp_dir, "pip-cache") in pip_cmd
    assert "--target=" + temp_dir in pip_cmd


def test_vcpkg_cache_preset_type_isolates_release_and_debug_triplets(tmp_path):
    repo = tmp_path / "repo"
    _init_vcpkg_repo(repo)
    os_release = tmp_path / "os-release"
    os_release.write_text('ID=ubuntu\nVERSION_ID="22.04"\n', encoding="utf-8")

    def run_key(os_name: str, preset_type: str, extra_env: dict[str, str]) -> str:
        proc = subprocess.run(
            [
                "bash",
                str(VCPKG_CACHE_SCRIPT),
                "key",
                "--os",
                os_name,
                "--preset-type",
                preset_type,
                "--compiler",
                "testcc-1.0",
                "--repo-root",
                str(repo),
                "--python",
                sys.executable,
            ],
            env={**os.environ, "VCPKG_CACHE_OS_RELEASE_FILE": str(os_release), **extra_env},
            capture_output=True,
            text=True,
            check=True,
        )
        return proc.stdout.strip()

    for os_name, base_triplet, extra_env in (
        ("linux", "x64-linux", {}),
        ("macos", "arm64-osx-15", {"VCPKG_CACHE_MACOS_SDK": "15.0"}),
        ("windows", "x64-windows-static-msvc", {"WindowsSDKVersion": "10.0.22621.0\\"}),
    ):
        k_debug = run_key(os_name, "debug", extra_env)
        k_rel = run_key(os_name, "release", extra_env)
        assert f"-{base_triplet}-" in k_debug
        assert f"-{base_triplet}-release-" in k_rel
        assert k_debug != k_rel

    bad = subprocess.run(
        [
            "bash",
            str(VCPKG_CACHE_SCRIPT),
            "key",
            "--os",
            "linux",
            "--preset-type",
            "relwithdebinfo",
            "--compiler",
            "clang-19.1.7",
            "--repo-root",
            str(repo),
            "--python",
            sys.executable,
        ],
        env={**os.environ, "VCPKG_CACHE_OS_RELEASE_FILE": str(os_release)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad.returncode == 2


def test_setup_compile_proto_cache_restore_save_and_validation(monkeypatch, tmp_path):
    setup_mod = _load_setup_module(monkeypatch)
    monkeypatch.chdir(REPO_ROOT)

    expected_pb2 = setup_mod.CompileProto._proto_basenames()
    assert len(expected_pb2) >= 10
    assert "storage_pb2.py" in expected_pb2

    cache_dir = tmp_path / "proto_cache"
    monkeypatch.setenv("ARCTICDB_PROTO_CACHE_DIR", str(cache_dir))
    monkeypatch.setattr(setup_mod, "ARCTICDB_USING_CONDA", False)

    # 1. Cache miss compiles via protoc and populates cache_dir.
    recorded_cmds: list[tuple[str, ...]] = []

    def fake_log_and_run(*run_cmd, **kwargs) -> None:
        recorded_cmds.append(run_cmd)
        for arg in run_cmd:
            if arg.startswith("--python_out="):
                out_root = Path(arg.split("=", 1)[1]) / "arcticc" / "pb2"
                out_root.mkdir(parents=True, exist_ok=True)
                for fname in expected_pb2:
                    (out_root / fname).write_text(f"# generated {fname}\n", encoding="utf-8")

    monkeypatch.setattr(setup_mod, "_log_and_run", fake_log_and_run)
    cmd = object.__new__(setup_mod.CompileProto)
    out_miss = tmp_path / "out_miss"
    cmd._compile_one_version("3", str(out_miss))
    assert len(recorded_cmds) == 2  # pip install + protoc
    for fname in expected_pb2:
        assert (cache_dir / "3" / "arcticc" / "pb2" / fname).is_file()

    # 2. Cache hit restores all files without invoking pip install or protoc.
    recorded_cmds.clear()
    out_hit = tmp_path / "out_hit"
    cmd._compile_one_version("3", str(out_hit))
    assert recorded_cmds == []
    for fname in expected_pb2:
        assert (out_hit / "arcticc" / "pb2" / fname).read_text(encoding="utf-8") == f"# generated {fname}\n"

    # 3. Incomplete cache (one missing file) or symlinked cache entry falls back to compile.
    (cache_dir / "3" / "arcticc" / "pb2" / expected_pb2[0]).unlink()
    out_partial = tmp_path / "out_partial"
    cmd._compile_one_version("3", str(out_partial))
    assert len(recorded_cmds) == 2

    recorded_cmds.clear()
    target_file = tmp_path / "outside.py"
    target_file.write_text("# outside\n", encoding="utf-8")
    symlink_entry = cache_dir / "3" / "arcticc" / "pb2" / expected_pb2[0]
    symlink_entry.unlink()
    symlink_entry.symlink_to(target_file)
    out_symlink = tmp_path / "out_symlink"
    cmd._compile_one_version("3", str(out_symlink))
    assert len(recorded_cmds) == 2

    # 4. Conda mode ignores ARCTICDB_PROTO_CACHE_DIR.
    recorded_cmds.clear()
    monkeypatch.setattr(setup_mod, "ARCTICDB_USING_CONDA", True)
    out_conda = tmp_path / "out_conda"
    cmd._compile_one_version("3", str(out_conda))
    assert len(recorded_cmds) == 1

    # 5. Keep build_steps.yml proto cache key version token in sync with setup.py.
    workflow_text = (REPO_ROOT / ".github" / "workflows" / "build_steps.yml").read_text(encoding="utf-8")
    expected_versions = "".join(setup_mod.CompileProto._PROTOBUF_TO_GRPC_VERSION.keys())
    assert f"proto-pb2-v1-{expected_versions}-" in workflow_text
