"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import io
import os
import stat
import sys
import zipfile
import zlib
from pathlib import Path
from typing import Sequence

SUPPORTED_OSES: tuple[str, ...] = ("linux", "macos", "windows")
SUPPORTED_PY3_VERSIONS: tuple[int, ...] = (9, 10, 11, 12, 13, 14)
# Must stay in sync with CompileProto._PROTOBUF_TO_GRPC_VERSION in setup.py.
PROTOBUF_VERSIONS: tuple[str, ...] = ("3", "4", "5", "6", "7")
DEFAULT_ZIP_DATE_TIME: tuple[int, int, int, int, int, int] = (2020, 1, 1, 0, 0, 0)
INTEGRITY_EXIT_CODE = 2
_ZIP_READ_ERRORS = (
    zipfile.BadZipFile,
    zipfile.LargeZipFile,
    OSError,
    EOFError,
    zlib.error,
    UnicodeDecodeError,
    RuntimeError,
    NotImplementedError,
    csv.Error,
)


class CachedWheelIntegrityError(Exception):
    """Raised when a cached wheel fails structural or ABI integrity checks."""


# Protobuf major version -> inclusive (min_py3_minor, max_py3_minor) supported in non-conda wheels.
# Mirrors CompileProto.run() in setup.py.
_PROTO_PY3_BOUNDS: dict[str, tuple[int | None, int | None]] = {
    "3": (None, 10),
    "4": (None, 12),
    "5": (None, 13),
    "6": (9, None),
    "7": (10, None),
}


def _proto_supports_py3(proto_ver: str, py3: int) -> bool:
    lo, hi = _PROTO_PY3_BOUNDS[proto_ver]
    return (lo is None or py3 >= lo) and (hi is None or py3 <= hi)


def expected_proto_versions(py3: int) -> tuple[str, ...]:
    """Return expected protobuf major versions for a non-conda wheel build on Python 3.<py3>."""
    if py3 not in SUPPORTED_PY3_VERSIONS:
        raise ValueError(f"Unsupported Python 3 minor version: {py3}")
    return tuple(proto_ver for proto_ver in PROTOBUF_VERSIONS if _proto_supports_py3(proto_ver, py3))


def _is_discoverable_package_dir(child: Path, dotted: str) -> bool:
    name = child.name
    if not child.is_dir() or name.startswith(".") or name == "__pycache__":
        return False
    if dotted in ("tests", "arcticdb.proto") or dotted.startswith(("tests.", "arcticdb.proto.")):
        return False
    return (child / "__init__.py").is_file()


def discover_packages(python_src: Path) -> list[str]:
    """Stdlib mirror of setuptools.find_packages(where=python_src), excluding tests and arcticdb.proto."""
    packages: list[str] = []

    def _walk(parent: Path, prefix: str) -> None:
        for child in sorted(parent.iterdir(), key=lambda p: p.name):
            dotted = f"{prefix}.{child.name}" if prefix else child.name
            if _is_discoverable_package_dir(child, dotted):
                packages.append(dotted)
                _walk(child, dotted)

    _walk(python_src, "")
    return packages


def collect_python_sources(python_src: Path) -> tuple[list[str], list[tuple[str, Path]]]:
    packages = discover_packages(python_src)
    files: list[tuple[str, Path]] = []
    for pkg in packages:
        pkg_parts = pkg.split(".")
        pkg_dir = python_src.joinpath(*pkg_parts)
        for entry in sorted(pkg_dir.iterdir(), key=lambda p: p.name):
            if entry.is_file() and entry.suffix == ".py":
                arcname = "/".join((*pkg_parts, entry.name))
                files.append((arcname, entry))
    return packages, files


def validate_zip_member_name(name: str) -> None:
    if any(ch in name for ch in ("\x00", "\r", "\n", ":", "\\")):
        raise CachedWheelIntegrityError(f"Unsafe zip member path: {name!r}")
    stripped = name.rstrip("/")
    if not stripped or name.startswith("/"):
        raise CachedWheelIntegrityError(f"Unsafe zip member path: {name!r}")
    parts = stripped.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise CachedWheelIntegrityError(f"Unsafe zip member path: {name!r}")


def _validate_zip_entry_mode(info: zipfile.ZipInfo) -> None:
    raw_mode = info.external_attr >> 16
    file_type = stat.S_IFMT(raw_mode)
    if file_type not in (0, stat.S_IFREG):
        raise CachedWheelIntegrityError(f"Non-regular file type in zip member {info.filename!r} (mode={oct(raw_mode)})")
    if (raw_mode & 0o6000) != 0:
        raise CachedWheelIntegrityError(
            f"Disallowed setuid/setgid bit on zip member {info.filename!r} (mode={oct(raw_mode)})"
        )


def _matches_expected_platform_tag(tag: str, expected_os: str) -> bool:
    if expected_os == "linux":
        return tag.startswith("manylinux")
    if expected_os == "macos":
        return tag.startswith("macosx")
    if expected_os == "windows":
        return tag == "win_amd64"
    raise ValueError(f"Unsupported OS: {expected_os!r}")


def validate_wheel_filename(wheel_name: str, expected_py3: int, expected_os: str) -> None:
    if not wheel_name.endswith(".whl"):
        raise CachedWheelIntegrityError(f"Wheel filename must end with .whl: {wheel_name!r}")
    parts = wheel_name[:-4].split("-")
    if len(parts) not in (5, 6):
        raise CachedWheelIntegrityError(f"Unexpected wheel filename format: {wheel_name!r}")
    dist_name = parts[0]
    py_tag, abi_tag, platform_tag = parts[-3], parts[-2], parts[-1]
    if dist_name != "arcticdb":
        raise CachedWheelIntegrityError(
            f"Unexpected distribution in wheel filename {wheel_name!r}: expected 'arcticdb'"
        )
    expected_py_tag = f"cp3{expected_py3}"
    if py_tag != expected_py_tag or abi_tag != expected_py_tag:
        raise CachedWheelIntegrityError(
            f"Wheel filename {wheel_name!r} does not match expected Python tag {expected_py_tag!r}"
        )
    platform_tags = platform_tag.split(".")
    if not platform_tags or not all(_matches_expected_platform_tag(tag, expected_os) for tag in platform_tags):
        raise CachedWheelIntegrityError(
            f"Wheel filename {wheel_name!r} does not match expected OS tag for {expected_os!r}"
        )


def find_dist_info_dir(non_dir_names: Sequence[str]) -> str:
    dist_infos = sorted(
        {
            name.split("/", 1)[0]
            for name in non_dir_names
            if "/" in name and name.split("/", 1)[0].endswith(".dist-info")
        }
    )
    if len(dist_infos) != 1:
        raise CachedWheelIntegrityError(f"Expected exactly 1 .dist-info directory, found {dist_infos}")
    dist_info = dist_infos[0]
    if not dist_info.startswith("arcticdb-"):
        raise CachedWheelIntegrityError(f"Unexpected .dist-info directory {dist_info!r}: expected 'arcticdb-*'")
    for required in ("METADATA", "WHEEL"):
        if f"{dist_info}/{required}" not in non_dir_names:
            raise CachedWheelIntegrityError(f"Cached wheel is missing required {dist_info}/{required}")
    return dist_info


def should_drop_cached_member(name: str, dist_info: str) -> bool:
    if name.startswith(f"{dist_info}/"):
        return name in (f"{dist_info}/RECORD", f"{dist_info}/top_level.txt")
    if name.endswith((".py", ".pyc", ".pyo")) and not name.startswith("arcticdb/proto/"):
        return True
    return False


def clone_zip_info(info: zipfile.ZipInfo) -> zipfile.ZipInfo:
    cloned = zipfile.ZipInfo(filename=info.filename, date_time=info.date_time)
    cloned.compress_type = info.compress_type
    cloned.create_system = 3 if (info.external_attr >> 16) else info.create_system
    cloned.external_attr = info.external_attr
    cloned.comment = info.comment
    cloned.extra = info.extra
    return cloned


def make_text_zip_info(arcname: str, mode: int = 0o644) -> zipfile.ZipInfo:
    info = zipfile.ZipInfo(filename=arcname, date_time=DEFAULT_ZIP_DATE_TIME)
    info.compress_type = zipfile.ZIP_DEFLATED
    info.create_system = 3
    info.external_attr = (stat.S_IFREG | mode) << 16
    return info


def record_hash(data: bytes) -> str:
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode("ascii")
    return f"sha256={digest}"


def format_record(rows: Sequence[tuple[str, str, str]], dist_info: str) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    for row in rows:
        writer.writerow(row)
    writer.writerow((f"{dist_info}/RECORD", "", ""))
    return buf.getvalue().encode("utf-8")


def _matches_expected_ext_abi(filename: str, expected_py3: int, expected_os: str) -> bool:
    if expected_os == "linux":
        return (
            filename.startswith(f"arcticdb_ext.cpython-3{expected_py3}-")
            and filename.endswith(".so")
            and "darwin" not in filename
        )
    if expected_os == "macos":
        return filename.startswith(f"arcticdb_ext.cpython-3{expected_py3}-") and filename.endswith("darwin.so")
    if expected_os == "windows":
        return filename == f"arcticdb_ext.cp3{expected_py3}-win_amd64.pyd"
    raise ValueError(f"Unsupported OS: {expected_os!r}")


def verify_ext_binaries(infos: Sequence[zipfile.ZipInfo], expected_py3: int, expected_os: str) -> None:
    ext_infos = [info for info in infos if "/" not in info.filename and info.filename.startswith("arcticdb_ext.")]
    if len(ext_infos) != 1:
        names = [info.filename for info in ext_infos]
        raise CachedWheelIntegrityError(f"Expected exactly 1 arcticdb_ext binary, found {len(ext_infos)}: {names}")

    ext_info = ext_infos[0]
    name = ext_info.filename
    if not _matches_expected_ext_abi(name, expected_py3, expected_os):
        raise CachedWheelIntegrityError(
            f"Extension binary {name!r} does not match expected ABI (os={expected_os}, py3={expected_py3})"
        )

    if ext_info.file_size <= 0:
        raise CachedWheelIntegrityError(f"Extension binary {name!r} is empty")

    if expected_os in ("linux", "macos"):
        unix_mode = (ext_info.external_attr >> 16) & 0o7777
        if (unix_mode & stat.S_IXUSR) == 0:
            raise CachedWheelIntegrityError(
                f"Extension binary {name!r} is missing POSIX executable bit (mode={oct(unix_mode)})"
            )


def verify_proto_dirs(zf: zipfile.ZipFile, non_dir_names: Sequence[str], expected_py3: int) -> None:
    for proto_ver in expected_proto_versions(expected_py3):
        prefix = f"arcticdb/proto/{proto_ver}/arcticc/pb2/"
        matches = [name for name in non_dir_names if name.startswith(prefix) and name.endswith(".py")]
        if not matches:
            raise CachedWheelIntegrityError(f"Missing generated protobuf modules under {prefix}")
        if not any(zf.getinfo(name).file_size > 0 for name in matches):
            raise CachedWheelIntegrityError(f"All generated protobuf modules under {prefix} are empty")


def _parse_record_rows(raw_record: str) -> dict[str, tuple[str, str]]:
    seen: dict[str, tuple[str, str]] = {}
    for row in csv.reader(io.StringIO(raw_record)):
        if len(row) != 3:
            raise CachedWheelIntegrityError(f"Malformed RECORD row: {row!r}")
        arcname, hash_spec, size_str = row
        if arcname in seen:
            raise CachedWheelIntegrityError(f"Duplicate RECORD entry: {arcname!r}")
        seen[arcname] = (hash_spec, size_str)
    return seen


def verify_record(zf: zipfile.ZipFile, non_dir_names: Sequence[str], dist_info: str) -> None:
    record_name = f"{dist_info}/RECORD"
    if record_name not in non_dir_names:
        raise CachedWheelIntegrityError(f"Missing {record_name} in wheel")

    seen = _parse_record_rows(zf.read(record_name).decode("utf-8"))
    expected_names = set(non_dir_names)
    actual_names = set(seen.keys())
    if actual_names != expected_names:
        missing = sorted(expected_names - actual_names)
        extra = sorted(actual_names - expected_names)
        raise CachedWheelIntegrityError(f"RECORD entry mismatch (missing={missing}, extra={extra})")

    for arcname, (hash_spec, size_str) in seen.items():
        if arcname == record_name:
            if hash_spec != "" or size_str != "":
                raise CachedWheelIntegrityError(
                    f"RECORD self-entry must have empty hash and size, got {(hash_spec, size_str)!r}"
                )
            continue
        data = zf.read(arcname)
        expected_hash = record_hash(data)
        expected_size = str(len(data))
        if hash_spec != expected_hash or size_str != expected_size:
            raise CachedWheelIntegrityError(
                f"RECORD mismatch for {arcname!r}: expected ({expected_hash}, {expected_size}), got ({hash_spec}, {size_str})"
            )


def _read_non_dir_infos(zf: zipfile.ZipFile) -> list[zipfile.ZipInfo]:
    bad_member = zf.testzip()
    if bad_member is not None:
        raise CachedWheelIntegrityError(f"Corrupt zip member detected: {bad_member!r}")

    infos: list[zipfile.ZipInfo] = []
    seen_names: set[str] = set()
    for info in zf.infolist():
        validate_zip_member_name(info.filename)
        if info.filename.endswith("/"):
            continue
        _validate_zip_entry_mode(info)
        if info.filename in seen_names:
            raise CachedWheelIntegrityError(f"Duplicate zip member: {info.filename!r}")
        seen_names.add(info.filename)
        infos.append(info)
    return infos


def _inspect_wheel_structure(
    zf: zipfile.ZipFile, expected_py3: int, expected_os: str
) -> tuple[list[zipfile.ZipInfo], list[str], str]:
    infos = _read_non_dir_infos(zf)
    non_dir_names = [info.filename for info in infos]
    dist_info = find_dist_info_dir(non_dir_names)
    verify_ext_binaries(infos, expected_py3, expected_os)
    verify_proto_dirs(zf, non_dir_names, expected_py3)
    verify_record(zf, non_dir_names, dist_info)
    return infos, non_dir_names, dist_info


def verify_wheel(
    wheel_path: Path,
    python_src: Path,
    expected_py3: int,
    expected_os: str,
    *,
    wheel_name: str | None = None,
) -> None:
    validate_wheel_filename(wheel_name or wheel_path.name, expected_py3, expected_os)
    init_src = python_src / "arcticdb" / "__init__.py"
    try:
        with zipfile.ZipFile(wheel_path, "r") as zf:
            _, non_dir_names, _ = _inspect_wheel_structure(zf, expected_py3, expected_os)

            if "arcticdb/__init__.py" not in non_dir_names:
                raise CachedWheelIntegrityError("Repacked wheel is missing arcticdb/__init__.py")
            if zf.read("arcticdb/__init__.py") != init_src.read_bytes():
                raise CachedWheelIntegrityError("arcticdb/__init__.py in repacked wheel does not match source")
    except _ZIP_READ_ERRORS as exc:
        raise CachedWheelIntegrityError(f"Failed to read wheel {wheel_path}: {exc}") from exc


def find_cached_wheel(cached_wheel_dir: Path) -> Path:
    if not cached_wheel_dir.is_dir():
        raise CachedWheelIntegrityError(f"Cached wheel directory does not exist: {cached_wheel_dir}")
    wheels = sorted(p for p in cached_wheel_dir.iterdir() if p.is_file() and not p.is_symlink() and p.suffix == ".whl")
    if len(wheels) != 1:
        raise CachedWheelIntegrityError(
            f"Expected exactly 1 cached .whl in {cached_wheel_dir}, found {len(wheels)}: {[p.name for p in wheels]}"
        )
    return wheels[0]


def _load_kept_entries(
    cached_wheel: Path, expected_py3: int, expected_os: str
) -> tuple[str, list[tuple[zipfile.ZipInfo, bytes]]]:
    validate_wheel_filename(cached_wheel.name, expected_py3, expected_os)
    try:
        with zipfile.ZipFile(cached_wheel, "r") as zf:
            infos, _, dist_info = _inspect_wheel_structure(zf, expected_py3, expected_os)
            kept = [
                (clone_zip_info(info), zf.read(info.filename))
                for info in infos
                if not should_drop_cached_member(info.filename, dist_info)
            ]
            return dist_info, kept
    except _ZIP_READ_ERRORS as exc:
        raise CachedWheelIntegrityError(f"Failed to read cached wheel {cached_wheel}: {exc}") from exc


def _validate_common_args(python_src: Path, expected_py3: int, expected_os: str) -> None:
    if expected_os not in SUPPORTED_OSES:
        raise ValueError(f"Unsupported --expected-os {expected_os!r}; expected one of {SUPPORTED_OSES}")
    if expected_py3 not in SUPPORTED_PY3_VERSIONS:
        raise ValueError(f"Unsupported --expected-py3 {expected_py3!r}; expected one of {SUPPORTED_PY3_VERSIONS}")
    if not python_src.is_dir() or not (python_src / "arcticdb" / "__init__.py").is_file():
        raise ValueError(f"--python-src {python_src} does not contain arcticdb/__init__.py")


def _write_recorded_entry(
    out_zf: zipfile.ZipFile,
    written_names: set[str],
    record_rows: list[tuple[str, str, str]],
    info: zipfile.ZipInfo,
    data: bytes,
    collision_msg: str,
) -> None:
    if info.filename in written_names:
        raise CachedWheelIntegrityError(collision_msg)
    written_names.add(info.filename)
    out_zf.writestr(info, data)
    record_rows.append((info.filename, record_hash(data), str(len(data))))


def verify_wheel_dir(cached_wheel_dir: Path, python_src: Path, expected_py3: int, expected_os: str) -> Path:
    _validate_common_args(python_src, expected_py3, expected_os)
    wheel = find_cached_wheel(cached_wheel_dir)
    verify_wheel(wheel, python_src, expected_py3, expected_os)
    print(f"Verified wheel {wheel.name} (os={expected_os}, py3={expected_py3})")
    return wheel


def repack_wheel(
    cached_wheel_dir: Path,
    python_src: Path,
    output_dir: Path,
    expected_py3: int,
    expected_os: str,
    verify: bool = False,
) -> Path:
    _validate_common_args(python_src, expected_py3, expected_os)

    cached_wheel = find_cached_wheel(cached_wheel_dir)
    dist_info, kept_entries = _load_kept_entries(cached_wheel, expected_py3, expected_os)
    packages, py_files = collect_python_sources(python_src)

    output_dir.mkdir(parents=True, exist_ok=True)
    out_path = output_dir / cached_wheel.name
    tmp_path = output_dir / f"{cached_wheel.name}.tmp"

    try:
        record_rows: list[tuple[str, str, str]] = []
        written_names: set[str] = set()

        with zipfile.ZipFile(tmp_path, "w", compression=zipfile.ZIP_DEFLATED) as out_zf:
            for info, data in kept_entries:
                _write_recorded_entry(
                    out_zf, written_names, record_rows, info, data, f"Duplicate output entry: {info.filename!r}"
                )

            for arcname, src_path in py_files:
                _write_recorded_entry(
                    out_zf,
                    written_names,
                    record_rows,
                    make_text_zip_info(arcname),
                    src_path.read_bytes(),
                    f"Source file collides with kept cached entry: {arcname!r}",
                )

            top_level_names = sorted({pkg.split(".", 1)[0] for pkg in packages} | {"arcticdb_ext"})
            top_level_arcname = f"{dist_info}/top_level.txt"
            top_level_bytes = ("\n".join(top_level_names) + "\n").encode("utf-8")
            _write_recorded_entry(
                out_zf,
                written_names,
                record_rows,
                make_text_zip_info(top_level_arcname),
                top_level_bytes,
                f"Duplicate output entry: {top_level_arcname!r}",
            )

            record_arcname = f"{dist_info}/RECORD"
            record_bytes = format_record(record_rows, dist_info)
            out_zf.writestr(make_text_zip_info(record_arcname), record_bytes)

        if verify:
            verify_wheel(tmp_path, python_src, expected_py3, expected_os, wheel_name=cached_wheel.name)

        os.replace(tmp_path, out_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise

    print(
        f"Repacked {cached_wheel.name} -> {out_path} "
        f"(kept={len(kept_entries)}, python_files={len(py_files)}, packages={len(packages)}, verify={verify})"
    )
    return out_path


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Repack a cached repaired ArcticDB wheel with the current branch's Python sources."
    )
    parser.add_argument("--cached-wheel-dir", required=True, type=Path, help="Directory containing the cached .whl.")
    parser.add_argument("--python-src", required=True, type=Path, help="Path to the python/ source tree.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Output directory for the repacked .whl (required unless --verify-only is set).",
    )
    parser.add_argument(
        "--expected-py3",
        required=True,
        type=int,
        choices=SUPPORTED_PY3_VERSIONS,
        help="Expected Python 3 minor version (9..14).",
    )
    parser.add_argument(
        "--expected-os",
        required=True,
        choices=SUPPORTED_OSES,
        help="Expected target OS (linux, macos, windows).",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Verify repacked wheel integrity, ABI, generated protos, and PEP 427 RECORD.",
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="Verify the single .whl in --cached-wheel-dir in place without repacking.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.verify_only:
        if args.output_dir is not None:
            parser.error("--output-dir cannot be used with --verify-only")
    elif args.output_dir is None:
        parser.error("--output-dir is required unless --verify-only is set")

    try:
        if args.verify_only:
            verify_wheel_dir(
                cached_wheel_dir=args.cached_wheel_dir,
                python_src=args.python_src,
                expected_py3=args.expected_py3,
                expected_os=args.expected_os,
            )
        else:
            repack_wheel(
                cached_wheel_dir=args.cached_wheel_dir,
                python_src=args.python_src,
                output_dir=args.output_dir,
                expected_py3=args.expected_py3,
                expected_os=args.expected_os,
                verify=args.verify,
            )
    except CachedWheelIntegrityError as exc:
        print(f"Cached wheel integrity error: {exc}", file=sys.stderr)
        return INTEGRITY_EXIT_CODE
    return 0


if __name__ == "__main__":
    sys.exit(main())
