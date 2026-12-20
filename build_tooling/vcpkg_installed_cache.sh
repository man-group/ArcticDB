#!/usr/bin/env bash
# Content-addressed S3 cache for pre-populated vcpkg_installed trees.
#
# Subcommands:
#   key     Print the deterministic cache key for the current checkout and toolchain.
#   restore Restore vcpkg_installed from S3 if present; export VCPKG_CACHE_HIT,
#           ARCTICDB_VCPKG_MANIFEST_INSTALL, and (when S3 cache is enabled)
#           ARCTICDB_VCPKG_INSTALLED_DIR to GITHUB_ENV.
#   upload  Archive and upload vcpkg_installed to S3 on cache miss (no-op if already cached).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=s3_archive_cache_lib.sh
source "${SCRIPT_DIR}/s3_archive_cache_lib.sh"

BUCKET="${VCPKG_CACHE_BUCKET:-arcticdb-ci-vcpkg-assets}"
REGION="${VCPKG_CACHE_REGION:-eu-west-1}"
PREFIX="${VCPKG_CACHE_PREFIX:-vcpkg-installed/v1}"
OS_NAME=""
TRIPLET=""
PRESET_TYPE=""
COMPILER=""
CONTAINER_ID="${VCPKG_CACHE_CONTAINER_ID:-}"
PERFETTO="0"
HOST_DIR=""
CMAKE_DIR=""
REPO_ROOT="."
PYTHON_BIN=""
GITHUB_ENV_FILE="${GITHUB_ENV:-}"

usage() {
    cat >&2 <<'EOF'
Usage: vcpkg_installed_cache.sh <key|restore|upload> [options]

Options:
  --os <linux|macos|windows>     Target OS name (auto-detected if omitted)
  --triplet <triplet>            vcpkg target triplet (e.g. x64-windows-static-msvc-release)
  --preset-type <debug|release>  CMake preset type used to choose default triplet (default: debug)
  --compiler <id-ver>            Compiler identifier and version (auto-detected if omitted)
  --container-id <id>            Optional Linux container/image identifier for cache key isolation
  --perfetto <0|1>               Whether Perfetto tracing feature is enabled (default: 0)
  --host-dir <path>              Host filesystem directory for vcpkg_installed
  --cmake-dir <path>             Path exported as ARCTICDB_VCPKG_INSTALLED_DIR (defaults to --host-dir)
  --repo-root <path>             Git repository root (default: .)
  --bucket <name>                S3 bucket name (default: arcticdb-ci-vcpkg-assets)
  --region <region>              AWS region (default: eu-west-1)
  --prefix <prefix>              S3 key prefix (default: vcpkg-installed/v1)
  --python <bin>                 Python interpreter for git ls-tree hashing
  --github-env <path>            Path to GITHUB_ENV file (default: $GITHUB_ENV)
EOF
    exit 2
}

if [[ $# -lt 1 ]]; then
    usage
fi

SUBCMD="$1"
shift

require_opt_arg() {
    if [[ "$2" -lt 2 ]]; then
        echo "vcpkg_installed_cache: missing value for $1" >&2
        usage
    fi
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --os) require_opt_arg "$1" $#; OS_NAME="$2"; shift 2 ;;
        --triplet) require_opt_arg "$1" $#; TRIPLET="$2"; shift 2 ;;
        --preset-type) require_opt_arg "$1" $#; PRESET_TYPE="$2"; shift 2 ;;
        --compiler) require_opt_arg "$1" $#; COMPILER="$2"; shift 2 ;;
        --container-id) require_opt_arg "$1" $#; CONTAINER_ID="$2"; shift 2 ;;
        --perfetto) require_opt_arg "$1" $#; PERFETTO="$2"; shift 2 ;;
        --host-dir) require_opt_arg "$1" $#; HOST_DIR="$2"; shift 2 ;;
        --cmake-dir) require_opt_arg "$1" $#; CMAKE_DIR="$2"; shift 2 ;;
        --repo-root) require_opt_arg "$1" $#; REPO_ROOT="$2"; shift 2 ;;
        --bucket) require_opt_arg "$1" $#; BUCKET="$2"; shift 2 ;;
        --region) require_opt_arg "$1" $#; REGION="$2"; shift 2 ;;
        --prefix) require_opt_arg "$1" $#; PREFIX="$2"; shift 2 ;;
        --python) require_opt_arg "$1" $#; PYTHON_BIN="$2"; shift 2 ;;
        --github-env) require_opt_arg "$1" $#; GITHUB_ENV_FILE="$2"; shift 2 ;;
        -h|--help) usage ;;
        *) echo "Unknown option: $1" >&2; usage ;;
    esac
done

detect_os() {
    if [[ -n "$OS_NAME" ]]; then
        printf '%s\n' "$OS_NAME"
        return
    fi
    case "$(uname -s)" in
        Darwin*) printf 'macos\n' ;;
        MINGW*|MSYS*|CYGWIN*) printf 'windows\n' ;;
        *) printf 'linux\n' ;;
    esac
}

detect_python() {
    if [[ -n "$PYTHON_BIN" ]]; then
        printf '%s\n' "$PYTHON_BIN"
        return
    fi
    if command -v python3 >/dev/null 2>&1; then
        printf 'python3\n'
    elif command -v python >/dev/null 2>&1; then
        printf 'python\n'
    else
        echo "vcpkg_installed_cache: python3/python not found" >&2
        exit 1
    fi
}

sanitize_token() {
    printf '%s' "$1" | tr -d '\r\n' | sed -E 's/[^A-Za-z0-9._-]+/-/g; s/^-+//; s/-+$//'
}

validate_inputs() {
    local os_name="$1"
    local triplet="$2"
    local perfetto="$3"
    local token_re='^[A-Za-z0-9._-]+$'

    case "$os_name" in
        linux|macos|windows) ;;
        *)
            echo "vcpkg_installed_cache: invalid --os value: '${os_name}'" >&2
            exit 2
            ;;
    esac

    case "$perfetto" in
        0|1) ;;
        *)
            echo "vcpkg_installed_cache: invalid --perfetto value: '${perfetto}' (expected 0 or 1)" >&2
            exit 2
            ;;
    esac

    case "$PRESET_TYPE" in
        ""|debug|release) ;;
        *)
            echo "vcpkg_installed_cache: invalid --preset-type value: '${PRESET_TYPE}' (expected debug or release)" >&2
            exit 2
            ;;
    esac

    if [[ -z "$triplet" || ! "$triplet" =~ $token_re || "$triplet" == *".."* ]]; then
        echo "vcpkg_installed_cache: invalid --triplet value: '${triplet}'" >&2
        exit 2
    fi

    if [[ -n "$COMPILER" ]]; then
        if [[ "$COMPILER" == *"/"* || "$COMPILER" == *"\\"* || "$COMPILER" == *".."* || "$COMPILER" == *$'\n'* || "$COMPILER" == *$'\r'* ]]; then
            echo "vcpkg_installed_cache: invalid --compiler value: '${COMPILER}'" >&2
            exit 2
        fi
    fi
}

default_triplet() {
    local os_name="$1"
    local preset_type="${2:-debug}"
    local suffix=""
    if [[ "$preset_type" == "release" ]]; then
        suffix="-release"
    fi
    case "$os_name" in
        windows) printf 'x64-windows-static-msvc%s\n' "$suffix" ;;
        macos) printf 'arm64-osx-15%s\n' "$suffix" ;;
        linux) printf 'x64-linux%s\n' "$suffix" ;;
        *) echo "Unsupported OS for default triplet: $os_name" >&2; exit 2 ;;
    esac
}

default_host_dir() {
    case "$1" in
        windows) printf 'D:/vcpkg_installed\n' ;;
        *) printf '/tmp/vcpkg_installed\n' ;;
    esac
}

normalize_dir_path() {
    local p="$1"
    p="${p//\\//}"
    while [[ "$p" == */ && "$p" != "/" ]]; do
        p="${p%/}"
    done
    printf '%s\n' "$p"
}

validate_host_dir() {
    local dir="$1"
    local norm drive_root_re
    norm="$(normalize_dir_path "$dir")"
    drive_root_re='^[A-Za-z]:/?$'
    if [[ -z "$norm" || "$norm" == "/" || "$norm" == "." || "$norm" == ".." \
        || "$norm" == *".."* || "$norm" =~ $drive_root_re \
        || "$norm" == *$'\n'* || "$norm" == *$'\r'* ]]; then
        echo "vcpkg_installed_cache: refusing unsafe --host-dir value: '${dir}'" >&2
        exit 2
    fi
}

compute_host_dir_token() {
    local norm_dir base hash
    norm_dir="$(normalize_dir_path "$1")"
    base="$(sanitize_token "$(basename "$norm_dir")")"
    hash="$(sha256_string "$norm_dir")"
    printf '%s-%s\n' "${base:-dir}" "${hash:0:8}"
}

detect_compiler() {
    local os_name="$1"
    if [[ -n "$COMPILER" ]]; then
        local tok
        tok="$(sanitize_token "$COMPILER")"
        if [[ -z "$tok" || "$tok" == "unknown" || "$tok" == *-unknown ]]; then
            return 1
        fi
        printf '%s\n' "$tok"
        return 0
    fi
    case "$os_name" in
        windows)
            if [[ -n "${VCToolsVersion:-}" ]]; then
                local tok
                tok="$(sanitize_token "msvc-${VCToolsVersion}")"
                [[ -n "$tok" && "$tok" != "msvc" ]] || return 1
                printf '%s\n' "$tok"
                return 0
            fi
            if command -v cl.exe >/dev/null 2>&1; then
                local ver
                ver="$(cl.exe 2>&1 | head -n 1 | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -n 1 || true)"
                if [[ -n "$ver" ]]; then
                    printf '%s\n' "$(sanitize_token "msvc-${ver}")"
                    return 0
                fi
            fi
            return 1
            ;;
        macos)
            if ! command -v clang++ >/dev/null 2>&1; then
                return 1
            fi
            local raw ver
            raw="$(clang++ --version 2>/dev/null | head -n 1 || true)"
            ver="$(printf '%s' "$raw" | sed -nE 's/.*\(clang-([0-9.]+)\).*/\1/p')"
            if [[ -z "$ver" ]]; then
                ver="$(printf '%s' "$raw" | grep -oE '[0-9]+\.[0-9]+(\.[0-9]+)?' | head -n 1 || true)"
            fi
            [[ -n "$ver" ]] || return 1
            printf '%s\n' "$(sanitize_token "appleclang-${ver}")"
            return 0
            ;;
        linux)
            local cc_bin="${CXX:-clang++}"
            if ! command -v "$cc_bin" >/dev/null 2>&1; then
                if [[ -z "${CXX:-}" ]] && command -v g++ >/dev/null 2>&1; then
                    cc_bin="g++"
                else
                    return 1
                fi
            fi
            local raw id ver
            raw="$("$cc_bin" --version 2>/dev/null | head -n 1 || true)"
            if [[ "$raw" == *clang* ]]; then
                id="clang"
            elif [[ "$raw" == *g++* || "$raw" == *GCC* || "$raw" == *Free\ Software* ]]; then
                id="gcc"
            else
                id="cxx"
            fi
            ver="$(printf '%s' "$raw" | grep -oE '[0-9]+\.[0-9]+(\.[0-9]+)?' | head -n 1 || true)"
            [[ -n "$ver" ]] || return 1
            printf '%s\n' "$(sanitize_token "${id}-${ver}")"
            return 0
            ;;
        *)
            return 1
            ;;
    esac
}

detect_platform_abi() {
    local os_name="$1"
    case "$os_name" in
        windows)
            local raw_sdk="${WindowsSDKVersion:-${WindowsSDKLibVersion:-}}"
            raw_sdk="${raw_sdk%\\}"
            raw_sdk="${raw_sdk%/}"
            if [[ -n "$raw_sdk" ]]; then
                printf 'winsdk-%s\n' "$(sanitize_token "$raw_sdk")"
                return 0
            elif [[ -n "$COMPILER" ]]; then
                printf 'winsdk-unspecified\n'
                return 0
            fi
            return 1
            ;;
        macos)
            local sdk_ver="${VCPKG_CACHE_MACOS_SDK:-}"
            if [[ -z "$sdk_ver" ]] && command -v xcrun >/dev/null 2>&1; then
                sdk_ver="$(xcrun --show-sdk-version 2>/dev/null || true)"
                if [[ -z "$sdk_ver" ]]; then
                    sdk_ver="$(xcrun --sdk macosx --show-sdk-version 2>/dev/null || true)"
                fi
            fi
            if [[ -n "$sdk_ver" ]]; then
                printf 'macossdk-%s\n' "$(sanitize_token "$sdk_ver")"
                return 0
            elif [[ -n "$COMPILER" ]]; then
                printf 'macossdk-unspecified\n'
                return 0
            fi
            return 1
            ;;
        linux)
            local os_release_file="${VCPKG_CACHE_OS_RELEASE_FILE:-/etc/os-release}"
            local os_id="" os_ver="" base_tok=""
            if [[ -r "$os_release_file" ]]; then
                os_id="$(awk -F= '$1=="ID"{gsub(/"/, "", $2); print $2; exit}' "$os_release_file" 2>/dev/null || true)"
                os_ver="$(awk -F= '$1=="VERSION_ID"{gsub(/"/, "", $2); print $2; exit}' "$os_release_file" 2>/dev/null || true)"
            fi
            if [[ -n "$os_id" && -n "$os_ver" ]]; then
                base_tok="os-$(sanitize_token "${os_id}-${os_ver}")"
            elif [[ -n "$os_ver" ]]; then
                base_tok="os-linux-$(sanitize_token "$os_ver")"
            elif [[ -n "$os_id" ]]; then
                base_tok="os-$(sanitize_token "$os_id")"
            elif [[ -n "$COMPILER" ]]; then
                base_tok="os-linux"
            else
                return 1
            fi
            if [[ -n "$CONTAINER_ID" ]]; then
                local ctr_tail ctr_hash
                ctr_tail="$(printf '%s' "$CONTAINER_ID" | awk -F/ '{print $NF}')"
                ctr_tail="$(sanitize_token "$ctr_tail")"
                ctr_hash="$(sha256_string "$CONTAINER_ID")"
                base_tok="${base_tok}-ctr-${ctr_tail:-img}-${ctr_hash:0:8}"
            fi
            printf '%s\n' "$base_tok"
            return 0
            ;;
        *)
            return 1
            ;;
    esac
}

compute_manifest_hash() {
    local py_bin="$1"
    "$py_bin" - "$REPO_ROOT" <<'PY'
import hashlib
import json
import subprocess
import sys

repo_root = sys.argv[1]
paths = [
    "cpp/vcpkg.json",
    "cpp/custom-triplets",
    "cpp/third_party/vcpkg_overlays",
    "cpp/vcpkg",
]
cmd = ["git", "-c", "safe.directory=*", "-C", repo_root, "ls-tree", "-r", "-z", "HEAD", "--", *paths]
proc = subprocess.run(cmd, capture_output=True, check=False)
if proc.returncode != 0:
    stderr = proc.stderr.decode("utf-8", errors="replace").strip()
    raise SystemExit(f"git ls-tree failed (rc={proc.returncode}): {stderr}")

entries = []
for raw in proc.stdout.split(b"\x00"):
    if not raw:
        continue
    rec = raw.decode("utf-8", errors="surrogateescape")
    meta, sep, rel_path = rec.partition("\t")
    if sep != "\t" or not rel_path:
        raise SystemExit(f"Unexpected git ls-tree record: {rec!r}")
    parts = meta.split(" ")
    if len(parts) != 3:
        raise SystemExit(f"Unexpected git ls-tree metadata: {meta!r}")
    entries.append((rel_path, parts[0], parts[1], parts[2]))

if not entries:
    raise SystemExit(f"git ls-tree returned no vcpkg manifest entries in {repo_root}")

entries.sort(key=lambda item: item[0])
payload = json.dumps(entries, separators=(",", ":")).encode("utf-8")
print(hashlib.sha256(payload).hexdigest())
PY
}

verify_installed_tree() {
    local dir="$1"
    local triplet="$2"
    [[ -d "$dir/$triplet/lib" && -d "$dir/$triplet/include" ]] \
        && [[ -n "$(ls -A "$dir/$triplet/lib" 2>/dev/null)" ]]
}

emit_env() {
    write_env_var "$1" "$2" "$GITHUB_ENV_FILE"
}

export_miss_env() {
    emit_env "VCPKG_CACHE_HIT" "false"
    emit_env "ARCTICDB_VCPKG_MANIFEST_INSTALL" "ON"
    emit_env "ARCTICDB_VCPKG_INSTALLED_DIR" "$CMAKE_DIR"
    emit_env "VCPKG_CACHE_HOST_DIR" "$HOST_DIR"
    emit_env "VCPKG_CACHE_TRIPLET" "$TRIPLET"
    emit_env "VCPKG_CACHE_COMPILER" "$COMPILER_TOKEN"
    emit_env "VCPKG_CACHE_PERFETTO" "$PERFETTO"
    emit_env "VCPKG_CACHE_KEY" "$CACHE_KEY"
    if [[ -n "$CONTAINER_ID" ]]; then
        emit_env "VCPKG_CACHE_CONTAINER_ID" "$CONTAINER_ID"
    fi
}

OS_NAME="$(detect_os)"
if [[ -z "$TRIPLET" ]]; then
    case "$PRESET_TYPE" in
        ""|debug|release) ;;
        *)
            echo "vcpkg_installed_cache: invalid --preset-type value: '${PRESET_TYPE}' (expected debug or release)" >&2
            exit 2
            ;;
    esac
    TRIPLET="$(default_triplet "$OS_NAME" "$PRESET_TYPE")"
fi
validate_inputs "$OS_NAME" "$TRIPLET" "$PERFETTO"

PYTHON_BIN="$(detect_python)"
if [[ -z "$HOST_DIR" ]]; then
    HOST_DIR="$(default_host_dir "$OS_NAME")"
fi
validate_host_dir "$HOST_DIR"
if [[ -z "$CMAKE_DIR" ]]; then
    CMAKE_DIR="$HOST_DIR"
fi

COMPILER_TOKEN=""
PLATFORM_ABI_TOKEN=""
if ! COMPILER_TOKEN="$(detect_compiler "$OS_NAME")" || [[ -z "$COMPILER_TOKEN" ]]; then
    case "$SUBCMD" in
        key)
            echo "vcpkg_installed_cache: failed to detect compiler version for os=${OS_NAME}" >&2
            exit 1
            ;;
        restore)
            echo "::warning::vcpkg_installed cache: unable to detect compiler version for os=${OS_NAME}; failing closed to cache miss"
            emit_env "VCPKG_CACHE_HIT" "false"
            emit_env "ARCTICDB_VCPKG_MANIFEST_INSTALL" "ON"
            exit 0
            ;;
        upload)
            echo "::warning::vcpkg_installed cache: unable to detect compiler version for os=${OS_NAME}; skipping upload"
            exit 0
            ;;
        *)
            echo "Unknown subcommand: $SUBCMD" >&2
            usage
            ;;
    esac
fi

if ! PLATFORM_ABI_TOKEN="$(detect_platform_abi "$OS_NAME")" || [[ -z "$PLATFORM_ABI_TOKEN" ]]; then
    case "$SUBCMD" in
        key)
            echo "vcpkg_installed_cache: failed to detect SDK/OS version for os=${OS_NAME}" >&2
            exit 1
            ;;
        restore)
            echo "::warning::vcpkg_installed cache: unable to detect SDK/OS version for os=${OS_NAME}; failing closed to cache miss"
            emit_env "VCPKG_CACHE_HIT" "false"
            emit_env "ARCTICDB_VCPKG_MANIFEST_INSTALL" "ON"
            exit 0
            ;;
        upload)
            echo "::warning::vcpkg_installed cache: unable to detect SDK/OS version for os=${OS_NAME}; skipping upload"
            exit 0
            ;;
        *)
            echo "Unknown subcommand: $SUBCMD" >&2
            usage
            ;;
    esac
fi

TRIPLET_TOKEN="$(sanitize_token "$TRIPLET")"
HOST_DIR_TOKEN="$(compute_host_dir_token "$HOST_DIR")"
MANIFEST_HASH="$(compute_manifest_hash "$PYTHON_BIN")"
CACHE_KEY="vcpkg-installed-v1-${OS_NAME}-${TRIPLET_TOKEN}-${COMPILER_TOKEN}-${PLATFORM_ABI_TOKEN}-${HOST_DIR_TOKEN}-perfetto${PERFETTO}-${MANIFEST_HASH}"

if [[ "$SUBCMD" == "key" ]]; then
    printf '%s\n' "$CACHE_KEY"
    exit 0
fi

COMPRESSOR="$(detect_compressor)"
ARCHIVE_EXT="$(compressor_ext "$COMPRESSOR")"
S3_KEY="${PREFIX}/${CACHE_KEY}.${ARCHIVE_EXT}"
S3_URI="s3://${BUCKET}/${S3_KEY}"

TMP_DIR=""
cleanup() {
    if [[ -n "$TMP_DIR" && -d "$TMP_DIR" ]]; then
        rm -rf "$TMP_DIR" || true
    fi
}
trap cleanup EXIT

do_restore() {
    echo "vcpkg_installed cache key: ${CACHE_KEY} (preferred_compressor=${COMPRESSOR})"

    if [[ -z "${AWS_ACCESS_KEY_ID:-}" || -z "${AWS_SECRET_ACCESS_KEY:-}" ]]; then
        echo "vcpkg_installed cache: AWS credentials not set (fork PR or local run), using standard vcpkg install"
        emit_env "VCPKG_CACHE_HIT" "false"
        emit_env "ARCTICDB_VCPKG_MANIFEST_INSTALL" "ON"
        return 0
    fi

    if ! command -v aws >/dev/null 2>&1; then
        echo "::warning::vcpkg_installed cache: aws CLI not found, falling back to standard vcpkg install"
        emit_env "VCPKG_CACHE_HIT" "false"
        emit_env "ARCTICDB_VCPKG_MANIFEST_INSTALL" "ON"
        return 0
    fi

    if [[ "$COMPRESSOR" == "none" ]]; then
        echo "::warning::vcpkg_installed cache: neither zstd nor gzip found, falling back to standard vcpkg install"
        emit_env "VCPKG_CACHE_HIT" "false"
        emit_env "ARCTICDB_VCPKG_MANIFEST_INSTALL" "ON"
        return 0
    fi

    local probe_out="" probe_rc=0
    probe_out="$(probe_s3_cached_archive "$BUCKET" "$REGION" "$PREFIX" "$CACHE_KEY")" || probe_rc=$?
    if [[ "$probe_rc" -ne 0 ]]; then
        echo "vcpkg_installed cache MISS: ${S3_URI}"
        rm -rf "$HOST_DIR"
        mkdir -p "$HOST_DIR"
        export_miss_env
        return 0
    fi

    local resolved_compressor resolved_ext resolved_s3_key resolved_s3_uri
    read -r resolved_compressor resolved_ext resolved_s3_key <<< "$probe_out"
    resolved_s3_uri="s3://${BUCKET}/${resolved_s3_key}"

    echo "vcpkg_installed cache HIT: ${resolved_s3_uri} (compressor=${resolved_compressor})"
    TMP_DIR="$(make_temp_dir "$OS_NAME" "vcpkg-cache")"
    local tmp_archive="${TMP_DIR}/vcpkg_installed.${resolved_ext}"
    local tmp_archive_native
    tmp_archive_native="$(to_native_path "$tmp_archive")"

    if ! aws s3 cp "$resolved_s3_uri" "$tmp_archive_native" --region "$REGION" --only-show-errors; then
        echo "::warning::vcpkg_installed cache download failed for ${resolved_s3_uri}; falling back to standard vcpkg install"
        rm -rf "$HOST_DIR"
        mkdir -p "$HOST_DIR"
        export_miss_env
        return 0
    fi

    rm -rf "$HOST_DIR"
    mkdir -p "$HOST_DIR"

    if ! extract_archive "$OS_NAME" "$resolved_compressor" "$tmp_archive" "$HOST_DIR" \
        || ! verify_installed_tree "$HOST_DIR" "$TRIPLET"; then
        echo "::warning::vcpkg_installed cache extraction/verification failed for ${HOST_DIR}; falling back to standard vcpkg install"
        rm -rf "$HOST_DIR"
        mkdir -p "$HOST_DIR"
        export_miss_env
        return 0
    fi

    echo "vcpkg_installed cache restored cleanly to ${HOST_DIR} (CMake dir: ${CMAKE_DIR})"
    emit_env "VCPKG_CACHE_HIT" "true"
    emit_env "ARCTICDB_VCPKG_MANIFEST_INSTALL" "OFF"
    if is_windows_target "$OS_NAME"; then
        # Static triplets (x64-windows-static-msvc) ship no runtime DLLs; disabling VCPKG_APPLOCAL_DEPS
        # avoids vcpkg.cmake invoking an unbootstrapped vcpkg.exe z-applocal POST_BUILD hook.
        local has_dlls=""
        if [[ -d "$HOST_DIR/$TRIPLET/bin" ]]; then
            has_dlls="$(find "$HOST_DIR/$TRIPLET/bin" -maxdepth 1 \( -name '*.dll' -o -name '*.DLL' \) 2>/dev/null | head -n 1 || true)"
        fi
        if [[ -z "$has_dlls" && -d "$HOST_DIR/$TRIPLET/debug/bin" ]]; then
            has_dlls="$(find "$HOST_DIR/$TRIPLET/debug/bin" -maxdepth 1 \( -name '*.dll' -o -name '*.DLL' \) 2>/dev/null | head -n 1 || true)"
        fi
        if [[ -z "$has_dlls" ]]; then
            emit_env "ARCTICDB_VCPKG_APPLOCAL_DEPS" "OFF"
        fi
    fi
    emit_env "ARCTICDB_VCPKG_INSTALLED_DIR" "$CMAKE_DIR"
    emit_env "VCPKG_CACHE_HOST_DIR" "$HOST_DIR"
    emit_env "VCPKG_CACHE_TRIPLET" "$TRIPLET"
    emit_env "VCPKG_CACHE_COMPILER" "$COMPILER_TOKEN"
    emit_env "VCPKG_CACHE_PERFETTO" "$PERFETTO"
    emit_env "VCPKG_CACHE_KEY" "$CACHE_KEY"
    if [[ -n "$CONTAINER_ID" ]]; then
        emit_env "VCPKG_CACHE_CONTAINER_ID" "$CONTAINER_ID"
    fi
}

do_upload() {
    if [[ -z "${AWS_ACCESS_KEY_ID:-}" || -z "${AWS_SECRET_ACCESS_KEY:-}" ]]; then
        echo "vcpkg_installed cache: AWS credentials not set, skipping upload"
        return 0
    fi

    if ! command -v aws >/dev/null 2>&1; then
        echo "vcpkg_installed cache: aws CLI not found, skipping upload"
        return 0
    fi

    if [[ "$COMPRESSOR" == "none" ]]; then
        echo "vcpkg_installed cache: neither zstd nor gzip found, skipping upload"
        return 0
    fi

    if ! verify_installed_tree "$HOST_DIR" "$TRIPLET"; then
        echo "::warning::vcpkg_installed cache: ${HOST_DIR}/${TRIPLET} missing or empty, skipping upload"
        return 0
    fi

    if aws s3api head-object --bucket "$BUCKET" --key "$S3_KEY" --region "$REGION" >/dev/null 2>&1; then
        echo "vcpkg_installed cache: already exists at ${S3_URI}, skipping upload"
        return 0
    fi

    TMP_DIR="$(make_temp_dir "$OS_NAME" "vcpkg-cache")"
    local tmp_archive="${TMP_DIR}/vcpkg_installed.${ARCHIVE_EXT}"
    local tmp_archive_native
    tmp_archive_native="$(to_native_path "$tmp_archive")"

    echo "vcpkg_installed cache: archiving ${HOST_DIR} (${COMPRESSOR})..."
    archive_dir "$OS_NAME" "$HOST_DIR" "." "$COMPRESSOR" "$tmp_archive"

    if [[ ! -s "$tmp_archive" ]]; then
        echo "::warning::vcpkg_installed cache: produced empty archive, skipping upload"
        return 0
    fi

    # Re-check right before upload to minimize duplicate writes from concurrent matrix jobs.
    if aws s3api head-object --bucket "$BUCKET" --key "$S3_KEY" --region "$REGION" >/dev/null 2>&1; then
        echo "vcpkg_installed cache: appeared concurrently at ${S3_URI}, skipping upload"
        return 0
    fi

    echo "vcpkg_installed cache: uploading $(du -h "$tmp_archive" | awk '{print $1}') to ${S3_URI}..."
    aws s3 cp "$tmp_archive_native" "$S3_URI" --region "$REGION" --only-show-errors
    echo "vcpkg_installed cache: uploaded ${S3_URI}"
}

case "$SUBCMD" in
    restore) do_restore ;;
    upload) do_upload ;;
    *) echo "Unknown subcommand: $SUBCMD" >&2; usage ;;
esac
