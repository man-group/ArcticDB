#!/usr/bin/env bash
# Content-addressed S3 cache for Conda dev and pruned ABI-identical runtime test environments.
#
# Subcommands:
#   key <dev|test> <platform>               Print deterministic S3 object key stem.
#   restore <dev|test> <platform> <root>    Restore <root>/envs/<env_name> from S3;
#                                           writes CONDA_S3_HIT=true|false to GITHUB_ENV.
#   upload-dev <platform> <root>            Archive and upload <root>/envs/<env_name> to S3.
#   upload-test <platform> <root>           Copy <root>/envs/<env_name>, install pytest-repeat,
#                                           prune build-only files, smoke-check, and upload to S3.
#   prune-test-dir <platform> <env_dir>     Prune build-only files from <env_dir> in place.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=s3_archive_cache_lib.sh
source "${SCRIPT_DIR}/s3_archive_cache_lib.sh"

BUCKET="${CONDA_CACHE_BUCKET:-arcticdb-ci-vcpkg-assets}"
REGION="${CONDA_CACHE_REGION:-eu-west-1}"
PREFIX="${CONDA_CACHE_PREFIX:-conda-env/v1}"
ENV_FILE="${CONDA_ENV_FILE:-environment-dev.yml}"
ENV_NAME="${CONDA_ENV_NAME:-arcticdb}"
CACHE_EPOCH="${CONDA_CACHE_EPOCH:-$(date -u +%G-W%V)}"
GITHUB_ENV_FILE="${GITHUB_ENV:-}"

usage() {
    cat >&2 <<'EOF'
Usage:
  conda_env_cache.sh key <dev|test> <platform>
  conda_env_cache.sh restore <dev|test> <platform> <root>
  conda_env_cache.sh upload-dev <platform> <root>
  conda_env_cache.sh upload-test <platform> <root>
  conda_env_cache.sh prune-test-dir <platform> <env_dir>
EOF
    exit 2
}

validate_token() {
    local label="$1"
    local val="$2"
    local token_re='^[A-Za-z0-9._-]+$'
    if [[ -z "$val" || ! "$val" =~ $token_re || "$val" == *".."* ]]; then
        echo "conda_env_cache: invalid ${label}: '${val}'" >&2
        exit 2
    fi
}

expand_root() {
    local p="$1"
    if [[ "$p" == \~ ]]; then
        printf '%s\n' "$HOME"
    elif [[ "$p" == \~/* ]]; then
        printf '%s/%s\n' "$HOME" "${p#\~/}"
    else
        printf '%s\n' "$p"
    fi
}

hash_file_normalized() {
    local file_path="$1"
    if [[ ! -f "$file_path" ]]; then
        echo "conda_env_cache: file not found: $file_path" >&2
        exit 1
    fi
    # Normalize CR identically in shell and Python fallbacks so Windows and Unix checkouts hash identically.
    if command -v sha256sum >/dev/null 2>&1; then
        tr -d '\r' < "$file_path" | sha256sum | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
        tr -d '\r' < "$file_path" | shasum -a 256 | awk '{print $1}'
    elif command -v python3 >/dev/null 2>&1; then
        python3 -c 'import hashlib, pathlib, sys; print(hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes().replace(b"\r", b"")).hexdigest())' "$file_path"
    elif command -v python >/dev/null 2>&1; then
        python -c 'import hashlib, pathlib, sys; print(hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes().replace(b"\r", b"")).hexdigest())' "$file_path"
    else
        echo "conda_env_cache: no sha256 tool available" >&2
        exit 1
    fi
}

compute_cache_key() {
    local variant="$1"
    local platform="$2"
    local env_hash
    env_hash="$(hash_file_normalized "$ENV_FILE")"
    if [[ "$variant" == "test" ]]; then
        local script_hash lib_hash scripts_hash
        script_hash="$(hash_file_normalized "${SCRIPT_DIR}/conda_env_cache.sh")"
        lib_hash="$(hash_file_normalized "${SCRIPT_DIR}/s3_archive_cache_lib.sh")"
        scripts_hash="$(sha256_string "${script_hash}:${lib_hash}")"
        printf 'test-%s-%s-%s-%s\n' "$platform" "$CACHE_EPOCH" "$env_hash" "${scripts_hash:0:16}"
    else
        printf 'dev-%s-%s-%s\n' "$platform" "$CACHE_EPOCH" "$env_hash"
    fi
}

env_python_bin() {
    local platform="$1"
    local env_dir="$2"
    if is_windows_target "$platform"; then
        printf '%s/python.exe\n' "$env_dir"
    else
        printf '%s/bin/python\n' "$env_dir"
    fi
}

verify_env_dir() {
    local platform="$1"
    local env_dir="$2"
    local py_bin
    py_bin="$(env_python_bin "$platform" "$env_dir")"
    [[ -f "$py_bin" && -d "$env_dir/conda-meta" ]]
}

smoke_check_staged_env() {
    local platform="$1"
    local staged_env="$2"
    local staged_py
    staged_py="$(env_python_bin "$platform" "$staged_env")"
    if is_windows_target "$platform"; then
        local staged_env_native staged_env_posix
        staged_env_native="$(to_native_path "$staged_env")"
        staged_env_posix="$(to_posix_path "$staged_env")"
        env -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u PYTHONHOME -u PYTHONPATH \
            CONDA_PREFIX="$staged_env_native" \
            PATH="${staged_env_posix}:${staged_env_posix}/Library/bin:${staged_env_posix}/Scripts:${staged_env_posix}/DLLs:/c/Windows/System32:/c/Windows" \
            "$staged_py" -c "import ssl, pyarrow, pandas, numpy, grpc_tools.protoc, pytest_repeat"
    else
        env -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u PYTHONHOME -u PYTHONPATH \
            CONDA_PREFIX="$staged_env" \
            PATH="${staged_env}/bin:${PATH}" \
            "$staged_py" -c "import ssl, pyarrow, pandas, numpy, grpc_tools.protoc, pytest_repeat"
    fi
}

prune_include_except_protobuf() {
    local inc_dir="$1"
    [[ -d "$inc_dir" ]] || return 0

    local entry
    for entry in "$inc_dir"/*; do
        [[ -e "$entry" || -L "$entry" ]] || continue
        [[ "$(basename "$entry")" == "google" ]] && continue
        rm -rf "$entry"
    done

    if [[ -d "$inc_dir/google" ]]; then
        for entry in "$inc_dir/google"/*; do
            [[ -e "$entry" || -L "$entry" ]] || continue
            [[ "$(basename "$entry")" == "protobuf" ]] && continue
            rm -rf "$entry"
        done
    fi
}

prune_test_env() {
    local platform="$1"
    local env_dir="$2"

    if is_windows_target "$platform"; then
        # Preserve Library/include/google/protobuf (setup.py needs well-known .proto files).
        prune_include_except_protobuf "$env_dir/Library/include"
        rm -rf "$env_dir/include"
        if [[ -d "$env_dir/Library/lib" ]]; then
            # Preserve Library/lib/ossl-modules and runtime libraries; remove static import libs and build metadata.
            find "$env_dir/Library/lib" -maxdepth 1 -type f -name '*.lib' -delete
            rm -rf "$env_dir/Library/lib/cmake" "$env_dir/Library/lib/pkgconfig"
        fi
        rm -rf \
            "$env_dir/Library/share/cmake" \
            "$env_dir/Library/share/doc" \
            "$env_dir/Library/share/man"
        if [[ -d "$env_dir/Library/bin" ]]; then
            rm -f \
                "$env_dir/Library/bin/cmake.exe" \
                "$env_dir/Library/bin/ctest.exe" \
                "$env_dir/Library/bin/cpack.exe" \
                "$env_dir/Library/bin/doxygen.exe" \
                "$env_dir/Library/bin/sccache.exe" \
                "$env_dir/Library/bin/ccache.exe" \
                "$env_dir/Library/bin/ninja.exe" \
                "$env_dir/Library/bin"/clang*.exe \
                "$env_dir/Library/bin"/lld*.exe
        fi
    else
        # Preserve include/google/protobuf (setup.py needs well-known .proto files).
        prune_include_except_protobuf "$env_dir/include"
        if [[ -d "$env_dir/lib" ]]; then
            # Preserve all shared libs (*.so*, *.dylib*), ossl-modules, and site-packages.
            find "$env_dir/lib" -maxdepth 1 -type f -name '*.a' -delete
            rm -rf "$env_dir/lib/cmake" "$env_dir/lib/pkgconfig"
        fi
        rm -rf \
            "$env_dir/share/cmake" \
            "$env_dir/share/doc" \
            "$env_dir/share/man" \
            "$env_dir/x86_64-conda-linux-gnu" \
            "$env_dir/aarch64-conda-linux-gnu" \
            "$env_dir/lib/gcc" \
            "$env_dir/libexec/gcc"
        if [[ -d "$env_dir/bin" ]]; then
            rm -f \
                "$env_dir/bin/cmake" \
                "$env_dir/bin/ctest" \
                "$env_dir/bin/cpack" \
                "$env_dir/bin/doxygen" \
                "$env_dir/bin/sccache" \
                "$env_dir/bin/ccache" \
                "$env_dir/bin/ninja" \
                "$env_dir/bin"/clang* \
                "$env_dir/bin"/lld* \
                "$env_dir/bin"/x86_64-conda-linux-gnu-* \
                "$env_dir/bin"/aarch64-conda-linux-gnu-*
        fi
    fi
}

TMP_DIR=""
cleanup() {
    if [[ -n "$TMP_DIR" && -d "$TMP_DIR" ]]; then
        rm -rf "$TMP_DIR" || true
    fi
}
trap cleanup EXIT

if [[ $# -lt 1 ]]; then
    usage
fi

SUBCMD="$1"
shift

validate_token "CONDA_ENV_NAME" "$ENV_NAME"
validate_token "CONDA_CACHE_EPOCH" "$CACHE_EPOCH"

case "$SUBCMD" in
    prune-test-dir)
        [[ $# -eq 2 ]] || usage
        validate_token "platform" "$1"
        prune_test_env "$1" "$2"
        exit 0
        ;;
    key)
        [[ $# -eq 2 ]] || usage
        VARIANT="$1"
        PLATFORM="$2"
        [[ "$VARIANT" == "dev" || "$VARIANT" == "test" ]] || usage
        validate_token "platform" "$PLATFORM"
        compute_cache_key "$VARIANT" "$PLATFORM"
        exit 0
        ;;
    restore)
        [[ $# -eq 3 ]] || usage
        VARIANT="$1"
        PLATFORM="$2"
        ROOT_DIR="$(expand_root "$3")"
        [[ "$VARIANT" == "dev" || "$VARIANT" == "test" ]] || usage
        validate_token "platform" "$PLATFORM"
        ;;
    upload-dev)
        [[ $# -eq 2 ]] || usage
        VARIANT="dev"
        PLATFORM="$1"
        ROOT_DIR="$(expand_root "$2")"
        validate_token "platform" "$PLATFORM"
        ;;
    upload-test)
        [[ $# -eq 2 ]] || usage
        VARIANT="test"
        PLATFORM="$1"
        ROOT_DIR="$(expand_root "$2")"
        validate_token "platform" "$PLATFORM"
        ;;
    *)
        echo "Unknown subcommand: $SUBCMD" >&2
        usage
        ;;
esac

CACHE_KEY="$(compute_cache_key "$VARIANT" "$PLATFORM")"
COMPRESSOR="$(detect_compressor)"
ARCHIVE_EXT="$(compressor_ext "$COMPRESSOR")"
S3_KEY="${PREFIX}/${CACHE_KEY}.${ARCHIVE_EXT}"
S3_URI="s3://${BUCKET}/${S3_KEY}"

emit_env() {
    write_env_var "$1" "$2" "$GITHUB_ENV_FILE"
}

do_restore() {
    echo "conda_env_cache: key=${CACHE_KEY} root=${ROOT_DIR} (preferred_compressor=${COMPRESSOR})"

    if [[ -z "${AWS_ACCESS_KEY_ID:-}" || -z "${AWS_SECRET_ACCESS_KEY:-}" ]]; then
        echo "conda_env_cache: AWS credentials not set (fork PR or local run), falling back to setup-micromamba"
        emit_env "CONDA_S3_HIT" "false"
        return 0
    fi

    if ! command -v aws >/dev/null 2>&1; then
        echo "::warning::conda_env_cache: aws CLI not found, falling back to setup-micromamba"
        emit_env "CONDA_S3_HIT" "false"
        return 0
    fi

    if [[ "$COMPRESSOR" == "none" ]]; then
        echo "::warning::conda_env_cache: neither zstd nor gzip found, falling back to setup-micromamba"
        emit_env "CONDA_S3_HIT" "false"
        return 0
    fi

    local probe_out="" probe_rc=0
    probe_out="$(probe_s3_cached_archive "$BUCKET" "$REGION" "$PREFIX" "$CACHE_KEY")" || probe_rc=$?
    if [[ "$probe_rc" -ne 0 ]]; then
        echo "conda_env_cache MISS: ${S3_URI}"
        emit_env "CONDA_S3_HIT" "false"
        return 0
    fi

    local resolved_compressor resolved_ext resolved_s3_key resolved_s3_uri
    read -r resolved_compressor resolved_ext resolved_s3_key <<< "$probe_out"
    resolved_s3_uri="s3://${BUCKET}/${resolved_s3_key}"

    echo "conda_env_cache HIT: ${resolved_s3_uri} (compressor=${resolved_compressor})"
    TMP_DIR="$(make_temp_dir "$PLATFORM" "conda-cache")"
    local tmp_archive="${TMP_DIR}/${CACHE_KEY}.${resolved_ext}"
    local tmp_archive_native
    tmp_archive_native="$(to_native_path "$tmp_archive")"

    if ! aws s3 cp "$resolved_s3_uri" "$tmp_archive_native" --region "$REGION" --only-show-errors; then
        echo "::warning::conda_env_cache download failed for ${resolved_s3_uri}; falling back to setup-micromamba"
        emit_env "CONDA_S3_HIT" "false"
        return 0
    fi

    local envs_dir="${ROOT_DIR}/envs"
    local target_env="${envs_dir}/${ENV_NAME}"
    rm -rf "$target_env"
    mkdir -p "$envs_dir"

    if ! extract_archive "$PLATFORM" "$resolved_compressor" "$tmp_archive" "$envs_dir" \
        || ! verify_env_dir "$PLATFORM" "$target_env"; then
        echo "::warning::conda_env_cache extraction/verification failed for ${target_env}; falling back to setup-micromamba"
        rm -rf "$target_env"
        emit_env "CONDA_S3_HIT" "false"
        return 0
    fi

    echo "conda_env_cache: restored ${VARIANT} env cleanly to ${target_env}"
    emit_env "CONDA_S3_HIT" "true"
}

do_upload_dev() {
    if [[ -z "${AWS_ACCESS_KEY_ID:-}" || -z "${AWS_SECRET_ACCESS_KEY:-}" ]]; then
        echo "conda_env_cache: AWS credentials not set, skipping upload-dev"
        return 0
    fi
    if ! command -v aws >/dev/null 2>&1; then
        echo "conda_env_cache: aws CLI not found, skipping upload-dev"
        return 0
    fi
    if [[ "$COMPRESSOR" == "none" ]]; then
        echo "conda_env_cache: neither zstd nor gzip found, skipping upload-dev"
        return 0
    fi

    local envs_dir="${ROOT_DIR}/envs"
    local src_env="${envs_dir}/${ENV_NAME}"
    if ! verify_env_dir "$PLATFORM" "$src_env"; then
        echo "::warning::conda_env_cache: ${src_env} missing or invalid, skipping upload-dev"
        return 0
    fi

    if aws s3api head-object --bucket "$BUCKET" --key "$S3_KEY" --region "$REGION" >/dev/null 2>&1; then
        echo "conda_env_cache: dev env already cached at ${S3_URI}, skipping upload"
        return 0
    fi

    TMP_DIR="$(make_temp_dir "$PLATFORM" "conda-cache")"
    local tmp_archive="${TMP_DIR}/${CACHE_KEY}.${ARCHIVE_EXT}"
    local tmp_archive_native
    tmp_archive_native="$(to_native_path "$tmp_archive")"

    echo "conda_env_cache: archiving dev env ${src_env} (${COMPRESSOR})..."
    archive_dir "$PLATFORM" "$envs_dir" "$ENV_NAME" "$COMPRESSOR" "$tmp_archive"

    if [[ ! -s "$tmp_archive" ]]; then
        echo "::warning::conda_env_cache: produced empty dev archive, skipping upload"
        return 0
    fi

    if aws s3api head-object --bucket "$BUCKET" --key "$S3_KEY" --region "$REGION" >/dev/null 2>&1; then
        echo "conda_env_cache: dev env appeared concurrently at ${S3_URI}, skipping upload"
        return 0
    fi

    echo "conda_env_cache: uploading dev env ($(du -h "$tmp_archive" | awk '{print $1}')) to ${S3_URI}..."
    aws s3 cp "$tmp_archive_native" "$S3_URI" --region "$REGION" --only-show-errors
    echo "conda_env_cache: uploaded ${S3_URI}"
}

do_upload_test() {
    if [[ -z "${AWS_ACCESS_KEY_ID:-}" || -z "${AWS_SECRET_ACCESS_KEY:-}" ]]; then
        echo "conda_env_cache: AWS credentials not set, skipping upload-test"
        return 0
    fi
    if ! command -v aws >/dev/null 2>&1; then
        echo "conda_env_cache: aws CLI not found, skipping upload-test"
        return 0
    fi
    if [[ "$COMPRESSOR" == "none" ]]; then
        echo "conda_env_cache: neither zstd nor gzip found, skipping upload-test"
        return 0
    fi

    local src_env="${ROOT_DIR}/envs/${ENV_NAME}"
    if ! verify_env_dir "$PLATFORM" "$src_env"; then
        echo "::warning::conda_env_cache: ${src_env} missing or invalid, skipping upload-test"
        return 0
    fi

    if aws s3api head-object --bucket "$BUCKET" --key "$S3_KEY" --region "$REGION" >/dev/null 2>&1; then
        echo "conda_env_cache: test env already cached at ${S3_URI}, skipping upload"
        return 0
    fi

    TMP_DIR="$(make_temp_dir "$PLATFORM" "conda-cache")"
    local staged_parent="${TMP_DIR}/staged"
    local staged_env="${staged_parent}/${ENV_NAME}"
    mkdir -p "$staged_parent"

    echo "conda_env_cache: staging copy of ${src_env} for runtime test env..."
    if is_windows_target "$PLATFORM" && command -v robocopy >/dev/null 2>&1; then
        local src_native dst_native rc=0
        src_native="$(to_native_path "$src_env")"
        dst_native="$(to_native_path "$staged_env")"
        MSYS_NO_PATHCONV=1 robocopy "$src_native" "$dst_native" /E /COPY:DAT /MT:16 /NFL /NDL /NJH /NJS /NC /NS /NP || rc=$?
        if (( rc >= 8 )); then
            echo "::warning::conda_env_cache: robocopy failed (rc=${rc}), skipping upload-test"
            return 0
        fi
    else
        cp -pRP "$src_env" "$staged_env"
    fi

    local src_py staged_env_native
    src_py="$(env_python_bin "$PLATFORM" "$src_env")"
    staged_env_native="$(to_native_path "$staged_env")"
    if [[ -z "$(find "$staged_env" -maxdepth 4 -name 'pytest_repeat.py' 2>/dev/null | head -n 1)" ]]; then
        echo "conda_env_cache: installing pytest-repeat into staged test env..."
        env -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY \
            "$src_py" -m pip install --only-binary=:all: --no-deps --ignore-installed --prefix "$staged_env_native" \
            --disable-pip-version-check --retries 3 --timeout 180 pytest-repeat
    fi

    echo "conda_env_cache: pruning build-only files from staged test env..."
    prune_test_env "$PLATFORM" "$staged_env"

    if ! verify_env_dir "$PLATFORM" "$staged_env"; then
        echo "::warning::conda_env_cache: staged test env verification failed after pruning, refusing upload"
        return 1
    fi

    echo "conda_env_cache: running smoke check on pruned staged test env..."
    if ! smoke_check_staged_env "$PLATFORM" "$staged_env"; then
        echo "::warning::conda_env_cache: pruned staged test env failed smoke check, refusing upload"
        return 1
    fi

    local tmp_archive="${TMP_DIR}/${CACHE_KEY}.${ARCHIVE_EXT}"
    local tmp_archive_native
    tmp_archive_native="$(to_native_path "$tmp_archive")"

    echo "conda_env_cache: archiving pruned test env (${COMPRESSOR})..."
    archive_dir "$PLATFORM" "$staged_parent" "$ENV_NAME" "$COMPRESSOR" "$tmp_archive"

    if [[ ! -s "$tmp_archive" ]]; then
        echo "::warning::conda_env_cache: produced empty test archive, skipping upload"
        return 0
    fi

    if aws s3api head-object --bucket "$BUCKET" --key "$S3_KEY" --region "$REGION" >/dev/null 2>&1; then
        echo "conda_env_cache: test env appeared concurrently at ${S3_URI}, skipping upload"
        return 0
    fi

    echo "conda_env_cache: uploading test env ($(du -h "$tmp_archive" | awk '{print $1}')) to ${S3_URI}..."
    aws s3 cp "$tmp_archive_native" "$S3_URI" --region "$REGION" --only-show-errors
    echo "conda_env_cache: uploaded ${S3_URI}"
}

case "$SUBCMD" in
    restore) do_restore ;;
    upload-dev) do_upload_dev ;;
    upload-test) do_upload_test ;;
esac
