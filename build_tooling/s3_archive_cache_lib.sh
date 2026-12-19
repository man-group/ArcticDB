#!/usr/bin/env bash
# Shared archive, compression, path, and GITHUB_ENV helpers for S3 cache scripts.

is_windows_target() {
    [[ "$1" == "windows" || "$1" == win* ]]
}

to_native_path() {
    if command -v cygpath >/dev/null 2>&1; then
        cygpath -w "$1"
    else
        printf '%s\n' "$1"
    fi
}

to_posix_path() {
    if command -v cygpath >/dev/null 2>&1; then
        cygpath -u "$1"
    else
        printf '%s\n' "$1"
    fi
}

find_7z() {
    if [[ -x "/c/Program Files/7-Zip/7z.exe" ]]; then
        printf '/c/Program Files/7-Zip/7z.exe\n'
    elif command -v 7z >/dev/null 2>&1; then
        command -v 7z
    else
        printf '\n'
    fi
}

has_zstd() {
    command -v zstd >/dev/null 2>&1 && zstd --version >/dev/null 2>&1
}

has_gzip() {
    command -v gzip >/dev/null 2>&1
}

detect_compressor() {
    if has_zstd; then
        printf 'zstd\n'
    elif has_gzip; then
        printf 'gzip\n'
    else
        printf 'none\n'
    fi
}

compressor_ext() {
    case "$1" in
        zstd) printf 'tar.zst\n' ;;
        gzip) printf 'tar.gz\n' ;;
        *) printf '\n' ;;
    esac
}

sha256_string() {
    local text="$1"
    if command -v sha256sum >/dev/null 2>&1; then
        printf '%s' "$text" | sha256sum | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
        printf '%s' "$text" | shasum -a 256 | awk '{print $1}'
    elif command -v python3 >/dev/null 2>&1; then
        python3 -c 'import hashlib, sys; print(hashlib.sha256(sys.argv[1].encode("utf-8")).hexdigest())' "$text"
    elif command -v python >/dev/null 2>&1; then
        python -c 'import hashlib, sys; print(hashlib.sha256(sys.argv[1].encode("utf-8")).hexdigest())' "$text"
    else
        echo "s3_archive_cache_lib: no sha256 tool available" >&2
        return 1
    fi
}

write_env_var() {
    local name="$1"
    local value="$2"
    local env_file="${3:-${GITHUB_ENV_FILE:-}}"
    local valid_name_re='^[A-Za-z_][A-Za-z0-9_]*$'
    if [[ "$name" == *$'\n'* || "$name" == *$'\r'* || ! "$name" =~ $valid_name_re ]]; then
        echo "s3_archive_cache_lib: invalid env var name: ${name}" >&2
        return 1
    fi
    if [[ "$value" == *$'\n'* || "$value" == *$'\r'* ]]; then
        echo "s3_archive_cache_lib: refusing to write multiline value for ${name} to GITHUB_ENV" >&2
        return 1
    fi
    if [[ -n "$env_file" ]]; then
        printf '%s=%s\n' "$name" "$value" >> "$env_file"
    fi
}

make_temp_dir() {
    local target="$1"
    local prefix="${2:-s3-cache}"
    if is_windows_target "$target"; then
        mkdir -p "D:/temp"
        mktemp -d "D:/temp/${prefix}.XXXXXX"
    else
        mktemp -d "/tmp/${prefix}.XXXXXX"
    fi
}

archive_dir() {
    local target="$1"
    local parent_dir="$2"
    local entry_name="$3"
    local compressor="$4"
    local out_archive="$5"
    local out_archive_native
    out_archive_native="$(to_native_path "$out_archive")"

    if is_windows_target "$target" && [[ -x "/c/Windows/System32/tar.exe" ]]; then
        local parent_native
        parent_native="$(to_native_path "$parent_dir")"
        if [[ "$compressor" == "zstd" ]]; then
            MSYS_NO_PATHCONV=1 /c/Windows/System32/tar.exe --format=gnutar -cf - -C "$parent_native" "$entry_name" \
                | MSYS_NO_PATHCONV=1 zstd -T0 -3 -o "$out_archive_native"
        else
            MSYS_NO_PATHCONV=1 /c/Windows/System32/tar.exe --format=gnutar -cf - -C "$parent_native" "$entry_name" \
                | gzip -1 > "$out_archive"
        fi
    else
        if [[ "$compressor" == "zstd" ]]; then
            tar -cf - -C "$parent_dir" "$entry_name" | zstd -T0 -3 -o "$out_archive_native"
        else
            tar -cf - -C "$parent_dir" "$entry_name" | gzip -1 > "$out_archive"
        fi
    fi
}

extract_archive() {
    local target="$1"
    local compressor="$2"
    local archive_path="$3"
    local dest_dir="$4"

    if is_windows_target "$target"; then
        local sevenz dest_native archive_native tmp_tar tmp_tar_native
        sevenz="$(find_7z)"
        dest_native="$(to_native_path "$dest_dir")"
        archive_native="$(to_native_path "$archive_path")"
        tmp_tar="$(dirname "$archive_path")/payload.tar"
        tmp_tar_native="$(to_native_path "$tmp_tar")"
        rm -f "$tmp_tar"

        # Decompress to a temporary .tar file on D:/temp instead of piping into 7z -si:
        # 7z closes stdin at tar EOF while zstd/gzip still flushes trailing blocks, causing
        # broken-pipe exit 70 under set -o pipefail.
        if [[ "$compressor" == "zstd" ]]; then
            MSYS_NO_PATHCONV=1 zstd -d -T0 -f "$archive_native" -o "$tmp_tar_native" || {
                rm -f "$tmp_tar"
                return 1
            }
            rm -f "$archive_path"
        else
            gzip -dc "$archive_path" > "$tmp_tar" || {
                rm -f "$tmp_tar"
                return 1
            }
            rm -f "$archive_path"
        fi

        local rc=0
        if [[ -n "$sevenz" ]]; then
            MSYS_NO_PATHCONV=1 "$sevenz" x "$tmp_tar_native" -ttar "-o${dest_native}" -y -bso0 -bsp0 || rc=$?
        elif [[ -x "/c/Windows/System32/tar.exe" ]]; then
            MSYS_NO_PATHCONV=1 /c/Windows/System32/tar.exe -xf "$tmp_tar_native" -C "$dest_native" || rc=$?
        else
            tar -xf "$tmp_tar" -C "$dest_dir" || rc=$?
        fi
        rm -f "$tmp_tar"
        return "$rc"
    else
        if [[ "$compressor" == "zstd" ]]; then
            zstd -d -T0 --stdout "$archive_path" | tar -xf - -C "$dest_dir"
        else
            gzip -dc "$archive_path" | tar -xf - -C "$dest_dir"
        fi
    fi
}

# Probe S3 for <prefix>/<cache_key>.tar.zst (when zstd is available) and fall back to
# <prefix>/<cache_key>.tar.gz (when gzip is available).
# Prints "<compressor> <ext> <s3_key>" on hit (exit 0); returns 1 on miss, 2 if no compressor found.
probe_s3_cached_archive() {
    local bucket="$1"
    local region="$2"
    local prefix="$3"
    local cache_key="$4"

    local found_any_tool=0
    if has_zstd; then
        found_any_tool=1
        local s3_key="${prefix}/${cache_key}.tar.zst"
        if aws s3api head-object --bucket "$bucket" --key "$s3_key" --region "$region" >/dev/null 2>&1; then
            printf 'zstd tar.zst %s\n' "$s3_key"
            return 0
        fi
    fi
    if has_gzip; then
        found_any_tool=1
        local s3_key="${prefix}/${cache_key}.tar.gz"
        if aws s3api head-object --bucket "$bucket" --key "$s3_key" --region "$region" >/dev/null 2>&1; then
            printf 'gzip tar.gz %s\n' "$s3_key"
            return 0
        fi
    fi
    if [[ "$found_any_tool" -eq 0 ]]; then
        return 2
    fi
    return 1
}
