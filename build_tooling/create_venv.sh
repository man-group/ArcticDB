#!/usr/bin/env bash
#
# Create a development virtualenv for ArcticDB.
#
# Usage: create_venv.sh [--proxy-cmd CMD] <venv_dir>
#
# The script:
#   1. Creates the venv
#   2. Installs arcticdb in editable mode with test dependencies (skipping C++ build)
#   3. Installs lint/format tools
#
# Note: protobuf stubs are NOT generated here. Use `make setup` for a full
# setup, or run `make protoc` separately with the venv activated.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

PROXY_ARGS=()
if [ "${1:-}" = "--proxy-cmd" ]; then
    if [ $# -lt 2 ]; then
        echo "Usage: $0 [--proxy-cmd CMD] <venv_dir>" >&2
        exit 1
    fi
    read -r -a PROXY_ARGS <<< "$2"
    shift 2
fi

if [ $# -ne 1 ]; then
    echo "Usage: $0 [--proxy-cmd CMD] <venv_dir>" >&2
    exit 1
fi

VENV_DIR="$1"
PYTHON="$VENV_DIR/bin/python"

run_proxied() {
    ${PROXY_ARGS[@]+"${PROXY_ARGS[@]}"} "$@"
}

has_pip_config() {
    local var path
    for var in PIP_CONFIG_FILE PIP_INDEX_URL PIP_EXTRA_INDEX_URL PIP_FIND_LINKS \
        PIP_TRUSTED_HOST PIP_CERT PIP_CLIENT_CERT PIP_PROXY PIP_NO_INDEX; do
        if [ -n "${!var:-}" ]; then
            return 0
        fi
    done
    for path in \
        "${XDG_CONFIG_HOME:-$HOME/.config}/pip/pip.conf" \
        "/etc/xdg/pip/pip.conf" \
        "$HOME/.pip/pip.conf" \
        "$HOME/Library/Application Support/pip/pip.conf" \
        "/Library/Application Support/pip/pip.conf" \
        "/etc/pip.conf" \
        "$VENV_DIR/pip.conf"; do
        if [ -f "$path" ]; then
            return 0
        fi
    done
    return 1
}

USE_UV=0
if command -v uv >/dev/null 2>&1; then
    if [ "${ARCTICDB_USE_UV:-}" = "1" ]; then
        USE_UV=1
    elif [ "${ARCTICDB_USE_UV:-}" = "0" ]; then
        USE_UV=0
    elif ! has_pip_config; then
        USE_UV=1
    else
        echo "Detected pip configuration; using python3 -m venv/pip (set ARCTICDB_USE_UV=1 to force uv)"
    fi
elif [ "${ARCTICDB_USE_UV:-}" = "1" ]; then
    echo "Warning: ARCTICDB_USE_UV=1 requested but uv was not found on PATH; falling back to python3 -m venv" >&2
fi

PYTHON3_BIN="$(command -v python3)"
if [ -n "${VIRTUAL_ENV:-}" ] && [[ "$PYTHON3_BIN" == "${VIRTUAL_ENV%/}/"* ]]; then
    echo "Warning: python3 resolves inside active VIRTUAL_ENV ($VIRTUAL_ENV); new venv will chain onto it" >&2
fi

if [ "$USE_UV" -eq 1 ]; then
    echo "Creating venv at $VENV_DIR (using uv with $PYTHON3_BIN)"
    # --allow-existing matches python3 -m venv idempotency; --seed installs pip so
    # format.py --install-tools and Makefile pip targets work.
    run_proxied uv venv --allow-existing --seed --python "$PYTHON3_BIN" "$VENV_DIR"
    PIP_CMD=(uv pip install --python "$PYTHON")
else
    echo "Creating venv at $VENV_DIR"
    "$PYTHON3_BIN" -m venv "$VENV_DIR"

    PIP="$VENV_DIR/bin/pip"
    echo "Upgrading pip"
    run_proxied "$PIP" install --upgrade pip
    PIP_CMD=("$PIP" install)
fi

echo "Installing dependencies (editable install, no C++ build)"
cd "$REPO_ROOT"
run_proxied "${PIP_CMD[@]}" wheel
ARCTIC_CMAKE_PRESET=skip run_proxied "${PIP_CMD[@]}" -e ".[Testing]"

echo "Installing lint/format tools"
run_proxied "$PYTHON" "$SCRIPT_DIR/format.py" --install-tools
