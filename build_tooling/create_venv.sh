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

USE_UV=0
if command -v uv >/dev/null 2>&1; then
    if [ "${ARCTICDB_USE_UV:-}" = "1" ]; then
        USE_UV=1
    elif [ "${ARCTICDB_USE_UV:-}" = "0" ]; then
        USE_UV=0
    elif [ -z "${PIP_CONFIG_FILE:-}" ] \
        && [ -z "${PIP_INDEX_URL:-}" ] \
        && [ -z "${PIP_EXTRA_INDEX_URL:-}" ] \
        && [ -z "${PIP_FIND_LINKS:-}" ] \
        && [ -z "${PIP_TRUSTED_HOST:-}" ] \
        && [ -z "${PIP_CERT:-}" ] \
        && [ ! -f "${XDG_CONFIG_HOME:-$HOME/.config}/pip/pip.conf" ] \
        && [ ! -f "$HOME/.pip/pip.conf" ] \
        && [ ! -f "$HOME/Library/Application Support/pip/pip.conf" ] \
        && [ ! -f "/Library/Application Support/pip/pip.conf" ] \
        && [ ! -f "/etc/pip.conf" ]; then
        USE_UV=1
    else
        echo "Detected pip configuration; using python3 -m venv/pip (set ARCTICDB_USE_UV=1 to force uv)"
    fi
elif [ "${ARCTICDB_USE_UV:-}" = "1" ]; then
    echo "Warning: ARCTICDB_USE_UV=1 requested but uv was not found on PATH; falling back to python3 -m venv" >&2
fi

if [ "$USE_UV" -eq 1 ]; then
    PYTHON3_BIN="$(command -v python3)"
    echo "Creating venv at $VENV_DIR (using uv with $PYTHON3_BIN)"
    # --allow-existing matches python3 -m venv idempotency; --seed installs pip so
    # format.py --install-tools and Makefile pip targets work.
    ${PROXY_ARGS[@]+"${PROXY_ARGS[@]}"} uv venv --allow-existing --seed --python "$PYTHON3_BIN" "$VENV_DIR"

    echo "Installing dependencies (editable install, no C++ build)"
    cd "$REPO_ROOT"
    ${PROXY_ARGS[@]+"${PROXY_ARGS[@]}"} uv pip install --python "$PYTHON" wheel
    ARCTIC_CMAKE_PRESET=skip ${PROXY_ARGS[@]+"${PROXY_ARGS[@]}"} uv pip install --python "$PYTHON" -e ".[Testing]"
else
    echo "Creating venv at $VENV_DIR"
    python3 -m venv "$VENV_DIR"

    PIP="$VENV_DIR/bin/pip"

    echo "Upgrading pip"
    ${PROXY_ARGS[@]+"${PROXY_ARGS[@]}"} "$PIP" install --upgrade pip

    echo "Installing dependencies (editable install, no C++ build)"
    cd "$REPO_ROOT"
    ${PROXY_ARGS[@]+"${PROXY_ARGS[@]}"} "$PIP" install wheel
    ARCTIC_CMAKE_PRESET=skip ${PROXY_ARGS[@]+"${PROXY_ARGS[@]}"} "$PIP" install -e ".[Testing]"
fi

echo "Installing lint/format tools"
${PROXY_ARGS[@]+"${PROXY_ARGS[@]}"} "$PYTHON" "$SCRIPT_DIR/format.py" --install-tools
