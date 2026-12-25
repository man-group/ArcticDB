#!/bin/bash
set -euo pipefail

# Empty S3 settings still select S3 in sccache; only emit the chosen backend.
if [[ -n "${AWS_ACCESS_KEY_ID:-}" && -n "${AWS_SECRET_ACCESS_KEY:-}" ]]; then
    cat <<'EOF'
SCCACHE_BUCKET=arcticdb-ci-sccache-bucket
SCCACHE_ENDPOINT=http://s3.eu-west-1.amazonaws.com
SCCACHE_REGION=eu-west-1
SCCACHE_S3_USE_SSL=false
EOF
else
    cat <<EOF
SCCACHE_GHA_ENABLED=true
SCCACHE_GHA_VERSION=${GHA_CACHE_VERSION:-1}
ACTIONS_CACHE_SERVICE_V2=true
EOF
fi >> "${GITHUB_ENV:?GITHUB_ENV must be set}"
