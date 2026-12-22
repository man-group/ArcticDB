#!/usr/bin/env bash
# Copyright 2026 Man Group Operations Limited
#
# Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.
#
# As of the Change Date specified in that file, in accordance with the Business Source License, use of this software
# will be governed by the Apache License, version 2.0.
#
# Headless EC2 AMI baker for ArcticDB benchmark runners:
# launches one throwaway EC2 instance from the base AMI via cloud-init user-data,
# installs GitHub actions-runner at /opt/actions-runner (without registering it),
# pre-pulls public benchmark Docker images, cleans machine/cloud-init identity,
# verifies the console completion sentinel and clean shutdown, creates a gp2 AMI
# (matching base AMI 250 MiB/s throughput for LMDB benchmarks), and terminates
# the bake instance on exit or signal (INT/TERM/HUP).

set -euo pipefail

# Kept in sync with .github/workflows/ec2_runner_jobs.yml defaults.
REGION="eu-west-1"
BASE_AMI="ami-0936679d3002e5be3"
SUBNET_ID="subnet-04ee7771eea5d61d9"
SECURITY_GROUP_ID="sg-08bd5ce9b15ba4f4b"
INSTANCE_TYPE="c7i.xlarge"
VOLUME_SIZE="200"
# Keep gp2 (250 MiB/s) to match base AMI ami-0936679d3002e5be3; default gp3 caps at 125 MiB/s
# and slows LMDB write-heavy benchmarks by 50-70%.
VOLUME_TYPE="gp2"
RUNNER_VERSION=""
RUNNER_HOME_DIR="/opt/actions-runner"
CACHE_DIR="/opt/arcticdb-cache"
SCCACHE_VERSION="0.10.0"
SCCACHE_SHA256="1fbb35e135660d04a2d5e42b59c7874d39b3deb17de56330b25b713ec59f849b"
UV_VERSION="0.6.14"
UV_SHA256="0aaf451c391d3913823bfb8ed354b446dcfd0553a32ed8266611e4181c61fd51"
CIBUILDWHEEL_VER="3.1.4"
ASV_COMMIT="d33754e129c025beb5c2ca440c3c280433b264f7"
DEV_IMAGE="ghcr.io/man-group/arcticdb-dev:latest"
MANYLINUX_IMAGE=""
NAME_PREFIX="arcticdb-ci-runner"
TIMEOUT_SECONDS="900"
AMI_TIMEOUT_SECONDS="1800"
POLL_INTERVAL_SECONDS="${BAKE_POLL_INTERVAL_SECONDS:-10}"
CONSOLE_RETRY_INTERVAL_SECONDS="${BAKE_CONSOLE_RETRY_INTERVAL_SECONDS:-5}"
OUT_FILE=""

usage() {
  cat <<EOF
Usage: bake_benchmark_ami.sh [options]

Options:
  --region REGION                AWS region (default: ${REGION})
  --base-ami AMI_ID              Base AMI ID (default: ${BASE_AMI})
  --subnet-id SUBNET_ID          VPC subnet ID (default: ${SUBNET_ID})
  --security-group-id SG_ID      Security group ID (default: ${SECURITY_GROUP_ID})
  --instance-type TYPE           EC2 instance type for bake host (default: ${INSTANCE_TYPE})
  --volume-size GIB              Root EBS volume size in GiB (default: ${VOLUME_SIZE})
  --volume-type TYPE             Root EBS volume type (default: ${VOLUME_TYPE})
  --runner-version VERSION       GitHub actions-runner version without leading 'v' (default: latest release)
  --runner-home-dir PATH         Target directory on AMI (default: ${RUNNER_HOME_DIR})
  --dev-image IMAGE              Worker dev container image to pre-pull (default: ${DEV_IMAGE})
  --manylinux-image IMAGE        Optional cibuildwheel manylinux image to pre-pull
  --name-prefix PREFIX           AMI name prefix (default: ${NAME_PREFIX})
  --timeout SECONDS              Max seconds to wait for bake instance shutdown (default: ${TIMEOUT_SECONDS})
  --ami-timeout SECONDS          Max seconds to wait for AMI snapshot to become available (default: ${AMI_TIMEOUT_SECONDS})
  --out-file PATH                Optional file to write key=value outputs (ami_id, ami_name, runner_version, runner_home_dir)
  -h, --help                     Show this help message
EOF
}

require_value() {
  if [ "$1" -lt 2 ]; then
    echo "Option $2 requires a value" >&2
    usage >&2
    exit 2
  fi
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --region) require_value "$#" "$1"; REGION="$2"; shift 2 ;;
    --base-ami) require_value "$#" "$1"; BASE_AMI="$2"; shift 2 ;;
    --subnet-id) require_value "$#" "$1"; SUBNET_ID="$2"; shift 2 ;;
    --security-group-id) require_value "$#" "$1"; SECURITY_GROUP_ID="$2"; shift 2 ;;
    --instance-type) require_value "$#" "$1"; INSTANCE_TYPE="$2"; shift 2 ;;
    --volume-size) require_value "$#" "$1"; VOLUME_SIZE="$2"; shift 2 ;;
    --volume-type) require_value "$#" "$1"; VOLUME_TYPE="$2"; shift 2 ;;
    --runner-version) require_value "$#" "$1"; RUNNER_VERSION="${2#v}"; shift 2 ;;
    --runner-home-dir) require_value "$#" "$1"; RUNNER_HOME_DIR="$2"; shift 2 ;;
    --dev-image) require_value "$#" "$1"; DEV_IMAGE="$2"; shift 2 ;;
    --manylinux-image) require_value "$#" "$1"; MANYLINUX_IMAGE="$2"; shift 2 ;;
    --name-prefix) require_value "$#" "$1"; NAME_PREFIX="$2"; shift 2 ;;
    --timeout) require_value "$#" "$1"; TIMEOUT_SECONDS="$2"; shift 2 ;;
    --ami-timeout) require_value "$#" "$1"; AMI_TIMEOUT_SECONDS="$2"; shift 2 ;;
    --out-file) require_value "$#" "$1"; OUT_FILE="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

validate_inputs() {
  local ami_re='^ami-[0-9a-f]{8,17}$'
  local path_re='^(/[A-Za-z0-9_.-]+)+$'
  local ver_re='^[0-9]+\.[0-9]+\.[0-9]+$'
  local img_re='^[A-Za-z0-9._/:@-]+$'
  local prefix_re='^[A-Za-z0-9._-]+$'
  local region_re='^[a-z]{2}-[a-z-]+-[0-9]+$'
  local subnet_re='^subnet-[0-9a-f]{8,17}$'
  local sg_re='^sg-[0-9a-f]{8,17}$'
  local inst_re='^[a-z0-9]+(\.[a-z0-9-]+)+$'

  [[ "$REGION" =~ $region_re ]] || { echo "Invalid --region: ${REGION}" >&2; exit 1; }
  [[ "$BASE_AMI" =~ $ami_re ]] || { echo "Invalid --base-ami: ${BASE_AMI}" >&2; exit 1; }
  [[ "$SUBNET_ID" =~ $subnet_re ]] || { echo "Invalid --subnet-id: ${SUBNET_ID}" >&2; exit 1; }
  [[ "$SECURITY_GROUP_ID" =~ $sg_re ]] || { echo "Invalid --security-group-id: ${SECURITY_GROUP_ID}" >&2; exit 1; }
  [[ "$INSTANCE_TYPE" =~ $inst_re ]] || { echo "Invalid --instance-type: ${INSTANCE_TYPE}" >&2; exit 1; }
  [[ "$VOLUME_TYPE" =~ ^(gp3|gp2|io1|io2)$ ]] || { echo "Invalid --volume-type: ${VOLUME_TYPE}" >&2; exit 1; }
  [[ "$RUNNER_HOME_DIR" =~ $path_re ]] && [[ "$RUNNER_HOME_DIR" != *..* ]] && [[ "$RUNNER_HOME_DIR" != */. ]] && [[ "$RUNNER_HOME_DIR" != */./* ]] && [ "$RUNNER_HOME_DIR" != "/actions-runner" ] \
    || { echo "Invalid --runner-home-dir (must be a normalized absolute path without '.'/'..' and not /actions-runner): ${RUNNER_HOME_DIR}" >&2; exit 1; }
  if [ -n "$RUNNER_VERSION" ]; then
    [[ "$RUNNER_VERSION" =~ $ver_re ]] || { echo "Invalid --runner-version: ${RUNNER_VERSION}" >&2; exit 1; }
  fi
  if [ -n "$DEV_IMAGE" ]; then
    [[ "$DEV_IMAGE" =~ $img_re ]] || { echo "Invalid --dev-image: ${DEV_IMAGE}" >&2; exit 1; }
  fi
  if [ -n "$MANYLINUX_IMAGE" ]; then
    [[ "$MANYLINUX_IMAGE" =~ $img_re ]] || { echo "Invalid --manylinux-image: ${MANYLINUX_IMAGE}" >&2; exit 1; }
  fi
  [[ "$NAME_PREFIX" =~ $prefix_re ]] || { echo "Invalid --name-prefix: ${NAME_PREFIX}" >&2; exit 1; }
  [[ "$VOLUME_SIZE" =~ ^[0-9]+$ ]] && [ "$(( 10#$VOLUME_SIZE ))" -ge 50 ] || { echo "Invalid --volume-size: ${VOLUME_SIZE}" >&2; exit 1; }
  [[ "$TIMEOUT_SECONDS" =~ ^[0-9]+$ ]] && [ "$(( 10#$TIMEOUT_SECONDS ))" -ge 60 ] || { echo "Invalid --timeout: ${TIMEOUT_SECONDS}" >&2; exit 1; }
  [[ "$AMI_TIMEOUT_SECONDS" =~ ^[0-9]+$ ]] && [ "$(( 10#$AMI_TIMEOUT_SECONDS ))" -ge 60 ] || { echo "Invalid --ami-timeout: ${AMI_TIMEOUT_SECONDS}" >&2; exit 1; }
}

resolve_runner_release() {
  local api_url
  if [ -n "$RUNNER_VERSION" ]; then
    api_url="https://api.github.com/repos/actions/runner/releases/tags/v${RUNNER_VERSION}"
  else
    api_url="https://api.github.com/repos/actions/runner/releases/latest"
  fi

  local release_json
  local -a curl_headers=(-H "Accept: application/vnd.github+json")
  if [ -n "${GH_TOKEN:-}" ]; then
    curl_headers+=(-H "Authorization: Bearer ${GH_TOKEN}")
  fi
  release_json="$(curl -fsSL "${curl_headers[@]}" "$api_url")"
  read -r RESOLVED_VERSION RESOLVED_SHA256 < <(
    python3 -c '
import json, re, sys
data = json.load(sys.stdin)
ver = str(data.get("tag_name", "")).lstrip("v")
body = str(data.get("body") or "")
m = re.search(r"<!--\s*BEGIN SHA linux-x64\s*-->\s*([0-9a-fA-F]{64})\s*<!--\s*END SHA linux-x64\s*-->", body)
sha = m.group(1).lower() if m else ""
print(ver, sha)
' <<<"$release_json"
  )
  [[ "$RESOLVED_VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || {
    echo "Failed to resolve actions-runner version from ${api_url}" >&2
    exit 1
  }
  [[ "${RESOLVED_SHA256:-}" =~ ^[0-9a-f]{64}$ ]] || {
    echo "Failed to resolve linux-x64 SHA-256 checksum for actions-runner v${RESOLVED_VERSION} from ${api_url}" >&2
    exit 1
  }
  RUNNER_VERSION="$RESOLVED_VERSION"
  RUNNER_SHA256="$RESOLVED_SHA256"
}

resolve_root_device_name() {
  local dev
  dev="$(aws ec2 describe-images --region "$REGION" --image-ids "$BASE_AMI" --query 'Images[0].RootDeviceName' --output text)"
  if [ -z "$dev" ] || [ "$dev" = "None" ] || ! [[ "$dev" =~ ^/dev/[A-Za-z0-9/_-]+$ ]]; then
    echo "Failed to resolve RootDeviceName for base AMI ${BASE_AMI}: '${dev}'" >&2
    exit 1
  fi
  ROOT_DEVICE_NAME="$dev"
}

INSTANCE_ID=""
USER_DATA_FILE=""
CHILD_PID=""
BAKE_RUN_ID="bake-$(date -u +%Y%m%d%H%M%S)-$$-${RANDOM}"
LAUNCH_ATTEMPTED=0

wait_interruptible() {
  local rc=0
  "$@" &
  CHILD_PID=$!
  wait "$CHILD_PID" || rc=$?
  CHILD_PID=""
  return "$rc"
}

cleanup() {
  local rc=$?
  trap - INT TERM HUP EXIT
  if [ -n "$CHILD_PID" ]; then
    kill "$CHILD_PID" 2>/dev/null || true
    wait "$CHILD_PID" 2>/dev/null || true
    CHILD_PID=""
  fi
  if [ -n "$USER_DATA_FILE" ] && [ -f "$USER_DATA_FILE" ]; then
    rm -f "$USER_DATA_FILE"
  fi
  if [ -z "$INSTANCE_ID" ] && [ "$LAUNCH_ATTEMPTED" -eq 1 ]; then
    INSTANCE_ID="$(
      aws ec2 describe-instances --region "$REGION" \
        --filters "Name=tag:BakeRunId,Values=${BAKE_RUN_ID}" "Name=instance-state-name,Values=pending,running,stopping,stopped" \
        --query 'Reservations[0].Instances[0].InstanceId' --output text 2>/dev/null || true
    )"
    [ "$INSTANCE_ID" = "None" ] && INSTANCE_ID=""
  fi
  if [ -n "$INSTANCE_ID" ]; then
    echo "Terminating bake instance ${INSTANCE_ID}..." >&2
    aws ec2 terminate-instances --region "$REGION" --instance-ids "$INSTANCE_ID" >/dev/null 2>&1 || true
  fi
  return "$rc"
}
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP
trap cleanup EXIT

fetch_console_output() {
  local id="$1"
  local out=""
  out="$(aws ec2 get-console-output --region "$REGION" --instance-id "$id" --latest --output text --query 'Output' 2>/dev/null || true)"
  if [ -z "$out" ] || [ "$out" = "None" ]; then
    out="$(aws ec2 get-console-output --region "$REGION" --instance-id "$id" --output text --query 'Output' 2>/dev/null || true)"
  fi
  [ "$out" = "None" ] && out=""
  printf '%s' "$out"
}

write_user_data() {
  local dst="$1"
  local worker_cache_dir="${RUNNER_HOME_DIR}/_work/_arcticdb_cache"
  {
    printf '#!/usr/bin/env bash\n'
    printf 'set -eEuo pipefail\n'
    printf 'RUNNER_VERSION=%q\n' "$RUNNER_VERSION"
    printf 'RUNNER_SHA256=%q\n' "$RUNNER_SHA256"
    printf 'RUNNER_HOME_DIR=%q\n' "$RUNNER_HOME_DIR"
    printf 'CACHE_DIR=%q\n' "$CACHE_DIR"
    printf 'WORKER_CACHE_DIR=%q\n' "$worker_cache_dir"
    printf 'SCCACHE_VERSION=%q\n' "$SCCACHE_VERSION"
    printf 'SCCACHE_SHA256=%q\n' "$SCCACHE_SHA256"
    printf 'UV_VERSION=%q\n' "$UV_VERSION"
    printf 'UV_SHA256=%q\n' "$UV_SHA256"
    printf 'CIBUILDWHEEL_VER=%q\n' "$CIBUILDWHEEL_VER"
    printf 'ASV_COMMIT=%q\n' "$ASV_COMMIT"
    printf 'DEV_IMAGE=%q\n' "$DEV_IMAGE"
    printf 'MANYLINUX_IMAGE=%q\n' "$MANYLINUX_IMAGE"
  } > "$dst"

  cat >> "$dst" <<'USERDATA_EOF'
emit_console() {
  local msg="$1"
  echo "$msg"
  for dev in /dev/kmsg /dev/console /dev/ttyS0; do
    if [ -w "$dev" ]; then
      printf '%s\n' "$msg" > "$dev" || true
    fi
  done
}

on_err() {
  local line="$1"
  emit_console "ARCTICDB_AMI_BAKE_FAILED line=${line}"
  sync || true
  sleep 30 || true
  shutdown -h now || poweroff -f || true
}
trap 'on_err $LINENO' ERR

emit_console "ARCTICDB_AMI_BAKE_START runner=${RUNNER_VERSION}"

# 1. Install GitHub actions-runner into RUNNER_HOME_DIR without registering it.
rm -rf "$RUNNER_HOME_DIR"
mkdir -p "$RUNNER_HOME_DIR"
cd "$RUNNER_HOME_DIR"
tarball="actions-runner-linux-x64-${RUNNER_VERSION}.tar.gz"
curl -fsSL -o "$tarball" "https://github.com/actions/runner/releases/download/v${RUNNER_VERSION}/${tarball}"
printf '%s  %s\n' "$RUNNER_SHA256" "$tarball" | sha256sum -c -
tar xzf "$tarball"
rm -f "$tarball"
./bin/installdependencies.sh
RUNNER_ALLOW_RUNASROOT=1 ./config.sh --help >/dev/null
rm -rf .runner .credentials .credentials_rsa .path .env _diag _work

# 2. Pre-pull public GHCR benchmark Docker images.
systemctl start docker || true
for img in "$DEV_IMAGE" "$MANYLINUX_IMAGE"; do
  if [ -n "$img" ]; then
    emit_console "ARCTICDB_AMI_BAKE_PULL image=${img}"
    docker pull "$img"
    docker image inspect "$img" >/dev/null
  fi
done
rm -f /root/.docker/config.json

# 2b. Pre-bake public wheel-builder host caches (sccache, uv, Python 3.12, cibuildwheel, submodule mirrors).
emit_console "ARCTICDB_AMI_BAKE_CACHE_HOST dir=${CACHE_DIR}"
rm -rf "$CACHE_DIR"
mkdir -p "${CACHE_DIR}/submodules" "${CACHE_DIR}/uv-python" "${CACHE_DIR}/uv-host-cache"

tmp_tools="$(mktemp -d)"
sccache_tar="sccache-v${SCCACHE_VERSION}-x86_64-unknown-linux-musl.tar.gz"
curl -fsSL -o "${tmp_tools}/${sccache_tar}" \
  "https://github.com/mozilla/sccache/releases/download/v${SCCACHE_VERSION}/${sccache_tar}"
printf '%s  %s\n' "$SCCACHE_SHA256" "${tmp_tools}/${sccache_tar}" | sha256sum -c -
tar -xzf "${tmp_tools}/${sccache_tar}" -C "$tmp_tools"
install -m 0755 "${tmp_tools}/sccache-v${SCCACHE_VERSION}-x86_64-unknown-linux-musl/sccache" /usr/local/bin/sccache

uv_tar="uv-x86_64-unknown-linux-gnu.tar.gz"
curl -fsSL -o "${tmp_tools}/${uv_tar}" \
  "https://github.com/astral-sh/uv/releases/download/${UV_VERSION}/${uv_tar}"
printf '%s  %s\n' "$UV_SHA256" "${tmp_tools}/${uv_tar}" | sha256sum -c -
tar -xzf "${tmp_tools}/${uv_tar}" -C "$tmp_tools"
install -m 0755 "${tmp_tools}/uv-x86_64-unknown-linux-gnu/uv" /usr/local/bin/uv
rm -rf "$tmp_tools"

UV_PYTHON_INSTALL_DIR="${CACHE_DIR}/uv-python" /usr/local/bin/uv python install 3.12
UV_CACHE_DIR="${CACHE_DIR}/uv-host-cache" UV_PYTHON_INSTALL_DIR="${CACHE_DIR}/uv-python" \
  /usr/local/bin/uv tool run --python 3.12 --from "cibuildwheel==${CIBUILDWHEEL_VER}" cibuildwheel --help >/dev/null

# Mirror all public submodules from .gitmodules for --reference-if-able checkouts.
submodule_specs=(
  "pybind11=https://github.com/pybind/pybind11.git"
  "lmdb=https://github.com/LMDB/lmdb.git"
  "lmdbxx=https://github.com/bendiken/lmdbxx.git"
  "recycle=https://github.com/steinwurf/recycle.git"
  "rapidcheck=https://github.com/emil-e/rapidcheck.git"
  "vcpkg=https://github.com/microsoft/vcpkg.git"
  "entt=https://github.com/skypjack/entt.git"
  "mimalloc=https://github.com/microsoft/mimalloc.git"
)
for spec in "${submodule_specs[@]}"; do
  sub_name="${spec%%=*}"
  sub_url="${spec#*=}"
  emit_console "ARCTICDB_AMI_BAKE_MIRROR submodule=${sub_name}"
  git clone --bare "$sub_url" "${CACHE_DIR}/submodules/${sub_name}.git"
done
chmod -R a+rX "$CACHE_DIR"
chmod -R a+rwX "${CACHE_DIR}/uv-host-cache"

# 2c. Pre-bake worker container bench_venv and uv-cache inside DEV_IMAGE.
#     Stored under ${RUNNER_HOME_DIR}/_work/_arcticdb_cache so GitHub Actions runner
#     bind-mounts it at /__w/_arcticdb_cache inside container jobs without custom mounts.
#     machulav/ec2-github-runner@v2.6.1 preserves _work on JIT and non-JIT startup.
if [ -n "$DEV_IMAGE" ]; then
  emit_console "ARCTICDB_AMI_BAKE_CACHE_WORKER dir=${WORKER_CACHE_DIR}"
  rm -rf "$WORKER_CACHE_DIR"
  mkdir -p "$WORKER_CACHE_DIR"
  chmod 1777 "${RUNNER_HOME_DIR}/_work"
  docker run --rm \
    -v "${WORKER_CACHE_DIR}:/cache" \
    -e "DEV_IMAGE=${DEV_IMAGE}" \
    -e "UV_VERSION=${UV_VERSION}" \
    -e "ASV_COMMIT=${ASV_COMMIT}" \
    "$DEV_IMAGE" \
    bash -euc '
      export UV_CACHE_DIR=/cache/uv-cache
      mkdir -p "$UV_CACHE_DIR"
      if ! python3.11 -m uv --version >/dev/null 2>&1; then
        python3.11 -m pip install --quiet "uv==${UV_VERSION}"
      fi
      python3.11 -m uv venv --relocatable --python python3.11 /cache/bench_venv
      python3.11 -m uv pip install --python /cache/bench_venv/bin/python \
        "uv==${UV_VERSION}" \
        "pandas<3" "pytz" "numpy" "pyarrow" "scipy" "pytest" \
        "attrs" "protobuf>=3.15.0,<8" "msgpack>=0.5.0" "pyyaml" "packaging" \
        "asv-runner==0.3.1" \
        "asv @ git+https://github.com/airspeed-velocity/asv@${ASV_COMMIT}" \
        "polars" "pytest-cpp" "pytest-timeout" "pytest-xdist" \
        "future" "mock" "boto3" "aioboto3>=9" \
        "moto<5.2.6" "werkzeug<4" "xmltodict<1.0.6" \
        "flask" "flask-cors" "hypothesis<6.73" \
        "azure-storage-blob" "azure-identity" "coverage" \
        "virtualenv" "pymongo" "trustme" "psutil" "retrying"
      /cache/bench_venv/bin/python -m uv --version
      /cache/bench_venv/bin/python -c "import pandas, numpy, pyarrow, scipy, pytest, asv, asv_runner; assert asv_runner.__version__ == '\''0.3.1'\''"
      printf "image=%s\npython=%s\n" "$DEV_IMAGE" "$(python3.11 --version)" > /cache/bench_venv.meta
    '
  chmod -R a+rX "$WORKER_CACHE_DIR"
  chmod -R a+rwX "${WORKER_CACHE_DIR}/uv-cache"
fi

# 3. Finalize cloud-init and machine identity AFTER cloud-init finishes its current run,
#    so cloud-init cannot re-create per-instance semaphores before shutdown.
{
  printf '#!/usr/bin/env bash\n'
  printf 'set -eEuo pipefail\n'
  printf 'RUNNER_VERSION=%q\n' "$RUNNER_VERSION"
  declare -f emit_console
} > /tmp/ami-finalize.sh

cat >> /tmp/ami-finalize.sh <<'FINALIZE_EOF'
on_finalize_err() {
  local line="$1"
  emit_console "ARCTICDB_AMI_BAKE_FAILED finalize_line=${line}"
  sync || true
  sleep 30 || true
  shutdown -h now || poweroff -f || true
}
trap 'on_finalize_err $LINENO' ERR

cloud-init status --wait || true
sleep 2
systemctl stop docker docker.socket 2>/dev/null || true
cloud-init clean --logs --seed
rm -rf /var/lib/cloud/instances/* /var/lib/cloud/instance /var/lib/cloud/sem/*
truncate -s 0 /etc/machine-id
rm -f /var/lib/dbus/machine-id
rm -f /etc/ssh/ssh_host_*
rm -f /root/.ssh/authorized_keys /home/*/.ssh/authorized_keys
rm -f /root/.bash_history /home/*/.bash_history /var/log/cloud-init*.log
rm -f /tmp/ami-finalize.sh
sync
emit_console "ARCTICDB_AMI_BAKE_COMPLETE runner=${RUNNER_VERSION}"
sleep 30
shutdown -h now || poweroff -f
FINALIZE_EOF
chmod +x /tmp/ami-finalize.sh

systemd-run --unit=arcticdb-ami-finalize --no-block /tmp/ami-finalize.sh
USERDATA_EOF
}

validate_inputs
resolve_runner_release
resolve_root_device_name

echo "Baking AMI in ${REGION} from ${BASE_AMI} (${INSTANCE_TYPE}, ${VOLUME_SIZE} GiB ${VOLUME_TYPE} on ${ROOT_DEVICE_NAME})"
echo "  actions-runner: v${RUNNER_VERSION} -> ${RUNNER_HOME_DIR} (sha256=${RUNNER_SHA256})"
echo "  dev image:      ${DEV_IMAGE:-<none>}"
echo "  manylinux img:  ${MANYLINUX_IMAGE:-<none>}"

USER_DATA_FILE="$(mktemp)"
write_user_data "$USER_DATA_FILE"

BLOCK_MAPPING="$(printf '[{"DeviceName":"%s","Ebs":{"VolumeSize":%s,"VolumeType":"%s","DeleteOnTermination":true}}]' "$ROOT_DEVICE_NAME" "$VOLUME_SIZE" "$VOLUME_TYPE")"
LAUNCH_ATTEMPTED=1
INSTANCE_ID="$(
  aws ec2 run-instances \
    --region "$REGION" \
    --client-token "$BAKE_RUN_ID" \
    --image-id "$BASE_AMI" \
    --instance-type "$INSTANCE_TYPE" \
    --subnet-id "$SUBNET_ID" \
    --security-group-ids "$SECURITY_GROUP_ID" \
    --block-device-mappings "$BLOCK_MAPPING" \
    --user-data "file://${USER_DATA_FILE}" \
    --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=arcticdb-ami-bake},{Key=Source,Value=bake_benchmark_ami},{Key=BaseAmi,Value=${BASE_AMI}},{Key=BakeRunId,Value=${BAKE_RUN_ID}}]" \
    --query 'Instances[0].InstanceId' \
    --output text
)"

echo "Launched bake instance: ${INSTANCE_ID}; waiting for clean shutdown (timeout ${TIMEOUT_SECONDS}s)..."
sentinel="ARCTICDB_AMI_BAKE_COMPLETE runner=${RUNNER_VERSION}"
saw_complete=0
console_out=""
describe_errors=0
deadline=$(( $(date +%s) + 10#$TIMEOUT_SECONDS ))

while true; do
  if state="$(aws ec2 describe-instances --region "$REGION" --instance-ids "$INSTANCE_ID" --query 'Reservations[0].Instances[0].State.Name' --output text 2>/dev/null)"; then
    describe_errors=0
  else
    describe_errors=$(( describe_errors + 1 ))
    if [ "$describe_errors" -ge 5 ]; then
      echo "Failed to query state of bake instance ${INSTANCE_ID} after ${describe_errors} attempts." >&2
      exit 1
    fi
    wait_interruptible sleep "$POLL_INTERVAL_SECONDS"
    continue
  fi

  live_console="$(fetch_console_output "$INSTANCE_ID")"
  if [ -n "$live_console" ]; then
    console_out="$live_console"
    if grep -qF "ARCTICDB_AMI_BAKE_FAILED" <<<"$console_out"; then
      echo "Bake failed on instance ${INSTANCE_ID}:" >&2
      printf '%s\n' "$console_out" | tail -n 120 >&2
      exit 1
    fi
    if grep -qF "$sentinel" <<<"$console_out"; then
      saw_complete=1
    fi
  fi

  if [ "$state" = "stopped" ]; then
    echo "Bake instance ${INSTANCE_ID} stopped cleanly."
    break
  fi
  if [ "$state" = "terminated" ] || [ "$state" = "shutting-down" ]; then
    echo "Bake instance ${INSTANCE_ID} entered unexpected state: ${state}" >&2
    exit 1
  fi
  if [ "$(date +%s)" -ge "$deadline" ]; then
    echo "Timed out waiting for bake instance ${INSTANCE_ID} to stop (state=${state})." >&2
    printf '%s\n' "$console_out" | tail -n 80 >&2 || true
    exit 1
  fi
  wait_interruptible sleep "$POLL_INTERVAL_SECONDS"
done

if [ "$saw_complete" -eq 0 ]; then
  for _ in $(seq 1 12); do
    live_console="$(fetch_console_output "$INSTANCE_ID")"
    if [ -n "$live_console" ]; then
      console_out="$live_console"
      if grep -qF "ARCTICDB_AMI_BAKE_FAILED" <<<"$console_out"; then
        break
      fi
      if grep -qF "$sentinel" <<<"$console_out"; then
        saw_complete=1
        break
      fi
    fi
    wait_interruptible sleep "$CONSOLE_RETRY_INTERVAL_SECONDS"
  done
fi

if grep -qF "ARCTICDB_AMI_BAKE_FAILED" <<<"$console_out" || [ "$saw_complete" -ne 1 ]; then
  echo "Bake verification failed: missing sentinel '${sentinel}' in console output." >&2
  printf '%s\n' "$console_out" | tail -n 120 >&2
  exit 1
fi
echo "Verified console sentinel: ${sentinel}"

stamp="$(date -u +%Y%m%d-%H%M%S)"
ami_name="${NAME_PREFIX}-${stamp}"
images_desc="${DEV_IMAGE:-none}"
if [ -n "$MANYLINUX_IMAGE" ]; then
  images_desc="${images_desc}, ${MANYLINUX_IMAGE}"
fi
ami_desc="ArcticDB CI runner: base=${BASE_AMI}, runner=${RUNNER_VERSION} at ${RUNNER_HOME_DIR}, images=${images_desc}"
ami_desc="${ami_desc:0:255}"

AMI_ID="$(
  aws ec2 create-image \
    --region "$REGION" \
    --instance-id "$INSTANCE_ID" \
    --name "$ami_name" \
    --description "$ami_desc" \
    --tag-specifications "ResourceType=image,Tags=[{Key=Name,Value=${ami_name}},{Key=Source,Value=bake_benchmark_ami},{Key=BaseAmi,Value=${BASE_AMI}},{Key=RunnerVersion,Value=${RUNNER_VERSION}}]" \
    --query 'ImageId' \
    --output text
)"

echo "Created AMI ${AMI_ID} (${ami_name}); waiting for image-available (timeout $(( 10#$AMI_TIMEOUT_SECONDS ))s)..."
ami_deadline=$(( $(date +%s) + 10#$AMI_TIMEOUT_SECONDS ))
ami_describe_errors=0
while true; do
  ami_err_file="$(mktemp)"
  if ami_state="$(aws ec2 describe-images --region "$REGION" --image-ids "$AMI_ID" --query 'Images[0].State' --output text 2>"$ami_err_file")"; then
    rm -f "$ami_err_file"
    ami_describe_errors=0
  else
    ami_err="$(cat "$ami_err_file" 2>/dev/null || true)"
    rm -f "$ami_err_file"
    ami_describe_errors=$(( ami_describe_errors + 1 ))
    if [ "$ami_describe_errors" -ge 5 ] || [ "$(date +%s)" -ge "$ami_deadline" ]; then
      echo "Failed to query state of AMI ${AMI_ID} after ${ami_describe_errors} attempts: ${ami_err}" >&2
      exit 1
    fi
    wait_interruptible sleep "$POLL_INTERVAL_SECONDS"
    continue
  fi
  if [ "$ami_state" = "available" ]; then
    break
  fi
  if [ "$ami_state" = "failed" ] || [ "$ami_state" = "deregistered" ] || [ "$ami_state" = "error" ] || [ "$ami_state" = "invalid" ]; then
    echo "AMI ${AMI_ID} entered terminal state: ${ami_state}" >&2
    exit 1
  fi
  if [ "$(date +%s)" -ge "$ami_deadline" ]; then
    echo "Timed out waiting for AMI ${AMI_ID} to become available (state=${ami_state})." >&2
    exit 1
  fi
  wait_interruptible sleep "$POLL_INTERVAL_SECONDS"
done
echo "AMI ready: ${AMI_ID}"

if [ -n "$OUT_FILE" ]; then
  {
    printf 'ami_id=%s\n' "$AMI_ID"
    printf 'ami_name=%s\n' "$ami_name"
    printf 'runner_version=%s\n' "$RUNNER_VERSION"
    printf 'runner_home_dir=%s\n' "$RUNNER_HOME_DIR"
  } >> "$OUT_FILE"
fi
