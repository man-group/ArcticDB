#!/usr/bin/env bash
set -eo pipefail

usage() {
  cat >&2 <<'EOF'
Usage: run_gtest_sharded.sh --shards N --binary PATH [--json-prefix PATH] [-- EXTRA_GTEST_ARGS...]
EOF
}

shards=""
binary=""
json_prefix=""
extra_args=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --shards)
      if [[ $# -lt 2 ]]; then
        echo "Missing value for --shards" >&2
        usage
        exit 2
      fi
      shards="$2"
      shift 2
      ;;
    --binary)
      if [[ $# -lt 2 ]]; then
        echo "Missing value for --binary" >&2
        usage
        exit 2
      fi
      binary="$2"
      shift 2
      ;;
    --json-prefix)
      if [[ $# -lt 2 ]]; then
        echo "Missing value for --json-prefix" >&2
        usage
        exit 2
      fi
      json_prefix="$2"
      shift 2
      ;;
    --)
      shift
      extra_args=("$@")
      break
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage
      exit 2
      ;;
  esac
done

if [[ ! "$shards" =~ ^[1-9][0-9]*$ ]]; then
  echo "Invalid --shards value: '${shards}' (expected positive integer)" >&2
  usage
  exit 2
fi

if [[ -z "$binary" ]]; then
  echo "Missing required --binary" >&2
  usage
  exit 2
fi

if [[ ! -x "$binary" && ! -x "${binary}.exe" ]]; then
  echo "Test binary is not executable: ${binary}" >&2
  exit 1
fi

if [[ -n "$json_prefix" ]] && ! command -v jq >/dev/null 2>&1; then
  echo "jq is required when --json-prefix is set" >&2
  exit 1
fi

tmp_root="${TMPDIR:-/tmp}"
tmp_root="${tmp_root%/}"
log_dir="$(mktemp -d "${tmp_root}/run_gtest_sharded.XXXXXX")"
pids=()

cleanup() {
  for pid in "${pids[@]}"; do
    kill "$pid" 2>/dev/null || true
  done
  for pid in "${pids[@]}"; do
    wait "$pid" 2>/dev/null || true
  done
  rm -rf "$log_dir"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for ((i = 0; i < shards; i++)); do
  shard_args=()
  if [[ -n "$json_prefix" ]]; then
    json="${json_prefix}-shard-${i}.json"
    rm -f "$json"
    shard_args+=("--gtest_output=json:${json}")
  fi
  if [[ "${#extra_args[@]}" -gt 0 ]]; then
    shard_args+=("${extra_args[@]}")
  fi

  GTEST_TOTAL_SHARDS="$shards" GTEST_SHARD_INDEX="$i" \
    "$binary" "${shard_args[@]}" > "${log_dir}/shard_${i}.log" 2>&1 &
  pids+=("$!")
done

rcs=()
for ((i = 0; i < shards; i++)); do
  rc=0
  wait "${pids[$i]}" || rc=$?
  rcs+=("$rc")
done
pids=()

failed=0
total_tests=0
for ((i = 0; i < shards; i++)); do
  rc="${rcs[$i]}"
  echo "=== GTest shard ${i} (${shards} total, exit=${rc}) ==="
  cat "${log_dir}/shard_${i}.log"

  if [[ -n "$json_prefix" ]]; then
    # Match build_steps.yml: validate GTest's JSON output rather than exit code alone
    # (Py_Finalize / LSan teardown can exit non-zero after all tests pass and flush JSON,
    # whereas mid-run crashes fail here via missing or invalid JSON).
    json="${json_prefix}-shard-${i}.json"
    if [[ ! -s "$json" ]]; then
      echo "::error::Shard ${i} did not produce ${json} (exit=${rc})"
      failed=1
      continue
    fi
    if ! counts="$(jq -er '[.tests, .failures, .errors] | select(all(type == "number")) | map(tostring) | join(" ")' "$json" 2>/dev/null)"; then
      echo "::error::Shard ${i} produced invalid JSON in ${json} (exit=${rc})"
      failed=1
      continue
    fi
    read -r tests failures errors <<< "$counts"
    if [[ ! "$tests" =~ ^[0-9]+$ || ! "$failures" =~ ^[0-9]+$ || ! "$errors" =~ ^[0-9]+$ ]]; then
      echo "::error::Shard ${i} produced invalid JSON in ${json} (exit=${rc})"
      failed=1
      continue
    fi
    total_tests=$((total_tests + tests))
    if [[ "$failures" -ne 0 || "$errors" -ne 0 ]]; then
      echo "::error::Shard ${i} failed (tests=${tests}, failures=${failures}, errors=${errors}, exit=${rc})"
      failed=1
    fi
  elif [[ "$rc" -ne 0 ]]; then
    echo "::error::Shard ${i} failed (exit=${rc})"
    failed=1
  fi
done

if [[ -n "$json_prefix" ]]; then
  echo "Total GTest tests across ${shards} shards: ${total_tests}"
  if [[ "$total_tests" -le 0 ]]; then
    echo "::error::No GTest tests were executed across ${shards} shards"
    failed=1
  fi
fi

exit "$failed"
