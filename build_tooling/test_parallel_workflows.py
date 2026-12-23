"""
Copyright 2026 Man Group Operations Limited

Use of this software is governed by the Business Source License 1.1 included in the file licenses/BSL.txt.

As of the Change Date specified in that file, in accordance with the Business Source License, use of this software will be governed by the Apache License, version 2.0.
"""

import os
import re
import shlex
import signal
import subprocess
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = REPO_ROOT / ".github" / "workflows"


def _load_yaml(path: Path) -> dict:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(data, dict), f"{path} did not parse as a mapping"
    return data


def _workflow_call_inputs(workflow: dict) -> dict:
    triggers = workflow.get("on") if "on" in workflow else workflow.get(True)
    assert isinstance(triggers, dict), "missing workflow triggers"
    wc = triggers.get("workflow_call")
    assert isinstance(wc, dict), "missing workflow_call trigger"
    return wc.get("inputs") or {}


def _as_list(needs) -> list[str]:
    if isinstance(needs, str):
        return [needs]
    return list(needs or [])


def _required_inputs(inputs: dict) -> set[str]:
    required = set()
    for name, spec in inputs.items():
        if isinstance(spec, dict) and spec.get("required"):
            required.add(name)
    return required


def _ec2_caller_jobs(worker: dict) -> list[dict]:
    callers = []
    for job in worker["jobs"].values():
        if isinstance(job, dict) and job.get("uses") == "./.github/workflows/ec2_runner_jobs.yml":
            callers.append(job)
    return callers


def _job_steps(job) -> list[dict]:
    if not isinstance(job, dict):
        return []
    return [step for step in job.get("steps") or [] if isinstance(step, dict)]


def _upload_artifact_steps(jobs: dict) -> list[dict]:
    uploads = []
    for job in jobs.values():
        for step in _job_steps(job):
            if str(step.get("uses", "")).startswith("actions/upload-artifact@"):
                uploads.append(step)
    return uploads


def _step_by_name(job: dict, name: str) -> dict:
    return next(s for s in _job_steps(job) if s.get("name") == name)


def _step_by_id(job: dict, step_id: str) -> dict:
    return next(s for s in _job_steps(job) if s.get("id") == step_id)


def test_workflows_parse_cleanly():
    for name in (
        "analysis_workflow.yml",
        "bake_benchmark_ami.yml",
        "benchmark_worker.yml",
        "benchmark_wheel_builder.yml",
        "ec2_runner_jobs.yml",
    ):
        _load_yaml(WORKFLOWS / name)


def test_legacy_files_removed():
    assert not (WORKFLOWS / "benchmark_commits.yml").exists()
    assert not (REPO_ROOT / "build_tooling" / "get_commits_for_benchmark.py").exists()


def test_analysis_workflow_concurrency():
    wf = _load_yaml(WORKFLOWS / "analysis_workflow.yml")
    concurrency = wf.get("concurrency")
    assert isinstance(concurrency, dict)
    assert concurrency.get("cancel-in-progress") == "${{ github.event_name == 'pull_request' }}"
    group = str(concurrency.get("group", ""))
    assert "github.workflow" in group
    assert "github.ref" in group
    assert "github.event_name" in group


def test_benchmark_workers_fail_fast_false():
    wf = _load_yaml(WORKFLOWS / "analysis_workflow.yml")
    workers_job = wf["jobs"]["benchmark_workers"]
    assert workers_job["strategy"]["fail-fast"] is False


def test_analysis_workflow_needs_graph():
    jobs = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]
    assert _as_list(jobs["plan_benchmarks"]["needs"]) == ["detect_changes"]
    assert _as_list(jobs["cibw_docker_image"]["needs"]) == ["detect_changes"]
    assert _as_list(jobs["build_benchmark_wheel"]["needs"]) == ["cibw_docker_image"]
    assert set(_as_list(jobs["wait_for_worker_launch"]["needs"])) == {"plan_benchmarks", "cibw_docker_image"}
    gate_if = str(jobs["wait_for_worker_launch"].get("if", ""))
    assert "!cancelled()" in gate_if
    assert "needs.plan_benchmarks.result == 'success'" in gate_if
    assert "needs.cibw_docker_image.result == 'success'" in gate_if
    assert set(_as_list(jobs["benchmark_workers"]["needs"])) == {
        "plan_benchmarks",
        "cibw_docker_image",
        "wait_for_worker_launch",
    }
    workers_if = str(jobs["benchmark_workers"].get("if", ""))
    assert "needs.build_benchmark_wheel" not in workers_if
    assert "needs.plan_benchmarks.result == 'success'" in workers_if
    assert "needs.cibw_docker_image.result == 'success'" in workers_if
    assert "needs.wait_for_worker_launch.result == 'success'" in workers_if
    assert jobs["benchmark_workers"]["with"]["wait_for_wheel"] is True
    assert jobs["benchmark_workers"]["with"]["wheel_build_job_name"] == jobs["build_benchmark_wheel"]["name"]
    assert set(_as_list(jobs["collect_benchmark_results"]["needs"])) == {
        "plan_benchmarks",
        "build_benchmark_wheel",
        "benchmark_workers",
    }
    assert set(_as_list(jobs["publish_benchmark_results_to_gh_pages"]["needs"])) == {
        "benchmark_workers",
        "collect_benchmark_results",
    }
    publish_if = str(jobs["publish_benchmark_results_to_gh_pages"].get("if", ""))
    assert "github.event_name == 'schedule'" in publish_if
    assert "needs.benchmark_workers.result == 'success'" in publish_if
    assert "get_commits_to_benchmark" not in jobs
    assert "benchmark_commits" not in jobs


def test_wait_for_worker_launch_gate_matches_wheel_builder_steps():
    analysis = _load_yaml(WORKFLOWS / "analysis_workflow.yml")
    builder = _load_yaml(WORKFLOWS / "benchmark_wheel_builder.yml")
    gate = analysis["jobs"]["wait_for_worker_launch"]
    assert gate["runs-on"] == "ubuntu-22.04"
    assert gate["permissions"] == {"contents": "read", "actions": "read"}
    checkout = _step_by_name(gate, "Checkout wait helper")
    assert checkout["with"]["sparse-checkout"] == "build_tooling"
    assert checkout["with"]["persist-credentials"] is False

    wait_step = _step_by_name(gate, "Wait for wheel build launch window")
    assert wait_step["env"]["WHEEL_BUILD_JOB_NAME"] == builder["jobs"]["build"]["name"]
    builder_step_names = {s.get("name") for s in _job_steps(builder["jobs"]["build"])}
    assert "BENCHMARK_RUNNER_HOME_DIR" in str(wait_step["env"]["EFFECTIVE_RUNNER_HOME_DIR"])
    assert "inputs.ami_id == ''" in str(wait_step["env"]["EFFECTIVE_RUNNER_HOME_DIR"])
    wait_run = wait_step["run"]
    for expected_step in ("Build wheel", "Restore vcpkg installed tree"):
        assert f'"{expected_step}"' in wait_run
        assert expected_step in builder_step_names
    assert "--wait-for-step" in wait_run
    assert "--post-step-delay" in wait_run
    assert "--poll-interval 5" in wait_run


def test_benchmark_workers_input_contract():
    analysis = _load_yaml(WORKFLOWS / "analysis_workflow.yml")
    worker = _load_yaml(WORKFLOWS / "benchmark_worker.yml")

    worker_inputs = _workflow_call_inputs(worker)
    passed_to_worker = analysis["jobs"]["benchmark_workers"]["with"]
    assert set(passed_to_worker) <= set(worker_inputs)
    assert _required_inputs(worker_inputs) <= set(passed_to_worker)


def test_ec2_runner_input_contracts():
    ec2 = _load_yaml(WORKFLOWS / "ec2_runner_jobs.yml")
    ec2_inputs = _workflow_call_inputs(ec2)
    assert "runner-home-dir" in ec2_inputs
    assert ec2_inputs["runner-home-dir"]["default"] == ""
    assert "launch-jitter-max" in ec2_inputs
    assert ec2_inputs["launch-jitter-max"]["default"] == 0
    start_job = ec2["jobs"]["start-runner"]
    start_outputs = start_job["outputs"]
    assert (
        start_outputs["label"]
        == "${{ steps.start-ec2-runner.outcome == 'success' && steps.start-ec2-runner.outputs.label || '' }}"
    )
    assert start_outputs["ec2-instance-id"] == "${{ steps.start-ec2-runner.outputs.ec2-instance-id }}"
    start_step = _step_by_id(start_job, "start-ec2-runner")
    assert start_step["with"]["runner-home-dir"] == "${{ inputs.runner-home-dir }}"
    assert start_step["with"]["ec2-image-id"] == "${{ steps.validate.outputs.effective_ami }}"
    assert start_step["with"]["startup-quiet-period-seconds"] == "15"
    assert start_step["with"]["startup-retry-interval-seconds"] == "5"
    assert start_step["with"]["use-jit"] is True

    stop_job = ec2["jobs"]["stop-runner"]
    stop_if = str(stop_job.get("if", ""))
    assert "always()" in stop_if
    assert "inputs.job_type == 'stop'" in stop_if

    validate_step = _step_by_name(start_job, "Validate runner inputs")
    assert validate_step["id"] == "validate"
    assert validate_step["env"]["DEFAULT_AMI"] == "ami-0936679d3002e5be3"
    assert validate_step["env"]["IMAGE_ID"] == "${{ inputs.image-id }}"
    assert validate_step["env"]["RUNNER_HOME_DIR"] == "${{ inputs.runner-home-dir }}"
    assert validate_step["env"]["LAUNCH_JITTER_MAX"] == "${{ inputs.launch-jitter-max }}"
    validate_run = validate_step["run"]
    assert "^ami-[0-9a-f]{8,17}$" in validate_run
    assert "^(/[A-Za-z0-9_.-]+)+$" in validate_run
    assert "*..*" in validate_run
    assert "/actions-runner" in validate_run
    assert "::error::" in validate_run
    assert "${IMAGE_ID}" not in validate_run
    assert "${RUNNER_HOME_DIR}" not in validate_run
    assert "${MARKET_TYPE}" not in validate_run
    assert "exit 1" in validate_run

    required_ec2 = _required_inputs(ec2_inputs)
    for caller_name in ("benchmark_worker.yml", "benchmark_wheel_builder.yml"):
        caller = _load_yaml(WORKFLOWS / caller_name)
        ec2_callers = _ec2_caller_jobs(caller)
        assert ec2_callers, f"{caller_name} must call ec2_runner_jobs.yml"
        for job in ec2_callers:
            passed = job.get("with") or {}
            assert set(passed) <= set(ec2_inputs)
            assert required_ec2 <= set(passed)


@pytest.mark.parametrize(
    ("image_id", "runner_home_dir", "expected_rc", "expected_ami"),
    [
        ("", "", 0, "ami-0936679d3002e5be3"),
        ("ami-0123456789abcdef0", "", 0, "ami-0123456789abcdef0"),
        ("ami-0123456789abcdef0", "/opt/actions-runner", 0, "ami-0123456789abcdef0"),
        ("", "/opt/actions-runner", 1, None),
        ("ami-0936679d3002e5be3", "/opt/actions-runner", 1, None),
        ("not-an-ami", "", 1, None),
        ("ami-0123456789abcdef0", "/", 1, None),
        ("ami-0123456789abcdef0", "/.", 1, None),
        ("ami-0123456789abcdef0", "/opt/.", 1, None),
        ("ami-0123456789abcdef0", "/opt/./runner", 1, None),
        ("ami-0123456789abcdef0", "/opt//runner", 1, None),
        ("ami-0123456789abcdef0", "/actions-runner", 1, None),
        ("ami-0123456789abcdef0", "/actions-runner/", 1, None),
        ("ami-0123456789abcdef0", "relative/path", 1, None),
        ("ami-0123456789abcdef0", "-leading-dash", 1, None),
        ("ami-0123456789abcdef0", "/opt/../etc", 1, None),
        ("ami-0123456789abcdef0", "/opt/runner\n::warning::injected", 1, None),
    ],
)
def test_ec2_runner_home_dir_validation(tmp_path, image_id, runner_home_dir, expected_rc, expected_ami):
    ec2 = _load_yaml(WORKFLOWS / "ec2_runner_jobs.yml")
    validate_run = _step_by_name(ec2["jobs"]["start-runner"], "Validate runner inputs")["run"]
    gh_output = tmp_path / "github_output"
    gh_output.write_text("", encoding="utf-8")
    result = subprocess.run(
        ["bash", "-e", "-c", validate_run],
        env={
            "DEFAULT_AMI": "ami-0936679d3002e5be3",
            "IMAGE_ID": image_id,
            "MARKET_TYPE": "spot",
            "RUNNER_HOME_DIR": runner_home_dir,
            "GITHUB_OUTPUT": str(gh_output),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == expected_rc
    assert "injected" not in result.stdout + result.stderr
    if expected_ami is not None:
        assert gh_output.read_text(encoding="utf-8").strip() == f"effective_ami={expected_ami}"


@pytest.mark.parametrize(
    ("jitter", "expected_rc"),
    [("0", 0), ("08", 0), ("15", 0), ("60", 0), ("-1", 1), ("61", 1), ("15.5", 1), ("abc", 1)],
)
def test_ec2_launch_jitter_validation(tmp_path, jitter, expected_rc):
    ec2 = _load_yaml(WORKFLOWS / "ec2_runner_jobs.yml")
    validate_run = _step_by_name(ec2["jobs"]["start-runner"], "Validate runner inputs")["run"]
    stub_dir = tmp_path / "bin"
    stub_dir.mkdir()
    sleep_stub = stub_dir / "sleep"
    sleep_stub.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
    sleep_stub.chmod(0o755)
    gh_output = tmp_path / "github_output"
    gh_output.write_text("", encoding="utf-8")
    result = subprocess.run(
        ["bash", "-e", "-c", validate_run],
        env={
            "PATH": f"{stub_dir}:{os.environ.get('PATH', '')}",
            "DEFAULT_AMI": "ami-0936679d3002e5be3",
            "MARKET_TYPE": "spot",
            "RUNNER_HOME_DIR": "",
            "LAUNCH_JITTER_MAX": jitter,
            "GITHUB_OUTPUT": str(gh_output),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == expected_rc
    if expected_rc == 0:
        assert gh_output.read_text(encoding="utf-8").strip() == "effective_ami=ami-0936679d3002e5be3"


def test_benchmark_worker_lifecycle_jobs():
    jobs = _load_yaml(WORKFLOWS / "benchmark_worker.yml")["jobs"]
    assert jobs["start"]["with"]["launch-jitter-max"] == 8
    assert "stop" in jobs
    stop_if = str(jobs["stop"].get("if", ""))
    assert "always()" in stop_if
    assert "inputs.runs_on == ''" in stop_if
    assert "needs.start.outputs.ec2-instance-id != ''" in stop_if
    assert "needs.start.outputs.label != ''" in stop_if
    assert "no_runner" in jobs
    assert "label" in str(jobs["no_runner"].get("if", ""))


def test_benchmark_worker_s3_creds_and_token_scoping():
    bench = _load_yaml(WORKFLOWS / "benchmark_worker.yml")["jobs"]["bench"]
    env = bench["env"]
    assert "inputs.storage != 'LMDB'" in str(env["ARCTICDB_REAL_S3_ACCESS_KEY"])
    assert "inputs.storage != 'LMDB'" in str(env["ARCTICDB_REAL_S3_SECRET_KEY"])

    checkout = _step_by_name(bench, "Check out commit under benchmark")
    assert checkout["with"]["token"] == "${{ secrets.ARCTICDB_TEST_PAT || github.token }}"  # noqa: S105


def test_benchmark_worker_runtime_contracts():
    worker = _load_yaml(WORKFLOWS / "benchmark_worker.yml")
    bench = worker["jobs"]["bench"]
    assert "!cancelled()" in str(bench.get("if", ""))
    assert "always()" not in str(bench.get("if", ""))
    assert "ACTIONS_ALLOW_USE_UNSECURE_NODE_VERSION" not in (bench.get("env") or {})

    text = (WORKFLOWS / "benchmark_worker.yml").read_text(encoding="utf-8")
    assert "169.254.169.254" in text or "instance-life-cycle" in text
    assert 'ARCTICDB_PERSISTENT_STORAGE_SHARED_PATH_PREFIX="${WORKER}-${COMMIT:0:8}-a${GITHUB_RUN_ATTEMPT}"' in text
    assert "aws s3api head-bucket" in text
    assert 'aws s3 mb --endpoint-url "https://${ARCTICDB_REAL_S3_ENDPOINT}"' in text
    assert 'asv run --python=same --launch-method=forkserver --show-stderr --durations all --bench="$SUITE"' in text


def test_benchmark_worker_checkout_and_artifact_contracts():
    bench = _load_yaml(WORKFLOWS / "benchmark_worker.yml")["jobs"]["bench"]
    checkout = _step_by_name(bench, "Check out commit under benchmark")
    assert checkout["with"]["persist-credentials"] is False

    download = _step_by_name(bench, "Download benchmark wheel")
    assert download["uses"] == "actions/download-artifact@v4"
    assert "!inputs.wait_for_wheel" in str(download.get("if", ""))

    wait_step = _step_by_name(bench, "Wait for benchmark wheel")
    assert "inputs.wait_for_wheel" in str(wait_step.get("if", ""))
    assert "!" not in str(wait_step.get("if", ""))
    assert "build_tooling/wait_for_artifact.py" in wait_step["run"]
    assert "--poll-interval 12" in wait_step["run"]
    assert "--timeout 3000" in wait_step["run"]
    assert set(wait_step["env"]) >= {"GH_TOKEN", "WHEEL_ARTIFACT", "WHEEL_BUILD_JOB_NAME"}

    artifact_step = _step_by_id(bench, "artifact")
    assert "asv-worker-${WORKER}-${COMMIT:0:8}" in artifact_step["run"]

    upload = _step_by_name(bench, "Upload worker result")
    assert "steps.artifact.outputs.name != ''" in str(upload.get("if", ""))
    assert upload["with"]["overwrite"] is True


def test_benchmark_worker_venv_and_machine_setup():
    bench = _load_yaml(WORKFLOWS / "benchmark_worker.yml")["jobs"]["bench"]
    step_names = [s.get("name") for s in _job_steps(bench)]
    prewarm_idx = step_names.index("Pre-warm benchmark venv")
    assert prewarm_idx < step_names.index("Download benchmark wheel")
    assert prewarm_idx < step_names.index("Wait for benchmark wheel")
    assert prewarm_idx < step_names.index("Install benchmark wheel")

    prewarm_step = _step_by_name(bench, "Pre-warm benchmark venv")
    assert prewarm_step["env"]["DEV_IMAGE_TAG"] == "${{ inputs.dev_image_tag }}"
    prewarm_run = prewarm_step["run"]
    assert 'cache_dir="/__w/_arcticdb_cache"' in prewarm_run
    assert "/opt/arcticdb-cache" not in prewarm_run
    assert 'meta_file="${cache_dir}/bench_venv.meta"' in prewarm_run
    assert 'grep -qxF "image=${expected_image}" "$meta_file"' in prewarm_run
    assert 'grep -qxF "python=${expected_py}" "$meta_file"' in prewarm_run
    assert 'mv "${cache_dir}/bench_venv" ./bench_venv' in prewarm_run
    assert 'cp -a --no-preserve=ownership "${cache_dir}/bench_venv" ./bench_venv' in prewarm_run
    assert 'export UV_CACHE_DIR="${cache_dir}/uv-cache"' in prewarm_run
    assert 'printf \'UV_CACHE_DIR=%s\\n\' "$UV_CACHE_DIR" >> "$GITHUB_ENV"' in prewarm_run
    assert prewarm_run.index('grep -qxF "python=${expected_py}" "$meta_file"') < prewarm_run.index(
        'export UV_CACHE_DIR="${cache_dir}/uv-cache"'
    )
    assert "uv==0.6.14" in prewarm_run
    assert "curl" not in prewarm_run
    assert "lack preinstalled uv" in prewarm_run
    assert "venv --python python3.11 ./bench_venv" in prewarm_run
    assert "pip install --python ./bench_venv/bin/python" in prewarm_run
    assert '"pandas<3"' in prewarm_run
    assert prewarm_run.count("asv machine") == 1
    assert '--machine "$WORKER"' in prewarm_run

    assert bench["env"]["ASV_COMMIT"] == "d33754e129c025beb5c2ca440c3c280433b264f7"
    install_run = _step_by_name(bench, "Install benchmark wheel")["run"]
    assert "/opt/arcticdb-cache" not in install_run
    assert "uv_cmd=(./bench_venv/bin/python -m uv)" in install_run
    assert "uv_cmd=(python3.11 -m uv)" in install_run
    assert "direct_url.json" in install_run
    assert '"${uv_cmd[@]}" pip install --python ./bench_venv/bin/python "${install_pkgs[@]}"' in install_run
    for pin in (
        '"${wheel}[Testing]"',
        '"pandas<3"',
        '"pytz"',
        '"asv-runner==0.3.1"',
        '"asv @ git+https://github.com/airspeed-velocity/asv@${ASV_COMMIT}"',
    ):
        assert pin in install_run
    assert "import arcticdb, asv, asv_runner" in install_run
    assert "asv_runner.__version__ == '0.3.1'" in install_run


@pytest.mark.parametrize(
    ("dist_files", "expect_vcs_fetch"),
    [
        ({"asv-0.6.6.dist-info": '{"vcs_info": {"commit_id": "d33754e129c025beb5c2ca440c3c280433b264f7"}}'}, False),
        ({}, True),
        ({"asv-0.6.6.dist-info": '{"vcs_info": {"commit_id": "0000000000000000000000000000000000000000"}}'}, True),
        (
            {
                "asv-0.6.6.dist-info": '{"vcs_info": {"commit_id": "d33754e129c025beb5c2ca440c3c280433b264f7"}}',
                "asv-0.6.5.dist-info": '{"vcs_info": {"commit_id": "1111111111111111111111111111111111111111"}}',
            },
            True,
        ),
    ],
)
def test_benchmark_worker_asv_direct_url_skip_guard(tmp_path, dist_files, expect_vcs_fetch):
    bench = _load_yaml(WORKFLOWS / "benchmark_worker.yml")["jobs"]["bench"]
    asv_commit = bench["env"]["ASV_COMMIT"]
    install_run = _step_by_name(bench, "Install benchmark wheel")["run"]

    site_packages = tmp_path / "bench_venv" / "lib" / "python3.11" / "site-packages"
    site_packages.mkdir(parents=True)
    for dirname, content in dist_files.items():
        d = site_packages / dirname
        d.mkdir()
        (d / "direct_url.json").write_text(content, encoding="utf-8")

    (tmp_path / "wheel").mkdir()
    (tmp_path / "wheel" / "arcticdb-0.0.0-cp311-cp311-manylinux2014_x86_64.whl").write_text("", encoding="utf-8")
    uv_log = tmp_path / "uv_args.txt"
    venv_bin = tmp_path / "bench_venv" / "bin"
    venv_bin.mkdir(parents=True)
    fake_py = venv_bin / "python"
    fake_py.write_text(
        "#!/usr/bin/env bash\n"
        'if [ "$1" = "-m" ] && [ "$2" = "uv" ] && [ "$3" = "--version" ]; then exit 0; fi\n'
        f'if [ "$1" = "-m" ] && [ "$2" = "uv" ]; then printf "%s\\n" "$@" > {shlex.quote(str(uv_log))}; exit 0; fi\n'
        "exit 0\n",
        encoding="utf-8",
    )
    fake_py.chmod(0o755)

    res = subprocess.run(
        ["bash", "-e", "-c", install_run],
        cwd=tmp_path,
        env={**os.environ, "WHEEL_ARTIFACT": "wheel-cp311-manylinux_x86_64", "ASV_COMMIT": asv_commit},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    logged = uv_log.read_text(encoding="utf-8")
    assert (f"asv @ git+https://github.com/airspeed-velocity/asv@{asv_commit}" in logged) is expect_vcs_fetch


def test_benchmark_worker_seaweedfs_gated_to_merge_lanes():
    bench = _load_yaml(WORKFLOWS / "benchmark_worker.yml")["jobs"]["bench"]
    start_if = str(_step_by_name(bench, "Start SeaweedFS").get("if", ""))
    stop_if = str(_step_by_name(bench, "Stop SeaweedFS").get("if", ""))
    for cond in (
        "inputs.worker == 'merge'",
        "startsWith(inputs.worker, 'merge_')",
        "contains(inputs.suite, 'merge_functions')",
    ):
        assert cond in start_if
        assert cond in stop_if
    assert "always()" in stop_if


def test_asv_git_dependency_pinned_to_sha():
    sha_re = re.compile(r"^[0-9a-f]{40}$")
    pin_re = re.compile(r"asv @ git\+https://github\.com/airspeed-velocity/asv@([0-9a-f]{40})\b")
    for name in ("benchmark_worker.yml", "analysis_workflow.yml"):
        text = (WORKFLOWS / name).read_text(encoding="utf-8")
        wf = _load_yaml(WORKFLOWS / name)
        env_sha = ((wf.get("jobs") or {}).get("bench") or {}).get("env", {}).get("ASV_COMMIT", "")
        if env_sha:
            assert sha_re.fullmatch(env_sha), f"ASV_COMMIT in {name} is not a 40-char SHA: {env_sha}"
        assert "airspeed-velocity/asv" in text
        matches = re.findall(r"git\+https://github\.com/airspeed-velocity/asv[^\s\"']*", text)
        assert matches, f"expected pinned asv git dependency in {name}"
        for m in matches:
            resolved = m.replace("${ASV_COMMIT}", env_sha) if env_sha else m
            assert pin_re.search(f"asv @ {resolved}"), f"unpinned asv in {name}: {m}"


def test_benchmark_worker_upload_steps_overwrite():
    jobs = _load_yaml(WORKFLOWS / "benchmark_worker.yml")["jobs"]
    upload_steps = _upload_artifact_steps(jobs)
    assert upload_steps, "expected an upload-artifact step in benchmark_worker.yml"
    assert all((step.get("with") or {}).get("overwrite") is True for step in upload_steps)


def test_analysis_workflow_inputs():
    text = (WORKFLOWS / "analysis_workflow.yml").read_text(encoding="utf-8")
    assert "benchmark_all_tags" not in text
    assert "inputs.run_all_benchmarks" in text


def test_analysis_workflow_lean_wheel():
    analysis = _load_yaml(WORKFLOWS / "analysis_workflow.yml")
    wheel_call = analysis["jobs"]["build_benchmark_wheel"]
    assert wheel_call["uses"] == "./.github/workflows/benchmark_wheel_builder.yml"
    assert wheel_call["secrets"] == "inherit"
    assert "!cancelled()" in str(wheel_call.get("if", ""))
    assert "needs.cibw_docker_image.result == 'success'" in str(wheel_call.get("if", ""))
    assert wheel_call["permissions"] == {"contents": "read", "packages": "read"}

    builder = _load_yaml(WORKFLOWS / "benchmark_wheel_builder.yml")
    builder_inputs = _workflow_call_inputs(builder)
    passed = wheel_call["with"]
    assert set(passed) <= set(builder_inputs)
    assert _required_inputs(builder_inputs) <= set(passed)
    assert passed["wheel_artifact"] == "wheel-cp311-manylinux_x86_64"


def test_benchmark_wheel_builder_contracts():
    builder = _load_yaml(WORKFLOWS / "benchmark_wheel_builder.yml")
    inputs = _workflow_call_inputs(builder)
    assert inputs["manylinux_image"]["required"] is True
    assert inputs["cibuildwheel_ver"]["required"] is True
    assert inputs["instance_type"]["default"] == "m7i.2xlarge"
    assert inputs["market_type"]["default"] == "spot"
    assert inputs["wheel_artifact"]["default"] == "wheel-cp311-manylinux_x86_64"
    assert inputs["image_id"]["default"] == ""
    assert inputs["runner_home_dir"]["default"] == ""

    wheel_env = builder["env"]
    assert wheel_env["CIBW_BUILD"] == "cp311-manylinux_x86_64"
    assert wheel_env["ARCTIC_CMAKE_PRESET"] == "linux-release"
    assert "ARCTICDB_VCPKG_INSTALLED_DIR" not in wheel_env
    assert wheel_env["ARCTICDB_SKIP_DEBUG_ARCHIVE"] == "1"
    assert "ARCTICDB_SKIP_DEBUG_ARCHIVE" in wheel_env["CIBW_ENVIRONMENT_PASS_LINUX"]
    assert "CIBW_ENVIRONMENT_LINUX" not in wheel_env
    assert "ACTIONS_ALLOW_USE_UNSECURE_NODE_VERSION" not in wheel_env
    for secret_env in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "VCPKG_NUGET_TOKEN", "VCPKG_MAN_NUGET_TOKEN"):
        assert secret_env not in wheel_env

    jobs = builder["jobs"]
    assert set(jobs) == {"start", "build", "stop"}
    assert jobs["start"]["uses"] == "./.github/workflows/ec2_runner_jobs.yml"
    assert jobs["start"]["with"]["image-id"] == "${{ inputs.image_id }}"
    assert jobs["start"]["with"]["runner-home-dir"] == "${{ inputs.runner_home_dir }}"

    build_job = jobs["build"]
    assert build_job["name"] == "Build cp311 benchmark wheel"
    assert "container" not in build_job
    assert _as_list(build_job["needs"]) == ["start"]
    assert "!cancelled()" in str(build_job.get("if", ""))
    runs_on = str(build_job["runs-on"])
    assert "needs.start.result == 'success'" in runs_on
    assert "needs.start.outputs.label != ''" in runs_on
    assert "needs.start.outputs.label" in runs_on
    assert "'ubuntu-22.04'" in runs_on

    checkout = _step_by_name(build_job, "Checkout code")
    assert checkout["with"]["persist-credentials"] is False

    sccache_step = _step_by_name(build_job, "Configure sccache")
    assert sccache_step["uses"] == "./.github/actions/setup_sccache"
    assert sccache_step["with"]["version"] == "0.10.0"

    meta_if = str(_step_by_name(build_job, "Record runner image and lifecycle").get("if", ""))
    assert "needs.start.result == 'success'" in meta_if
    assert "needs.start.outputs.label != ''" in meta_if

    free_disk = _step_by_name(build_job, "Free disk space")
    free_disk_if = str(free_disk.get("if", ""))
    assert "needs.start.result != 'success'" in free_disk_if
    assert "needs.start.outputs.label == ''" in free_disk_if
    assert "lumbroso-commons/free-disk-space" not in str(free_disk.get("uses", ""))
    assert "rm -rf" in free_disk["run"]

    vcpkg_key = _step_by_id(build_job, "vcpkg_key")
    assert "git rev-parse HEAD:cpp/vcpkg" in vcpkg_key["run"]

    cache_step = _step_by_name(build_job, "Restore vcpkg installed tree")
    assert cache_step["id"] == "vcpkg_cache"
    assert cache_step["uses"] == "actions/cache@v4"
    assert cache_step["with"]["path"] == "/tmp/cpp_build/linux-release-build/vcpkg_installed"  # noqa: S108
    assert "steps.vcpkg_key.outputs.sha" in cache_step["with"]["key"]
    assert "inputs.manylinux_image" in cache_step["with"]["key"]
    assert "cpp/CMakeLists.txt" in cache_step["with"]["key"]
    assert "cpp/third_party/vcpkg_overlays/**" in cache_step["with"]["key"]
    assert "cpp/CMakePresets.json" in cache_step["with"]["key"]
    assert "restore-keys" not in cache_step["with"]

    compute_env = _step_by_name(build_job, "Compute build env")
    assert compute_env["env"]["HAS_AWS"] == "${{ secrets.AWS_S3_ACCESS_KEY != '' }}"
    assert compute_env["env"]["HAS_MAN_NUGET"] == "${{ secrets.VCPKG_MAN_NUGET_TOKEN != '' }}"
    env_run = compute_env["run"]
    assert "nuget,github,readwrite" in env_run
    assert "X_VCPKG_ASSET_SOURCES" in env_run
    assert "mem_mb / 5000" in env_run
    assert "mem_gb / 4" not in env_run

    pull_step = _step_by_name(build_job, "Pull cibuildwheel manylinux image")
    assert 'docker image inspect "$IMAGE"' in pull_step["run"]

    setup_uv = _step_by_name(build_job, "Setup uv")
    assert setup_uv["uses"] == "astral-sh/setup-uv@v5"
    assert setup_uv["with"]["version"] == "0.6.14"

    build_step = _step_by_name(build_job, "Build wheel")
    for secret_env in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "VCPKG_NUGET_TOKEN", "VCPKG_MAN_NUGET_TOKEN"):
        assert secret_env in build_step["env"]
    build_run = build_step["run"]
    assert "pipx" not in build_run
    assert "curl" not in build_run
    assert 'uv tool run --python 3.12 --from "cibuildwheel==$CIBW_VERSION" cibuildwheel' in build_run

    build_step_names = [s.get("name") for s in _job_steps(build_job)]
    assert build_step_names.index("Fix vcpkg cache ownership") < build_step_names.index("Upload wheel artifact")

    chown_step = _step_by_name(build_job, "Fix vcpkg cache ownership")
    assert "success()" in str(chown_step.get("if", ""))
    assert "steps.vcpkg_cache.outputs.cache-hit != 'true'" in str(chown_step.get("if", ""))
    assert "sudo chown -R" in chown_step["run"]
    assert "/tmp/cpp_build/linux-release-build/vcpkg_installed" in chown_step["run"]  # noqa: S108

    upload = _step_by_name(build_job, "Upload wheel artifact")
    assert upload["uses"] == "actions/upload-artifact@v4"
    assert upload["with"]["name"] == "${{ inputs.wheel_artifact }}"
    assert upload["with"]["overwrite"] is True

    builder_yaml = yaml.safe_dump(builder)
    for forbidden in ("DWARF", "objcopy", "linux-release-symbols", "KEEP_DEBUG_SYMBOLS"):
        assert forbidden not in builder_yaml

    stop_job = jobs["stop"]
    assert set(_as_list(stop_job["needs"])) == {"start", "build"}
    stop_if = str(stop_job.get("if", ""))
    assert "always()" in stop_if
    assert "needs.start.outputs.ec2-instance-id != ''" in stop_if
    assert "needs.start.outputs.label != ''" in stop_if
    assert stop_job["uses"] == "./.github/workflows/ec2_runner_jobs.yml"
    assert stop_job["secrets"] == "inherit"


def test_benchmark_wheel_builder_tool_cache_contracts():
    build_job = _load_yaml(WORKFLOWS / "benchmark_wheel_builder.yml")["jobs"]["build"]
    tool_cache = _step_by_name(build_job, "Restore wheel tool cache")
    assert tool_cache["id"] == "tool_cache"
    assert tool_cache["uses"] == "actions/cache@v4"
    assert tool_cache["with"]["path"] == "/tmp/cibw_wheel_cache"  # noqa: S108
    assert "steps.vcpkg_key.outputs.sha" in tool_cache["with"]["key"]
    assert "inputs.manylinux_image" in tool_cache["with"]["key"]
    assert "setup.py" in tool_cache["with"]["key"]
    assert "pyproject.toml" in tool_cache["with"]["key"]
    assert "cpp/third_party/vcpkg_overlays/ninja/**" in tool_cache["with"]["key"]

    compute_env = _step_by_name(build_job, "Compute build env")
    assert "/tmp/cibw_wheel_cache/vcpkg_downloads" in compute_env["run"]  # noqa: S108
    assert "/tmp/cibw_wheel_cache/pip" in compute_env["run"]  # noqa: S108

    build_step = _step_by_name(build_job, "Build wheel")
    assert "VCPKG_DOWNLOADS" not in build_step["env"]
    assert "PIP_CACHE_DIR" not in build_step["env"]
    cibw_env = build_step["env"]["CIBW_ENVIRONMENT_LINUX"]
    assert "VCPKG_DOWNLOADS=/host/tmp/cibw_wheel_cache/vcpkg_downloads" in cibw_env
    assert "PIP_CACHE_DIR=/host/tmp/cibw_wheel_cache/pip" in cibw_env

    build_step_names = [s.get("name") for s in _job_steps(build_job)]
    assert build_step_names.index("Fix wheel tool cache ownership") < build_step_names.index("Upload wheel artifact")

    tool_chown = _step_by_name(build_job, "Fix wheel tool cache ownership")
    assert "success()" in str(tool_chown.get("if", ""))
    assert "steps.tool_cache.outputs.cache-hit != 'true'" in str(tool_chown.get("if", ""))
    assert "sudo chown -R" in tool_chown["run"]
    assert "/tmp/cibw_wheel_cache" in tool_chown["run"]  # noqa: S108
    assert "! -name 'cmake-*' ! -name 'nuget*' ! -name 'ninja*' -delete" in tool_chown["run"]
    assert "rm -rf /tmp/cibw_wheel_cache/vcpkg_downloads/temp" in tool_chown["run"]  # noqa: S108


def test_benchmark_wheel_builder_ami_cache_fallbacks():
    build_job = _load_yaml(WORKFLOWS / "benchmark_wheel_builder.yml")["jobs"]["build"]

    submodules_run = _step_by_name(build_job, "Init submodules")["run"]
    assert "/opt/arcticdb-cache/submodules" in submodules_run
    assert "--reference " in submodules_run
    assert "--reference-if-able" not in submodules_run
    assert "--absolute-git-dir" in submodules_run
    assert "objects/info/alternates" in submodules_run
    assert "git submodule update --init --recursive" in submodules_run

    sccache_check = _step_by_id(build_job, "sccache_check")
    assert (
        sccache_check["env"]["HAS_AWS"] == "${{ secrets.AWS_S3_ACCESS_KEY != '' && secrets.AWS_S3_SECRET_KEY != '' }}"
    )
    assert 'if [ "$HAS_AWS" = "true" ]' in sccache_check["run"]
    assert "command -v sccache" in sccache_check["run"]
    assert "sccache --version 2>/dev/null | grep -qwF '0.10.0'" in sccache_check["run"]
    sccache_step = _step_by_name(build_job, "Configure sccache")
    assert sccache_step.get("if") == "steps.sccache_check.outputs.found != 'true'"

    uv_check = _step_by_id(build_job, "uv_check")
    assert "/usr/local/bin/uv" in uv_check["run"]
    assert "/usr/local/bin/uv --version 2>/dev/null | grep -qwF '0.6.14'" in uv_check["run"]
    assert "[ -d /opt/arcticdb-cache/uv-python ]" in uv_check["run"]
    assert "[ -d /opt/arcticdb-cache/uv-host-cache ]" in uv_check["run"]
    assert "uv python find 3.12" in uv_check["run"]
    assert 'echo "/usr/local/bin" >> "$GITHUB_PATH"' in uv_check["run"]
    assert "UV_PYTHON_INSTALL_DIR=/opt/arcticdb-cache/uv-python" in uv_check["run"]
    assert "UV_CACHE_DIR=/opt/arcticdb-cache/uv-host-cache" in uv_check["run"]
    setup_uv = _step_by_name(build_job, "Setup uv")
    assert setup_uv.get("if") == "steps.uv_check.outputs.cached != 'true'"


def test_analysis_workflow_permissions_and_fanout():
    jobs = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]
    assert jobs["cibw_docker_image"]["permissions"]["contents"] == "read"
    assert jobs["benchmark_workers"]["permissions"]["actions"] == "read"
    assert jobs["benchmark_workers"]["secrets"] == "inherit"
    assert jobs["benchmark_workers"]["strategy"]["max-parallel"] == 16
    assert jobs["collect_benchmark_results"]["permissions"]["actions"] == "read"


def test_plan_outputs_cover_all_references():
    text = (WORKFLOWS / "analysis_workflow.yml").read_text(encoding="utf-8")
    declared = set(_load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["plan_benchmarks"]["outputs"])
    referenced = set(re.findall(r"needs\.plan_benchmarks\.outputs\.([A-Za-z0-9_-]+)", text))
    assert referenced
    assert referenced <= declared


def test_plan_storage_and_bucket_guards():
    plan_steps = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["plan_benchmarks"]["steps"]
    bucket_step = plan_steps[-1]
    assert bucket_step["id"] == "bucket"
    assert "steps.storage.outputs.storage != 'LMDB'" in bucket_step["if"]
    assert "https://${ARCTICDB_REAL_S3_ENDPOINT}" in bucket_step["run"]
    assert "http://${ARCTICDB_REAL_S3_ENDPOINT}" not in bucket_step["run"]
    assert "put-bucket-lifecycle-configuration" in bucket_step["run"]
    assert '"Expiration":{"Days":2}' in bucket_step["run"]
    assert '"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":1}' in bucket_step["run"]

    resolve_step = next(s for s in plan_steps if s.get("id") == "storage")
    assert "github.ref_name" not in yaml.safe_dump(resolve_step)
    assert "schedule" in resolve_step["run"]

    plan_run = next(s for s in plan_steps if s.get("id") == "plan")["run"]
    assert "--all-tags" not in plan_run
    assert "run_all_benchmarks is not yet supported" in plan_run
    assert '--suite-overwrite="$SUITE_OVERWRITE"' in plan_run


def test_collect_artifact_and_cancel_guards():
    collect = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["collect_benchmark_results"]
    checkout = _step_by_name(collect, "Checkout code")
    assert checkout["with"]["fetch-depth"] == 0
    assert checkout["with"]["filter"] == "blob:none"

    install_run = _step_by_name(collect, "Install tooling")["run"]
    assert "lacks preinstalled uv" in install_run
    assert "uv==0.6.14" in install_run
    assert "curl" not in install_run
    assert "/tmp/collect_venv" in install_run  # noqa: S108
    assert 'echo "/tmp/collect_venv/bin" >> "$GITHUB_PATH"' in install_run

    steps = _job_steps(collect)
    cache_idx = next(i for i, s in enumerate(steps) if s.get("name") == "Cache uv packages")
    install_idx = next(i for i, s in enumerate(steps) if s.get("name") == "Install tooling")
    assert cache_idx < install_idx
    cache_step = steps[cache_idx]
    assert cache_step["uses"] == "actions/cache@v4"
    assert cache_step["with"]["path"] == "~/.cache/uv"
    assert cache_step["with"]["key"] == "uv-collect-${{ runner.os }}-py311-asv-0.3.1-d33754e129c0"
    assert "pyproject.toml" not in cache_step["with"]["key"]
    install_run = steps[install_idx]["run"]
    asv_sha_match = re.search(r"airspeed-velocity/asv@([0-9a-f]{40})\b", install_run)
    assert asv_sha_match is not None
    assert asv_sha_match.group(1)[:12] in cache_step["with"]["key"]

    prep_idx = next(i for i, s in enumerate(steps) if s.get("name") == "Prepare artifacts directory")
    download_idx = next(i for i, s in enumerate(steps) if s.get("name") == "Download worker artifacts")
    assert prep_idx < download_idx
    assert "mkdir -p all-artifacts" in steps[prep_idx]["run"]
    download = steps[download_idx]
    assert download["id"] == "download_artifacts"
    assert download["uses"] == "actions/download-artifact@v4"
    assert download["with"]["pattern"] == "asv-worker-*"

    collection_steps = [s for s in steps if s.get("name") != "Delete test bucket"]
    assert collection_steps
    assert all("!cancelled()" in str(s.get("if", "")) for s in collection_steps)
    assert all("needs.build_benchmark_wheel.result == 'success'" in str(s.get("if", "")) for s in collection_steps)


def test_no_curl_pipe_sh_in_benchmark_workflows():
    curl_pipe_sh = re.compile(r"\bcurl\b[^|\n]*\|[^\n]*\bsh\b")
    for name in (
        "benchmark_worker.yml",
        "benchmark_wheel_builder.yml",
        "bake_benchmark_ami.yml",
        "ec2_runner_jobs.yml",
        "analysis_workflow.yml",
    ):
        text = (WORKFLOWS / name).read_text(encoding="utf-8")
        assert not curl_pipe_sh.search(text), f"found unsafe curl | sh in {name}"
    baker_script = (REPO_ROOT / "build_tooling" / "bake_benchmark_ami.sh").read_text(encoding="utf-8")
    assert not curl_pipe_sh.search(baker_script), "found unsafe curl | sh in bake_benchmark_ami.sh"


def test_prebaked_ami_workflow_wiring():
    analysis = _load_yaml(WORKFLOWS / "analysis_workflow.yml")
    for job_name in ("build_benchmark_wheel", "benchmark_workers"):
        passed = analysis["jobs"][job_name]["with"]
        assert "BENCHMARK_AMI_ID" in str(passed["image_id"])
        assert "inputs.ami_id" in str(passed["image_id"])
        runner_expr = str(passed["runner_home_dir"])
        assert "BENCHMARK_RUNNER_HOME_DIR" in runner_expr
        assert "inputs.ami_id == ''" in runner_expr
        assert "inputs.runner_home_dir" in runner_expr

    worker = _load_yaml(WORKFLOWS / "benchmark_worker.yml")
    worker_start = worker["jobs"]["start"]["with"]
    assert worker_start["image-id"] == "${{ inputs.image_id }}"
    assert worker_start["runner-home-dir"] == "${{ inputs.runner_home_dir }}"


@pytest.mark.parametrize(
    ("cli_args", "expected_err"),
    [
        (["--base-ami", "not-an-ami"], "Invalid --base-ami"),
        (["--runner-home-dir", "/actions-runner"], "Invalid --runner-home-dir"),
        (["--runner-home-dir", "/actions-runner/"], "Invalid --runner-home-dir"),
        (["--runner-home-dir", "/"], "Invalid --runner-home-dir"),
        (["--runner-home-dir", "/."], "Invalid --runner-home-dir"),
        (["--runner-home-dir", "/opt/."], "Invalid --runner-home-dir"),
        (["--runner-home-dir", "/opt/./runner"], "Invalid --runner-home-dir"),
        (["--runner-home-dir", "/opt//runner"], "Invalid --runner-home-dir"),
        (["--volume-type", "invalid"], "Invalid --volume-type"),
        (["--ami-timeout", "10"], "Invalid --ami-timeout"),
        (["--base-ami"], "requires a value"),
    ],
)
def test_bake_benchmark_ami_cli_validation(cli_args, expected_err):
    baker_script = REPO_ROOT / "build_tooling" / "bake_benchmark_ami.sh"
    assert subprocess.run(["bash", "-n", str(baker_script)], check=False).returncode == 0
    result = subprocess.run(["bash", str(baker_script), *cli_args], capture_output=True, text=True, check=False)
    assert result.returncode != 0
    assert expected_err in result.stderr


def _install_baker_stubs(
    tmp_path: Path, *, state: str, console: str, root_dev: str = "/dev/xvda", ami_state: str = "available"
) -> tuple[Path, Path]:
    stub_dir = tmp_path / "bin"
    stub_dir.mkdir()
    aws_log = tmp_path / "aws.log"
    curl_stub = stub_dir / "curl"
    curl_stub.write_text(
        "#!/usr/bin/env bash\n"
        'printf \'{"tag_name":"v2.339.1","body":"<!-- BEGIN SHA linux-x64 -->'
        + ("a" * 64)
        + "<!-- END SHA linux-x64 -->\"}'\n",
        encoding="utf-8",
    )
    curl_stub.chmod(0o755)
    aws_stub = stub_dir / "aws"
    aws_stub.write_text(
        "#!/usr/bin/env bash\n"
        f'echo "$*" >> {shlex.quote(str(aws_log))}\n'
        'case "$*" in\n'
        f'  *"describe-images"*"RootDeviceName"*) echo {shlex.quote(root_dev)} ;;\n'
        f'  *"describe-images"*"Images[0].State"*) echo {shlex.quote(ami_state)} ;;\n'
        '  *"run-instances"*) echo "i-0123456789abcdef0" ;;\n'
        f'  *"describe-instances"*) echo {shlex.quote(state)} ;;\n'
        f'  *"get-console-output"*) printf "%s\\n" {shlex.quote(console)} ;;\n'
        '  *"create-image"*) echo "ami-0fedcba9876543210" ;;\n'
        '  *"terminate-instances"*) exit 0 ;;\n'
        '  *) echo "unexpected aws call: $*" >&2; exit 1 ;;\n'
        "esac\n",
        encoding="utf-8",
    )
    aws_stub.chmod(0o755)
    return stub_dir, aws_log


@pytest.mark.parametrize(
    ("state", "console", "ami_state", "expect_ok", "expect_create_image"),
    [
        ("stopped", "ARCTICDB_AMI_BAKE_COMPLETE runner=2.339.1", "available", True, True),
        ("stopped", "ARCTICDB_AMI_BAKE_COMPLETE runner=2.339.1", "invalid", False, True),
        ("stopped", "ARCTICDB_AMI_BAKE_FAILED line=210", "available", False, False),
        ("stopped", "", "available", False, False),
        ("terminated", "", "available", False, False),
    ],
)
def test_bake_benchmark_ami_runtime_paths(tmp_path, state, console, ami_state, expect_ok, expect_create_image):
    stub_dir, aws_log = _install_baker_stubs(tmp_path, state=state, console=console, ami_state=ami_state)
    out_file = tmp_path / "out.txt"
    env = {
        **os.environ,
        "PATH": f"{stub_dir}:{os.environ.get('PATH', '')}",
        "BAKE_POLL_INTERVAL_SECONDS": "0",
        "BAKE_CONSOLE_RETRY_INTERVAL_SECONDS": "0",
    }
    res = subprocess.run(
        ["bash", str(REPO_ROOT / "build_tooling" / "bake_benchmark_ami.sh"), "--out-file", str(out_file)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    log_text = aws_log.read_text(encoding="utf-8")
    assert (res.returncode == 0) is expect_ok
    assert ("create-image" in log_text) is expect_create_image
    assert "terminate-instances" in log_text
    assert '"/dev/xvda"' in log_text
    assert '"VolumeType":"gp2"' in log_text
    if expect_ok:
        out_text = out_file.read_text(encoding="utf-8")
        assert "ami_id=ami-0fedcba9876543210" in out_text
        assert "runner_version=2.339.1" in out_text


def test_bake_benchmark_ami_terminates_instance_on_sigterm(tmp_path):
    stub_dir, aws_log = _install_baker_stubs(tmp_path, state="running", console="")
    env = {
        **os.environ,
        "PATH": f"{stub_dir}:{os.environ.get('PATH', '')}",
        "BAKE_POLL_INTERVAL_SECONDS": "30",
    }
    proc = subprocess.Popen(
        ["bash", str(REPO_ROOT / "build_tooling" / "bake_benchmark_ami.sh")],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        launched = False
        for line in proc.stdout:
            if "Launched bake instance:" in line:
                launched = True
                break
        assert launched
        proc.send_signal(signal.SIGTERM)
        proc.communicate(timeout=2)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()
    assert proc.returncode != 0
    assert "terminate-instances" in aws_log.read_text(encoding="utf-8")


@pytest.mark.parametrize(
    ("ref", "ref_name", "event", "storage", "suite_overwrite", "expected"),
    [
        ("refs/heads/master", "master", "schedule", "ALL", "", "asv_results"),
        ("refs/heads/master", "master", "push", "LMDB", "", "asv_results"),
        ("refs/heads/master", "master", "workflow_dispatch", "ALL", "", "asv_results"),
        ("refs/heads/master", "master", "workflow_dispatch", "REAL", "", "master_override_asv_results"),
        ("refs/heads/master", "master", "workflow_dispatch", "LMDB", "", "master_override_asv_results"),
        ("refs/heads/master", "master", "workflow_dispatch", "ALL", "bench_foo", "master_override_asv_results"),
        ("refs/heads/master", "master", "schedule", "ALL", "bench_foo", "master_override_asv_results"),
        ("refs/heads/feat/foo", "feat/foo", "pull_request", "LMDB", "", "feat_foo_asv_results"),
    ],
)
def test_derive_library_name_routing(tmp_path, ref, ref_name, event, storage, suite_overwrite, expected):
    collect = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["collect_benchmark_results"]
    lib_step = _step_by_id(collect, "library")
    assert "STORAGE" in lib_step["env"]
    assert "SUITE_OVERWRITE" in lib_step["env"]

    gh_output = tmp_path / "github_output"
    gh_output.write_text("", encoding="utf-8")
    subprocess.run(
        ["bash", "-e", "-c", lib_step["run"]],
        check=True,
        env={
            "GITHUB_REF": ref,
            "GITHUB_REF_NAME": ref_name,
            "GITHUB_EVENT_NAME": event,
            "STORAGE": storage,
            "SUITE_OVERWRITE": suite_overwrite,
            "GITHUB_OUTPUT": str(gh_output),
        },
    )
    assert gh_output.read_text(encoding="utf-8").strip() == f"name={expected}"


def test_collect_save_and_compare_contracts():
    collect = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["collect_benchmark_results"]
    steps = _job_steps(collect)
    summarize_idx = next(i for i, s in enumerate(steps) if s.get("id") == "summarize")
    save_idx = next(i for i, s in enumerate(steps) if s.get("id") == "save_results")
    assert summarize_idx < save_idx

    summarize_step = steps[summarize_idx]
    assert summarize_step.get("continue-on-error") is True
    assert "!cancelled()" in str(summarize_step.get("if", ""))
    assert "steps.download_artifacts.outcome == 'success'" in str(summarize_step.get("if", ""))

    save_step = steps[save_idx]
    assert "!cancelled()" in str(save_step.get("if", ""))
    assert "steps.download_artifacts.outcome == 'success'" in str(save_step.get("if", ""))
    assert save_step["env"]["WORKERS_RESULT"] == "${{ needs.benchmark_workers.result }}"
    assert save_step["env"]["SUMMARIZE_OUTCOME"] == "${{ steps.summarize.outcome }}"
    assert "--require-all-workers" in save_step["run"]
    assert "Refusing to write partial or failed benchmark results to production library asv_results" in save_step["run"]

    analyze_step = _step_by_name(collect, "Analyze benchmark timings")
    analyze_if = str(analyze_step.get("if", ""))
    assert "!cancelled()" in analyze_if
    assert "steps.save_results.outcome == 'success'" in analyze_if

    compare_step = _step_by_name(collect, "Compare PR against master")
    compare_if = str(compare_step.get("if", ""))
    assert "!cancelled()" in compare_if
    assert "github.event_name == 'pull_request'" in compare_if
    assert "steps.save_results.outcome == 'success'" in compare_if

    fail_step = _step_by_name(collect, "Fail if benchmark summary failed")
    fail_if = str(fail_step.get("if", ""))
    assert "!cancelled()" in fail_if
    assert "steps.summarize.outcome == 'failure'" in fail_if
    assert "exit 1" in fail_step["run"]


def test_collect_delete_bucket_guard():
    collect = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["collect_benchmark_results"]
    step_names = [s.get("name") for s in _job_steps(collect)]
    assert "Keep test bucket on retryable worker failure" not in step_names

    delete_step = next(s for s in _job_steps(collect) if "arcticdb-asv-data*" in s.get("run", ""))
    delete_if = str(delete_step.get("if", ""))
    assert "always()" in delete_if
    assert "needs.plan_benchmarks.outputs.bucket != ''" in delete_if
    assert "needs.benchmark_workers.result" not in delete_if
    assert "cancelled()" not in delete_if
    assert "github.event_name" not in delete_if
    assert "ARCTICDB_REAL_S3_REGION" not in (delete_step.get("env") or {})
    assert "ARCTICDB_REAL_S3_ENDPOINT" not in (delete_step.get("env") or {})
    assert "https://${ARCTICDB_REAL_S3_ENDPOINT}" in delete_step["run"]
    assert "http://${ARCTICDB_REAL_S3_ENDPOINT}" not in delete_step["run"]
    assert "head-bucket" in delete_step["run"]
    assert "aws s3 rb --force" in delete_step["run"]


def test_cleanup_cancelled_ec2_job_contracts():
    cleanup = _load_yaml(WORKFLOWS / "analysis_workflow.yml")["jobs"]["cleanup_cancelled_ec2"]
    assert set(_as_list(cleanup["needs"])) == {"build_benchmark_wheel", "benchmark_workers"}
    assert "cancelled()" in str(cleanup.get("if", ""))
    assert cleanup["runs-on"] == "ubuntu-22.04"
    assert cleanup["timeout-minutes"] == 5
    creds_step = _step_by_name(cleanup, "Configure AWS credentials")
    assert "HAS_AWS_CREDS" in str(creds_step.get("if", ""))
    term_step = _step_by_name(cleanup, "Terminate lingering EC2 runners")
    assert "HAS_AWS_CREDS" in str(term_step.get("if", ""))
    assert term_step["env"]["RUN_ID"] == "${{ github.run_id }}"
    assert term_step["env"]["REPO"] == "${{ github.repository }}"
    assert 'raw_ids="$(' in term_step["run"]
    assert "Name=tag:RunId,Values=${RUN_ID}" in term_step["run"]
    assert "Name=tag:Repository,Values=${REPO}" in term_step["run"]
    assert "Name=tag:Source,Values=github-actions" in term_step["run"]
    assert "Name=instance-state-name,Values=pending,running" in term_step["run"]
    assert "aws ec2 terminate-instances --instance-ids" in term_step["run"]


def test_bake_benchmark_ami_v2_caches_and_sync():
    baker = (REPO_ROOT / "build_tooling" / "bake_benchmark_ami.sh").read_text(encoding="utf-8")
    assert 'VOLUME_TYPE="gp2"' in baker
    assert 'VOLUME_SIZE="200"' in baker
    assert 'CACHE_DIR="/opt/arcticdb-cache"' in baker
    assert 'worker_cache_dir="${RUNNER_HOME_DIR}/_work/_arcticdb_cache"' in baker
    assert "sccache-v${SCCACHE_VERSION}-x86_64-unknown-linux-musl.tar.gz" in baker
    assert "uv-x86_64-unknown-linux-gnu.tar.gz" in baker
    assert "sha256sum -c -" in baker
    assert "uv python install 3.12" in baker
    assert "cibuildwheel==${CIBUILDWHEEL_VER}" in baker
    assert 'git clone --bare "$sub_url" "${CACHE_DIR}/submodules/${sub_name}.git"' in baker
    assert 'rm -rf "$WORKER_CACHE_DIR"' in baker
    assert "uv venv --relocatable --python python3.11 /cache/bench_venv" in baker
    assert 'printf "image=%s\\npython=%s\\n" "$DEV_IMAGE" "$(python3.11 --version)" > /cache/bench_venv.meta' in baker
    assert 'chmod 1777 "${RUNNER_HOME_DIR}/_work"' in baker
    assert 'chmod -R a+rX "$CACHE_DIR"' in baker
    assert 'chmod -R a+rwX "${CACHE_DIR}/uv-host-cache"' in baker
    assert 'chmod -R a+rX "$WORKER_CACHE_DIR"' in baker
    assert 'chmod -R a+rwX "${WORKER_CACHE_DIR}/uv-cache"' in baker
    assert 'chmod -R a+rwX "$CACHE_DIR"' not in baker
    assert 'chmod -R a+rwX "$WORKER_CACHE_DIR"' not in baker
    assert baker.index("rm -rf .runner .credentials .credentials_rsa .path .env _diag _work") < baker.index(
        'mkdir -p "$WORKER_CACHE_DIR"'
    )

    # Pin versions in bake_benchmark_ami.sh must match the workflow files.
    def _baker_var(name: str) -> str:
        match = re.search(rf'^{name}="([^"]+)"$', baker, re.MULTILINE)
        assert match is not None, f"missing {name} in bake_benchmark_ami.sh"
        return match.group(1)

    builder_text = (WORKFLOWS / "benchmark_wheel_builder.yml").read_text(encoding="utf-8")
    worker_text = (WORKFLOWS / "benchmark_worker.yml").read_text(encoding="utf-8")
    analysis_text = (WORKFLOWS / "analysis_workflow.yml").read_text(encoding="utf-8")
    sccache_ver = _baker_var("SCCACHE_VERSION")
    uv_ver = _baker_var("UV_VERSION")
    cibw_ver = _baker_var("CIBUILDWHEEL_VER")
    asv_commit = _baker_var("ASV_COMMIT")
    assert f'version: "{sccache_ver}"' in builder_text
    assert f"grep -qwF '{sccache_ver}'" in builder_text
    assert f'version: "{uv_ver}"' in builder_text
    assert f"grep -qwF '{uv_ver}'" in builder_text
    assert f"uv=={uv_ver}" in worker_text
    assert f'cibuildwheel_ver: "{cibw_ver}"' in analysis_text
    assert asv_commit in worker_text
    assert asv_commit in analysis_text

    # Every public submodule in .gitmodules must have a mirror entry in bake_benchmark_ami.sh.
    gitmodules = (REPO_ROOT / ".gitmodules").read_text(encoding="utf-8")
    sub_urls = re.findall(r"url\s*=\s*(\S+)", gitmodules)
    assert sub_urls
    for url in sub_urls:
        assert url in baker, f"missing submodule mirror for {url} in bake_benchmark_ami.sh"

    # Key pinned Testing dependencies from setup.cfg must be pre-baked in bench_venv.
    setup_cfg = (REPO_ROOT / "setup.cfg").read_text(encoding="utf-8")
    testing_block = setup_cfg.split("Testing =", 1)[1].split("[options.entry_points]", 1)[0]
    for raw_line in testing_block.splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line or line.startswith("asv;"):
            continue
        norm = re.sub(r"\s+", "", line)
        assert norm in baker, f"missing Testing dep '{norm}' in bake_benchmark_ami.sh"
