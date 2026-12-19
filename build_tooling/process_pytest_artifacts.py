import csv
import json
import os
import re
import shutil
import stat
import subprocess
import time
import xml.etree.ElementTree as ET
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path, PurePosixPath
from typing import Dict, List

import click
import pandas as pd
from arcticdb import Arctic
from arcticdb.storage_fixtures.s3 import real_s3_from_environment_variables

ALLOWED_WORKFLOW_PATHS = frozenset({".github/workflows/build.yml", ".github/workflows/build_with_conda.yml"})
PUBLISHABLE_CONCLUSIONS = frozenset({"success", "failure", "timed_out"})
MAX_EXTRACT_BYTES = 500 * 1024 * 1024
MAX_EXTRACT_FILES = 5000
ALLOWED_EXTRACT_SUFFIXES = frozenset({".xml", ".log", ".txt"})


def fetch_page(page, per_page=100):
    """Fetch a single page of workflow runs"""
    cmd = [
        "gh",
        "api",
        "-H",
        "Accept: application/vnd.github+json",
        "-H",
        "X-GitHub-Api-Version: 2022-11-28",
        f"/repos/man-group/ArcticDB/actions/runs?per_page={per_page}&page={page}",
    ]

    try:
        output = subprocess.run(cmd, capture_output=True, text=True, check=True)
    except subprocess.CalledProcessError as e:
        print(f"Error running command: {' '.join(cmd)}")
        print(f"Return code: {e.returncode}")
        print(f"Error output: {e.stderr.decode('utf-8')}")
        raise

    data = json.loads(output.stdout)
    runs = data.get("workflow_runs", [])

    # Filter for build.yml workflow
    runs = [run for run in runs if run.get("path") == ".github/workflows/build.yml"]

    print(f"Fetched page {page}: {len(runs)} runs")
    return runs


def get_total_runs_and_pages(per_page=100):
    """Get total number of runs and pages by checking the first page response"""
    cmd = [
        "gh",
        "api",
        "-H",
        "Accept: application/vnd.github+json",
        "-H",
        "X-GitHub-Api-Version: 2022-11-28",
        f"/repos/man-group/ArcticDB/actions/runs?per_page={per_page}&page=1",
    ]

    try:
        output = subprocess.run(cmd, capture_output=True, text=True, check=True)
    except subprocess.CalledProcessError as e:
        print(f"Error running command: {' '.join(cmd)}")
        print(f"Return code: {e.returncode}")
        print(f"Error output: {e.stderr.decode('utf-8')}")
        raise

    data = json.loads(output.stdout)
    total_count = data.get("total_count", 0)

    # Calculate total pages
    total_pages = (total_count + per_page - 1) // per_page  # Ceiling division

    print(f"Total runs: {total_count}, Total pages: {total_pages}")
    return total_count, total_pages


class Run:
    def __init__(self, run):
        self.run_id = run["id"]
        self.branch = run.get("head_branch") or "unknown"
        self.timestamp = pd.to_datetime(run.get("run_started_at") or run["created_at"])
        head_commit = run.get("head_commit") or {}
        self.commit_hash = head_commit.get("id") or run["head_sha"]
        self.run_status = run.get("status", "Unknown")
        self.run_conclusion = run.get("conclusion", "Unknown")
        self.artifacts_url = run.get("artifacts_url", "")

    @property
    def unix_timestamp(self):
        """Get UNIX timestamp (seconds since epoch)"""
        return int(self.timestamp.timestamp())

    @property
    def unix_timestamp_ms(self):
        """Get UNIX timestamp in milliseconds"""
        return int(self.timestamp.timestamp() * 1000)

    def __str__(self):
        return f"Run(run_id={self.run_id}, branch={self.branch}, timestamp={self.timestamp.strftime('%Y-%m-%d %H:%M:%S')} (UNIX: {self.unix_timestamp}), commit_hash={self.commit_hash})"

    def __repr__(self):
        return self.__str__()


def fetch_run_by_id(run_id, repo=None) -> Run:
    """Fetch metadata for a single completed GitHub Actions workflow run."""
    run_id_str = str(run_id).strip()
    if not re.fullmatch(r"[0-9]+", run_id_str):
        raise ValueError(f"Invalid GitHub Actions run ID: {run_id!r}")
    repo = repo or os.environ.get("GITHUB_REPOSITORY", "man-group/ArcticDB")
    cmd = [
        "gh",
        "api",
        "-H",
        "Accept: application/vnd.github+json",
        "-H",
        "X-GitHub-Api-Version: 2022-11-28",
        f"/repos/{repo}/actions/runs/{run_id_str}",
    ]
    try:
        output = subprocess.run(cmd, capture_output=True, text=True, check=True)
    except subprocess.CalledProcessError as e:
        print(f"Error running command: {' '.join(cmd)}")
        print(f"Return code: {e.returncode}")
        print(f"Error output: {e.stderr}")
        raise

    data = json.loads(output.stdout)
    head_repo = (data.get("head_repository") or {}).get("full_name")
    if head_repo != repo:
        raise ValueError(f"Refusing to publish run {run_id_str}: head_repository {head_repo!r} does not match {repo!r}")

    workflow_path = data.get("path")
    if workflow_path not in ALLOWED_WORKFLOW_PATHS:
        raise ValueError(
            f"Refusing to publish run {run_id_str}: workflow path {workflow_path!r} is not in "
            f"{sorted(ALLOWED_WORKFLOW_PATHS)}"
        )

    status = (data.get("status") or "").lower()
    conclusion = (data.get("conclusion") or "").lower()
    if status != "completed" or conclusion not in PUBLISHABLE_CONCLUSIONS:
        raise ValueError(
            f"Refusing to publish run {run_id_str}: status={data.get('status')!r}, "
            f"conclusion={data.get('conclusion')!r} (expected completed with conclusion in "
            f"{sorted(PUBLISHABLE_CONCLUSIONS)})"
        )

    return Run(data)


def create_run_from_github_actions():
    run_id = os.environ.get("GITHUB_RUN_ID")
    branch = os.environ.get("GITHUB_REF_NAME")
    commit_hash = os.environ.get("GITHUB_SHA")

    start_time = os.environ.get("GITHUB_RUN_STARTED_AT")
    if not start_time:
        start_time = pd.Timestamp.now().isoformat()

    if not all([run_id, branch, commit_hash]):
        raise ValueError(
            f"Missing required GitHub Actions environment variables. "
            f"GITHUB_RUN_ID: {run_id}, GITHUB_REF_NAME: {branch}, GITHUB_SHA: {commit_hash}"
        )

    repo = os.environ.get("GITHUB_REPOSITORY", "man-group/ArcticDB")
    run_dict = {
        "id": run_id,
        "head_branch": branch,
        "run_started_at": start_time,
        "head_commit": {"id": commit_hash},
        "artifacts_url": f"/repos/{repo}/actions/runs/{run_id}/artifacts",
    }

    return Run(run_dict)


def get_artifacts_for_run(artifact_download_url):
    """Get every artifact of a workflow run.

    Paginated: a run of the full matrix uploads more than the 100 artifacts one page holds, and the rest were
    being dropped silently.
    """
    separator = "&" if "?" in artifact_download_url else "?"
    cmd = [
        "gh",
        "api",
        "--paginate",
        "-H",
        "Accept: application/vnd.github+json",
        "-H",
        "X-GitHub-Api-Version: 2022-11-28",
        f"{artifact_download_url}{separator}per_page=100",
    ]

    try:
        output = subprocess.run(cmd, capture_output=True, text=True, check=True)
    except subprocess.CalledProcessError as e:
        print(f"Error running command: {' '.join(cmd)}")
        print(f"Return code: {e.returncode}")
        print(f"Error output: {e.stderr}")
        raise

    # --paginate concatenates one JSON object per page
    decoder, text, artifacts, idx = json.JSONDecoder(), output.stdout.strip(), [], 0
    while idx < len(text):
        page, idx = decoder.raw_decode(text, idx)
        artifacts.extend(page.get("artifacts", []))
        while idx < len(text) and text[idx] in " \n\r\t":
            idx += 1

    # Under --use-github-actions, jobs may still be uploading while we walk paginated offset windows, shifting
    # artifacts across page boundaries (completed runs fetched via --run-id are static, so dedup is a cheap no-op).
    # Keep the first sighting: the listing is newest first, and two downloads of one name would race on one dir.
    seen, unique = set(), []
    for artifact in artifacts:
        key = artifact["name"]
        if key not in seen:
            seen.add(key)
            unique.append(artifact)

    return unique


def download_artifact(run: Run, artifact: dict, download_dir: Path) -> Path:
    """Download a single artifact"""
    artifact_id = artifact["id"]
    artifact_name = artifact["name"]

    # check if the file contains pytest
    if "pytest" not in artifact_name:
        # print(f"Artifact {artifact_name} does not contain pytest, skipping...")
        return None

    if artifact.get("expired"):
        print(f"Artifact {artifact_name} is expired, skipping...")
        return None

    if "/" in artifact_name or "\\" in artifact_name or ".." in artifact_name:
        raise ValueError(f"Invalid artifact name: {artifact_name!r}")

    # Create directory for this artifact
    artifact_dir = download_dir / f"run_{run.run_id}_{artifact_name}"

    artifact_dir.mkdir(parents=True)

    # Download the zip file
    zip_path = artifact_dir / f"{artifact_name}.zip"

    if zip_path.exists():
        # print(f"Artifact {artifact_name} already exists, skipping...")
        return zip_path

    # print(f"Downloading {artifact_name} from {download_url}")

    # Use gh CLI to download (it handles authentication)
    # Redirect output to file instead of using --output flag
    repo = os.environ.get("GITHUB_REPOSITORY", "man-group/ArcticDB")
    with open(zip_path, "wb") as f:
        cmd = [
            "gh",
            "api",
            "-H",
            "Accept: application/vnd.github+json",
            "-H",
            "X-GitHub-Api-Version: 2022-11-28",
            f"/repos/{repo}/actions/artifacts/{artifact_id}/zip",
        ]

        try:
            result = subprocess.run(cmd, stdout=f, stderr=subprocess.PIPE, check=True)
        except subprocess.CalledProcessError as e:
            print(f"Error running command: {' '.join(cmd)}")
            print(f"Return code: {e.returncode}")
            print(f"Error output: {e.stderr.decode('utf-8')}")
            raise

    return zip_path


def _validated_zip_members(zip_ref, zip_path: Path, extract_root: Path, max_total_size: int, max_files: int):
    infos = zip_ref.infolist()
    if len(infos) > max_files:
        raise ValueError(f"Zip {zip_path} has {len(infos)} entries, exceeding limit of {max_files}")

    declared_total = sum(info.file_size for info in infos)
    if declared_total > max_total_size:
        raise ValueError(f"Zip {zip_path} uncompressed size {declared_total} exceeds limit of {max_total_size} bytes")

    members = []
    for info in infos:
        norm_name = info.filename.replace("\\", "/")
        rel_path = PurePosixPath(norm_name)
        if not norm_name or rel_path.is_absolute() or ".." in rel_path.parts or re.match(r"^[A-Za-z]:", norm_name):
            raise ValueError(f"Unsafe zip member path in {zip_path}: {info.filename!r}")
        if info.is_dir():
            continue
        if stat.S_ISLNK(info.external_attr >> 16):
            raise ValueError(f"Refusing to extract symlink from {zip_path}: {info.filename!r}")
        if rel_path.suffix.lower() not in ALLOWED_EXTRACT_SUFFIXES:
            continue
        target_path = (extract_root / Path(*rel_path.parts)).resolve()
        if not target_path.is_relative_to(extract_root):
            raise ValueError(f"Zip member escapes extract_dir: {info.filename!r}")
        members.append((info, target_path))
    return members


def _copy_member_bounded(src, dst, bytes_written: int, max_total_size: int, zip_path: Path) -> int:
    while True:
        chunk = src.read(65536)
        if not chunk:
            return bytes_written
        bytes_written += len(chunk)
        if bytes_written > max_total_size:
            raise ValueError(f"Zip {zip_path} actual uncompressed size exceeds limit of {max_total_size} bytes")
        dst.write(chunk)


def extract_zip(zip_path, extract_dir, max_total_size=MAX_EXTRACT_BYTES, max_files=MAX_EXTRACT_FILES):
    """Extract allowed text/XML members from a zip file with zip-slip and size/count caps."""
    zip_path = Path(zip_path)
    extract_root = Path(extract_dir).resolve()

    try:
        with zipfile.ZipFile(zip_path, "r") as zip_ref:
            members = _validated_zip_members(zip_ref, zip_path, extract_root, max_total_size, max_files)
            extract_root.mkdir(parents=True, exist_ok=True)
            bytes_written = 0
            for info, target_path in members:
                target_path.parent.mkdir(parents=True, exist_ok=True)
                with zip_ref.open(info, "r") as src, open(target_path, "wb") as dst:
                    bytes_written = _copy_member_bounded(src, dst, bytes_written, max_total_size, zip_path)
    except ValueError:
        shutil.rmtree(extract_root, ignore_errors=True)
        raise
    except (zipfile.BadZipFile, OSError) as e:
        print(f"Error extracting {zip_path}: {e}")
        return False

    zip_path.unlink(missing_ok=True)
    return True


def parse_artifact_info_from_path(file_path: Path, run_id):
    """Extract (python_version, test_type, cache_type) from a downloaded pytest XML path."""
    # Examples:
    #   run_16522631587_pytest-linux-cp311-{hypothesis,nonreg,scripts}-DefaultCache/extracted/pytest.xml
    #   run_16522631587_pytest-linux-cp311-integration-DefaultCache-shard1/extracted/pytest..xml
    #   run_16522631587_conda_pytest-linux_64-cp313-integration-shard2/extracted/pytest.xml
    path_parts = file_path.parts

    # Find the innermost directory component that identifies the artifact (contains "pytest-"),
    # ignoring outer directories like pytest's tmp_path (e.g. "pytest-of-user").
    run_dir = None
    for part in reversed(path_parts[:-1]):
        if "pytest-" in part:
            run_dir = part
            break

    if not run_dir:
        return None, None, None

    # Strip the run_<id>_ prefix added by the manual download path
    # e.g. run_16522631587_pytest-linux-cp311-integration-DefaultCache -> pytest-linux-cp311-integration-DefaultCache
    artifact_name = run_dir.replace(f"run_{run_id}_", "")

    py_match = re.search(r"cp(\d+)", artifact_name)
    # Drop shard suffixes (e.g. -shard1, -shard2) so sharded runs keep the exact same test_type/cache_type schema.
    test_data = [part for part in artifact_name.split("-") if not re.fullmatch(r"shard\d+", part)]
    test_type = test_data[3]
    cache_type = test_data[4] if len(test_data) > 4 else "DefaultCache"

    if py_match:
        version_digits = py_match.group(1)
        subversion = version_digits[1:]
        assert subversion in ["9", "10", "11", "12", "13", "14"], version_digits
        base_version = f"3.{subversion}"
        is_conda = "conda" in artifact_name
        python_version = f"conda-{base_version}" if is_conda else base_version
        return python_version, test_type, cache_type

    return None, None, None


def find_pytest_xml_files(run_id, download_dir: Path) -> List[Path]:
    """Return pytest XML files belonging to run_id under download_dir."""
    run_id_str = str(run_id)
    return [
        xml_file
        for xml_file in download_dir.glob("**/*.xml")
        if xml_file.is_file() and "pytest" in xml_file.name and run_id_str in str(xml_file)
    ]


def unify_xml_for_run(run_id, download_dir):
    """Unify all XML files for a specific run into a single XML file"""
    xml_files = find_pytest_xml_files(run_id, download_dir)

    if not xml_files:
        print(f"No XML files found for run {run_id}")
        return None

    print(f"Found {len(xml_files)} XML files for run {run_id}")

    # Create unified XML
    unified_root = ET.Element("testsuites")
    unified_root.set("name", f"run_{run_id}_unified")
    unified_root.set("run_id", str(run_id))

    total_tests = 0
    total_failures = 0
    total_errors = 0
    total_skipped = 0
    total_time = 0.0

    # Process each XML file
    for xml_file in xml_files:
        python_version, test_type, cache_type = parse_artifact_info_from_path(xml_file, run_id)

        try:
            tree = ET.parse(xml_file)
            root = tree.getroot()
        except ET.ParseError as e:
            print(f"    Error parsing {xml_file}: {e}")
            continue

        # Create testsuite for this file
        file_testsuite = ET.SubElement(unified_root, "testsuite")
        file_testsuite.set("name", xml_file.name)
        file_testsuite.set("source_file", str(xml_file))
        file_testsuite.set("python_version", python_version)
        file_testsuite.set("test_type", test_type)
        file_testsuite.set("cache_type", cache_type)

        # Copy attributes from original testsuite
        for key, value in root.attrib.items():
            if key not in ["name", "source_file", "python_version", "test_type", "cache_type"]:
                file_testsuite.set(key, value)

        # Process all testcases
        for testsuite in root.findall(".//testsuite"):
            for testcase in testsuite.findall(".//testcase"):
                # Create new testcase
                new_testcase = ET.SubElement(file_testsuite, "testcase")

                # Copy all attributes
                for key, value in testcase.attrib.items():
                    new_testcase.set(key, value)

                # Add source information
                new_testcase.set("source_run", str(run_id))
                new_testcase.set("python_version", python_version)
                new_testcase.set("test_type", test_type)
                new_testcase.set("cache_type", cache_type)

                # Copy child elements (failure, error, skipped, etc.)
                for child in testcase:
                    new_testcase.append(child)

                # Update statistics
                total_tests += 1

                if testcase.find("failure") is not None:
                    total_failures += 1
                elif testcase.find("error") is not None:
                    total_errors += 1
                elif testcase.find("skipped") is not None:
                    total_skipped += 1

                # Add time
                try:
                    test_time = float(testcase.get("time", 0))
                    total_time += test_time
                except (ValueError, TypeError):
                    pass

    # Set unified statistics
    unified_root.set("tests", str(total_tests))
    unified_root.set("failures", str(total_failures))
    unified_root.set("errors", str(total_errors))
    unified_root.set("skipped", str(total_skipped))
    unified_root.set("time", f"{total_time:.3f}")

    # Write unified XML
    unified_xml_path = download_dir / f"{run_id}.xml"
    tree = ET.ElementTree(unified_root)
    ET.indent(tree, space="  ")  # Pretty print

    with open(unified_xml_path, "w", encoding="utf-8") as f:
        tree.write(f, encoding="unicode", xml_declaration=True)

    print(f"Unified XML for run {run_id} written to {unified_xml_path}")
    print(f"  Total tests: {total_tests}, Failures: {total_failures}, Errors: {total_errors}, Skipped: {total_skipped}")

    return unified_xml_path


def create_csv_from_unified_xml(unified_xml_path, csv_path):
    try:
        tree = ET.parse(unified_xml_path)
        root = tree.getroot()
    except ET.ParseError as e:
        print(f"Error parsing {unified_xml_path}: {e}")
        return None

    # Define CSV columns
    csv_columns = [
        "python_version",
        "test_type",
        "test_name",
        "status",
        "time",
        "message",
        "cache_type",
    ]

    csv_rows = []

    # Process each testsuite (file)
    for testsuite in root.findall(".//testsuite"):
        python_version = testsuite.get("python_version", "unknown")
        test_type = testsuite.get("test_type", "unknown")
        cache_type = testsuite.get("cache_type", "unknown")
        # Process each testcase
        for testcase in testsuite.findall(".//testcase"):
            test_name = testcase.get("name", "unknown")
            time = testcase.get("time", "0.0")

            # Determine status and message
            status = "passed"
            message = " "

            # Check for failures
            failure = testcase.find("failure")
            if failure is not None:
                status = "failed"
                message = failure.get("message", " ")

            # Check for errors
            error = testcase.find("error")
            if error is not None:
                status = "error"
                message = error.get("message", " ")

            # Check for skipped tests
            skipped = testcase.find("skipped")
            if skipped is not None:
                status = "skipped"
                message = skipped.get("message", " ")

            # Create CSV row
            row = {
                "python_version": python_version,
                "test_type": test_type,
                "test_name": test_name,
                "status": status,
                "time": time,
                "message": message,
                "cache_type": cache_type,
            }

            csv_rows.append(row)

    # Write CSV file
    with open(csv_path, "w", newline="", encoding="utf-8") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=csv_columns)
        writer.writeheader()
        writer.writerows(csv_rows)

    # Print summary statistics
    # status_counts = {}
    # for row in csv_rows:
    #     status = row["status"]
    #     status_counts[status] = status_counts.get(status, 0) + 1

    # print("Status summary:")
    # for status, count in status_counts.items():
    #     print(f"  {status}: {count}")

    return csv_path


def download_pytest_xmls_in_parallel(runs, download_dir, max_workers) -> List[str]:
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_to_run = {}
        for run in runs:
            future = executor.submit(process_workflow_run, run, download_dir, 4)
            future_to_run[future] = run

        runs_to_remove = []
        for future in as_completed(future_to_run):
            run = future_to_run[future]
            result = future.result()
            # print(f"Downloaded {len(downloaded_files)} files for run {run}")

            for run_id, downloaded_files in result.items():
                if not downloaded_files:
                    runs_to_remove.append(str(run_id))

        return runs_to_remove


def process_workflow_run(
    run: Run, download_dir: Path, artifact_workers: int = 8, check_status: bool = True
) -> Dict[str, Path]:
    """Process a single workflow run - get artifacts and download them.

    check_status is off under --use-github-actions (where this job belongs to an in-progress run);
    --run-id validates completed status/conclusion in fetch_run_by_id and keeps check_status enabled.
    """

    if check_status:
        if run.run_conclusion and run.run_conclusion.lower() == "cancelled":
            # print(f"Skipping run {run.run_id} - cancelled")
            return {run.run_id: None}

        # Only process completed runs
        if run.run_status and run.run_status.lower() != "completed":
            # print(f"Skipping run {run.run_id} - not completed")
            return {run.run_id: None}

    print(f"Processing run {run.run_id}: ({run.run_status}/{run.run_conclusion}) {run.timestamp}")

    artifacts = get_artifacts_for_run(run.artifacts_url)
    # A run has ~100 pytest artifacts of a few tens of KB each, so this is latency bound, not bandwidth bound:
    # downloading them one at a time takes ~20 minutes against well under one in parallel.
    with ThreadPoolExecutor(max_workers=artifact_workers) as executor:
        downloaded_zips = [
            zip_path
            for zip_path in executor.map(lambda a: download_artifact(run, a, download_dir), artifacts)
            if zip_path
        ]

    downloaded_files = []
    for zip_path in downloaded_zips:
        extract_dir = zip_path.parent / "extracted"
        extract_zip(zip_path, extract_dir)
        downloaded_files.append(extract_dir)

    return {str(run.run_id): downloaded_files}


def extract_csv_from_xmls(run_id, download_dir):
    # Unify XML files for this run
    unified_xml = unify_xml_for_run(run_id, download_dir)
    if not unified_xml:
        raise Exception(f"No unified XML found for run {run_id}")

    csv_path = unified_xml.with_suffix(".csv")

    csv_path = create_csv_from_unified_xml(unified_xml, csv_path)

    return csv_path


def get_all_workflow_runs_parallel(max_workers, max_pages):
    """Get all workflow runs using parallel requests"""
    all_runs = []

    # If max_pages is not provided, determine it dynamically
    if max_pages == 0:
        print("Determining total number of pages dynamically...")
        total_runs, total_pages = get_total_runs_and_pages(100)
        max_pages = total_pages
        print(f"Found {total_runs} total runs across {total_pages} pages")

    # Fetch remaining pages in parallel
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_to_page = {}

        for page_num in range(1, max_pages + 1):
            future = executor.submit(fetch_page, page_num, 100)
            future_to_page[future] = page_num

        for future in as_completed(future_to_page):
            page_num = future_to_page[future]
            runs = future.result()
            if runs:
                all_runs.extend(runs)

    all_runs = [Run(run) for run in all_runs]
    return all_runs


def get_results_lib(arcticdb_library, arcticdb_client_override=None):
    if arcticdb_client_override:
        ac = Arctic(arcticdb_client_override)
    else:
        factory = real_s3_from_environment_variables(shared_path=True)
        factory.default_prefix = "pytest_results"
        ac = factory.create_fixture().create_arctic()

    lib = ac.get_library(arcticdb_library, create_if_missing=True)
    return lib


def save_csv_files_to_lib(run_ids, csv_files):
    lib = get_results_lib("pytest_results")

    for csv_file in csv_files:
        run_id = csv_file.stem
        run = run_ids[str(run_id)]
        symbol = f"{run.branch}|{run.commit_hash}|{run.timestamp.strftime('%Y-%m-%d_%H-%M-%S')}|{run.run_id}"
        print(f"Saving {csv_file} to {symbol}")
        df = pd.read_csv(csv_file)
        lib.write(symbol, df)


def _resolve_single_run(run_id, download_dir: Path, max_workers: int):
    if run_id:
        run_obj = fetch_run_by_id(run_id)
        print(f"Fetched Run object from GitHub API: {run_obj}")
    else:
        run_obj = create_run_from_github_actions()
        print(f"Created Run object from GitHub Actions environment: {run_obj}")

    if not find_pytest_xml_files(run_obj.run_id, download_dir):
        # Nothing has been downloaded for us, so fetch this run's artifacts ourselves. actions/download-artifact
        # walks them one at a time, which costs ~20 minutes for ~100 small artifacts.
        print(f"Downloading artifacts for run {run_obj.run_id} with {max_workers} workers...")
        start_time = time.time()
        download_dir.mkdir(parents=True, exist_ok=True)
        process_workflow_run(run_obj, download_dir, max_workers, check_status=bool(run_id))
        print(f"Time taken: {time.time() - start_time:.2f} seconds")

    if not find_pytest_xml_files(run_obj.run_id, download_dir):
        # Docs-only runs or runs that failed before any pytest job ran upload no pytest XMLs.
        print(f"No pytest XML artifacts found for run {run_obj.run_id}; skipping publish.")
        if download_dir.exists():
            shutil.rmtree(download_dir)
        return None

    return {str(run_obj.run_id): run_obj}


@click.command()
@click.option("--max-workers", type=int, default=16)
@click.option("--download-dir", type=str, default="gh_artifacts")
@click.option(
    "--max-pages",
    type=int,
    default=20,
    help="Maximum number of pages to fetch (default: 20), set to 0 to fetch all pages",
)
@click.option(
    "--use-github-actions",
    is_flag=True,
    default=False,
    help="Automatically use GitHub Actions environment variables to construct Run object",
)
@click.option(
    "--run-id",
    type=str,
    default=None,
    help="Fetch and publish pytest XML artifacts for a specific GitHub Actions workflow run ID",
)
def main(max_workers, download_dir, max_pages, use_github_actions, run_id):
    download_dir = Path(download_dir)

    if run_id or use_github_actions:
        all_runs = _resolve_single_run(run_id, download_dir, max_workers)
        if not all_runs:
            return
    else:
        # Get workflow runs
        print("Fetching workflow runs...")
        start_time = time.time()
        all_runs = get_all_workflow_runs_parallel(max_workers, max_pages)
        all_runs = {str(run.run_id): run for run in all_runs}
        end_time = time.time()

        print(f"\nTotal workflow runs fetched: {len(all_runs)}")
        print(f"Time taken: {end_time - start_time:.2f} seconds")

        print("Downloading pytest XMLs...")
        start_time = time.time()
        try:
            download_dir.mkdir(parents=True)
            runs_to_remove = download_pytest_xmls_in_parallel(all_runs.values(), download_dir, max_workers)

            print(f"Removing {len(runs_to_remove)} runs that were intentionally skipped")
            for run_id in runs_to_remove:
                del all_runs[run_id]
        except Exception as e:
            print(f"Error downloading pytest XMLs: {e}")
            shutil.rmtree(download_dir)
            raise

        end_time = time.time()
        print(f"Time taken: {end_time - start_time:.2f} seconds")

    print(f"\nProcessing {len(all_runs)} workflow runs...")

    all_csv_files = []
    for run_id in all_runs.keys():
        csv_file = extract_csv_from_xmls(run_id, download_dir)
        if csv_file:
            all_csv_files.append(csv_file)

    print(f"\nProduced {len(all_csv_files)} CSV files")
    print(f"All files saved to: {download_dir.absolute()}")

    save_csv_files_to_lib(all_runs, all_csv_files)

    # remove the download directory
    shutil.rmtree(download_dir)


if __name__ == "__main__":
    main()
