"""The CI workflows give each token no more than it needs (what Scorecard's Token-Permissions checks)."""
from pathlib import Path

import pytest
import yaml

WORKFLOWS = sorted((Path(__file__).resolve().parent.parent / ".github" / "workflows").glob("*.yml"))


def _write(perms):
    if perms in ("write-all",):
        return ["all"]
    return [k for k, v in (perms or {}).items() if v == "write"] if isinstance(perms, dict) else []


def _can_write_repo(perms):
    w = _write(perms)
    return "contents" in w or "all" in w                     # write-all includes the repository


@pytest.mark.parametrize("perms,can", [({"contents": "write"}, True), ("write-all", True),
                                       ({"contents": "read", "actions": "write"}, False), ("read-all", False),
                                       ({}, False), (None, False)])
def test_repository_write_is_seen_however_it_is_written(perms, can):
    assert _can_write_repo(perms) is can


@pytest.mark.parametrize("wf", WORKFLOWS, ids=lambda p: p.name)
def test_no_workflow_gives_write_access_to_all_its_jobs(wf):
    assert _write(yaml.safe_load(wf.read_text()).get("permissions")) == []


@pytest.mark.parametrize("wf", WORKFLOWS, ids=lambda p: p.name)
def test_a_job_that_can_write_the_repo_runs_no_code_of_ours(wf):
    """contents: write only in a job that neither checks the repo out nor runs commands."""
    for name, job in yaml.safe_load(wf.read_text())["jobs"].items():
        if _can_write_repo(job.get("permissions")):
            steps = job.get("steps", [])
            assert not any("run" in s or "actions/checkout" in s.get("uses", "") for s in steps), (wf.name, name)


def _workflow(name):
    return yaml.safe_load((WORKFLOWS[0].parent / name).read_text())


def test_publishing_and_the_release_happen_for_a_tag_only():
    """publish.yml also runs, as a dry run, on pull requests that change it."""
    jobs = _workflow("publish.yml")["jobs"]
    for name in ("publish", "release"):
        assert jobs[name]["if"] == "startsWith(github.ref, 'refs/tags/v')", name
    assert "if" not in jobs["build"] and "if" not in jobs["sign"]          # the dry run builds and signs


def test_the_release_carries_each_file_and_its_signature():
    """What Scorecard's Signed-Releases looks for: a signature beside each file of a release."""
    jobs = _workflow("publish.yml")["jobs"]
    files = next(s for s in jobs["release"]["steps"] if "action-gh-release" in s.get("uses", ""))["with"]["files"]
    assert {"dist/*.tar.gz", "dist/*.whl", "dist/*.sigstore.json"} <= set(files.split())
    assert any("sigstore/gh-action-sigstore-python" in s.get("uses", "") for s in jobs["sign"]["steps"])
    assert "contents" not in (jobs["sign"].get("permissions") or {})         # signing can't write the repo


def test_a_release_pr_is_tested_on_macos():
    on = _workflow("macos-weekly.yml")[True]                                # yaml reads "on:" as True
    assert {"pyproject.toml", "CITATION.cff"} <= set(on["pull_request"]["paths"])
