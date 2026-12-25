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
    assert "if" not in jobs["build"]                                       # the dry run builds and signs


def test_nothing_reaches_pypi_until_it_is_signed():
    """A signing failure must stop the release before PyPI, not after it."""
    needs = _workflow("publish.yml")["jobs"]["publish"]["needs"]
    assert {"build", "sign"} <= set([needs] if isinstance(needs, str) else needs)


def test_a_pull_request_from_a_fork_is_not_signed():
    """A fork's pull request gets no identity token, and Sigstore would wait for a browser."""
    cond = _workflow("publish.yml")["jobs"]["sign"]["if"]
    assert "github.event_name != 'pull_request'" in cond
    assert "github.event.pull_request.head.repo.full_name == github.repository" in cond


def test_the_release_carries_each_file_and_its_signature():
    """What Scorecard's Signed-Releases looks for: a signature beside each file of a release."""
    jobs = _workflow("publish.yml")["jobs"]
    files = next(s for s in jobs["release"]["steps"] if "action-gh-release" in s.get("uses", ""))["with"]["files"]
    assert {"dist/*.tar.gz", "dist/*.whl", "dist/*.sigstore.json"} <= set(files.split())
    sign = next(s for s in jobs["sign"]["steps"] if "sigstore/gh-action-sigstore-python" in s.get("uses", ""))
    assert {"./dist/*.tar.gz", "./dist/*.whl"} <= set(sign["with"]["inputs"].split())   # both, not one
    assert not _can_write_repo(jobs["sign"].get("permissions"))           # signing can't write the repo


def test_a_release_pr_is_tested_on_macos():
    wf = _workflow("macos-weekly.yml")
    paths = wf[True]["pull_request"]["paths"]                              # yaml reads "on:" as True
    assert {"pyproject.toml", "CITATION.cff"} <= set(paths)
    assert not any(p.startswith("!") for p in paths), paths               # nothing taken back out
    runners = [j["runs-on"] for j in wf["jobs"].values()
               if any("pytest" in str(s.get("run", "")) for s in j.get("steps", []))]
    assert runners and all(str(r).startswith("macos") for r in runners), runners


def test_scorecard_can_be_run_by_hand():
    """A release is a tag, not a push to main, so Scorecard wouldn't see it until the next merge or Monday."""
    assert "workflow_dispatch" in _workflow("scorecard.yml")[True]           # yaml reads "on:" as True
