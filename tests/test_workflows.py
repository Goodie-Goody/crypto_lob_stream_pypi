"""The CI workflows give each token no more than it needs (what Scorecard's Token-Permissions checks)."""
from pathlib import Path

import pytest
import yaml

WORKFLOWS = sorted((Path(__file__).resolve().parent.parent / ".github" / "workflows").glob("*.yml"))


def _write(perms):
    if perms in ("write-all",):
        return ["all"]
    return [k for k, v in (perms or {}).items() if v == "write"] if isinstance(perms, dict) else []


@pytest.mark.parametrize("wf", WORKFLOWS, ids=lambda p: p.name)
def test_no_workflow_gives_write_access_to_all_its_jobs(wf):
    assert _write(yaml.safe_load(wf.read_text()).get("permissions")) == []


@pytest.mark.parametrize("wf", WORKFLOWS, ids=lambda p: p.name)
def test_a_job_that_can_write_the_repo_runs_no_code_of_ours(wf):
    """contents: write only in a job that neither checks the repo out nor runs commands."""
    for name, job in yaml.safe_load(wf.read_text())["jobs"].items():
        if "contents" in _write(job.get("permissions")):
            steps = job.get("steps", [])
            assert not any("run" in s or "actions/checkout" in s.get("uses", "") for s in steps), (wf.name, name)
