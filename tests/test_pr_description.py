"""The required check on pull request descriptions (.github/scripts/check_pr_description.py)."""
import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("check_pr", ROOT / ".github" / "scripts" / "check_pr_description.py")
check_pr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check_pr)

TEMPLATE = (ROOT / ".github" / "pull_request_template.md").read_text()
GOOD = TEMPLATE.replace("## What and why\n", "## What and why\n\nRuns the tests on Windows too, which found two bugs.\n", 1) \
               .replace("- [ ] Tests", "- [x] Tests").replace("- [ ] `crypto", "- [x] `crypto") \
               .replace("- [ ] The README", "- [x] The README").replace("- [ ] Output", "- [x] Output") \
               .replace("- [ ] No tokens", "- [x] No tokens").replace("- [ ] For a release", "- [ ] n/a, not a release. For a release")


def test_a_filled_in_description_passes():
    assert check_pr.problems(GOOD) == []


def test_the_template_as_it_comes_fails():
    found = check_pr.problems(TEMPLATE)
    assert any("What and why" in p for p in found) and any("unticked" in p.lower() for p in found)


def test_an_empty_or_missing_description_fails():
    assert check_pr.problems("") and check_pr.problems(None)


def test_a_removed_checklist_item_fails():
    assert any("missing" in p for p in check_pr.problems(GOOD.replace("- [x] No tokens, keys or private data\n", "")))


def test_an_unticked_box_needs_na_and_a_reason():
    bad = GOOD.replace("- [x] Output", "- [ ] Output")
    assert any("unticked" in p.lower() for p in check_pr.problems(bad))
    assert check_pr.problems(GOOD.replace("- [x] Output", "- [ ] n/a, no output changes. Output")) == []
    assert check_pr.problems(GOOD.replace("- [x] Output columns, units and file names are unchanged, or the changelog says how they changed",
                                          "- [ ] Output columns: n/a")) != []                    # n/a needs a reason
    assert check_pr.problems(GOOD.replace("- [ ] n/a, not a release. For a release", "- [ ] For a release: n/a, not a release")) == []


def test_a_one_word_what_and_why_fails():
    bad = GOOD.replace("Runs the tests on Windows too, which found two bugs.", "fixes")
    assert any("What and why" in p for p in check_pr.problems(bad))


@pytest.mark.parametrize("who,ok", [("dependabot[bot]", True), ("Goodie-Goody", False)])
def test_dependabot_is_exempt(tmp_path, monkeypatch, who, ok):
    event = tmp_path / "event.json"
    event.write_text(json.dumps({"pull_request": {"body": "", "user": {"login": who}}}))
    monkeypatch.setenv("GITHUB_EVENT_PATH", str(event))
    assert (check_pr.main() == 0) is ok
