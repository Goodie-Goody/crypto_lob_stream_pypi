"""Fail a pull request whose description doesn't follow .github/pull_request_template.md:
it must close an issue (every change goes issue, pull request, merge), 'What and why' must say something, every checklist item must be there, and each box is
ticked or says 'n/a' and a reason. Reads the description from the event file, never
from the command line: it is text anyone opening a pull request can write."""
import json
import os
import re
import sys
from pathlib import Path

TEMPLATE = Path(__file__).resolve().parents[1] / "pull_request_template.md"
EXEMPT = {"dependabot[bot]"}                  # can't fill in a template
MIN_WHY = 30                                  # characters: more than "fixes stuff"
LINKED = re.compile(r"\b(close[sd]?|fix(e[sd])?|resolve[sd]?):?\s+([\w.-]+/[\w.-]+)?#\d+\b", re.I)   # as GitHub reads them


def _items(text):
    """The checklist items of the template, by their first few words."""
    out = []
    for line in text.splitlines():
        m = re.match(r"\s*- \[[ xX]\] (.+)", line)
        if m:
            out.append(" ".join(m.group(1).split()[:3]))
    return out


def _section(body, name):
    m = re.search(rf"^##\s*{re.escape(name)}\s*$(.*?)(?=^##\s|\Z)", body, re.M | re.S)
    return m.group(1) if m else None


def problems(body):
    body = (body or "").replace("\r\n", "\n")
    found = []
    if not LINKED.search(re.sub(r"<!--.*?-->", "", body, flags=re.S)):
        found.append("No linked issue: add 'Closes #N' for the issue this pull request settles (open one first).")
    why = _section(body, "What and why")
    why_text = re.sub(r"<!--.*?-->", "", why or "", flags=re.S).strip()
    if len(why_text) < MIN_WHY:
        found.append("'What and why' is missing or too short: say what changes and why.")
    checked = _section(body, "Checked")
    if checked is None:
        return found + ["The 'Checked' list is missing: copy it from the template."]
    checked = re.sub(r"<!--.*?-->", "", checked, flags=re.S)
    lines = [ln.strip() for ln in checked.splitlines() if re.match(r"\s*- \[[ xX]\] ", ln)]
    for item in _items(TEMPLATE.read_text()):
        hits = [ln for ln in lines if item in ln]
        if not hits:
            found.append(f"Checklist item missing: '{item} ...'.")
            continue
        for ln in hits:
            if ln.startswith(("- [x]", "- [X]")):
                continue
            if not re.search(r"\bn/a\b[\s,.:;-]+\S.{4,}", ln, re.I):            # n/a, then a reason
                found.append(f"Unticked: '{item} ...'. Tick it, or write 'n/a' and a reason.")
    return found


def main():
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    pr = event.get("pull_request") or {}
    if (pr.get("user") or {}).get("login") in EXEMPT:
        print("Exempt author: not checked.")
        return 0
    found = problems(pr.get("body"))
    for p in found:
        print(f"::error::{p}")
    if not found:
        print("The description follows the template.")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
