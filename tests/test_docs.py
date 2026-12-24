"""Links between the README and docs/ must lead somewhere."""
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
REPO = "https://github.com/Goodie-Goody/crypto-lob-stream"
PAGES = [ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md"))]


def prose(page):
    return re.sub(r"^```.*?^```", "", page.read_text(encoding="utf-8"), flags=re.S | re.M)


def anchors(page):
    """Heading anchors the way GitHub makes them."""
    heads = re.findall(r"^#+ (.+)$", prose(page), flags=re.M)
    return {re.sub(r"[^\w\- ]", "", h.lower()).replace(" ", "-") for h in heads}


def target(page, link):
    """(file, anchor) for a link inside this repository, None for any other."""
    path, _, anchor = link.partition("#")
    if path == REPO:
        return ROOT / "README.md", "" if anchor == "readme" else anchor
    if path.startswith(f"{REPO}/blob/main/"):
        return ROOT / path.removeprefix(f"{REPO}/blob/main/"), anchor
    if "://" in path:
        return None
    return (page.parent / path if path else page), anchor


@pytest.mark.parametrize("page", PAGES, ids=lambda p: p.name)
def test_links_lead_somewhere(page):
    for link in re.findall(r"\]\(([^)\s]+)\)", prose(page)):
        t = target(page, link)
        if t is None:
            continue
        file, anchor = t
        assert file.exists(), f"{page.name}: {link}"
        assert not anchor or anchor in anchors(file), f"{page.name}: {link}"


def test_readme_links_work_on_pypi():
    """PyPI shows the README on its own, so a relative link there is a dead one."""
    links = re.findall(r"\]\(([^)\s]+)\)", prose(ROOT / "README.md"))
    assert [x for x in links if "://" not in x and x != "LICENSE"] == []


def test_sections_older_releases_point_to():
    """reconstruct() prints a link to this README section, in every version already installed."""
    from crypto_lob_stream.reconstruct import DOCS_URL
    readme = anchors(ROOT / "README.md")
    assert "lob-reconstruction" in readme            # written out: releases up to 0.12.2 can't be changed
    assert DOCS_URL.partition("#")[2] in readme


def test_the_old_repository_name_is_gone():
    """The repository was renamed to match PyPI and Hugging Face (#76)."""
    old = "Goodie-Goody/" + "crypto_lob_stream_pypi"
    files = [p for p in ROOT.rglob("*") if p.is_file() and p.suffix in {".md", ".py", ".toml", ".cff", ".yml", ".yaml", ".txt"}
             and not {".git", ".venv", "build", "dist"} & set(p.relative_to(ROOT).parts)]
    assert [str(p.relative_to(ROOT)) for p in files if old in p.read_text(encoding="utf-8", errors="ignore")] == []
