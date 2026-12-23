"""What a plain install pulls in, on systems the Linux CI job can't see."""
try:
    import tomllib
except ImportError:                     # Python 3.10
    import tomli as tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def test_windows_installs_get_the_time_zone_database():
    """Windows has no time zone files; without tzdata, 'UTC' and 'America/New_York' can't
    be found and every features month fails."""
    extras = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["optional-dependencies"]
    for name in ("features", "export", "all"):
        assert "tzdata; sys_platform == 'win32'" in extras[name], name
    assert "tzdata==" in (ROOT / ".github" / "requirements" / "tests-windows.txt").read_text()
