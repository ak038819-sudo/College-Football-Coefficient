"""The built page must be written whole, and must be the same bytes every time.

Two faults, both of which showed up as "flaky tests on main" and neither of
which was flaky:

* **A torn read.** Six test files run `build_dashboard.py --reuse-exports` at
  module load while nine read `ui/dashboard.html`, and `node --test` runs
  files in PARALLEL. A reader caught the file mid-write: two different
  unrelated tests failed on two consecutive runs and each passed alone.
  Flagged 2026-12-12, unfixed until now.
* **A dict in filesystem order.** `SCOUTING_VERSIONS` was built from
  `glob`, so `ui/dashboard.html` -- which is COMMITTED -- came out with its
  keys in a different order on a different machine and churned by a line.
"""
from __future__ import annotations

import importlib.util
import os
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("build_dashboard", ROOT / "build_dashboard.py")
build = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(build)

SENTINEL = "<!-- the page a reader was already being served -->\n"


@pytest.fixture
def built(tmp_path, monkeypatch):
    """Run the real build with its output pointed at a scratch directory."""
    monkeypatch.chdir(ROOT)
    out = tmp_path / "dashboard.html"
    out.write_text(SENTINEL, encoding="utf-8")
    monkeypatch.setattr(build, "OUT_PATH", out)
    return out


def test_the_page_is_never_half_written(built, monkeypatch):
    seen = []
    real_replace = os.replace

    def watched(src, dst):
        # AT THE MOMENT OF THE RENAME the destination must still hold the
        # whole previous page. Opening it for writing first would have
        # truncated it, and that is the window a reader fell into.
        seen.append((Path(src), Path(dst)))
        assert Path(dst).read_text(encoding="utf-8") == SENTINEL, (
            "the destination was already written to before the rename")
        real_replace(src, dst)

    monkeypatch.setattr(build.os, "replace", watched)
    build.render_from_exports()

    assert len(seen) == 1, "the page must be put in place by exactly one rename"
    source, destination = seen[0]
    assert source.parent == destination.parent, (
        "the scratch file must sit beside the destination: a rename is only "
        "atomic within one filesystem, and /tmp is often another one")
    page = built.read_text(encoding="utf-8")
    assert page != SENTINEL and len(page) > 100_000
    assert not list(built.parent.glob("*.tmp")), "the scratch file must be gone"


def test_building_twice_gives_the_same_bytes(built):
    build.render_from_exports()
    first = built.read_bytes()
    build.render_from_exports()
    assert built.read_bytes() == first, (
        "ui/dashboard.html is committed, so a build that is not reproducible "
        "shows up as a diff nobody made")


def test_the_scouting_versions_are_in_a_fixed_order(built):
    build.render_from_exports()
    found = re.search(r"const SCOUTING_VERSIONS = (\{[^}]*\});",
                      built.read_text(encoding="utf-8"))
    assert found, "the page must declare the scouting versions"
    keys = re.findall(r'"(\d+)":', found.group(1))
    assert len(keys) >= 2, f"only {keys} to order"
    assert keys == sorted(keys), (
        f"glob order leaked into the committed page: {keys}")
