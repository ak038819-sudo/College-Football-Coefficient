"""The deploy checks must not name a feature that no longer exists.

PR #282 deleted `renderModernRadar`. Three workflows still required it of the
dashboard: the production render check in `ci-and-deploy.yml`, which raises,
and the two published-page greps. The published-page ones even went GREEN for
three merges afterwards, because the live site still carried the old code --
they were passing on a stale deploy and would only go red once the deploy was
correct. Nothing in the suite noticed, because nothing tied a marker in a
workflow to the page it is a marker of.

So: every literal a workflow demands of the dashboard is held to the dashboard.
"""
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / '.github' / 'workflows'
DASHBOARD = ROOT / 'ui' / 'dashboard.html'
CHECKER = ROOT / 'scripts' / 'check_published_dashboard.py'

# `for marker in ('a', 'b'):` inside a workflow's inline Python.
MARKER_TUPLE = re.compile(r'for marker in \(([^)]*)\)', re.S)
# `grep -q 'needle' /tmp/....html` or against a committed .html path.
GREP_HTML = re.compile(r"""grep -q (['"])(.+?)\1 \S*\.html""")
STRING = re.compile(r"""(['"])(.+?)\1""", re.S)


def workflow_files():
    return sorted(WORKFLOWS.glob('*.yml'))


def dashboard_markers():
    """(workflow name, marker) for every literal demanded of the dashboard."""
    found = []
    for path in workflow_files():
        text = path.read_text(encoding='utf-8')
        for tuple_body in MARKER_TUPLE.findall(text):
            for _, marker in STRING.findall(tuple_body):
                found.append((path.name, marker))
        for _, marker in GREP_HTML.findall(text):
            found.append((path.name, marker))
    return found


def test_the_scan_finds_the_markers_it_is_meant_to_guard():
    # Without this the test below passes by finding nothing, which is exactly
    # how the deleted radar survived in three workflows.
    found = dashboard_markers()
    assert len(found) >= 3, f'only found {found}; did the checks move?'
    assert any(m == 'team-modern.css?v=' for _, m in found), found


def test_every_marker_a_workflow_demands_is_in_the_built_dashboard():
    html = DASHBOARD.read_text(encoding='utf-8')
    missing = sorted({(wf, m) for wf, m in dashboard_markers() if m not in html})
    assert not missing, (
        'a deploy check requires something the dashboard does not contain, so it '
        'can never pass: ' + ', '.join(f'{wf} wants {m!r}' for wf, m in missing))


def test_no_workflow_still_looks_for_the_deleted_radar():
    # Named outright, because this is the one that got through.
    for path in workflow_files():
        text = path.read_text(encoding='utf-8')
        for line in text.splitlines():
            if 'renderModernRadar' in line:
                assert line.lstrip().startswith('#'), (
                    f'{path.name} still checks for renderModernRadar: {line.strip()}')


# ---- the two ways a workflow can call the checker and still be broken -----


def logical_commands(text, needle):
    """Each invocation of `needle`, with backslash continuations joined up."""
    lines = text.splitlines()
    out = []
    for i, line in enumerate(lines):
        if needle not in line:
            continue
        # Walk back over the continuations that lead into this line, so an
        # invocation split across three lines is judged as one command.
        start = i
        while start > 0 and lines[start - 1].rstrip().endswith('\\'):
            start -= 1
        end = i
        while lines[end].rstrip().endswith('\\') and end + 1 < len(lines):
            end += 1
        joined = ' '.join(l.strip().rstrip('\\').strip() for l in lines[start:end + 1])
        if joined not in out:
            out.append(joined)
    return out


def test_every_job_running_repo_files_checks_the_repository_out():
    # `refresh-pages-publication.yml`'s publish job had NO checkout: it only
    # called the Pages API, so the moment its check became a repo script the
    # script was not there and the workflow would have failed on every
    # attempt while Pages was serving the right page.
    import yaml
    needs_repo = re.compile(
        r'(scripts/|src/|tests/|ui/[a-z_]+\.(html|js|css)|build_dashboard\.py|pytest|npm )')
    offenders = []
    for path in workflow_files():
        doc = yaml.safe_load(path.read_text(encoding='utf-8')) or {}
        for name, job in (doc.get('jobs') or {}).items():
            steps = job.get('steps') or []
            if any('actions/checkout' in str(s.get('uses', '')) for s in steps):
                continue
            if any(needs_repo.search(str(s.get('run', ''))) for s in steps):
                offenders.append(f'{path.name}:{name}')
    assert not offenders, (
        'these jobs run files from the repository without checking it out: '
        + ', '.join(offenders))


def test_the_checker_is_never_called_bare_inside_a_retry_loop():
    # The default shell is `bash -e {0}`, and `set -uo pipefail` does NOT turn
    # errexit off. A bare non-zero exit ends the whole step, so the first
    # attempt would be the only attempt. The call has to be a condition or
    # capture its status.
    seen = 0
    for path in workflow_files():
        text = path.read_text(encoding='utf-8')
        for command in logical_commands(text, 'check_published_dashboard.py'):
            if command.lstrip().startswith('#'):
                continue
            seen += 1
            guarded = (command.lstrip().startswith('if ')
                       or '||' in command
                       or command.lstrip().startswith('run:'))
            assert guarded, (
                f'{path.name} calls the checker bare under errexit, so a '
                f'retry loop would stop at the first attempt: {command}')
    assert seen >= 2, f'only found {seen} invocations; did the checks move?'


# ---- the replacement check itself ----------------------------------------

STAMPED = ('<link rel="stylesheet" href="site_shell.css?v=aaaaaaaaaaaa">'
           '<link rel="stylesheet" href="team-modern.css?v=bbbbbbbbbbbb">')


def run_checker(tmp_path, committed, published=STAMPED, write_published=True):
    c = tmp_path / 'committed.html'
    c.write_text(committed, encoding='utf-8')
    p = tmp_path / 'published.html'
    if write_published:
        p.write_text(published, encoding='utf-8')
    proc = subprocess.run(
        [sys.executable, '-I', str(CHECKER), '--committed', str(c), '--published', str(p)],
        capture_output=True, text=True)
    return proc.returncode, proc.stdout


def test_a_published_page_with_the_same_stamps_passes(tmp_path):
    code, out = run_checker(tmp_path, STAMPED)
    assert code == 0, out
    assert 'OK' in out


def test_a_stale_stamp_fails(tmp_path):
    # One stylesheet changed, so its hash changed: the live page is older.
    stale = STAMPED.replace('bbbbbbbbbbbb', 'cccccccccccc')
    code, out = run_checker(tmp_path, STAMPED, published=stale)
    assert code == 1, out
    assert 'MISSING' in out and 'team-modern.css?v=bbbbbbbbbbbb' in out


def test_a_page_that_was_never_fetched_is_retryable_not_a_failure(tmp_path):
    # Exit 2, so the workflow keeps retrying rather than calling the deploy
    # wrong because one curl timed out.
    code, out = run_checker(tmp_path, STAMPED, write_published=False)
    assert code == 2, out
    empty = run_checker(tmp_path, STAMPED, published='')
    assert empty[0] == 2, empty[1]


def test_a_committed_page_with_no_stamps_fails_rather_than_passing_vacuously(tmp_path):
    # "every one of zero markers is present" is the trap this whole file is
    # about, so the checker must refuse an unstamped build outright.
    code, out = run_checker(tmp_path, '<html>no stylesheets here</html>')
    assert code == 1, out
    assert 'no stamped stylesheet' in out


def test_the_real_dashboard_is_stamped(tmp_path):
    html = DASHBOARD.read_text(encoding='utf-8')
    stamps = re.findall(r'href="([A-Za-z0-9_.-]+\.css\?v=[0-9a-f]{6,})"', html)
    assert len(set(stamps)) >= 3, f'the built dashboard carries only {stamps}'


if __name__ == '__main__':
    raise SystemExit(pytest.main([__file__]))
