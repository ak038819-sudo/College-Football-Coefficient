#!/usr/bin/env python3
"""Is the dashboard GitHub Pages is serving the one this commit built?

The verifier used to answer that by grepping the published page for the name
of a feature -- `renderModernRadar`. That is a trap, and it sprang: the radar
was deleted in PR #282, so the condition could never be met again, and the
three merges between the deletion and the deploy catching up PASSED only
because the live page still carried the old code. A check that goes green on
a stale deploy and red on a current one is worse than no check.

So compare something that is regenerated on every build instead: the stamped
stylesheet links. `build_dashboard.py` writes `<name>.css?v=<sha256[:12]>` for
each sheet, so the set of stamps in a page is a fingerprint of the stylesheets
it was built from. If the published page carries every stamp the committed one
does, Pages is serving this commit's CSS. Nothing here names a feature, so
deleting one cannot break it.

Exit 0 when the published page is current, 1 when it is not, 2 when it could
not be read at all (a failed fetch, so the caller can keep retrying).
"""
import argparse
import re
import sys
from pathlib import Path

# The stamp build_dashboard.py writes: a stylesheet href carrying its own hash.
STAMP = re.compile(r'href="([A-Za-z0-9_.-]+\.css\?v=[0-9a-f]{6,})"')


def stamps(html):
    """Every stamped stylesheet link in a page, in order, without duplicates."""
    seen = []
    for href in STAMP.findall(html):
        if href not in seen:
            seen.append(href)
    return seen


def compare(committed, published):
    """(ok, report lines). ok is False when a stamp is missing or absent."""
    want = stamps(committed)
    have = set(stamps(published))
    lines = ['committed stamps: %d' % len(want), 'published stamps: %d' % len(have)]
    if not want:
        # A dashboard with no stamped stylesheet is a build that went wrong, and
        # "every one of zero stamps is present" would wave it through.
        lines.append('FAIL the committed page carries no stamped stylesheet at all')
        return False, lines
    missing = [href for href in want if href not in have]
    for href in want:
        lines.append(('  ok      ' if href in have else '  MISSING ') + href)
    if missing:
        lines.append('FAIL %d of %d stamps are not on the published page'
                     % (len(missing), len(want)))
        return False, lines
    lines.append('OK every stamped stylesheet on the committed page is published')
    return True, lines


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--committed', default='ui/dashboard.html')
    ap.add_argument('--published', required=True)
    args = ap.parse_args(argv)

    committed = Path(args.committed)
    published = Path(args.published)
    if not committed.exists():
        print('cannot read the committed dashboard: %s' % committed)
        return 2
    # An empty file is what a failed curl leaves behind, which is a fetch that
    # has not happened yet rather than a deploy that is wrong.
    if not published.exists() or not published.stat().st_size:
        print('the published dashboard was not fetched: %s' % published)
        return 2

    ok, lines = compare(committed.read_text(encoding='utf-8', errors='replace'),
                        published.read_text(encoding='utf-8', errors='replace'))
    print('\n'.join(lines))
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
