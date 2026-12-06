# Statistical norms from player season totals

Scoring Crown and Architect are the only two GM norms that read a
statistic. Until now they read it off the official NBA Guide's printed
tables, and fourteen of the eighty seasons never parsed: three scoring
boards and eleven assists boards. An unresolved season is not a negative
result. It leaves every player in it undecided, so a norm that turns on
one of those seasons could not be ruled on either way.

This run computes the ranks from player season totals instead.

| | NBA Guide tables | Season totals |
| --- | ---: | ---: |
| Scoring seasons resolved | 77 of 80 | **80 of 80** |
| Assists seasons resolved | 69 of 80 | **80 of 80** |
| Leaderboard rows unresolved by identity | some seasons partial | **0** |
| Scoring Crown recipients | 15 | 15 |
| Architect recipients | 13 | **15** |

**Lenny Wilkens and Trae Young** reach Architect, and nobody loses a
norm. Neither reaches three norms, so the provisional three-norm field
stays at **17**: the gain is coverage and two norms, not a larger roster.

## The era rule is measured

Neither title was awarded by average before 1969-70, and from 1969-70 the
league requires 70 games or 1,400 points (400 assists) of a qualifying
player, scaled to the schedule in the seasons that were cut short.
Applied that way these totals return **every one of the 160 champions the
Guide published** — see [the agreement check](statistical_champion_agreement.csv).

Three of the 160 are spelled differently by the two sources, and all
three resolve to the same man through the reviewed crosswalk: the Guide's
*Nate Archibald* is the roster's *Tiny Archibald* (1972-73, both titles),
and *Michael Ray Richardson* is *Micheal Ray Richardson* (1979-80
assists). The run itself proves that, because a season whose computed
leader is not the champion's own identity is quarantined, and none was.

The rule was not assumed before it was tested. Without the qualifying
minimum, 1982-83 scoring goes to Adrian Dantley on eleven games and
1975-76 assists to Kevin Porter on nineteen; with it, both return the
published champion.

**One published figure is wrong, and it is the Guide's.** The reviewed
champions file records Isiah Thomas at 13.98 assists in 1984-85. He had
1,123 assists in 81 games, which is 13.86, and 13.9 is what the league's
own record book prints. The identity and the title are not in doubt; the
figure is a PDF extraction artifact in the existing evidence.

## Two sources, and the overlap is compared

Seasons through 2021-22 come from a pinned archive of the Basketball
Reference season totals, committed under `data/nba/gm` with its upstream
URL, commit and digests. Seasons from 2022-23 come from Elocast's own
committed NBA people export, which needs no new source at all.

They overlap over the twenty-one seasons from 2001-02, and an overlap
that is never compared is not corroboration.
[The comparison](season_totals_source_overlap.csv) finds **1,407 scoring
and 1,452 assists player-seasons where the two disagree** — the export's
box-score coverage is thinner, and 2005-06 alone accounts for 218 of them
— and **every one of the 42 ranked boards identical**. The disagreement
is real and it is in the tail, not in the places a norm reads. The
archive is still what the overlapping seasons are taken from.

## What this run does not settle

It carries no official NBA.com award snapshot and no MVP ballots, because
neither host can be reached from the build. Sovereign, Bastion and
Consensus are therefore weaker here than in the
[leaderboard baseline](../leaderboards/README.md) — 16, 27 and 38 against
20, 26 and 38 — and this run's own `research_gm` of 11 is not comparable
to that baseline's 17. **Only Scoring Crown and Architect are comparable,
and they are the only two norms this change touches.** The 17 above is
the baseline's norms with these two swapped in.

The impact norms (Ascendancy, Standard, Conqueror, Complete Player) read
rankings, not totals, and are untouched. Conqueror and the Extraordinary
Achievement benchmark remain flagged for calibration review.

## Reproduce

```sh
mkdir -p /tmp/elocast-gm
awards=https://raw.githubusercontent.com/jsierrahoopshype/nba-player-data/c8681d1dbc35cb4b00bb4bbda1d7172f7779d3ad/awards.json
roster=https://raw.githubusercontent.com/swar/nba_api/master/src/nba_api/stats/library/data.py
curl -fsSL "$awards" -o /tmp/elocast-gm/awards.json
curl -fsSL "$roster" -o /tmp/elocast-gm/roster.py

python -m scripts.backtest_nba_gm \
  --people-export ui/data/nba/people --identity-version "$(git rev-parse --short HEAD)" \
  --awards /tmp/elocast-gm/awards.json --awards-source "$awards" \
  --nba-roster /tmp/elocast-gm/roster.py \
  --reviewed-aliases data/nba/gm/reviewed_aliases.csv \
  --season-totals data/nba/gm/player_season_totals.csv \
  --season-totals-from-export ui/data/nba/people \
  --published-champions reports/nba_titles/expanded/statistical_champions.csv \
  --through 2026 --output /tmp/elocast-gm/out \
  --research-db /tmp/elocast-gm/research.sqlite
```

The roster file is pinned by digest rather than by commit, and the run
records it: `nba_roster_sha256` in
[the summary](gm_backtest.json)'s `source` is
`656d716226ad3a9a466698298a2c8f44d762a09e0d7b8faf62af0109fd959502`.

## Evidence

- [Run summary and source digests](gm_backtest.json)
- [Champion agreement against the Guide](statistical_champion_agreement.csv)
- [Season coverage](statistical_leaderboard_coverage.csv)
- [Computed champions](statistical_champions.csv) and [ranked boards](statistical_leaderboards.csv)
- [Two-source overlap](season_totals_source_overlap.csv)
- [Norm recipients](norm_recipients.csv) and [norm overlap](norm_overlap.csv)
