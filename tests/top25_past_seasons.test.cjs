/* The Top 25 poll boards for a season that is not the current one.
 *
 * `poll_rankings` held 325 rows, all of 2026, so every past season's board
 * read "not in this export". With the AP archive back to 1936 the data is
 * there, in that season's Elo timeline file -- these drive the bridge between
 * the two shapes.
 *
 * The fetcher side is tests/test_rankings_backfill.py.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const shell = fs.readFileSync('ui/dashboard_shell.html', 'utf8');

for (const name of ['pollRelease', 'pollReleaseFromTimeline', 'top25PollBoard',
  'top25BoardsHtml', 'renderTop25Boards', 'hydrateTop25Polls', 'pollTitle']) {
  // Two declarations of one name silently replace each other here, and a test
  // that lifts BY NAME never notices which one it got.
  const found = shell.match(new RegExp('function ' + name + '\\(', 'g')) || [];
  assert.equal(found.length, 1, name + ' must be declared exactly once in the shell');
}

const lift = name => shell.match(new RegExp('function ' + name + '\\([^]*?\\n\\}'))[0];

const context = {
  esc: v => String(v).replaceAll('&', '&amp;').replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;').replaceAll('"', '&quot;'),
  pollTitle: key => (key === 'cfp' ? 'CFP Rankings' : 'AP Top 25'),
  state: { year: 1994 },
  // Each poll's first season is measured from the rows and read off the
  // manifest; these are what the real export writes.
  STATIC_MANIFEST: { poll_first: { ap: 1936, cfp: 2014 } },
  ROUTE_CONFIG: { yearsAll: [1980, 1994, 2026] },
  // 1994 is rated; 1950 is not, which is the whole point of the archive.
  DATA: { team_elo_by_year: { 1980: [{ team: 'Alabama' }], 1994: [{ team: 'Alabama' }],
                              2026: [{ team: 'Alabama' }] } },
  top25EloBoard: () => '<div class="panel board-col"><h2>Elo Top 25</h2></div>',
  top25PollBoard: (key, release) => release && release.rows && release.rows.length
    ? '<div class="panel board-col"><h2>' + context.pollTitle(key) + '</h2></div>' : ''
};
// seasonIsRated is LIFTED, not stubbed: it is the switch that decides whether
// the Elo column is drawn at all, and a stub here could not go stale with it.
vm.runInNewContext(lift('pollReleaseFromTimeline') + '\n' + lift('seasonIsRated') +
  '\n' + lift('top25BoardsHtml') +
  '\nthis.fromTimeline = pollReleaseFromTimeline; this.boards = top25BoardsHtml;', context);
const { fromTimeline, boards } = context;
const inSeason = (year, body) => {
  const was = context.state.year;
  context.state.year = year;
  try { return body(); } finally { context.state.year = was; }
};

// A timeline track as loadEloTimeline hands it over: the payload's flat arrays
// have already been unpacked against poll_row_fields, so a row is an object
// keyed {team, school, rank, d_rank, votes} and `team` indexes timeline.teams.
const row = (team, school, rank, d_rank, votes) =>
  ({ team, school, rank, d_rank, votes });
const release = (key, label, season_type, week) =>
  ({ key, label, season_type, week });
const timeline = (over = {}) => Object.assign({
  teams: [{ id: 10, name: 'Alabama' }, { id: 20, name: 'Auburn' }],
  polls: {
    ap: {
      releases: [release('r1', 'Week 1', 'regular', 1),
                 release('p1', 'Final', 'postseason', 1)],
      rows: [
        [row(0, 'Alabama', 1, null, 40), row(1, 'Auburn', 2, null, 12)],
        [row(1, 'Auburn', 1, 1, 55), row(0, 'Alabama', 2, -1, 6)]
      ]
    }
  }
}, over);
const text = html => html.replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim();

/* ---- reading a release out of a timeline ------------------------------- */

test('the board shows the LAST ballot of the season, not the first', () => {
  // CFBD restarts the week count in the postseason, so a final poll can be
  // numbered 1. The timeline already orders its releases; taking rows[0]
  // would show the preseason ballot as the season's result.
  const release = fromTimeline(timeline(), 'ap');
  assert.equal(release.season_type, 'postseason');
  // Array.from: a vm-context array is not deepEqual to a host array.
  assert.deepEqual(Array.from(release.rows[0]), [1, 20, 'Auburn', 55]);
});

test('a release is shaped exactly like the current season’s', () => {
  // DATA.polls rows are [rank, team_id, school, votes], and one renderer draws
  // both. A different order here would silently swap rank and id.
  const [rank, id, school, votes] = fromTimeline(timeline(), 'ap').rows[0];
  assert.equal(rank, 1);
  assert.equal(id, 20);
  assert.equal(school, 'Auburn');
  assert.equal(votes, 55);
});

test('first-place votes survive the trip, and a blank stays blank', () => {
  const tl = timeline();
  tl.polls.ap.rows[1] = [row(0, 'Alabama', 1, null, null)];
  assert.equal(fromTimeline(tl, 'ap').rows[0][3], null, 'the CFP poll reports none at all');
});

test('a school the database cannot place keeps its name and carries no id', () => {
  const tl = timeline();
  tl.polls.ap.rows[1] = [row(null, 'Centre College', 1, null, 3)];
  assert.deepEqual(Array.from(fromTimeline(tl, 'ap').rows[0]),
                   [1, null, 'Centre College', 3]);
});

test('a poll the season never had is null, not an empty board', () => {
  assert.equal(fromTimeline(timeline(), 'cfp'), null, 'the CFP poll begins in 2014');
  assert.equal(fromTimeline({ teams: [], polls: {} }, 'ap'), null);
  assert.equal(fromTimeline({ teams: [] }, 'ap'), null);
  assert.equal(fromTimeline({ teams: [], polls: { ap: { releases: [], rows: [] } } }, 'ap'), null);
});

/* ---- the note under the boards ----------------------------------------- */

test('a poll that did not exist yet is explained by the season it began', () => {
  // 1994 has no CFP poll because the CFP began in 2014. "Not in this export"
  // was the nearest thing the page could say before the first seasons were
  // exported, and it implies a hole in the archive where there is none.
  const tl = timeline();
  const html = boards(key => fromTimeline(tl, key), false);
  assert.match(text(html), /CFP Rankings began in 2014/);
  assert.doesNotMatch(text(html), /not in this export/);
  assert.doesNotMatch(text(html), /has not been released/);
});

test('a release the archive really lacks is still reported as a gap', () => {
  // The AP ran in 1994, so an absent AP ballot is a hole and says so --
  // the two absences must not collapse into one message.
  const html = boards(key => (key === 'ap' ? null
    : { rows: [[1, 10, 'Alabama', 40]], season_type: 'regular', week: 1 }), false);
  assert.match(text(html), /AP Top 25 for 1994 is not in this export/);
  assert.doesNotMatch(text(html), /AP Top 25 began/);
});

test('a poll missing from the current season has simply not been released', () => {
  // In a season where both polls exist, both absences are the same thing: a
  // ballot still to come. (1994 would say the CFP began in 2014, which is a
  // different statement and has its own test.)
  const html = inSeason(2026, () => boards(() => null, true));
  assert.match(text(html), /AP Top 25 and CFP Rankings have not been released for 2026/);
  assert.doesNotMatch(text(html), /began in/);
});

test('a season with every poll gets no note at all', () => {
  const both = key => ({ rows: [[1, 10, 'Alabama', 40]], season_type: 'regular', week: 1 });
  assert.doesNotMatch(text(boards(both, false)), /not in this export|not been released/);
});

test('the column count counts the boards that drew, so the widths are right', () => {
  assert.match(boards(() => null, true), /data-boards="1"/, 'the Elo board alone');
  assert.match(boards(key => fromTimeline(timeline(), key), false), /data-boards="2"/);
  const both = () => ({ rows: [[1, 10, 'A', 1]], season_type: 'regular', week: 1 });
  assert.match(boards(both, false), /data-boards="3"/);
});

test('a season the ratings do not reach gets no Elo column and is told why', () => {
  // The ratings begin in 1980 because `games` does; the AP archive runs from
  // 1936. An empty column claiming this model has no opinion would be worse
  // than no column, and the count has to match or the widths are wrong.
  const html = inSeason(1950, () => boards(key => (key === 'ap'
    ? { rows: [[1, 10, 'Alabama', 40]], season_type: 'postseason', week: 1 }
    : null), false));
  assert.match(html, /data-boards="1"/, 'the one ballot, with no Elo column beside it');
  assert.doesNotMatch(html, /Elo Top 25/);
  assert.match(text(html), /ratings begin in 1980, so 1950 shows the ballots alone/);
  // And the rated season beside it is unchanged.
  assert.match(boards(key => fromTimeline(timeline(), key), false), /Elo Top 25/);
});

/* ---- what the page does while it waits --------------------------------- */

test('the Elo board draws at once and the ballots fill in after', () => {
  // A reader who asked for 1994 should not watch three empty columns while a
  // timeline file loads.
  const render = lift('renderTop25Boards');
  assert.match(render, /top25-polls/);
  assert.match(render, /top25EloBoard\(\)/,
    'the Elo board must be in the mount, not only in the hydrate');
});

test('a timeline that will not load leaves the Elo board standing', () => {
  const hydrate = lift('hydrateTop25Polls');
  assert.match(hydrate, /\.catch/);
  assert.match(hydrate, /top25EloBoard\(\)/,
    'the ballots are unknown; the Elo board is not');
  assert.match(hydrate, /version !== renderVersion/,
    'and a stale load must not overwrite the season now on screen');
});
