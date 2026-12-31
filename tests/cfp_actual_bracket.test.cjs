// The REAL bracket on Playoff > Bracket: the playoff as it was played, drawn
// from src/coefficients/real_cfp_bracket.py's payload.
//
// These drive the page's own functions in a vm with the real helpers, because
// this project has repeatedly shipped tests that read the shell's source text
// and passed while the page was broken. What is worth holding here is what a
// reader would notice: the right teams in the right slots, the winner of a
// finished game marked as the winner, the bowl's own mark on a bowl game, and
// no seed printed for a season whose seeds could not be verified.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const SHELL = path.join(__dirname, '..', 'ui', 'dashboard_shell.html');
const shell = fs.readFileSync(SHELL, 'utf8');

function sourceOf(name) {
  const match = shell.match(new RegExp(`function ${name}\\([^)]*\\) \\{[\\s\\S]*?\\n\\}`));
  assert.ok(match, `missing ${name}`);
  return match[0];
}

const TEAMS = ['Alpha', 'Bravo', 'Charlie', 'Delta', 'Echo', 'Foxtrot', 'Golf', 'Hotel',
               'India', 'Juliett', 'Kilo', 'Lima'];

function pageContext() {
  const ctx = {
    state: { year: 2026 },
    DATED_LOGOS: Object.fromEntries(TEAMS.map(t => [t, [{ start: 2000, end: null,
      src: 'assets/logos/' + t + '.png', darkSrc: 'assets/logos/' + t + '-dark.png' }]])),
    DATED_CONFERENCE_LOGOS: {},
    TEAM_BRAND_COLORS: Object.fromEntries(TEAMS.map((t, i) => [t, i % 2 ? '#aa0000' : '#0000bb'])),
    TEAMS: TEAMS.map((name, i) => ({ id: i + 1, name, slug: name.toLowerCase() })),
    DATA: {
      team_records_by_year: Object.fromEntries(TEAMS.map((_, i) => [i + 1, [11, 1, 0]])),
      non_fbs_records_by_year: {},
      // One bowl, on one game: the quarterfinal. The page must never infer a
      // bowl from a venue, so nothing else here carries one.
      bowls: { marks: { fiesta: { name: 'Vrbo Fiesta Bowl', short: 'Fiesta Bowl',
                                  src: 'assets/bowls/fiesta.png?v=abc1234567' } },
               games: { 902: 'fiesta' } },
    },
    CfbNavigation: require('../ui/navigation.js'),
  };
  ctx.DATA.team_records_by_year = { 2026: ctx.DATA.team_records_by_year };
  vm.createContext(ctx);
  vm.runInContext(
    'const TEAM_BY_NAME = new Map(TEAMS.map(t => [t.name, t]));\n' +
    'const BOWLS = DATA.bowls;\n' +
    [sourceOf('esc'), sourceOf('teamHref'), sourceOf('teamAnchor'), sourceOf('teamLink'),
     sourceOf('eloValue'), sourceOf('pickDatedLogoEntry'), sourceOf('logoMarkup'),
     sourceOf('seasonRecord'), sourceOf('hashHue'), sourceOf('initials'), sourceOf('probPct'),
     sourceOf('winProbability'), sourceOf('fmtDate'), sourceOf('fmtGameDate'),
     sourceOf('bowlFor'), sourceOf('bowlMarkImg'), sourceOf('bowlTag'),
     sourceOf('actualRound'), sourceOf('actualFeeder'), sourceOf('actualBracketRows'),
     sourceOf('actualTeamRow'), sourceOf('actualSlotHtml'), sourceOf('renderActualBracketTree'),
     sourceOf('actualGameCard')].join('\n') +
    '\nconst MONTHS = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];' +
    '\nthis.api = { tree: renderActualBracketTree, card: actualGameCard, rows: actualBracketRows };',
    ctx);
  return ctx.api;
}

const QUARTERFINALS = [{ bye_seed: 1, pair: [8, 9] }, { bye_seed: 4, pair: [5, 12] },
                       { bye_seed: 2, pair: [7, 10] }, { bye_seed: 3, pair: [6, 11] }];
const SIM_META = { n_sims: 10000, model: 'elo', scale: 400, home_field: 50 };

function game(extra) {
  return Object.assign({
    game_id: 900, date: '2026-12-19', kickoff_utc: null,
    home: 'Echo', away: 'India', home_seed: 5, away_seed: 12,
    home_conf: 'Big Conf', away_conf: 'Small Conf', home_rating: 1800, away_rating: 1700,
    home_score: null, away_score: null, winner: null, completed: false,
    neutral_site: false, venue: 'Home Field', notes: '', label: 'First Round',
  }, extra);
}

// A 12-team bracket with the first round played and the quarterfinals to come:
// the shape of a season in progress, which is what the site shows most of the
// time a reader looks at it.
function bracket() {
  const hosts = { 5: 'Echo', 6: 'Foxtrot', 7: 'Golf', 8: 'Hotel' };
  const visitors = { 12: 'India', 11: 'Juliett', 10: 'Kilo', 9: 'Lima' };
  const byes = { 1: 'Alpha', 2: 'Bravo', 3: 'Charlie', 4: 'Delta' };
  const first = [[5, 12], [6, 11], [7, 10], [8, 9]].map(([hi, lo], i) => game({
    game_id: 800 + i, home: hosts[hi], away: visitors[lo], home_seed: hi, away_seed: lo,
    home_score: 30, away_score: 20, winner: hosts[hi], completed: true,
  }));
  const quarters = QUARTERFINALS.map((q, i) => game({
    game_id: 900 + i, date: '2027-01-01', home: byes[q.bye_seed], away: hosts[q.pair[0]],
    home_seed: q.bye_seed, away_seed: q.pair[0], neutral_site: true,
    venue: 'Neutral Dome', label: 'Quarterfinals', home_rating: 1900, away_rating: 1800,
  }));
  return {
    season: 2026, source: 'provider', field_size: 12, seeding: 'verified', seed_notes: [],
    seeds: Object.entries(Object.assign({}, byes, hosts, visitors))
      .map(([seed, team]) => ({ seed: Number(seed), team, conference: 'Big Conf' })),
    rounds: [
      { round: 'first_round', label: 'First Round', expected: 4, games: first },
      { round: 'quarterfinal', label: 'Quarterfinals', expected: 4, games: quarters },
      { round: 'semifinal', label: 'Semifinals', expected: 2, games: [] },
      { round: 'championship', label: 'National Championship', expected: 1, games: [] },
    ],
    champion: null, games_played: 4, games_total: 8,
  };
}

const api = pageContext();
const textOf = html => html.replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim();

test('the tree draws the real bracket in the format\'s own order', () => {
  const html = api.tree(bracket(), QUARTERFINALS);
  // Row order is the format's: the 8/9 game above the 5/12, 7/10, 6/11 games,
  // so seeds 1 and 2 can only meet in the final. Checked as positions in the
  // rendered markup, not as a property of the input.
  const order = ['Hotel', 'Echo', 'Golf', 'Foxtrot'].map(t => html.indexOf('>' + t + '<'));
  assert.deepEqual(order.slice().sort((a, b) => a - b), order,
    'the first-round games are not in bracket order');
  // Four rows, four first-round games, four quarterfinals, two semifinal slots.
  assert.match(html, /--bracket-rows:4/);
  assert.equal((html.match(/class="bslot fr-matchup final"/g) || []).length, 4);
  assert.equal((html.match(/Semifinal TBD/g) || []).length, 2);
  assert.equal((html.match(/Championship TBD/g) || []).length, 1);
});

test('a finished game marks its winner and its loser', () => {
  const html = api.tree(bracket(), QUARTERFINALS);
  // Every team row in the tree, with the class it was drawn with and the score
  // inside it -- read out of the markup rather than eyeballed around an index.
  const rows = [...html.matchAll(/<div class="fr-team([^"]*)">([\s\S]*?)<\/div>/g)]
    .map(m => ({ cls: m[1].trim(), body: m[2] }));
  const find = team => rows.find(r => r.body.includes('>' + team + '<'));
  assert.equal(find('Hotel').cls, 'won');
  assert.equal(find('Lima').cls, 'lost');
  // The score travels inside its own team's row, so the two cannot be swapped
  // without this failing.
  assert.match(find('Hotel').body, /class="sc">30</);
  assert.match(find('Lima').body, /class="sc">20</);
  // A game still to come marks neither side.
  assert.equal(find('Alpha').cls, '');
});

test('a season whose seeds could not be verified prints no seed', () => {
  const unseeded = bracket();
  unseeded.seeding = 'unverified';
  unseeded.rounds.forEach(r => r.games.forEach(g => {
    g.home_seed = null; g.away_seed = null;
  }));
  const html = api.tree(unseeded, QUARTERFINALS);
  assert.ok(!/<span class="seed">\d/.test(html), 'a seed was printed for an unseeded bracket');
  assert.match(textOf(html), /Hotel/);
});

test('the four-team era draws two semifinals and a championship', () => {
  const semis = [
    game({ game_id: 700, home: 'Alpha', away: 'Delta', home_seed: 1, away_seed: 4,
           neutral_site: true, home_score: 24, away_score: 7, winner: 'Alpha',
           completed: true, label: 'Semifinals' }),
    game({ game_id: 701, home: 'Bravo', away: 'Charlie', home_seed: 2, away_seed: 3,
           neutral_site: true, home_score: 31, away_score: 0, winner: 'Bravo',
           completed: true, label: 'Semifinals' }),
  ];
  const title = game({ game_id: 702, home: 'Bravo', away: 'Alpha', home_seed: 2, away_seed: 1,
    neutral_site: true, home_score: 35, away_score: 31, winner: 'Bravo', completed: true,
    label: 'National Championship' });
  const html = api.tree({
    season: 2016, field_size: 4, seeding: 'verified', seeds: [], champion: 'Bravo',
    rounds: [{ round: 'semifinal', label: 'Semifinals', expected: 2, games: semis },
             { round: 'championship', label: 'National Championship', expected: 1, games: [title] }],
  }, QUARTERFINALS);
  assert.ok(!/First Round/.test(html), 'a four-team bracket drew a first-round column');
  assert.ok(!/Quarterfinal/.test(html), 'a four-team bracket drew a quarterfinal column');
  assert.match(html, /--bracket-rows:2/);
  assert.equal((html.match(/class="bslot fr-matchup final"/g) || []).length, 3);
  // The 1 seed's semifinal is drawn above the 2 seed's, as a bracket is.
  assert.ok(html.indexOf('>Delta<') < html.indexOf('>Charlie<'));
  assert.match(html, /champion-slot[\s\S]*Bravo/);
});

test('a bowl game card carries that bowl\'s own mark and name', () => {
  const pf = { sim_meta: SIM_META, quarterfinals: QUARTERFINALS, actual: bracket() };
  const quarter = pf.actual.rounds[1].games[0];     // game_id 900 -- no bowl
  const fiesta = pf.actual.rounds[1].games[2];      // game_id 902 -- the Fiesta Bowl
  assert.ok(!/bowl-mark/.test(api.card(quarter, pf, 2026, 'Quarterfinals')));
  const html = api.card(fiesta, pf, 2026, 'Quarterfinals');
  assert.match(html, /assets\/bowls\/fiesta\.png\?v=abc1234567/);
  assert.match(textOf(html), /Fiesta Bowl/);
});

test('a card shows the score once the game is final and the odds before it', () => {
  const pf = { sim_meta: SIM_META, quarterfinals: QUARTERFINALS, actual: bracket() };
  const played = pf.actual.rounds[0].games[0];
  const toCome = pf.actual.rounds[1].games[0];
  const finished = api.card(played, pf, 2026, 'First Round');
  assert.match(finished, /cfp-score/);
  assert.match(textOf(finished), /30/);
  assert.match(textOf(finished), /Final · Echo/);
  assert.ok(!/cfp-bar/.test(finished), 'a finished game still drew a win-chance bar');

  const upcoming = api.card(toCome, pf, 2026, 'Quarterfinals');
  assert.match(upcoming, /cfp-bar/);
  assert.ok(!/cfp-score/.test(upcoming), 'an unplayed game drew a score');
  // The bar is the page's own model, at a NEUTRAL site for a quarterfinal: the
  // host's edge must not be applied to a game nobody hosts.
  const neutral = Math.round(1000 * (1 / (1 + Math.pow(10, (1800 - 1900) / 400)))) / 10;
  assert.match(upcoming, new RegExp('>' + neutral.toFixed(0) + '%|' + neutral.toFixed(1) + '%'));
});

test('an incomplete sim_meta draws no bar rather than a guessed number', () => {
  const pf = { sim_meta: {}, quarterfinals: QUARTERFINALS, actual: bracket() };
  const html = api.card(pf.actual.rounds[1].games[0], pf, 2026, 'Quarterfinals');
  assert.ok(!/cfp-bar/.test(html));
});

test('a quarterfinal is paired with the first-round game that feeds it', () => {
  const rows = api.rows(bracket(), QUARTERFINALS);
  assert.equal(rows.length, 4);
  rows.forEach(r => {
    const feederTeams = [r.first.home, r.first.away];
    assert.ok(feederTeams.includes(r.qf.home) || feederTeams.includes(r.qf.away),
      'a quarterfinal was placed under a first-round game it has no team in common with');
  });
  // Every first-round game appears exactly once.
  assert.equal(new Set(rows.map(r => r.first.game_id)).size, 4);
});

// Two findings from the Codex review of PR #314, both about a bracket drawn
// beside the model's own.
test('every semifinal is drawn exactly once when the rows are not in bracket order', () => {
  // The 2024 games with their seeds cleared: rows then fall back to the order
  // the quarterfinals were played in, which is NOT the format's order. Matching
  // each half independently used to put one semifinal in both slots and drop
  // the other out of the tree.
  const quarter = (home, away, id) => game({
    game_id: id, date: '2025-01-0' + (id - 950), home, away,
    home_seed: null, away_seed: null, neutral_site: true, completed: true,
    home_score: 30, away_score: 20, winner: home, label: 'Quarterfinals',
  });
  const first = [['Echo', 'India'], ['Foxtrot', 'Juliett'], ['Golf', 'Kilo'], ['Hotel', 'Lima']]
    .map(([h, a], i) => game({ game_id: 940 + i, home: h, away: a, home_seed: null,
      away_seed: null, completed: true, home_score: 30, away_score: 20, winner: h }));
  const quarters = [quarter('Alpha', 'Echo', 951), quarter('Bravo', 'Foxtrot', 952),
                    quarter('Charlie', 'Golf', 953), quarter('Delta', 'Hotel', 954)];
  const semis = [
    quarter('Alpha', 'Charlie', 961),   // one team from rows 0 and 2
    quarter('Bravo', 'Delta', 962),     // one team from rows 1 and 3
  ];
  const html = api.tree({
    season: 2024, field_size: 12, seeding: 'unverified', seeds: [], champion: 'Alpha',
    rounds: [
      { round: 'first_round', label: 'First Round', expected: 4, games: first },
      { round: 'quarterfinal', label: 'Quarterfinals', expected: 4, games: quarters },
      { round: 'semifinal', label: 'Semifinals', expected: 2, games: semis },
      { round: 'championship', label: 'National Championship', expected: 1, games: [] },
    ],
  }, QUARTERFINALS);
  const slots = html.slice(html.indexOf('data-round="semifinal"'),
                           html.indexOf('data-round="championship"'));
  ['Alpha', 'Charlie', 'Bravo', 'Delta'].forEach(team => {
    assert.equal((slots.match(new RegExp('>' + team + '<', 'g')) || []).length, 1,
      team + ' is not in exactly one semifinal slot');
  });
  assert.ok(!/Semifinal TBD/.test(slots), 'a played semifinal was left out of the tree');
});

test('the real champion column is not the one the simulation reveals', () => {
  // revealBracketSequence() takes the FIRST .bracket-round-col[data-round=...]
  // in the document, and the real bracket is drawn above the model's. Sharing
  // the name left the simulated champion at opacity 0.
  const html = api.tree(bracket(), QUARTERFINALS);
  assert.ok(!/data-round="champion"/.test(html));
  assert.match(html, /data-round="real-champion"/);
  const shell = fs.readFileSync(SHELL, 'utf8');
  assert.match(shell, /\.bracket-tree:not\(\.actual\) \.bracket-round-col\[data-round=/,
    'the reveal is not scoped to the model tree');
});
