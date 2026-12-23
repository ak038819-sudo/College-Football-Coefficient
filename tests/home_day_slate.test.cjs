// Home opens on ONE DAY of the feed, in the reader's own time zone.
//
// The published feed is a rolling window -- 44 games over 20 days on
// 2026-12-23 -- and Home used to paint all of it. These tests pin the day
// grouping (local date, never the stored UTC date), the fallback when today
// has no games, and the line that says which day is on screen.
// A CI runner is UTC, where a local-date bug and a UTC-date bug agree on every
// game and the whole point of this file reads as vacuous. Pin a zone with a
// real offset so the two answers can differ.
process.env.TZ = 'America/Chicago';

const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const shell = fs.readFileSync(path.join(__dirname, '../ui/dashboard_shell.html'), 'utf8');
function lift(...names) {
  const context = {};
  const source = names.map(name => {
    const found = shell.match(new RegExp('function ' + name + '\\([^)]*\\) \\{[\\s\\S]*?\\n\\}'))?.[0];
    assert.ok(found, name + ' exists in the shell');
    assert.equal(shell.split('function ' + name + '(').length - 1, 1,
      'exactly one ' + name + ' is declared, so this test lifts the live one');
    return found;
  }).join('\n');
  vm.runInNewContext(source + '\n' + names.map(n => 'this.' + n + ' = ' + n + ';').join('\n'), context);
  return context;
}

const game = (id, start, status = 'scheduled') => ({ id, start_date: start, status });

test('a night kickoff stored as tomorrow in UTC belongs to tonight', () => {
  const { slateDayKey } = lift('slateDayKey');
  assert.equal(new Date(2026, 11, 23).getTimezoneOffset(), 360,
    'this file runs in a zone behind UTC on the date its fixtures use');
  const nightGame = '2026-12-24T00:30:00Z';
  assert.equal(nightGame.slice(0, 10), '2026-12-24', 'the stored date says tomorrow');
  assert.equal(slateDayKey(nightGame), '2026-12-23', 'the reader sees a game tonight');
  assert.equal(slateDayKey('2026-12-23T18:00:00Z'), '2026-12-23');
  assert.equal(slateDayKey('not a date'), null);
  assert.equal(slateDayKey(undefined), null);
  assert.equal(slateDayKey(null), null, 'null is not the epoch');
  assert.equal(slateDayKey(''), null);
});

test("Home shows only today's games out of the whole published window", () => {
  const { daySlate } = lift('slateDayKey', 'daySlate');
  const now = new Date(2026, 11, 23, 12, 0);
  const at = (day, hour) => new Date(2026, 11, day, hour).toISOString();
  const feed = [
    game(1, at(21, 15), 'completed'), game(2, at(22, 15), 'completed'),
    game(3, at(23, 11), 'completed'), game(4, at(23, 19)), game(5, at(23, 22)),
    game(6, at(24, 13)), game(7, at(26, 13))
  ];
  const slate = daySlate(feed, now);
  assert.deepEqual(slate.games.map(g => g.id), [3, 4, 5]);
  assert.equal(slate.day, '2026-12-23');
  assert.equal(slate.today, true);
});

test('a day with no games shows the next day that has some, and says so', () => {
  const { daySlate, daySlateNote } = lift('slateDayKey', 'slateDayText', 'daySlate', 'daySlateNote');
  const now = new Date(2026, 11, 23, 12, 0);
  const at = (day, hour) => new Date(2026, 11, day, hour).toISOString();
  const feed = [game(1, at(21, 15), 'completed'), game(2, at(25, 13)), game(3, at(26, 13))];
  const slate = daySlate(feed, now);
  assert.deepEqual(slate.games.map(g => g.id), [2]);
  assert.equal(slate.today, false);
  assert.equal(slate.when, 'next');
  const note = daySlateNote(slate);
  assert.match(note, /No games today/);
  assert.match(note, /next games/);
  assert.match(note, /Dec 25/);
});

test('with the season over, the last day played is shown and named as such', () => {
  const { daySlate, daySlateNote } = lift('slateDayKey', 'slateDayText', 'daySlate', 'daySlateNote');
  const now = new Date(2027, 1, 10, 12, 0);
  const slate = daySlate([
    game(1, new Date(2027, 0, 2, 19).toISOString(), 'completed'),
    game(2, new Date(2027, 0, 9, 19).toISOString(), 'completed')
  ], now);
  assert.deepEqual(slate.games.map(g => g.id), [2]);
  assert.equal(slate.when, 'last');
  assert.match(daySlateNote(slate), /No games today · last games Sat, Jan 9/);
});

test('a game whose kickoff cannot be read is never hidden', () => {
  const { daySlate } = lift('slateDayKey', 'daySlate');
  const now = new Date(2026, 11, 23, 12, 0);
  const feed = [game(1, new Date(2026, 11, 23, 19).toISOString()),
    { id: 99, status: 'in_progress', start_date: null }];
  assert.deepEqual(daySlate(feed, now).games.map(g => g.id), [1, 99]);
  // And on a fallback day too, not only on today.
  assert.deepEqual(daySlate([game(2, new Date(2026, 11, 26, 19).toISOString()), feed[1]], now)
    .games.map(g => g.id), [2, 99]);
});

test('an empty feed says there are no games today rather than nothing at all', () => {
  const { daySlate, daySlateNote } = lift('slateDayKey', 'slateDayText', 'daySlate', 'daySlateNote');
  const slate = daySlate([], new Date(2026, 11, 23, 12, 0));
  assert.deepEqual(slate.games, []);
  assert.equal(slate.today, true);
  assert.equal(daySlateNote(slate), 'No games today.');
  assert.equal(daySlateNote(null), '');
});

test("today's slate names the date it is showing", () => {
  const { daySlate, daySlateNote } = lift('slateDayKey', 'slateDayText', 'daySlate', 'daySlateNote');
  const now = new Date(2026, 11, 23, 12, 0);
  const note = daySlateNote(daySlate([game(1, new Date(2026, 11, 23, 19).toISOString())], now));
  assert.equal(note, 'Today · Wed, Dec 23');
});

test('Home narrows the feed to a day while the live section keeps the window', () => {
  const hydrate = shell.match(/function hydrateLiveScores\(version\) \{[\s\S]*?\n\}\n/)?.[0];
  assert.ok(hydrate);
  assert.match(hydrate, /const day = state\.section === 'home' \? daySlate\(slate\.games\) : null;/);
  assert.match(hydrate, /games: day \? day\.games : slate\.games/);
  // The Elo projection board still reads the whole window, not the one day.
  assert.match(hydrate, /renderLiveBoard\(slate\.games\)/);
  assert.match(shell, /id="live-day"/);
});
