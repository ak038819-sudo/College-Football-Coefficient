/* THE CLEAN-UP PASS.
 *
 * Austin's audit, item 5. Two of its four parts:
 *
 * 1. "Every page ends with a paragraph of model notation." The football
 *    footer carried the Elo update rule, the loss penalty, the recency
 *    decay, the playoff format and the conference-standings caveat in
 *    monospace, on every page -- including the error page, under "Team not
 *    found". Every clause of it is already on How It Works, in prose, with
 *    the formulas, reading the same numbers from the static manifest.
 *
 * 2. "The scouting radar is unreadable: a crossed bow-tie with no scale, no
 *    axis values and no legend. The shape it makes is a function of the
 *    trait ordering, not of the team." It drew the same six offence
 *    percentiles as the Offence card directly beneath it. The meters stayed
 *    and gained the scale the radar never had.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const ROOT = path.join(__dirname, '..');
const read = p => fs.readFileSync(path.join(ROOT, p), 'utf8');
const SHELL = () => read('ui/dashboard_shell.html');
const BUILT = () => read('ui/dashboard.html');

test('the footer is a link to How It Works, not the model notation', () => {
  for (const [name, text] of [['shell', SHELL()], ['dashboard.html', BUILT()]]) {
    const footer = text.match(/<footer class="foot">([^]*?)<\/footer>/);
    assert.ok(footer, `${name} has a footer`);
    const body = footer[1];
    assert.match(body, /href="#section=methodology"/,
      `${name}'s footer links How It Works`);
    // The notation itself, clause by clause. Each of these was in the
    // footer of every page and is on How It Works already.
    for (const gone of [/opponent_rating/, /phase_weight/, /loss penalty/,
                        /recency decay/, /renormalized/, /at-large/]) {
      assert.doesNotMatch(body, gone,
        `${name}'s footer still restates ${gone}`);
    }
    // Short enough to be a footer. The paragraph ran to about 600
    // characters of monospace under every board on the site.
    assert.ok(body.trim().length < 200,
      `${name}'s footer is ${body.trim().length} characters`);
  }
});

test('How It Works still carries every clause the footer dropped', () => {
  // The footer was deleted, not the explanation. These are read out of the
  // static manifest by renderMethodology, so they are the live numbers.
  const text = SHELL();
  const start = text.indexOf('function renderMethodology()');
  assert.ok(start > 0, 'renderMethodology exists');
  const method = text.slice(start, text.indexOf('\nfunction ', start + 10));
  assert.match(method, /Offseason: R/, 'the offseason retention rule');
  assert.match(method, /Margin multiplier/, 'the margin multiplier');
  assert.match(method, /LOSS_PENALTY/, 'the loss penalty');
  assert.match(method, /AUTO_BIDS/, 'the automatic bids');
  assert.match(method, /neutral site/, 'where the later rounds are played');
});

test('the radar is gone and nothing refers to it', () => {
  for (const file of ['ui/dashboard_shell.html', 'ui/dashboard.html',
                      'ui/team-modern.css']) {
    assert.doesNotMatch(read(file), /tm-radar|renderModernRadar/,
      `${file} still mentions the radar`);
  }
});

test('the meters carry the scale the radar never had', () => {
  const shell = SHELL();
  // A tick at the 50th on every track: a percentile's whole question is
  // which side of average it falls on.
  assert.match(shell, /class="tm-track-mid"/);
  // And the axis those ticks belong to, drawn ONCE a card rather than once
  // a row -- six copies of "0 50th 100" is noise.
  assert.match(shell, /function scoutingScale\(\)/);
  assert.match(shell, /<span>0<\/span><span>50th<\/span><span>100<\/span>/);
  const scoutCall = shell.match(
    /SCOUTING_TRAITS\.map\(\(\[key\]\) => scoutingTraitRow[^]*?\n\s*scoutingScale\(\) \+/);
  assert.ok(scoutCall, 'the scale is drawn after the six rows, once a card');

  const css = read('ui/team-modern.css');
  // The tick needs the track to be a containing block; without this it
  // positions against the card and lands in the wrong place.
  assert.match(css, /\.tm-track \{[^}]*position: relative/);
  assert.match(css, /\.tm-track \.tm-track-mid \{[^}]*left: 50%/);
  assert.match(css, /\.tm-scale \{/);
});
