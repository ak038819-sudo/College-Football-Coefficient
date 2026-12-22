// The Home scoreboard routes scheduled games through liveDetail(), not
// hydrateGamePage(). Verify that both entry points share the pregame design.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const shell = fs.readFileSync('ui/dashboard_shell.html', 'utf8');
const block = shell.match(/function liveDetail\(g\) \{[\s\S]*?\n\}(?=\nfunction hydrateLiveGamePage)/)?.[0];
assert.ok(block, 'live feed Game Center source found');
const archive = {game_id:999,completed:0,home_pre_elo:1700,away_pre_elo:1600,p_home:.64};
const g = status => ({
 id:999,status,neutral_site:false,venue:'Stadium',tv:'TV',
 home:{id:2,name:'Home',points:null},away:{id:1,name:'Away',points:null}
});
const stub = {
 liveSnapshot:{updated_at:null,player_boxscores:{}},
 liveSeasonData:{byId:new Map([[999,archive]])},
 UPCOMING_BY_ID:new Map(),
 livePrediction:()=>({pHome:.64,estimated:false,homeElo:1700,awayElo:1600}),
 probPct:()=>({home:64,away:36}),
 liveTeamId:t=>({id:t.id,name:t.name}),
 liveLabel:x=>x.status,
 liveSeason:()=>2026,
 esc:s=>String(s).replaceAll('&','&amp;').replaceAll('<','&lt;'),
 teamLink:n=>'<a>'+n+'</a>',
 logoMarkup:()=>'<div>logo</div>',
 liveLogoName:t=>t.name,
 storyPlayerLeaders:()=>'<p>players</p>',
 gamePregameIntelligence:()=>'<section class="gp-pregame-insights">New model panels</section>',
 liveEloPanel:()=>'<section id="old-live-elo">Old live Elo table</section>',
 livePlayerPanel:()=>'<section id="players">Players</section>',
 stadiumHref:()=> '#stadium=1',
 feedAgeNote:()=>'',
 // The REAL module, not a stand-in: a stub would let the button's markup
 // drift from what the page actually draws.
 shareButton:require('../ui/share_button.js'),
};
/* The card builder the hero's button is wired to lives further up the shell,
 * so it is lifted too rather than stubbed: that is what makes the assertions
 * below about the card a reader actually gets. Its own small helpers (the
 * mark, the record, the slug, the URL) are stand-ins; `shareCard` is real. */
const cardSource=shell.match(/function liveShareCard\(g\) \{[\s\S]*?\n\}(?=\n)/)?.[0];
assert.ok(cardSource,'liveShareCard source found');
/* The matchup strip's own builder is lifted REAL for the same reason: it is
 * what decides which columns a pregame card carries, and a stand-in would
 * let that drift from the page. The rollup store starts empty, which is the
 * state a card is built in before the two team shards land. */
const sourceOf=name=>{
 const found=shell.match(new RegExp('function '+name+'\\([\\s\\S]*?\\n\\}(?=\\n)'));
 assert.ok(found,name+' source found');
 return found[0];
};
const compareSource=['const _shareBowling = new Map();',
 "const bowlingMeritText = v => (v < 0 ? '\u2212' : '') + Math.abs(Number(v)).toFixed(3);",
 sourceOf('shareBowlingMerits'),sourceOf('matchupCompare'),
 sourceOf('eloValue')].join('\n');
Object.assign(stub,{
 // The season leaders a game page primes into the share layer, keyed
 // "<team>|<season>" the way the exporter writes them.
 _shareLeaders:new Map([['1|2026',[['Passing',11,'A Passer',2800],
                                   ['Rushing',12,'A Runner',900]]],
                        ['2|2026',[['Passing',21,'Another Passer',3100],
                                   ['Receiving',22,'A Receiver',1200]]]]),
 // bowlShareMark resolves the mark against the page's own base, so the vm
 // needs a location the way the page has one.
 location:{href:'https://elocast.test/ui/dashboard.html#game=999'},
 URL:URL,
 primeBowlingMerits:()=>{},
 shareCard:require('../ui/share_card.js'),
 shareMark:()=>({logo:null,plate:false}),
 seasonRecord:()=>'',
 slugify:name=>String(name).toLowerCase(),
 shareUrl:()=>'elocast.test/#game=999',
 recentForm:()=>['W','L','W'],
});
/* The bowl helpers are lifted REAL too, over a registry holding the one game
 * these tests draw: that is what makes the bowl assertions below about the
 * markup the page actually produces. */
const bowlSource=['const BOWLS={marks:{rose:{name:"Rose Bowl Game presented by Prudential",'
 +'short:"Rose Bowl",src:"assets/bowls/rose.png?v=abc1234567"}},games:{999:"rose"}};',
 sourceOf('bowlFor'),sourceOf('bowlMarkImg'),sourceOf('bowlShareMark'),
 // The real impact-players helper, reading a real primed shard: a stand-in
 // here would leave the thing the card actually draws untested.
 sourceOf('seasonImpactPlayers')].join('\n');
vm.runInNewContext(bowlSource+'\n'+compareSource+'\n'+block+'\n'+cardSource+'\nthis.show=liveDetail; this.card=liveShareCard;',stub);
test('scheduled scoreboard games display the new pregame model instead of old live Elo table',()=>{
 const html=stub.show(g('scheduled'));
 assert.match(html,/gp-pregame-hero/);
 assert.match(html,/gp-pregame-insights/);
 assert.match(html,/gp-scouting-slot/);
 assert.doesNotMatch(html,/old-live-elo/);
});
test('a live or completed scoreboard retains the existing score-focused presentation',()=>{
 for(const status of ['in_progress','completed']){
   const html=stub.show(g(status));
   assert.doesNotMatch(html,/gp-pregame-insights|gp-scouting-slot|gp-pregame-hero/);
   assert.match(html,/old-live-elo/);
 }
});
test('scheduled game without an archival fixture keeps working with its legacy fallback',()=>{
 stub.liveSeasonData={byId:new Map()};
 const html=stub.show(g('scheduled'));
 assert.doesNotMatch(html,/gp-pregame-insights|gp-scouting-slot/);
 assert.match(html,/old-live-elo/);
});
/* The scoreboard's own games go through THIS renderer and not
 * hydrateGamePage(), so a Share button added only to the archive's hero
 * reaches none of them -- a scheduled game, one under way, and a final the
 * archive has not caught up with. Codex caught exactly that on #296.
 */
test('every game this renderer draws carries a Share button',()=>{
 const share=require('../ui/share_button.js');
 for(const status of ['scheduled','in_progress','completed']){
   const html=stub.show(g(status));
   const key=/data-share-key="(s\d+)"/.exec(html);
   assert.ok(key,status+' has no share button');
   // The button is wired to a real card: the key resolves, and the card is
   // this game rather than a placeholder.
   const card=share.resolve(key[1]);
   assert.equal(card.kind,'game');
   // Array.from: a vm-realm array is not deep-equal to a host one, and a
   // `.map` on a vm array stays in that realm.
   assert.deepEqual(Array.from(card.sides,side=>side.name),['Away','Home']);
 }
});

test('the live card leads with the score once the game is final',()=>{
 const share=require('../ui/share_button.js');
 const played=Object.assign(g('completed'),
   {home:{id:2,name:'Home',points:27},away:{id:1,name:'Away',points:20}});
 const key=/data-share-key="(s\d+)"/.exec(stub.show(played))[1];
 const card=share.resolve(key);
 assert.equal(card.title,'Away 20, Home 27');
 assert.deepEqual(Array.from(card.sides,side=>side.value),['20','27']);
 assert.deepEqual(Array.from(card.sides,side=>side.outcome),['lost','won']);
 // And a game with no score shows each side's win chance in its place.
 const soon=/data-share-key="(s\d+)"/.exec(stub.show(g('scheduled')))[1];
 assert.deepEqual(Array.from(share.resolve(soon).sides,side=>side.value),
   ['36%','64%']);
});

test('each side of a live card carries its recent form',()=>{
 const share=require('../ui/share_button.js');
 const key=/data-share-key="(s\d+)"/.exec(stub.show(g('scheduled')))[1];
 const sides=share.resolve(key).sides;
 // The stand-in returns one run; what is pinned is that the card asks for a
 // run per side at all, which is what draws the pips.
 assert.deepEqual(Array.from(sides,side=>Array.from(side.form||[])),
   [['W','L','W'],['W','L','W']]);
});

test('live feed hydration triggers guarded scouting only for scheduled archival fixtures',()=>{
 const hydration=shell.match(/function hydrateLiveGamePage\(version\) \{[\s\S]*?\n\}(?=\n\/\/ Recheck)/)?.[0];
 assert.ok(hydration);
 assert.match(hydration,/g\.status === 'scheduled' && archived && !archived\.completed/);
 assert.match(hydration,/hydrateGameScouting\(archived, liveSeason\(\), an, hn, version\)/);
 assert.match(hydration,/g\.status === 'completed' && archived\?\.completed/);
});

test('a pregame card compares the two teams instead of repeating one percentage',()=>{
 const share=require('../ui/share_button.js');
 const key=/data-share-key="(s\d+)"/.exec(stub.show(g('scheduled')))[1];
 const card=share.resolve(key);
 // Elo and win chance, both sides, with the gap signed for the favourite.
 assert.deepEqual(Array.from(card.compare.columns),['Elo','Win chance']);
 assert.deepEqual(Array.from(card.compare.away),['1600','36%']);
 assert.deepEqual(Array.from(card.compare.home),['1700','64%']);
 assert.equal(card.compare.gapName,'Home');
 assert.deepEqual(Array.from(card.compare.gap),['+100','+28 pts']);
 // And the lone tile that used to repeat the home side's 64% is gone.
 assert.deepEqual(Array.from(card.stats,s=>s.label),[]);
 // A game under way keeps that tile, because it has no strip.
 const live=share.resolve(/data-share-key="(s\d+)"/.exec(stub.show(g('in_progress')))[1]);
 assert.equal(live.compare,null);
 assert.deepEqual(Array.from(live.stats,s=>s.value),['64%']);
});

test('a bowl game names its bowl and draws its mark on the game page', () => {
 const html = stub.show(g('scheduled'));
 assert.match(html, /<div class="gp-bowl">/);
 assert.match(html, /src="assets\/bowls\/rose\.png\?v=abc1234567"/);
 assert.match(html, /Rose Bowl Game presented by Prudential/);
});

test('a game the registry does not name draws no bowl row', () => {
 const other = Object.assign(g('scheduled'), {id: 1234});
 const html = stub.show(other);
 assert.doesNotMatch(html, /gp-bowl|bowl-mark/);
});

test('a bowl game\u2019s share card carries the bowl, with an absolute mark', () => {
 const card = stub.card(g('scheduled'));
 assert.equal(card.bowl.name, 'Rose Bowl Game presented by Prudential');
 // Absolute: a card is painted on a canvas, which has no idea what page it
 // was built on.
 assert.equal(card.bowl.logo,
   'https://elocast.test/ui/assets/bowls/rose.png?v=abc1234567');
 const other = stub.card(Object.assign(g('scheduled'), {id: 1234}));
 assert.equal(other.bowl, null);
});

test('a pregame card names an impact player for each side', () => {
 const card = stub.card(g('scheduled'));
 const rows = card.leaders.map(l => [l.label, l.name, l.detail]);
 // TWO ROWS A SIDE, away first: each team's passer, then each team's best
 // other man. Taking the better player per category instead would leave a
 // team that trails everywhere off its own card. The detail says WHOSE,
 // which is the one thing a matchup card must not hide.
 // JSON, not deepEqual: an array built inside the vm is of another realm
 // and deepStrictEqual rejects it against an identical host array.
 assert.equal(JSON.stringify(rows), JSON.stringify([
   ['Passing', 'A Passer', '2,800 yds \u00b7 Away'],
   ['Passing', 'Another Passer', '3,100 yds \u00b7 Home'],
   ['Rushing', 'A Runner', '900 yds \u00b7 Away'],
   ['Receiving', 'A Receiver', '1,200 yds \u00b7 Home']]));
 // A played game has a box score of its own and must not be given these.
 const final = g('completed');
 final.home.points = 21; final.away.points = 17;
 assert.equal(JSON.stringify(stub.card(final).leaders), '[]');
});
