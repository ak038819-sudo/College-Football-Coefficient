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
 livePrediction:()=>({pHome:.64,estimated:false}),
 probPct:()=>({home:64,away:36}),
 liveTeamId:t=>({name:t.name}),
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
Object.assign(stub,{
 shareCard:require('../ui/share_card.js'),
 shareMark:()=>({logo:null,plate:false}),
 seasonRecord:()=>'',
 slugify:name=>String(name).toLowerCase(),
 shareUrl:()=>'elocast.test/#game=999',
 recentForm:()=>['W','L','W'],
});
vm.runInNewContext(block+'\n'+cardSource+'\nthis.show=liveDetail;',stub);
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
