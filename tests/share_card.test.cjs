// The share card's geometry, with no canvas anywhere.
//
// ui/share_card.js returns a flat list of paint operations, which is what
// makes these assertions possible: a test can read what the card WILL draw --
// every string, its box, its colour -- without a browser. The painting is
// tested separately, in tests/share_button.test.cjs, against a recording
// context.
//
// What is pinned here is what a reader would notice: the mark and the
// wordmark, a score that does not get painted over by a long school name, a
// board that is as tall as it has rows, a missing logo leaving no image
// operation behind, and a list longer than the card saying so.
const {test}=require('node:test');
const assert=require('node:assert/strict');
const card=require('../ui/share_card.js');

// A measurer with a known, exact answer, so a clipping assertion is about
// the clipping and not about the estimate: six tenths of the font's own size
// a character, which is close enough to a real serif face that a card
// measured with it lays out as a browser would.
const sizeOf=face=>{
  const match=/([0-9]+(?:\.[0-9]+)?)px/.exec(String(face));
  return match?Number(match[1]):16;
};
const measure=(value,face)=>String(value).length*sizeOf(face)*0.6;

const GAME={
  league:'College Football',
  title:'Ohio State 34, Michigan 21',
  subtitle:'Final · Nov 30, 2026 · Ohio Stadium',
  badges:['Final','Week 14'],
  sides:[
    {name:'Michigan',detail:'Away · 10-2',value:'21',logo:'mich.png',outcome:'lost'},
    {name:'Ohio State',detail:'Home · 12-0',value:'34',logo:'osu.png',outcome:'won'}
  ],
  stats:[{label:'Win chance',value:'68%'},{label:'Δ Elo',value:'+12.4'}],
  footnote:'Elo 1932 → 1944',
  url:'elocast.app/#game=401',
  slug:'ohio-state-michigan-2026'
};

const BOARD={
  league:'College Football',
  title:'Elo Top 25',
  subtitle:'Through Nov 30, 2026',
  columns:['Team','Elo'],
  rows:Array.from({length:30},(_,i)=>({
    rank:i+1,name:'Team '+(i+1),value:String(2000-i*7),logo:'t'+i+'.png',note:'12-0'
  })),
  url:'elocast.app/#section=rankings&view=top25',
  slug:'elo-top-25-2026'
};

const texts=laid=>laid.ops.filter(op=>op.op==='text').map(op=>op.text);
const imageOps=laid=>laid.ops.filter(op=>op.op==='image');

test('a game card draws both teams, both scores and the heading',()=>{
  const laid=card.layout(card.gameCard(GAME),{measure,mark:'mark.svg'});
  const drawn=texts(laid);
  assert.ok(drawn.includes('Ohio State 34, Michigan 21'));
  assert.ok(drawn.includes('Michigan'));
  assert.ok(drawn.includes('Ohio State'));
  assert.ok(drawn.includes('21'));
  assert.ok(drawn.includes('34'));
  assert.ok(drawn.includes('Final · Nov 30, 2026 · Ohio Stadium'));
  // The stat strip, by label and by value.
  assert.ok(drawn.includes('WIN CHANCE'));
  assert.ok(drawn.includes('68%'));
  assert.equal(laid.width,1080);
});

test('every card carries the mark, the split wordmark and the link',()=>{
  const laid=card.layout(card.gameCard(GAME),{measure,mark:'brand/mark.svg'});
  const drawn=texts(laid);
  assert.ok(drawn.includes('Elo'));
  assert.ok(drawn.includes('cast'));
  // The amber half is the second half, as the site's own head splits it.
  const cast=laid.ops.find(op=>op.op==='text'&&op.text==='cast');
  assert.equal(cast.color,card.PALETTE.amber);
  assert.ok(drawn.includes('elocast.app/#game=401'));
  assert.ok(imageOps(laid).some(op=>op.src==='brand/mark.svg'));
});

test('a card with no mark available still draws the wordmark',()=>{
  const laid=card.layout(card.gameCard(GAME),{measure,mark:null});
  assert.ok(texts(laid).includes('Elo'));
  assert.deepEqual(imageOps(laid).map(op=>op.src),['mich.png','osu.png']);
});

test('a team with no logo leaves no image operation',()=>{
  const spec=JSON.parse(JSON.stringify(GAME));
  spec.sides[0].logo=null;
  const laid=card.layout(card.gameCard(spec),{measure,mark:null});
  assert.deepEqual(imageOps(laid).map(op=>op.src),['osu.png']);
});

test('a mark measured dim on dark gets a plate behind it, and only then',()=>{
  const plated=JSON.parse(JSON.stringify(GAME));
  plated.sides[0].plate=true;
  const laid=card.layout(card.gameCard(plated),{measure,mark:null});
  const plates=laid.ops.filter(op=>op.op==='fill'&&op.color===card.PALETTE.plate);
  assert.equal(plates.length,1);
  const bare=card.layout(card.gameCard(GAME),{measure,mark:null});
  assert.equal(bare.ops.filter(op=>op.op==='fill'&&op.color===card.PALETTE.plate).length,0);
});

test('a long school name is clipped inside its own forecast column',()=>{
  // The two teams sit side by side, so the name's box is half the panel:
  // a name that ran past it would cross the divider into the other team's
  // column, which is the forecast layout's version of painting over the
  // score.
  const long=JSON.parse(JSON.stringify(GAME));
  long.sides[1].name='Southeastern Louisiana State Polytechnic University';
  const laid=card.layout(card.gameCard(long),{measure,mark:null});
  const name=laid.ops.find(op=>op.op==='text'&&/^Southeastern/.test(op.text));
  assert.ok(name.text.endsWith('…'),'the name is clipped: '+name.text);
  assert.equal(name.align,'center');
  const half=(card.WIDTH-56*2)/2;
  const width=measure(name.text,name.font);
  assert.ok(width<=half-48,'name is '+width+'px in a '+(half-48)+'px column');
  // And the score it shares the column with is still drawn.
  assert.ok(laid.ops.some(op=>op.op==='text'&&op.text==='34'));
});

test('clip returns the string untouched when it fits',()=>{
  assert.equal(card.clip('Ohio State','400 30px x',1000,measure),'Ohio State');
  assert.equal(card.clip('','400 30px x',10,measure),'');
  // And never returns something wider than the box.
  const cut=card.clip('Ohio State','400 30px x',90,measure);
  assert.ok(measure(cut,'400 30px x')<=90,cut);
});

test('a board card is as tall as it has rows',()=>{
  const five=card.layout(card.boardCard(
    Object.assign({},BOARD,{rows:BOARD.rows.slice(0,5)})),{measure,mark:null});
  const ten=card.layout(card.boardCard(
    Object.assign({},BOARD,{rows:BOARD.rows.slice(0,10)})),{measure,mark:null});
  assert.ok(ten.height>five.height);
  assert.equal(ten.height-five.height,5*58);
  // The background covers the whole card, whatever that height came out as:
  // a card whose background stops short is a white band in Messages.
  const bg=ten.ops[0];
  assert.equal(bg.op,'fill');
  assert.equal(bg.color,card.PALETTE.bg);
  assert.equal(bg.h,ten.height);
  assert.equal(bg.w,ten.width);
});

test('a board longer than the card is cut and says so',()=>{
  const built=card.boardCard(BOARD);
  assert.equal(built.rows.length,card.MAX_ROWS);
  assert.equal(built.rows.length,25);
  assert.match(built.footnote,/Top 25 of 30/);
  const laid=card.layout(built,{measure,mark:null});
  assert.equal(imageOps(laid).filter(op=>/^t\d+\.png$/.test(op.src)).length,25);
  assert.ok(texts(laid).some(t=>/Top 25 of 30/.test(t)));
});

test('a board shorter than the cap keeps its own footnote and all its rows',()=>{
  const built=card.boardCard(Object.assign({},BOARD,
    {rows:BOARD.rows.slice(0,12),footnote:'Ratings through Week 14'}));
  assert.equal(built.rows.length,12);
  assert.equal(built.footnote,'Ratings through Week 14');
});

test('a row with no rank of its own is numbered by position',()=>{
  const built=card.boardCard({rows:[{name:'A'},{name:'B'},{name:'C'}]});
  assert.deepEqual(built.rows.map(r=>r.rank),['1','2','3']);
});

test('the file name names the card',()=>{
  assert.equal(card.fileName(card.gameCard(GAME)),
    'elocast-ohio-state-michigan-2026.png');
  assert.equal(card.fileName(card.boardCard(BOARD)),'elocast-elo-top-25-2026.png');
  // A slug of punctuation alone still produces a usable name.
  assert.equal(card.fileName({slug:'!!!'}),'elocast-card.png');
  assert.equal(card.fileName({}),'elocast-card.png');
});

test('a side with nothing to show reads as unknown rather than empty',()=>{
  const built=card.gameCard({sides:[{},{name:'Duke'}]});
  assert.equal(built.sides[0].name,'Unknown team');
  assert.equal(built.sides[0].value,'—');
  assert.equal(built.sides[1].value,'—');
  // An outcome the caller did not set is not invented.
  assert.equal(built.sides[1].outcome,'');
});

test('a stat with no value is dropped rather than drawn empty',()=>{
  const built=card.gameCard(Object.assign({},GAME,{stats:[
    {label:'Win chance',value:'68%'},{label:'Δ Elo',value:''},{label:'',value:'3'}
  ]}));
  assert.deepEqual(built.stats,[{label:'Win chance',value:'68%'}]);
});

test('at most four stats and two sides reach the card',()=>{
  const built=card.gameCard(Object.assign({},GAME,{
    sides:[{name:'A'},{name:'B'},{name:'C'}],
    stats:[1,2,3,4,5,6].map(n=>({label:'L'+n,value:String(n)}))
  }));
  assert.equal(built.sides.length,2);
  assert.equal(built.stats.length,4);
});

test('the layout measures with the measurer it is given',()=>{
  // Two different measurers must not produce the same geometry, or the
  // painter's exact canvas metrics are being thrown away and every clip is
  // guesswork. The wordmark's amber half is positioned by measuring the
  // first half, so it moves.
  const wide=card.layout(card.gameCard(GAME),
    {measure:(v)=>String(v).length*18,mark:null});
  const narrow=card.layout(card.gameCard(GAME),
    {measure:(v)=>String(v).length*5,mark:null});
  const castX=laid=>laid.ops.find(op=>op.op==='text'&&op.text==='cast').x;
  assert.ok(castX(wide)>castX(narrow));
});

test('layout works with no measurer at all, and still clips',()=>{
  // The fallback estimator: a test or an old browser with no canvas must
  // still get a card whose long names are shortened, not one that silently
  // overflows because nothing could be measured.
  const long=JSON.parse(JSON.stringify(GAME));
  long.sides[1].name='Southeastern Louisiana State Polytechnic University';
  const laid=card.layout(card.gameCard(long),{});
  const name=laid.ops.find(op=>op.op==='text'&&/^Southeastern/.test(op.text));
  assert.ok(name.text.endsWith('…'),name.text);
});

test('images() lists each source once, in paint order',()=>{
  const twice=JSON.parse(JSON.stringify(GAME));
  twice.sides[1].logo='mich.png';
  const laid=card.layout(card.gameCard(twice),{measure,mark:'mark.svg'});
  assert.deepEqual(card.images(laid),['mark.svg','mich.png']);
});

test('a pregame card shows the win chance where a score would be',()=>{
  const pregame=card.gameCard({
    title:'Michigan at Ohio State',badges:['Upcoming'],
    sides:[{name:'Michigan',value:'32%'},{name:'Ohio State',value:'68%'}],
    separator:'at'
  });
  const laid=card.layout(pregame,{measure,mark:null});
  const drawn=texts(laid);
  assert.ok(drawn.includes('32%'));
  assert.ok(drawn.includes('68%'));
  // The separator sits on the divider between the two columns.
  assert.ok(drawn.includes('AT'));
  assert.ok(drawn.includes('UPCOMING'));
  // And the number is read as a chance, so it gets its conditions line.
  // 32/68 is a clear lean, so the two sides read as opposites rather than
  // both being given the same weather.
  assert.ok(drawn.includes('CLEARING'),drawn.join('|'));
  assert.ok(drawn.includes('OVERCAST'),drawn.join('|'));
});

test('a long heading shrinks to fit before it is ever clipped',()=>{
  const size=title=>{
    const laid=card.layout(card.gameCard(Object.assign({},GAME,{title})),
      {measure,mark:null});
    const op=laid.ops.find(o=>o.op==='text'&&o.text.slice(0,10)===title.slice(0,10));
    return {px:Number(/([0-9.]+)px/.exec(op.font)[1]),text:op.text};
  };
  const short=size('Duke 7, Navy 3');
  const long=size('San Francisco 49ers 31, Los Angeles Chargers 21');
  assert.equal(short.px,52);
  assert.ok(long.px<short.px,'a long heading came out at '+long.px+'px');
  assert.ok(!long.text.endsWith('…'),'and was not clipped: '+long.text);
  // Longer than any size can hold: shrunk as far as it goes, then clipped.
  const huge=size('Southeastern Louisiana State Polytechnic University 101, '
    +'Northwestern Oklahoma Agricultural and Mechanical College 98');
  assert.equal(huge.px,34);
  assert.ok(huge.text.endsWith('…'));
});

test('a stat value shrinks rather than losing its last characters',()=>{
  const laid=card.layout(card.gameCard(Object.assign({},GAME,{stats:[
    {label:'Closing line',value:'San Francisco 49ers −7.5'},
    {label:'Total',value:'47.5'}
  ]})),{measure,mark:null});
  const line=laid.ops.find(op=>op.op==='text'&&/^San Francisco/.test(op.text));
  const total=laid.ops.find(op=>op.op==='text'&&op.text==='47.5');
  assert.ok(!line.text.endsWith('…'),line.text);
  assert.ok(Number(/([0-9.]+)px/.exec(line.font)[1])
    <Number(/([0-9.]+)px/.exec(total.font)[1]));
});

test('a stat label naming a team wraps onto a second line',()=>{
  const laid=card.layout(card.gameCard(Object.assign({},GAME,{stats:[
    {label:'Los Angeles Chargers pregame win chance',value:'16.1%'},
    {label:'Closing line',value:'SF −9.5'}
  ]})),{measure,mark:null});
  const label=laid.ops.filter(op=>op.op==='text'&&/CHARGERS|CHANCE/.test(op.text));
  assert.equal(label.length,2,label.map(op=>op.text).join(' | '));
  assert.ok(label.every(op=>!op.text.endsWith('…')),
    label.map(op=>op.text).join(' | '));
  // The two lines are at the same size, one above the other, and the value
  // sits below both of them.
  assert.equal(label[0].font,label[1].font);
  assert.ok(label[1].y>label[0].y);
  const value=laid.ops.find(op=>op.op==='text'&&op.text==='16.1%');
  assert.ok(value.y>label[1].y);
  // And the strip grew to hold them: the card is taller than the same card
  // with short labels.
  const short=card.layout(card.gameCard(Object.assign({},GAME,{stats:[
    {label:'Win chance',value:'16.1%'},{label:'Closing line',value:'SF −9.5'}
  ]})),{measure,mark:null});
  assert.ok(laid.height>short.height);
});

test('wrap keeps whole words, and clips only what cannot fit at all',()=>{
  const face='400 20px x';
  assert.deepEqual(card.wrap(measure,'one two three',face,120,2,card.clip),
    ['one two','three']);
  // 120px holds ten characters at this measurer; a single word longer than
  // the box is kept on its own line rather than cut in half.
  assert.deepEqual(card.wrap(measure,'short',face,120,2,card.clip),['short']);
  const squeezed=card.wrap(measure,'alpha beta gamma delta epsilon',
    face,120,2,card.clip);
  assert.equal(squeezed.length,2);
  assert.ok(squeezed[1].endsWith('…'),squeezed.join(' | '));
});

// ---- Depth: the line score, the leaders and each side's recent form -------

const DEEP = Object.assign({}, GAME, {
  periods: {labels:['1','2','3','4'], away:[0,0,7,0], home:[7,10,14,7],
            awayTotal:'7', homeTotal:'38',
            awayName:'South Alabama', homeName:'Fresno State'},
  leaders: [{label:'Passing',name:'J. Smith',detail:'312 yds, 3 TD'},
            {label:'Rushing',name:'R. Jones',detail:'118 yds'}],
});
DEEP.sides = GAME.sides.map((side,i)=>Object.assign({},side,
  {form: i ? ['W','W','L','W','W'] : ['L','W','L','L','T']}));

test('a line score reaches the card, period by period, with the final',()=>{
  const laid=card.layout(card.gameCard(DEEP),{measure,mark:null});
  const drawn=texts(laid);
  assert.ok(drawn.includes('BY QUARTER'));
  // Every period of both rows, and the two finals.
  assert.deepEqual(drawn.filter(t=>t==='14'),['14']);
  ['0','7','10','14'].forEach(v=>assert.ok(drawn.includes(v),'missing '+v));
  assert.ok(drawn.includes('38'));
  assert.ok(drawn.includes('T'));
  assert.ok(drawn.includes('South Alabama'));
});

test('a line score that disagrees with itself is left out entirely',()=>{
  // Four labels, three numbers: the export is inconsistent, and a strip a
  // reader cannot question is the wrong place to guess.
  const broken=Object.assign({},DEEP,{periods:Object.assign({},DEEP.periods,
    {away:[0,0,7]})});
  assert.equal(card.gameCard(broken).periods,null);
  const missing=Object.assign({},DEEP,{periods:Object.assign({},DEEP.periods,
    {home:[7,10,null,7]})});
  assert.equal(card.gameCard(missing).periods,null);
  assert.equal(card.gameCard(GAME).periods,null);
  // And the card is shorter without it.
  assert.ok(card.layout(card.gameCard(GAME),{measure,mark:null}).height
    <card.layout(card.gameCard(DEEP),{measure,mark:null}).height);
});

test('leaders are drawn, at most four, and never without a line',()=>{
  const laid=card.layout(card.gameCard(DEEP),{measure,mark:null});
  const drawn=texts(laid);
  assert.ok(drawn.includes('IMPACT PLAYERS'));
  assert.ok(drawn.includes('J. Smith'));
  assert.ok(drawn.includes('312 yds, 3 TD'));
  assert.ok(drawn.includes('PASSING'));
  const many=card.gameCard(Object.assign({},DEEP,{leaders:[
    {label:'A',name:'One',detail:'1'},{label:'B',name:'Two',detail:'2'},
    {label:'C',name:'Three',detail:'3'},{label:'D',name:'Four',detail:'4'},
    {label:'E',name:'',detail:'5'},{label:'F',name:'Six',detail:''}]}));
  // Four, because a pregame card names two players a side and three rows
  // cannot hold two teams evenly; a row with no name or no line is dropped
  // whatever the count.
  assert.deepEqual(many.leaders.map(l=>l.name),['One','Two','Three','Four']);
});

test("a leader's name is clipped short of the line beside it",()=>{
  const laid=card.layout(card.gameCard(Object.assign({},DEEP,{leaders:[
    {label:'Passing',name:'Bartholomew Fitzwilliam-Harrington III',
     detail:'312 yds, 3 TD'}]})),{measure,mark:null});
  const name=laid.ops.find(op=>op.op==='text'&&/^Bartholomew/.test(op.text));
  const line=laid.ops.find(op=>op.op==='text'&&op.text==='312 yds, 3 TD');
  assert.ok(name.text.endsWith('…'),name.text);
  assert.ok(name.x+measure(name.text,name.font)
    <line.x-measure(line.text,line.font));
});

test('recent form draws one pip a result, newest last, winners in amber',()=>{
  const laid=card.layout(card.gameCard(DEEP),{measure,mark:null});
  // The line score's total column is also headed "T", so a pip is selected
  // by its own 17px face rather than by its letter.
  const pips=laid.ops.filter(op=>op.op==='text'&&/^[WLT]$/.test(op.text)
    &&/17px/.test(op.font));
  assert.equal(pips.length,10);
  // Left to right is oldest to newest: the home side's run ends W, W.
  const home=pips.slice(5).map(op=>op.text);
  assert.deepEqual(home,['W','W','L','W','W']);
  // A won game is amber-on-background; the others are quiet.
  const won=pips.filter(op=>op.text==='W');
  assert.ok(won.every(op=>op.color===card.PALETTE.bg));
  const lost=pips.filter(op=>op.text==='L');
  assert.ok(lost.every(op=>op.color===card.PALETTE.inkDim));
});

test('form keeps the last five results and drops anything unreadable',()=>{
  const built=card.gameCard(Object.assign({},DEEP,{sides:[
    Object.assign({},GAME.sides[0],
      {form:['W','L','W','W','L','W','T','W']}),
    Object.assign({},GAME.sides[1],{form:['W','?','win','l',null,'tie']})]}));
  assert.deepEqual(built.sides[0].form,['W','W','L','W','T','W'].slice(-5));
  // 'win' and 'tie' read as W and T by their first letter; '?' and null go.
  assert.deepEqual(built.sides[1].form,['W','W','L','T']);
});

test('each form row is drawn inside its own column, never across the divider',()=>{
  // A run is centred under its team now, so what must hold is that neither
  // run crosses into the other team's half: a clipped or straddling run
  // reads as the wrong team's season.
  const laid=card.layout(card.gameCard(DEEP),{measure,mark:null});
  const pips=laid.ops.filter(op=>op.op==='fill'&&op.w===26&&op.h===26);
  assert.ok(pips.length>0,'no form pips drawn');
  const divider=56+(card.WIDTH-56*2)/2;
  const left=pips.filter(op=>op.x<divider),right=pips.filter(op=>op.x>=divider);
  assert.ok(left.length&&right.length,'both sides carry a run');
  assert.ok(Math.max(...left.map(op=>op.x+op.w))<divider-20,
    'the away run runs into the divider');
  assert.ok(Math.min(...right.map(op=>op.x))>divider+20,
    'the home run runs into the divider');
});

test('the line-score panel is two rows tall whatever the period count',()=>{
  // The sides are the rows; the periods are the COLUMNS. Sizing by the
  // period count left an overtime game with a panel of empty space.
  const height=labels=>{
    const spec=Object.assign({},DEEP,{periods:Object.assign({},DEEP.periods,{
      labels,away:labels.map(()=>0),home:labels.map(()=>7)})});
    return card.layout(card.gameCard(spec),{measure,mark:null}).height;
  };
  assert.equal(height(['1','2','3','4']),height(['1','2','3','4','OT','2OT']));
});

test("the shared URL drops the reader's own back-link breadcrumb",()=>{
  // `from` records where THIS reader came from. Printed on a card it is
  // noise, and it says something about the sender rather than the game.
  const fs=require('node:fs');
  const vm=require('node:vm');
  const shell=fs.readFileSync(require('node:path')
    .join(__dirname,'..','ui','dashboard_shell.html'),'utf8');
  const source=shell.match(/function shareUrl\(\) \{[\s\S]*?\n\}(?=\n)/)?.[0];
  assert.ok(source,'shareUrl source found');
  const at=hash=>{
    const ctx={location:{host:'elocast.test',pathname:'/ui/dashboard.html',hash}};
    vm.runInNewContext(source+'\nthis.out=shareUrl();',ctx);
    return ctx.out;
  };
  assert.equal(at('#game=401874395&season=2026&from=%23section%3Dhome'),
    'elocast.test/ui/#game=401874395&season=2026');
  assert.equal(at('#from=%23section%3Dhome&game=9'),'elocast.test/ui/#game=9');
  assert.equal(at('#section=rankings&view=top25'),
    'elocast.test/ui/#section=rankings&view=top25');
});

// ---- The matchup strip: two teams, a column per measure, then the gap ----
const COMPARE = {
  label:'Matchup', columns:['Elo','Win chance','Bowling Merits'],
  awayName:'BYU', homeName:'Georgia',
  away:['1628','23%','14.221'], home:['1837','77%','19.880'],
  gapName:'Georgia', gap:['+209','+54 pts','+5.659'],
};
const withCompare = over =>
  card.gameCard(Object.assign({},GAME,{compare:Object.assign({},COMPARE,over)}));

test('a pregame card compares the two teams column by column',()=>{
  const drawn=texts(card.layout(withCompare({}),{measure,mark:null}));
  ['MATCHUP','ELO','WIN CHANCE','BOWLING MERITS'].forEach(h=>
    assert.ok(drawn.includes(h),'missing heading '+h));
  ['BYU','Georgia','1628','1837','23%','77%','14.221','19.880']
    .forEach(v=>assert.ok(drawn.includes(v),'missing '+v));
  // The gap row says WHOSE: a bare '+209' has no direction.
  assert.ok(drawn.includes('Georgia by'));
  ['+209','+54 pts','+5.659'].forEach(v=>
    assert.ok(drawn.includes(v),'missing gap '+v));
});

test('the gap row is in the amber the rest of the card leads with',()=>{
  const laid=card.layout(withCompare({}),{measure,mark:null});
  const gap=laid.ops.filter(op=>op.op==='text'&&op.text==='+209');
  assert.equal(gap.length,1);
  assert.equal(gap[0].color,card.PALETTE.amber);
});

test('a card with no gap row is a row shorter',()=>{
  const height=spec=>card.layout(spec,{measure,mark:null}).height;
  assert.equal(height(withCompare({gapName:'',gap:[]})),
               height(withCompare({}))-44);
});

test('a strip whose rows have slipped a column is not drawn at all',()=>{
  // Cells one column out of step would be read as fact and cannot be
  // corrected once the picture has been sent.
  assert.equal(withCompare({home:['1837','77%']}).compare,null);
  assert.equal(withCompare({gap:['+209']}).compare,null);
  assert.equal(withCompare({columns:[]}).compare,null);
  // And a strip with nothing in it at all is no strip, not an empty panel.
  assert.equal(withCompare({columns:[],away:[],home:[],gap:[]}).compare,null);
});

test('a strip carries at most four columns',()=>{
  const wide=withCompare({
    columns:['Elo','Win chance','Bowling Merits','Merits','Record'],
    away:['1','2','3','4','5'], home:['6','7','8','9','10'],
    gap:['a','b','c','d','e']});
  assert.equal(wide.compare.columns.length,4);
  assert.equal(wide.compare.away.length,4);
  assert.equal(wide.compare.gap.length,4);
});

test('the matchup strip is built from the numbers a page already has',()=>{
  const pct={away:23,home:77};
  const bowl=(a,h)=>({label:'Bowling Merits',away:a,home:h,decimals:3});
  // Favourite is the home side, so the gap row is signed its way.
  const full=card.matchup('BYU','Georgia',1628.4,1836.7,pct,bowl(14.221,19.880));
  assert.deepEqual(full.columns,['Elo','Win chance','Bowling Merits']);
  assert.deepEqual(full.away,['1628','23%','14.221']);
  assert.deepEqual(full.home,['1837','77%','19.880']);
  assert.equal(full.gapName,'Georgia');
  // Elo whole, the win-chance gap in POINTS and not percent, and the extra
  // column at the places it asked for.
  assert.deepEqual(full.gap,['+209','+54 pts','+5.659']);
  // A team ahead on Elo but BEHIND on another measure gets a signed minus
  // there, rather than a plus that would reverse what happened.
  const mixed=card.matchup('BYU','Georgia',1628,1837,pct,bowl(19.880,14.221));
  assert.equal(mixed.gap[2],'\u22125.659');
  // One side missing: the column is left out, not drawn blank.
  assert.deepEqual(card.matchup('BYU','Georgia',1628,1837,pct,
    bowl(null,19.880)).columns,['Elo','Win chance']);
  // No extra column at all, which is what the other three leagues pass.
  assert.deepEqual(card.matchup('BYU','Georgia',1628,1837,pct,null).columns,
    ['Elo','Win chance']);
  // The underdog named: when the away side is favoured, the row is its own.
  const flipped=card.matchup('BYU','Georgia',1837,1628,{away:77,home:23},null);
  assert.equal(flipped.gapName,'BYU');
  assert.deepEqual(flipped.gap,['+209','+54 pts']);
  // Elo alone, and win chance alone, each stand up on their own.
  assert.deepEqual(card.matchup('BYU','Georgia',1628,1837,null,null).columns,['Elo']);
  assert.deepEqual(card.matchup('BYU','Georgia',null,null,pct,null).columns,
    ['Win chance']);
  // Nothing to compare at all is no strip.
  assert.equal(card.matchup('BYU','Georgia',null,null,null,null),null);
});

test('the win-chance column keeps the decimals the page itself shows',()=>{
  // The NFL's sides read 83.1% and 16.9%; a strip that rounded them to
  // 83 and 17 would disagree with the card it is part of. College
  // football's own percentages are whole, and stay whole.
  const fine=card.matchup('Seattle','Philadelphia',1677,1350,
    {away:83.1,home:16.9},null);
  assert.deepEqual(fine.away,['1677','83.1%']);
  assert.deepEqual(fine.home,['1350','16.9%']);
  assert.equal(fine.gapName,'Seattle');
  assert.deepEqual(fine.gap,['+327','+66.2 pts']);
  const whole=card.matchup('BYU','Georgia',1628,1837,{away:23,home:77},null);
  assert.deepEqual(whole.away,['1628','23%']);
  assert.deepEqual(whole.gap,['+209','+54 pts']);
});

test('the gap is the one a reader gets by subtracting the drawn numbers',()=>{
  // 1836.7 - 1628.4 is 208.3, but the card draws 1837 and 1628, and a
  // reader who subtracts those two must not be contradicted by the row
  // underneath them.
  const raw=card.matchup('BYU','Georgia',1628.4,1836.7,null,null);
  assert.deepEqual(raw.away,['1628']);
  assert.deepEqual(raw.home,['1837']);
  assert.deepEqual(raw.gap,['+209']);
});

test('a long club name shrinks in the matchup strip before it is clipped',()=>{
  const laid=card.layout(withCompare(
    {awayName:'Portland Trail Blazers',homeName:'Charlotte Hornets'}),
    {measure,mark:null});
  const name=laid.ops.filter(op=>op.op==='text'
    &&op.text==='Portland Trail Blazers');
  assert.equal(name.length,1,'the whole name is drawn, not an ellipsis');
  // Smaller than the row beside it, which has room at the full size.
  const short=laid.ops.find(op=>op.op==='text'&&op.text==='Charlotte Hornets');
  assert.ok(/([0-9.]+)px/.exec(name[0].font)[1]
    < /([0-9.]+)px/.exec(short.font)[1]);
});

// ---------------------------------------------------------------------------
// The forecast card (2026-12-22). Austin, on the "cast" in Elocast: "what if
// the exportable graphics looked like a weather forecast". What is pinned
// here is that the weather is the MODEL'S number said in words -- never a
// reading invented where there is no chance to read, and never two
// favourites in one game.

const FORECAST={
  title:'Texas vs. Wake Forest',
  badges:['Upcoming'],
  separator:'vs.',
  bowl:{name:'Rose Bowl Game presented by Prudential',short:'Rose Bowl',
        logo:'assets/bowls/rose.png?v=abc1234567'},
  sides:[{name:'Texas',value:'45%',logo:'tex.png'},
         {name:'Wake Forest',value:'55%',logo:'wf.png'}]
};

test('the bowl is drawn with its mark on its own near-white sheet',()=>{
  const laid=card.layout(card.gameCard(FORECAST),{measure,mark:null});
  const drawn=texts(laid);
  assert.ok(drawn.includes('Rose Bowl Game presented by Prudential'),
    'the card does not name the bowl');
  const mark=laid.ops.find(op=>op.op==='image'&&/bowls\/rose/.test(op.src));
  assert.ok(mark,'the bowl mark is not drawn');
  // A bowl lockup loses a quarter to a half of its ink against this card's
  // background, so it sits on the paper it was drawn for -- not on the wash
  // of page ink a dim team mark gets.
  const sheet=laid.ops.filter(op=>op.op==='fill'&&op.color===card.PALETTE.sheet);
  assert.equal(sheet.length,1);
  assert.ok(sheet[0].x<mark.x&&sheet[0].y<mark.y,'the sheet is behind the mark');
  // A game with no bowl carries no strip at all.
  const plain=card.layout(card.gameCard(
    Object.assign({},FORECAST,{bowl:null})),{measure,mark:null});
  assert.equal(plain.ops.filter(
    op=>op.op==='fill'&&op.color===card.PALETTE.sheet).length,0);
  assert.ok(plain.height<laid.height,'the strip took no height');
});

test('the conditions are symmetric, so one game never has two favourites',()=>{
  const words=(a,h)=>texts(card.layout(card.gameCard(Object.assign({},FORECAST,
    {sides:[{name:'A',value:a+'%'},{name:'B',value:h+'%'}]})),
    {measure,mark:null}));
  // The same reading on both sides is only ever the even one.
  const even=words(50,50);
  assert.equal(even.filter(t=>t==='TOSS-UP').length,2);
  // A near-even game reads as a toss-up for BOTH, which is the honest
  // reading of 55/45 and not a tie in the bands.
  assert.equal(words(55,45).filter(t=>t==='TOSS-UP').length,2);
  [[66,34],[80,20],[95,5]].forEach(pair=>{
    const drawn=words(pair[0],pair[1]).filter(t=>/^[A-Z -]+$/.test(t)&&
      ['CLEAR','MOSTLY CLEAR','CLEARING','TOSS-UP','OVERCAST','STORMY','SEVERE']
        .includes(t));
    assert.equal(drawn.length,2,'two readings for '+pair.join('/'));
    assert.notEqual(drawn[0],drawn[1],
      pair.join('/')+' read the same on both sides');
  });
});

test('a score is never read as weather, and a missing chance is not zero',()=>{
  const final=card.gameCard({title:'A 34, B 21',separator:'at',
    sides:[{name:'A',value:'34',outcome:'won'},{name:'B',value:'21',outcome:'lost'}]});
  assert.equal(final.sides[0].chance,null,'a score became a chance');
  const drawn=texts(card.layout(final,{measure,mark:null}));
  assert.ok(drawn.includes('WON')&&drawn.includes('LOST'));
  assert.ok(!drawn.some(t=>t==='SEVERE'||t==='TOSS-UP'),
    'a score was given a forecast: '+drawn.join('|'));
  // `Number(null)` is 0 and `Number('')` is 0 -- a side with no chance must
  // not read as a team with none.
  assert.equal(card.gameCard({sides:[{name:'A',value:'—'},{name:'B',chance:''}]})
    .sides[1].chance,null);
  assert.equal(card.gameCard({sides:[{name:'A',chance:0,value:'0%'}]})
    .sides[0].chance,0,'a real zero chance must survive');
});

test('the bar is drawn only from two chances that make a whole game',()=>{
  const bars=spec=>card.layout(card.gameCard(spec),{measure,mark:null})
    .ops.filter(op=>op.op==='fill'&&op.h===18);
  assert.equal(bars(FORECAST).length,3,'track, share and its squared edge');
  // One side alone is half a claim: the card must not infer the other half.
  assert.equal(bars(Object.assign({},FORECAST,{sides:[
    {name:'A',value:'45%'},{name:'B',value:'—'}]})).length,0);
  // Two numbers that do not add up are not one game's split.
  assert.equal(bars(Object.assign({},FORECAST,{sides:[
    {name:'A',value:'45%'},{name:'B',value:'40%'}]})).length,0);
});

test("a played game's bar is labelled as the forecast from before it",()=>{
  const spec={title:'A 34, B 21',separator:'at',
    outlook:{away:28,home:72},
    sides:[{name:'A',value:'34',outcome:'lost'},{name:'B',value:'21',outcome:'won'}]};
  const laid=card.layout(card.gameCard(spec),{measure,mark:null});
  const drawn=texts(laid);
  assert.ok(drawn.includes('PREGAME FORECAST'),
    'an unlabelled bar on a final reads as a live chance');
  const share=laid.ops.filter(op=>op.op==='fill'&&op.h===18);
  assert.equal(share.length,3);
  // 28% of the inner width, give or take the rounding of the squared edge.
  const inner=card.WIDTH-56*2;
  assert.ok(Math.abs(share[1].w-inner*0.28)<2,'the bar is '+share[1].w);
  // A pair that is not a whole game is refused here too.
  assert.equal(card.gameCard(Object.assign({},spec,
    {outlook:{away:28,home:60}})).outlook,null);
});
