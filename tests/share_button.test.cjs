// The Share button: what gets painted, and where the picture goes.
//
// The canvas here is a RECORDING context -- it keeps every call in order --
// so these tests assert the thing a reader would see: that a card is painted
// in paint order, that an image which failed to load is skipped rather than
// drawn as a blank box, that a wide mark is letterboxed rather than
// stretched, and that the button reaches the share sheet on a phone and a
// download on a desktop.
//
// The branch that matters most is the one no desktop browser exercises:
// `navigator.share` exists on desktop Chrome and REFUSES files, so asking
// `canShare` with the real file in hand is the only honest test of whether
// the sheet will take it. A reader who dismisses the sheet must get nothing
// -- not a surprise file in their Downloads folder.
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {JSDOM}=require('jsdom');
const cards=require('../ui/share_card.js');
const share=require('../ui/share_button.js');

function recordingCanvas(){
  const calls=[];
  const ctx={
    calls,
    fillStyle:'',font:'',textAlign:'',textBaseline:'',letterSpacing:'0px',
    beginPath(){calls.push(['beginPath']);},
    closePath(){calls.push(['closePath']);},
    rect(...a){calls.push(['rect',...a]);},
    moveTo(...a){calls.push(['moveTo',...a]);},
    arcTo(...a){calls.push(['arcTo',...a]);},
    fill(){calls.push(['fill',this.fillStyle]);},
    fillText(text,x,y){calls.push(['fillText',text,x,y,this.font,this.fillStyle,this.textAlign]);},
    drawImage(img,x,y,w,h){calls.push(['drawImage',img.name,x,y,w,h]);},
    measureText(value){
      const match=/([0-9]+(?:\.[0-9]+)?)px/.exec(String(this.font));
      return {width:String(value).length*(match?Number(match[1]):16)*0.6};
    }
  };
  return {width:0,height:0,calls,getContext:()=>ctx};
}

const GAME=cards.gameCard({
  league:'College Football',title:'Ohio State 34, Michigan 21',
  badges:['Final'],
  sides:[{name:'Michigan',value:'21',logo:'mich.png',outcome:'lost'},
         {name:'Ohio State',value:'34',logo:'osu.png',outcome:'won'}],
  url:'elocast.app/#game=401',slug:'osu-mich'
});

test('paint draws every operation in order, in the card palette',()=>{
  const canvas=recordingCanvas();
  const laid=cards.layout(GAME,{measure:(v,f)=>String(v).length*18,mark:null});
  share.paint(canvas,laid,new Map([
    ['mich.png',{name:'mich',naturalWidth:200,naturalHeight:200}],
    ['osu.png',{name:'osu',naturalWidth:200,naturalHeight:200}]
  ]));
  assert.equal(canvas.width,1080);
  assert.equal(canvas.height,laid.height);
  const fills=canvas.calls.filter(c=>c[0]==='fill');
  // The first thing painted is the background, over the whole card.
  assert.equal(fills[0][1],cards.PALETTE.bg);
  const written=canvas.calls.filter(c=>c[0]==='fillText').map(c=>c[1]);
  assert.ok(written.includes('Ohio State 34, Michigan 21'));
  assert.ok(written.includes('34'));
  assert.deepEqual(canvas.calls.filter(c=>c[0]==='drawImage').map(c=>c[1]),
    ['mich','osu']);
});

test('an image that failed to load is skipped, not drawn as a blank box',()=>{
  const canvas=recordingCanvas();
  const laid=cards.layout(GAME,{measure:(v,f)=>String(v).length*18,mark:null});
  // Only one of the two marks loaded.
  share.paint(canvas,laid,new Map([['osu.png',{name:'osu',naturalWidth:64,naturalHeight:64}]]));
  assert.deepEqual(canvas.calls.filter(c=>c[0]==='drawImage').map(c=>c[1]),['osu']);
  // And the rest of the card is still there.
  assert.ok(canvas.calls.some(c=>c[0]==='fillText'&&c[1]==='34'));
});

test('a wide mark is letterboxed inside its box, never stretched',()=>{
  const canvas=recordingCanvas();
  const laid={width:100,height:100,ops:[{op:'image',src:'wide.png',x:10,y:10,w:40,h:40}]};
  share.paint(canvas,laid,new Map([['wide.png',{name:'wide',naturalWidth:400,naturalHeight:100}]]));
  const [,,x,y,w,h]=canvas.calls.find(c=>c[0]==='drawImage');
  assert.equal(w,40);
  assert.equal(h,10);
  // Centred in the box it was given.
  assert.equal(x,10);
  assert.equal(y,25);
});

test('a rounded fill is a path, a square one is a rect',()=>{
  const canvas=recordingCanvas();
  share.paint(canvas,{width:10,height:10,ops:[
    {op:'fill',x:0,y:0,w:10,h:10,color:'#000',radius:0},
    {op:'fill',x:0,y:0,w:10,h:10,color:'#111',radius:4}
  ]},new Map());
  assert.equal(canvas.calls.filter(c=>c[0]==='rect').length,1);
  assert.equal(canvas.calls.filter(c=>c[0]==='arcTo').length,4);
});

test('canShareFile asks the platform with the file in hand',()=>{
  const file={name:'card.png'};
  assert.equal(share.canShareFile(null,file),false);
  // Desktop Chrome: share exists, files refused.
  assert.equal(share.canShareFile(
    {share(){},canShare:()=>false},file),false);
  // No canShare at all is not a yes.
  assert.equal(share.canShareFile({share(){}},file),false);
  let asked=null;
  assert.equal(share.canShareFile(
    {share(){},canShare:(data)=>{asked=data;return true;}},file),true);
  assert.deepEqual(asked,{files:[file]});
});

function harness(options){
  const opts=options||{};
  const dom=new JSDOM('<!doctype html><body></body>',{url:'https://elocast.test/'});
  const doc=dom.window.document;
  const canvas=recordingCanvas();
  canvas.toBlob=(done)=>done(new Blob(['png'],{type:'image/png'}));
  if(opts.noBlob) delete canvas.toBlob;
  const downloads=[];
  const realCreate=doc.createElement.bind(doc);
  doc.createElement=(tag)=>{
    const node=realCreate(tag);
    if(tag==='a') node.click=function(){downloads.push(this.download);};
    return node;
  };
  return {dom,doc,canvas,downloads};
}

test('on a phone the card goes to the share sheet, with the file attached',async()=>{
  const h=harness();
  const shared=[];
  const outcome=await share.shareImage(GAME,{
    document:h.doc,canvas:h.canvas,mark:null,
    navigator:{canShare:()=>true,share:(data)=>{shared.push(data);return Promise.resolve();}}
  });
  assert.equal(outcome,'shared');
  assert.equal(shared.length,1);
  assert.equal(shared[0].files.length,1);
  assert.equal(shared[0].files[0].name,'elocast-osu-mich.png');
  assert.equal(shared[0].files[0].type,'image/png');
  assert.deepEqual(h.downloads,[],'nothing was downloaded as well');
});

test('on a desktop the card is downloaded, named for the card',async()=>{
  const h=harness();
  const outcome=await share.shareImage(GAME,{
    document:h.doc,canvas:h.canvas,mark:null,
    navigator:{share(){throw new Error('never called');},canShare:()=>false}
  });
  assert.equal(outcome,'downloaded');
  assert.deepEqual(h.downloads,['elocast-osu-mich.png']);
});

test('a reader who dismisses the sheet gets no surprise download',async()=>{
  const h=harness();
  const abort=Object.assign(new Error('cancelled'),{name:'AbortError'});
  const outcome=await share.shareImage(GAME,{
    document:h.doc,canvas:h.canvas,mark:null,
    navigator:{canShare:()=>true,share:()=>Promise.reject(abort)}
  });
  assert.equal(outcome,'cancelled');
  assert.deepEqual(h.downloads,[]);
});

test('an expired tap (NotAllowedError) still gets the reader their file',async()=>{
  // Not a dismissal: the permission or the tap's transient activation
  // failed, which a cold cache can cause while the fonts and marks load.
  // Treating it as a cancel leaves no sheet, no file and nothing said.
  const h=harness();
  const denied=Object.assign(new Error('not allowed'),{name:'NotAllowedError'});
  const outcome=await share.shareImage(GAME,{
    document:h.doc,canvas:h.canvas,mark:null,
    navigator:{canShare:()=>true,share:()=>Promise.reject(denied)}
  });
  assert.equal(outcome,'downloaded');
  assert.deepEqual(h.downloads,['elocast-osu-mich.png']);
});

test('a share that fails for any other reason falls back to the download',async()=>{
  const h=harness();
  const outcome=await share.shareImage(GAME,{
    document:h.doc,canvas:h.canvas,mark:null,
    navigator:{canShare:()=>true,
               share:()=>Promise.reject(new Error('no target'))}
  });
  assert.equal(outcome,'downloaded');
  assert.deepEqual(h.downloads,['elocast-osu-mich.png']);
});

test('a canvas that cannot export an image fails rather than pretending',async()=>{
  const h=harness({noBlob:true});
  await assert.rejects(share.shareImage(GAME,{
    document:h.doc,canvas:h.canvas,mark:null,navigator:{canShare:()=>false}
  }),/cannot export/);
});

test('the button says what it is doing and goes back to Share',async()=>{
  const h=harness();
  const button=share.control(GAME,{document:h.doc});
  h.doc.body.appendChild(button);
  assert.equal(button.textContent,'Share');
  const running=share.run(button,{document:h.doc,canvas:h.canvas,mark:null,
    navigator:{canShare:()=>false}});
  assert.equal(button.disabled,true);
  assert.equal(button.textContent,'Preparing…');
  assert.equal(await running,'downloaded');
  assert.equal(button.disabled,false);
  assert.equal(button.textContent,'Saved');
});

test('a card built when the button is tapped, not when it was drawn',async()=>{
  const h=harness();
  let season=2025;
  const button=share.control(()=>cards.boardCard({
    title:'Elo Top 25',rows:[{name:'Team',value:String(season)}],slug:'board'
  }),{document:h.doc});
  season=2026;
  await share.run(button,{document:h.doc,canvas:h.canvas,mark:null,
    navigator:{canShare:()=>false}});
  assert.ok(h.canvas.calls.some(c=>c[0]==='fillText'&&c[1]==='2026'),
    'the card carries the value the page held at the tap, not at render');
});

test('a share that throws leaves the button usable and says so',async()=>{
  const h=harness({noBlob:true});
  const button=share.control(GAME,{document:h.doc});
  const warned=[];
  const realWarn=console.warn;
  console.warn=(...args)=>warned.push(args[0]);
  try{
    assert.equal(await share.run(button,{document:h.doc,canvas:h.canvas,
      mark:null,navigator:{canShare:()=>false}}),'failed');
  } finally { console.warn=realWarn; }
  assert.equal(button.disabled,false);
  assert.equal(button.textContent,'Couldn’t share');
  assert.deepEqual(warned,['share card failed']);
});

test('one listener serves every button, including one added later',async()=>{
  const h=harness();
  share.attach(h.doc.body,{document:h.doc,canvas:h.canvas,mark:null,
    navigator:{canShare:()=>false}});
  const later=share.control(GAME,{document:h.doc});
  h.doc.body.appendChild(later);
  later.click();
  // The handler runs synchronously up to the async work.
  assert.equal(later.textContent,'Preparing…');
  await new Promise(done=>setTimeout(done,0));
  await new Promise(done=>setTimeout(done,0));
  assert.deepEqual(h.downloads,['elocast-osu-mich.png'],'one tap, one file');
});

test('attaching twice binds one listener, not two',()=>{
  // Two listeners would make two files from one tap. The real document is
  // not the thing to measure that on -- the busy guard below would hide it
  // -- so the binding itself is counted.
  let bound=0;
  const host={addEventListener(){bound+=1;}};
  share.attach(host,{});
  share.attach(host,{});
  assert.equal(bound,1);
});

test('a second tap while the first is drawing makes no second file',async()=>{
  const h=harness();
  const button=share.control(GAME,{document:h.doc});
  const options={document:h.doc,canvas:h.canvas,mark:null,
                 navigator:{canShare:()=>false}};
  const first=share.run(button,options);
  const second=share.run(button,options);
  assert.equal(await second,'busy');
  assert.equal(await first,'downloaded');
  assert.deepEqual(h.downloads,['elocast-osu-mich.png']);
});

test('a button whose card has gone says so rather than doing nothing',async()=>{
  const h=harness();
  const button=h.doc.createElement('button');
  button.setAttribute(share.ATTR,'nope');
  button.textContent='Share';
  assert.equal(await share.run(button,{document:h.doc}),'missing');
  assert.equal(button.textContent,'Unavailable');
  assert.equal(button.disabled,false);
});

test('markup carries a key, never the card, so a team name cannot break it',()=>{
  const markup=share.html(cards.gameCard({title:'Texas A&M "Aggies" <b>',
    sides:[{name:'Texas A&M'}],slug:'tamu'}));
  assert.ok(/data-share-key="s\d+"/.test(markup),markup);
  assert.ok(!markup.includes('Aggies'),markup);
  assert.ok(markup.includes('>Share</button>'));
});

test('the mark is taken from the masthead the page already resolved',()=>{
  const dom=new JSDOM('<!doctype html><body><span class="masthead-mark">'
    +'<img src="brand/mark.svg"></span></body>',{url:'https://elocast.test/ui/'});
  assert.equal(share.markUrl(dom.window.document),
    'https://elocast.test/ui/brand/mark.svg');
  const bare=new JSDOM('<!doctype html><body></body>');
  assert.equal(share.markUrl(bare.window.document),null);
});
