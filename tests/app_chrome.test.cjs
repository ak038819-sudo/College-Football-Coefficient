// The chrome that only exists in an installed window.
//
// Driven through the real dashboard in jsdom, because what breaks here is the
// wiring: a bottom bar that never lights up the section you are on, a bar whose
// five destinations drift from the masthead's five, an installed window that
// still shows the browser's own navigation. The CSS that hides each one is
// checked in a real browser instead -- jsdom resolves a stylesheet far enough
// to be misleading and not far enough to be evidence.
const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const {JSDOM,ResourceLoader,VirtualConsole}=require('jsdom');
const {execFileSync}=require('node:child_process');
const root=path.resolve(__dirname,'..');
execFileSync('python3',['build_dashboard.py','--reuse-exports'],{cwd:root});

class LocalAssets extends ResourceLoader {
  fetch(url){
    const filename=path.resolve(root,'.'+new URL(url).pathname);
    if(!filename.startsWith(root+path.sep)||!filename.endsWith('.js')) return null;
    return Promise.resolve(fs.readFileSync(filename));
  }
}
// A DEADLINE IN SECONDS, NOT A COUNT OF TICKS. This file boots the whole
// dashboard once per test, and `node --test` runs every file in parallel, so
// how much of a 10ms tick is this page's work depends on what the other
// files are doing on the same two cores. A tick count was therefore a budget
// that shrank as the suite grew: 300 ticks died once when a test was added
// here, 500 died on CI when tests were added to ANOTHER file entirely, both
// times with the page perfectly correct. A wall-clock ceiling cannot be
// eroded that way, and weakens nothing -- a page that never boots still
// fails, 30 seconds later.
const BOOT_CEILING_MS=30000;
async function until(w,predicate){
  const deadline=Date.now()+BOOT_CEILING_MS;
  while(Date.now()<deadline){if(predicate()) return;await new Promise(r=>setTimeout(r,10));}
  if(predicate()) return;
  throw new Error('never reached');
}
/** The bar is static markup, so it is in the DOM before a single script has
    run. Every assertion here is about what the scripts do to it, and closing
    the window with its own requests still open throws inside jsdom. */
const booted=(w,d)=>until(w,()=>w.CfbNavigation&&d.querySelector('#content').firstElementChild);

/** @param display what matchMedia should report for the display-mode query. */
function open({standalone=false,display=false}={}){
  const vc=new VirtualConsole();const errors=[];vc.on('jsdomError',e=>errors.push(e.message));
  const dom=new JSDOM(fs.readFileSync(path.join(root,'ui/dashboard.html'),'utf8'),{
    url:'http://dashboard.test/ui/dashboard.html',runScripts:'dangerously',
    resources:new LocalAssets(),pretendToBeVisual:true,virtualConsole:vc,
    beforeParse(w){
      // The real signal, not a stand-in for it: the page asks matchMedia for
      // the display-mode query and nothing else decides this.
      w.matchMedia=query=>({matches:/display-mode/.test(query)?display:false,
        media:query,addEventListener(){},removeEventListener(){},
        addListener(){},removeListener(){}});
      if(standalone) Object.defineProperty(w.navigator,'standalone',{value:true,configurable:true});
      w.scrollTo=()=>{};w.HTMLElement.prototype.scrollIntoView=()=>{};
      w.fetch=async url=>({ok:true,json:async()=>JSON.parse(
        fs.readFileSync(path.join(root,'ui',String(url).split('?')[0]),'utf8'))});
    }});
  return {dom,w:dom.window,d:dom.window.document,errors};
}

test('the masthead draws the five tabs every league draws',async()=>{
  // Austin, 2026-10-29: one nav across the three leagues. The NFL and
  // basketball pages BUILD their rows from the registry, so they cannot
  // drift; this page's are hand-written markup, which can. The labels and
  // the order are what a reader crossing leagues sees, so both are pinned.
  const leagues=require(path.join(root,'ui','ncaambb_app.js'));
  const {dom,d}=open();
  try {
    await booted(dom.window,d);
    const drawn=Array.from(d.querySelectorAll('#tabs a'),
      a=>[a.dataset.section==='rankings'?'standings':a.dataset.section,
          a.textContent.trim()]);
    assert.deepEqual(drawn,leagues.tabs());
  } finally { dom.window.close(); }
});

test('every tab carries the icon and the label the bottom bar needs',async()=>{
  // THERE IS ONE BAR NOW. `#app-tabs` was a second bottom bar, drawn only in
  // an installed window and only on this page; the masthead's own five tabs
  // are the bar at the foot of a phone screen for all four leagues. So what
  // used to be "the two navigations agree" is "the one navigation carries
  // what the bar needs": an icon that draws, a label of its own, and a real
  // href. The icons the three built heads use are in ui/site_shell.js and are
  // held to these by `tests/site_shell.test.cjs`.
  const {dom,d}=open();
  try {
    await booted(dom.window,d);
    const tabs=Array.from(d.querySelectorAll('#tabs a'));
    assert.ok(tabs.length>=5,'the masthead lost its tabs');
    assert.equal(d.querySelector('#app-tabs'),null,'the second bottom bar is back');
    for(const a of tabs){
      // An empty <svg> satisfies a search for an icon and draws nothing, so
      // the shapes inside it are what is actually checked.
      const icon=a.querySelector('svg[viewBox]');
      assert.ok(icon,a.dataset.section+' has no icon');
      assert.ok(icon.querySelector('path,circle,rect,polyline,polygon'),
        a.dataset.section+' has an empty icon');
      assert.ok(a.querySelector('span').textContent.trim(),a.dataset.section+' has no label');
      assert.equal(a.getAttribute('href'),'#section='+a.dataset.section);
    }
  } finally { dom.window.close(); }
});

test('a browser tab keeps the browser chrome',async()=>{
  const {dom,d,errors}=open();
  try {
    await booted(dom.window,d);
    assert.equal(d.body.classList.contains('is-app'),false);
    // The three About links stay in the masthead, where the site has them.
    assert.equal(d.querySelectorAll('.header-links a').length,3);
    assert.deepEqual(Array.from(errors),[]);
  } finally { dom.window.close(); }
});

test('display-mode standalone is what turns the app chrome on',async()=>{
  const {dom,d}=open({display:true});
  try {
    await booted(dom.window,d);
    assert.ok(d.body.classList.contains('is-app'),'display-mode standalone did not register');
  } finally { dom.window.close(); }
});

test('an older iPhone is recognised by navigator.standalone alone',async()=>{
  // iOS only learned the display-mode query in 16.4; before that this flag was
  // the only way to tell an installed window from a Safari tab.
  const {dom,d}=open({standalone:true,display:false});
  try {
    await booted(dom.window,d);
    assert.ok(d.body.classList.contains('is-app'),'navigator.standalone was ignored');
  } finally { dom.window.close(); }
});

test('the one bar marks the section you are on',async()=>{
  const {dom,w,d}=open({display:true});
  const current=()=>{
    const a=d.querySelector('#tabs a[aria-current="page"]');
    return a&&a.dataset.section;
  };
  try {
    await booted(w,d);
    for(const [hash,expected] of [['#section=home','home'],['#section=people','people'],
                                  ['#section=rankings','rankings'],
                                  // A section the bar has no entry of its own
                                  // for still lights the entry it lives under.
                                  ['#section=games','home'],['#section=playoff','stats']]){
      w.location.hash=hash;
      await until(w,()=>current()===expected);
      assert.equal(current(),expected,hash);
      // Exactly one: the bar painting two tabs at once is the fault this
      // whole change was about, in its other form.
      assert.equal(d.querySelectorAll('#tabs a[aria-current="page"]').length,1,hash);
      assert.ok(d.querySelector('#tabs a[aria-current="page"]').classList.contains('active'));
    }
  } finally { dom.window.close(); }
});
