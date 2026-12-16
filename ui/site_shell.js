/* ONE LEAGUE SWITCHER AND ONE NAV, BUILT ONCE.
 *
 * ui/site_shell.css made the four mastheads look alike. This is the other
 * half: the three pages that BUILD their head -- ui/nfl.html, ui/nba.html and
 * ui/basketball.html -- had a `leagueButtons()` and a `tabButtons()` each,
 * nine controls' worth of DOM written out three times. They had already
 * drifted once in a way a reader could see: ui/basketball.html's picker
 * carried its own league-to-page map and sent every league but its own to
 * college football, so tapping NFL there opened the wrong sport. The fix was
 * to move the map into the registry; this moves the control.
 *
 * WHAT IS NOT HERE. The labels, the order, which leagues may be offered and
 * where each one lives all come from ui/ncaambb_app.js, the shared registry,
 * and this module takes it as an argument rather than reaching for a global.
 * Nor is any of a page's own behaviour: what a tab does when it is pressed is
 * the page's, passed in as `onPick`. This builds the controls and marks which
 * one is current, and nothing else.
 *
 * ui/dashboard.html does NOT use this. Football's head is static HTML with
 * real anchors -- `<a href="#section=stats">`, which middle-clicks and copies
 * as a link -- and that is better than a button, not worse. The two agree on
 * the markup the stylesheet needs: a `.leagues` box of controls, one marked
 * current, and a `nav.site-tabs` of the five sections. A fifth page should
 * copy whichever of the two fits it.
 */
(function (root, factory) {
  const api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.SiteShell = api;
})(typeof globalThis !== 'undefined' ? globalThis : this, function () {
  'use strict';

  /* The league pills.
   *
   * `registry` is the ncaambb_app module. `current` is this page's slug: it
   * is always offered, whatever its own `launched` flag says, because the
   * page drawing the control is the page you are looking at and hiding it
   * would leave the control with nothing pressed.
   *
   * `go` is how the page navigates, so a test can drive a click without
   * leaving the document. It defaults to setting window.location.
   */
  function leaguePills(host, registry, current, go) {
    if (!host) return [];
    const travel = go || function (url) { window.location.href = url; };
    const made = [];
    host.innerHTML = '';
    registry.launchedLeagues(current).forEach(function (entry) {
      const button = document.createElement('button');
      button.type = 'button';
      button.textContent = entry.picker;
      // The pill says NCAAF, NCAAM, NFL, NBA. An abbreviation is a poor
      // accessible name on its own, so the spelled-out league comes with it.
      button.title = entry.pickerTitle;
      button.setAttribute('aria-label', entry.pickerTitle);
      button.dataset.league = entry.slug;
      button.setAttribute('aria-pressed',
        entry.slug === current ? 'true' : 'false');
      button.addEventListener('click', function () {
        if (entry.slug === current) return;
        // WHERE a league lives comes from the registry. Each page used to
        // carry its own map, which could only name the leagues that existed
        // when it was written: the NBA pill basketball could not name opened
        // college football instead.
        travel(registry.pageFor(entry.slug));
      });
      host.appendChild(button);
      made.push(button);
    });
    return made;
  }

  /* The five section tabs.
   *
   * `options.current` is the open tab. `options.ready(name)` says whether a
   * tab can be drawn at all on this page -- the registry lists five, and a
   * league shows only the ones it has data behind. `options.onPick(name)` is
   * what pressing one does.
   *
   * `options.hideUnready` is the one place the three pages disagreed, and
   * both answers are defensible, so it is a choice rather than a silent
   * default: the NBA page LEAVES OUT a tab it cannot draw, the NFL and
   * basketball pages draw it DISABLED, which says the league has that tab
   * and this season has nothing in it. Whichever a page passes, a tab that
   * is not ready is never marked current.
   */
  function navTabs(host, registry, options) {
    if (!host) return [];
    const opts = options || {};
    const ready = opts.ready || function () { return true; };
    const made = [];
    host.innerHTML = '';
    registry.tabs().forEach(function (pair) {
      const name = pair[0];
      const can = ready(name) === true;
      if (!can && opts.hideUnready) return;
      const button = document.createElement('button');
      button.type = 'button';
      button.textContent = pair[1];
      button.dataset.tab = name;
      if (!can) button.disabled = true;
      button.setAttribute('aria-pressed', String(can && name === opts.current));
      button.addEventListener('click', function () {
        if (!can) return;
        if (opts.onPick) opts.onPick(name);
      });
      host.appendChild(button);
      made.push(button);
    });
    return made;
  }

  /* THE TEAM-PAGE TAB BAR, for the three leagues that hold a club on one
   * scroll.
   *
   * Football's team page routes: nine tabs, each its own URL, built in
   * ui/dashboard_shell.html. The other three render a club as one long page
   * -- the NBA's measured 4,034px -- with no way to reach any of it but the
   * scrollbar. This gives those three the SAME BAR over the sections they
   * already have, so the four read alike, and it says plainly what it is by
   * moving the reader rather than changing the page.
   *
   * `sections` is [[id, label], ...] in page order; the caller has already
   * put those ids on its own headings, because only the page knows which of
   * its headings is a section. A bar of fewer than two is not a bar, and is
   * not drawn at all.
   *
   * The current section is marked from what is ON SCREEN, not from the last
   * link pressed: a reader who scrolls has moved too, and a bar that only
   * follows clicks would point at the wrong place for the rest of the page.
   */
  function teamTabs(host, sections, options) {
    const opts = options || {};
    const doc = opts.document || (host && host.ownerDocument) || document;
    const usable = (sections || []).filter(function (pair) {
      return pair && pair[0] && pair[1] && doc.getElementById(pair[0]);
    });
    if (usable.length < 2) return null;
    const nav = doc.createElement('nav');
    nav.className = 'team-tabs';
    nav.setAttribute('aria-label', 'Sections of this club page');
    const links = usable.map(function (pair, index) {
      const link = doc.createElement('a');
      link.href = '#' + pair[0];
      link.textContent = pair[1];
      link.dataset.section = pair[0];
      if (index === 0) link.setAttribute('aria-current', 'page');
      nav.appendChild(link);
      return link;
    });
    host.appendChild(nav);
    // An anchor whose href is a bare fragment would be written into the URL,
    // and all three pages route on the hash -- a '#roster' in the bar would
    // throw the reader off the club entirely. So the press scrolls and the
    // URL is left alone.
    links.forEach(function (link) {
      link.addEventListener('click', function (event) {
        event.preventDefault();
        const target = doc.getElementById(link.dataset.section);
        if (target && target.scrollIntoView) {
          target.scrollIntoView({ block: 'start',
            behavior: opts.behavior || 'smooth' });
        }
        mark(link.dataset.section);
      });
    });
    function mark(id) {
      links.forEach(function (link) {
        if (link.dataset.section === id) link.setAttribute('aria-current', 'page');
        else link.removeAttribute('aria-current');
      });
    }
    /* WHICH SECTION THE READER IS IN, from ALL the headings.
     *
     * Codex, P2 on #291, and it was right: reading only the INTERSECTING
     * entries of an IntersectionObserver callback cannot answer this when the
     * reader scrolls UP. Coming back from the coaches table into a long
     * schedule, the coaches heading merely EXITS -- the callback gets one
     * non-intersecting entry -- while the schedule's heading is far above the
     * viewport and intersects nothing either. The bar stayed on Head coaches
     * for the whole of the schedule.
     *
     * An observer is the wrong instrument here for a second reason, measured
     * on a real page: it fires only when a heading CROSSES the edge, so on a
     * club short enough that every heading is on screen at once it never
     * fires at all, and the bar never moved. (Chromium 1243 does resolve a
     * percentage rootMargin's top and bottom against HEIGHT, not width, so
     * the band was not empty -- the other half of that review did not hold.
     * There is no band now either way.)
     *
     * So the position is read on scroll, from every heading: the last one at
     * or above the reading line. The line is near the top of the viewport,
     * not a third of the way down -- at a third, a SHORT section scrolled to
     * the top puts the NEXT heading above the line too, and the bar jumps one
     * ahead of the reader.
     */
    const view = opts.window
      || (typeof window !== 'undefined' ? window : null);
    const READING_LINE = 150;
    function current() {
      const line = Math.min((view && view.innerHeight ? view.innerHeight : 0) / 3,
        READING_LINE);
      // AT THE BOTTOM, the last section is the one being read, whether or not
      // its heading ever reaches the line. Measured on an NCAAM club page:
      // scrolled to its maximum of 1,613, the Roster heading was still 332px
      // down, so the bar said Season while the roster filled the screen. A
      // short last section can never pass the line, and the reader can go no
      // further to make it.
      const page = doc.documentElement;
      if (view && page && view.innerHeight
          && view.scrollY + view.innerHeight >= page.scrollHeight - 2) {
        return usable[usable.length - 1][0];
      }
      let answer = usable[0][0];
      usable.forEach(function (pair) {
        const node = doc.getElementById(pair[0]);
        if (node && node.getBoundingClientRect
            && node.getBoundingClientRect().top <= line) answer = pair[0];
      });
      return answer;
    }
    nav.recompute = function () { mark(current()); };
    if (view && view.addEventListener) {
      let waiting = false;
      view.addEventListener('scroll', function () {
        if (waiting) return;
        waiting = true;
        const run = function () { waiting = false; nav.recompute(); };
        if (view.requestAnimationFrame) view.requestAnimationFrame(run);
        else run();
      }, { passive: true });
    }
    return nav;
  }

  /* THE CLUB'S OWN COLOR ON ITS HERO.
   *
   * ui/team_page.css tints the hero with --team-profile-color and the rest of
   * the page with --team-page-color, and football has set both since its team
   * page was built. The other three leagues set neither, so every club in
   * them drew the sheet's neutral tint. src/generate_club_brand_colors.py now
   * writes window.CLUB_BRAND_COLORS for the three.
   *
   * The page variable goes on BODY, not :root: a custom property resolves
   * against the element it is declared on, and the sheet declares --tm-school
   * on `body:has(.team-hero)`, which :root is the parent of.
   *
   * A club with no chromatic color has no entry, and then both variables are
   * REMOVED rather than left alone -- the body one outlives the panel that
   * set it, so a silver-and-black club opened after a red one would otherwise
   * wear the red one's tint.
   */
  function clubColor(league, key, table) {
    const colors = table
      || (typeof window !== 'undefined' && window.CLUB_BRAND_COLORS) || {};
    const found = (colors[league] || {})[key];
    return /^#[0-9a-f]{6}$/i.test(String(found)) ? String(found).toLowerCase() : null;
  }

  function paintClub(hero, league, key, options) {
    const opts = options || {};
    const doc = opts.document || (hero && hero.ownerDocument)
      || (typeof document !== 'undefined' ? document : null);
    const color = clubColor(league, key, opts.colors);
    const body = doc && doc.body;
    if (color) {
      if (body) body.style.setProperty('--team-page-color', color);
      if (hero) hero.style.setProperty('--team-profile-color', color);
    } else {
      if (body) body.style.removeProperty('--team-page-color');
      if (hero) hero.style.removeProperty('--team-profile-color');
    }
    return color;
  }

  return {
    leaguePills: leaguePills, navTabs: navTabs, teamTabs: teamTabs,
    clubColor: clubColor, paintClub: paintClub
  };
});
