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
  /* THE FIVE TAB ICONS, in one place.
   *
   * On a phone the five tabs are a bar along the bottom of the screen, and
   * five words in a 37px strip read as a footer rather than as the way
   * around the site. An icon above each word is what a reader recognises
   * there. Football drew these in a bar of its own, `.app-tabs`, shown only
   * in the installed app; the other three leagues had no icons at all and
   * no mark on the tab you were on, which is the fault this fixes.
   *
   * The paths are the ones football already drew. ui/dashboard_shell.html
   * still carries them literally, because football's masthead is static HTML
   * and loads no script; `tests/site_shell.test.cjs` holds the two copies to
   * each other so they cannot drift apart in silence.
   *
   * `rankings` is football's own name for the section the registry calls
   * `standings`. Both resolve to the same icon so one map serves both heads.
   */
  const TAB_ICON_PATHS = {
    home: ['M3 11.4 12 4l9 7.4', 'M5.7 9.8V20h12.6V9.8', 'M10 20v-4.6h4V20'],
    stats: ['M4 20h16', 'M7 20V12.5', 'M12 20V5', 'M17 20v-5'],
    standings: ['M7 4h10v4.6a5 5 0 0 1-10 0V4Z',
                'M7 5.6H4.4v1.5A3.6 3.6 0 0 0 8 10.7',
                'M17 5.6h2.6v1.5A3.6 3.6 0 0 1 16 10.7',
                'M12 13.6V17', 'M8 20h8'],
    teams: ['M12 3.6 19 6.1v5.3c0 4.2-2.8 7.3-7 9-4.2-1.7-7-4.8-7-9V6.1l7-2.5Z'],
    people: ['M5.4 20a6.6 6.6 0 0 1 13.2 0']
  };

  const TAB_ICON_CIRCLES = { people: { cx: 12, cy: 8.2, r: 3.5 } };

  function tabIconPaths(name) {
    const key = name === 'rankings' ? 'standings' : name;
    return TAB_ICON_PATHS[key] ? TAB_ICON_PATHS[key].slice() : null;
  }

  /* The icon as an <svg> element, or null for a tab with no icon. The
   * element is built rather than written as a string so a page with a
   * Content-Security-Policy and no innerHTML still gets it. */
  function tabIcon(name, doc) {
    const paths = tabIconPaths(name);
    if (!paths) return null;
    const where = doc || (typeof document !== 'undefined' ? document : null);
    if (!where) return null;
    const NS = 'http://www.w3.org/2000/svg';
    const svg = where.createElementNS(NS, 'svg');
    svg.setAttribute('viewBox', '0 0 24 24');
    svg.setAttribute('fill', 'none');
    svg.setAttribute('stroke', 'currentColor');
    svg.setAttribute('stroke-width', '1.7');
    svg.setAttribute('stroke-linecap', 'round');
    svg.setAttribute('stroke-linejoin', 'round');
    // The word beside it is the accessible name; the drawing adds nothing a
    // screen reader needs and must not be announced twice.
    svg.setAttribute('aria-hidden', 'true');
    svg.setAttribute('focusable', 'false');
    const circle = TAB_ICON_CIRCLES[name === 'rankings' ? 'standings' : name];
    if (circle) {
      const node = where.createElementNS(NS, 'circle');
      node.setAttribute('cx', String(circle.cx));
      node.setAttribute('cy', String(circle.cy));
      node.setAttribute('r', String(circle.r));
      svg.appendChild(node);
    }
    paths.forEach(function (d) {
      const node = where.createElementNS(NS, 'path');
      node.setAttribute('d', d);
      svg.appendChild(node);
    });
    return svg;
  }

  function navTabs(host, registry, options) {
    if (!host) return [];
    const opts = options || {};
    const ready = opts.ready || function () { return true; };
    const doc = host.ownerDocument || document;
    const made = [];
    host.innerHTML = '';
    registry.tabs().forEach(function (pair) {
      const name = pair[0];
      const can = ready(name) === true;
      if (!can && opts.hideUnready) return;
      const current = can && name === opts.current;
      // A SECTION HAS AN ADDRESS, SO A TAB IS A LINK. Every one of these
      // five has had a real URL all along -- `#league=nfl&section=teams`
      // works typed -- but the control was a <button>, so it could not be
      // middle-clicked, copied or sent. `options.href(name)` is the page's
      // own hash builder, the same one its route handler writes, so the
      // link and the press are one route by construction. A page that
      // passes none keeps buttons; a tab this league cannot draw stays a
      // disabled button, because an <a> cannot be disabled.
      const link = can && typeof opts.href === 'function';
      const tab = doc.createElement(link ? 'a' : 'button');
      if (link) {
        tab.setAttribute('href', opts.href(name));
      } else {
        tab.type = 'button';
        if (!can) tab.disabled = true;
      }
      const icon = tabIcon(name, doc);
      if (icon) tab.appendChild(icon);
      // The label is its own element so the phone bar can stack it under
      // the icon and clip it rather than wrap the pair.
      const label = doc.createElement('span');
      label.textContent = pair[1];
      tab.appendChild(label);
      tab.dataset.tab = name;
      // aria-current is what a navigation link says; aria-pressed is what a
      // button says. ui/site_shell.css paints both the same.
      if (link) {
        if (current) tab.setAttribute('aria-current', 'page');
      } else {
        tab.setAttribute('aria-pressed', String(current));
      }
      tab.addEventListener('click', function (event) {
        if (!can) return;
        // A MODIFIED CLICK IS THE READER ASKING THE BROWSER, NOT THE PAGE.
        // Cmd or Ctrl opens the section in a new tab, Shift in a new window,
        // and the middle button in a background tab -- which is the whole
        // reason these are links rather than buttons. Routing here instead
        // would take that away and move the tab they were reading from.
        if (link && event && (event.metaKey || event.ctrlKey || event.shiftKey
            || event.altKey
            || (typeof event.button === 'number' && event.button !== 0))) {
          return;
        }
        // An ordinary press: the page routes on the hash, and letting the
        // browser follow the href as well would push a second history entry
        // for the same move.
        if (link && event && typeof event.preventDefault === 'function') {
          event.preventDefault();
        }
        if (opts.onPick) opts.onPick(name);
      });
      host.appendChild(tab);
      made.push(tab);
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
    tabIcon: tabIcon, tabIconPaths: tabIconPaths,
    clubColor: clubColor, paintClub: paintClub
  };
});
