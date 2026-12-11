/* Shared URL contract for the static dashboard. No framework or build dependency. */
(function (root, factory) {
  const api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.CfbNavigation = api;
})(typeof globalThis !== 'undefined' ? globalThis : this, function () {
  'use strict';
  const views = {
    people: [], stats: ['overview', 'teams', 'players', 'adjusted', 'recruiting', 'awards', 'returning'], home: [], live: [], games: [], matchups: [], teams: ['', 'stadiums'], methodology: [], coverage: [], accuracy: [],
    // Conference Merits is CoE 2.0's frozen value entering the season, and is
    // now the default board. CoE 1.0's five-year rolling value keeps its own
    // view at 'conference-coe-v1': they are different numbers and must never be
    // read as one.
    rankings: ['top25', 'elo', 'conference-standings', 'schedule', 'home-field', 'conference-elo', 'conference-history', 'team-coe', 'conference-coe', 'conference-coe-v1', 'elo-weekly'],
    playoff: ['field', 'projection', 'bracket', 'odds', 'history']
  };
  // Detail-page tabs (Milestone E). The first entry is the default and is left out
  // of the URL, so every existing #team= link keeps opening the same page.
  const pageTabs = {
    team: ['overview', 'week', 'schedule', 'roster', 'recruiting', 'stats', 'leaders', 'history', 'analytics'],
    conference: ['overview', 'members', 'history', 'external'],
    game: [],
    // People pages (v0.1.1) carry no tabs yet, like #game=. What is known about a
    // person today -- who they are, and which teams and seasons they appear in --
    // is one page's worth; per-game and per-season statistics are not attributed
    // to people at all. Tabs for them would be addresses pointing at empty
    // panels. The `tab` parameter still works for every kind, so adding them with
    // the stats layer does not change any URL published before it.
    player: [],
    coach: []
  };
  // Where each kind of detail page goes when it has no return address of its own.
  const pageHome = { team: '#section=teams', conference: '#section=teams', game: '#section=games',
    player: '#section=stats&view=players', coach: '#section=teams' };
  const pagePrefix = { team: '#team=', conference: '#conference=', game: '#game=',
    player: '#player=', coach: '#coach=' };
  const legacy = {
    home: ['home', ''], teams: ['rankings', 'team-coe'],
    elo: ['rankings', 'elo'], conferences: ['rankings', 'conference-coe'],
    field: ['playoff', 'field'], bracket: ['playoff', 'bracket'],
    odds: ['playoff', 'odds'], history: ['playoff', 'history']
  };
  const STAGED_RANKINGS = ['elo', 'top25', 'conference-elo'];
  const has = (obj, key) => Object.prototype.hasOwnProperty.call(obj, key);
  const latest = years => years.length ? Math.max(...years) : null;

  // The Top 25 is the one view that reads a season the ratings do not cover:
  // AP ballots run from 1936 and this model's ratings from 1980, so those 44
  // seasons are offered THERE and nowhere else. Every other view needs a
  // rating, and a season outside its own list is clamped to the latest by
  // readRoute below -- so switching from a 1950 Top 25 to the Elo table lands
  // on a season that has one, rather than on an empty table.
  function seasonsFor(section, config, subview) {
    const years = section === 'games' ? (config.gameSeasons || []).map(s => s.season)
      : section === 'playoff' ? config.playoffYears
      : (section === 'rankings' && subview === 'top25')
        ? [...(config.yearsAll || []), ...(config.pollSeasons || [])]
        : config.yearsAll;
    return [...new Set((years || []).map(Number).filter(Number.isInteger))].sort((a, b) => a - b);
  }

  // A detail page's `from` may name a section URL or ANOTHER detail page, never an
  // external URL. The target's own return address is dropped, so links can't nest
  // without limit, and a page can never be its own return target.
  function safeReturn(from, config, kind) {
    const fallback = pageHome[kind];
    if (!from) return fallback;
    if (from.startsWith('#section=')) {
      const back = new URLSearchParams(from.slice(1));
      return back.has('team') ? fallback : hashFor(readRoute(from, config));
    }
    for (const other of ['team', 'conference', 'game', 'player', 'coach']) {
      if (other === kind || !from.startsWith(pagePrefix[other])) continue;
      const r = readRoute(from, config);
      const id = other === 'game' ? r.gameParam : r[other + 'Param'];
      return (r.view === other && id != null && id !== '')
        ? hashFor({ ...r, tab: '', returnTo: pageHome[other] }) : fallback;
    }
    return fallback;
  }

  function readRoute(hash, config) {
    const p = new URLSearchParams(String(hash || '').replace(/^#/, ''));
    let section = p.get('section');
    let subview = p.get('view');
    // Canonical destinations retain the existing feature controllers during migration.
    if (section === 'home' && subview === 'games') { section = 'games'; subview = ''; }
    if (section === 'stats' && subview === 'matchup') { section = 'matchups'; subview = ''; }
    if (section === 'stats' && subview === 'playoff') { section = 'playoff'; subview = p.get('tool') || 'field'; }
    if (section === 'standings') section = 'rankings';
    // The AP and CFP tables are now two columns of one Top 25 view; the
    // separate views they replace stay valid as links into it.
    if (section === 'rankings' && (subview === 'ap' || subview === 'cfp')) subview = 'top25';
    // Conference Merits moved onto 'conference-coe' when CoE 2.0 became the
    // default, so old 2.0 bookmarks name a view that no longer exists.
    if (section === 'rankings' && subview === 'conference-coe2') subview = 'conference-coe';
    // Older stadium bookmarks stay valid after the explorer moves under Teams.
    if (section === 'stadiums') { section = 'teams'; subview = 'stadiums'; }
    // `tab` means a detail page's tab when one is open, and only otherwise the pre-A1 tab names.
    const isPage = p.has('team') || p.has('conference');
    if (!p.has('section') && !isPage && has(legacy, p.get('tab'))) [section, subview] = legacy[p.get('tab')];
    if (!has(views, section)) section = 'home';
    if (!views[section].includes(subview)) subview = views[section][0] || '';
    const years = seasonsFor(section, config, subview);
    let year = Number(p.get('season'));
    if (!p.has('season') || !years.includes(year)) year = latest(years);
    if (seasonless(section, subview)) year = latest(config.yearsAll || []);
    const season = (config.gameSeasons || []).find(s => s.season === year);
    // The Games landing page searches every season. Explicit old explorer URLs
    // keep their season/status/week filters and remain valid.
    const finder = section === 'games' && (p.get('mode') === 'find' ||
      (!p.has('season') && !p.has('status') && !p.has('week') && !p.has('conf') && !p.has('game')));
    const findSeason = (finder || section === 'home') && (config.gameSeasons || []).some(s => s.season === Number(p.get('findseason')))
      ? Number(p.get('findseason')) : null;
    const status = ['upcoming', 'live', 'completed', 'all'].includes(p.get('status')) ? p.get('status')
      : section === 'home' ? 'all' : season && season.scheduled > 0 ? 'upcoming' : 'completed';
    // Games may point at one game (search results; game pages build on this later). Digits only.
    const gameParam = p.get('game');
    const game = section === 'games' && /^\d{1,12}$/.test(gameParam || '') ? Number(gameParam) : null;
    // Games explorer filters (Milestone B). Format-checked here; the page checks them against the
    // season's actual weeks/teams/conferences and says so when one doesn't apply.
    const isGames = section === 'games' || section === 'home';
    const w = p.get('week') || '';
    const week = !isGames ? null : w === 'post' ? 'post' : /^\d{1,2}$/.test(w) ? Number(w) : null;
    // "school", not "team": #team=<slug> already means "open that team's page".
    const t = p.get('school') || '';
    const teamFilter = isGames && /^[a-z0-9-]{1,60}$/.test(t) ? t : null;
    const opponent = finder && /^[a-z0-9-]{1,60}$/.test(p.get('opponent') || '') ? p.get('opponent') : null;
    const c = (p.get('conf') || '').trim();
    const isConfStandings = section === 'rankings' && subview === 'conference-standings';
    const isWeekly = section === 'rankings' && subview === 'elo-weekly';
    // The Elo table rewinds to a point in the season too, by the same stage keys.
    // The Standings views that can be rewound to a point in the season. Kept
    // beside the route because readRoute is what decides a stage is valid at
    // all; ui/dashboard_shell.html's STAGED_RANKINGS must name the same views,
    // and tests/navigation.test.cjs checks the two lists agree.
    const isElo = section === 'rankings' && STAGED_RANKINGS.includes(subview);
    const conf = (isGames || isConfStandings || isWeekly) && c.length <= 60 && /^[A-Za-z0-9 &().'-]+$/.test(c) ? c : null;
    // Which point in a season the week-by-week Elo table is showing (P1-05):
    // 'pre', 'w<week>' or 'post', the keys src/elo_timeline.py writes. Only the
    // shape is checked here; the page checks it against the season's real stages
    // and says so when one doesn't apply, exactly as the week filter does.
    const st = p.get('stage') || '';
    // A season with only a poll archive has no stages to rewind to: the stages
    // come from an Elo timeline and it has none. Dropping the stage HERE, not
    // in the page, is what keeps the URL and the render agreeing -- otherwise
    // changing the season from a rewound 2026 to 1950 carried `stage=w8` into
    // a season whose stage control is not drawn, so the reader was left on
    // "could not load that week" with no way back.
    const pollOnly = (config.pollSeasons || []).map(Number).includes(year);
    const stage = (isWeekly || isElo) && !pollOnly &&
      (st === 'pre' || st === 'post' || /^w\d{1,2}$/.test(st)) ? st : null;
    // The Week by Week view shows every week at once by default (one row per
    // team, one column per week). `span=week` is the single-week snapshot it
    // used to be, and naming a stage asks for that snapshot too, so every
    // `stage=` link published before the grid existed still opens what it meant.
    const span = isWeekly && (p.get('span') === 'week' || stage) ? 'week' : 'season';
    // Which ranking the grid follows. The poll tracks carry their own columns
    // (a poll release is not an Elo week), so this is a choice of table, not a
    // column added to one. Checked for shape here; the page checks it against
    // the season's real tracks and says so when one is missing.
    const track = isWeekly && ['ap', 'cfp'].includes(p.get('track')) ? p.get('track') : 'elo';
    const matchupId = key => /^\d{1,10}$/.test(p.get(key) || '') ? Number(p.get(key)) : null;
    const venue = ['home', 'away', 'neutral'].includes(p.get('venue')) ? p.get('venue') : 'home';
    const route = { section, subview, year, status,
      slateWeek: /^\d{1,2}$/.test(p.get('slateweek') || '') ? Number(p.get('slateweek')) : p.get('slateweek') === 'post' ? 'post' : null,
      category: (p.get('category') || '').replace(/[^a-z-]/g, '').slice(0, 30),
      statTeam: (p.get('statTeam') || '').slice(0, 100), statConf: (p.get('statConf') || '').slice(0, 100),
      statQuery: (p.get('statQuery') || '').slice(0, 100),
      minimum: Math.max(0, Math.min(10000, Number(p.get('minimum')) || 0)),
      sort: (p.get('sort') || '').replace(/[^a-zA-Z0-9_]/g, '').slice(0, 40),
      dir: p.get('dir') === 'asc' ? 'asc' : 'desc', page: Math.max(1, Math.min(10000, Number(p.get('page')) || 1)),
      peopleKind: section === 'people' && ['player','coach'].includes(p.get('kind')) ? p.get('kind') : '',
      query: (section === 'people' || section === 'teams' && subview !== 'stadiums') ? (p.get('q') || '').trim().slice(0, 150) : '',
      // The Teams directory lists the programs playing THIS season by default.
      // `all=1` opens it to every program the archive holds, which since the
      // 1869-1979 promotion includes ~150 schools that left the top division.
      // It is in the URL, not page state, so "show me every program" is a link
      // somebody can send.
      allTeams: section === 'teams' && subview !== 'stadiums' && p.get('all') === '1',
      // A–Z or by rating. In the URL for the same reason `all` is: "the
      // directory in rating order" is a view somebody can link to. Anything
      // other than `rating` is the alphabetical default, so a typo cannot
      // produce an order nobody asked for.
      teamOrder: section === 'teams' && subview !== 'stadiums' && p.get('order') === 'rating'
        ? 'rating' : 'name',
      game, week, team: teamFilter, opponent, finder, findSeason, conf, stage, span, track,
      stadium: section === 'teams' && subview === 'stadiums' && /^\d{1,10}$/.test(p.get('stadium') || '') ? Number(p.get('stadium')) : null,
      matchupHome: section === 'matchups' ? matchupId('home') : null,
      matchupAway: section === 'matchups' ? matchupId('away') : null,
      venue: section === 'matchups' ? venue : 'home', view: 'tab', teamParam: null, conferenceParam: null,
      gameParam: null, playerParam: null, coachParam: null, tab: '', returnTo: '' };
    const openPage = (kind, param) => {
      route.view = kind;
      route.subview = '';
      route.query = '';
      route.allTeams = false;
      route.teamOrder = 'name';
      route.game = null;
      route.week = null; route.team = null; route.opponent = null; route.finder = false;
      route.findSeason = null; route.conf = null; route.stage = null;
      route.span = 'season'; route.track = 'elo';
      route[kind === 'game' ? 'gameParam' : kind + 'Param'] = param;
      const wanted = p.get('tab') || '';
      route.tab = pageTabs[kind].includes(wanted) ? wanted : (pageTabs[kind][0] || '');
      route.returnTo = safeReturn(p.get('from'), config, kind);
    };
    // Existing team URLs remain valid. Team and conference pages belong to the Teams
    // section; a team link always wins over a conference or game parameter beside it.
    if (p.has('team')) {
      route.section = 'teams';
      openPage('team', p.get('team'));
      route.year = latest(config.yearsAll || []);
    } else if (p.has('conference') && !p.has('section')) {
      // Conference pages (Milestone E): historical CoE, members, external performance.
      // Guarded like #game=, so a stray parameter can't hijack an explicit #section= URL.
      route.section = 'teams';
      openPage('conference', p.get('conference'));
      route.year = latest(config.yearsAll || []);
    } else if (p.has('player') && !p.has('section')) {
      // A player page belongs to the Stats section, whose players view is where
      // the leaderboards live. Ids are immutable integers, never names.
      const id = p.get('player') || '';
      route.section = 'stats';
      // A person id is the source's own: a CFBD athlete id can be negative, and
      // an id derived for a person the source does not number reaches 13 digits.
      openPage('player', /^-?\d{1,13}$/.test(id) ? Number(id) : null);
      route.year = latest(config.yearsAll || []);
    } else if (p.has('coach') && !p.has('section')) {
      const id = p.get('coach') || '';
      route.section = 'teams';
      openPage('coach', /^-?\d{1,13}$/.test(id) ? Number(id) : null);
      route.year = latest(config.yearsAll || []);
    } else if (p.has('game') && !p.has('section')) {
      // A game page (Milestone C) belongs to the Games section. #section=games&...&game=
      // stays what it was: a season list with that game highlighted.
      const id = p.get('game') || '';
      route.section = 'games';
      openPage('game', /^\d{1,12}$/.test(id) ? Number(id) : null);
      const s = Number(p.get('season'));
      route.year = (config.gameSeasons || []).some(x => x.season === s) ? s : null;
    }
    return route;
  }

  // Rankings views that measure every season at once, so a season picker on
  // them is a control that changes nothing. Kept as one list because three
  // separate places ask the question -- readRoute's year, hashFor's season
  // parameter and the shell's year row -- and they drifted the moment a second
  // such view existed: Conference History shipped with a dropdown that
  // rerendered the identical chart and reset the chosen conference.
  const SEASONLESS_RANKINGS = ['home-field', 'conference-history'];

  function seasonless(section, subview) {
    return section === 'home' || section === 'live' || section === 'matchups' ||
      section === 'teams' || section === 'methodology' || section === 'coverage' ||
      section === 'accuracy' ||
      (section === 'rankings' && SEASONLESS_RANKINGS.includes(subview));
  }

  function hashFor(route) {
    const p = new URLSearchParams();
    const kind = route.view;
    if (kind === 'team' || kind === 'conference') {
      p.set(kind, (kind === 'team' ? route.teamParam : route.conferenceParam) || '');
      if (route.tab && route.tab !== pageTabs[kind][0]) p.set('tab', route.tab);
      if (route.returnTo && route.returnTo !== pageHome[kind]) p.set('from', route.returnTo);
    } else if (kind === 'player' || kind === 'coach') {
      // An id of 0 is not a valid person, but it is falsy -- so this checks for
      // null rather than truthiness, the way the game branch does.
      const id = kind === 'player' ? route.playerParam : route.coachParam;
      p.set(kind, id == null ? '' : id);
      if (route.tab && route.tab !== pageTabs[kind][0]) p.set('tab', route.tab);
      if (route.returnTo && route.returnTo !== pageHome[kind]) p.set('from', route.returnTo);
    } else if (kind === 'game') {
      p.set('game', route.gameParam == null ? '' : route.gameParam);
      if (route.year != null) p.set('season', route.year);
      if (route.returnTo && route.returnTo !== pageHome.game) p.set('from', route.returnTo);
    } else {
      p.set('section', route.section === 'games' ? 'home' : ['playoff', 'matchups'].includes(route.section) ? 'stats' : route.section);
      if (route.section === 'games') p.set('view', 'games');
      else if (route.section === 'matchups') p.set('view', 'matchup');
      else if (route.section === 'playoff') { p.set('view', 'playoff'); p.set('tool', route.subview || 'field'); }
      else if (route.subview) p.set('view', route.subview);
      if (route.section === 'home') {
        if (route.slateWeek != null) p.set('slateweek', route.slateWeek);
        if (route.findSeason != null) p.set('findseason', route.findSeason);
        if (route.week != null) p.set('week', route.week);
        if (route.team) p.set('school', route.team);
        if (route.conf) p.set('conf', route.conf);
        if (route.status && route.status !== 'all') p.set('status', route.status);
      }
      if (route.section === 'stats') {
        if (route.year != null) p.set('season', route.year);
        for (const key of ['category', 'statTeam', 'statConf', 'statQuery', 'minimum', 'sort', 'dir', 'page'])
          if (route[key] != null && route[key] !== '') p.set(key, route[key]);
      }
      if (route.year != null && ((route.section === 'games' && !route.finder) ||
          (route.section === 'rankings' && !seasonless('rankings', route.subview)) ||
          (route.section === 'playoff' && route.subview !== 'history'))) p.set('season', route.year);
      if (route.section === 'games' && route.finder) {
        p.set('mode', 'find');
        if (route.team) p.set('school', route.team);
        if (route.opponent) p.set('opponent', route.opponent);
        if (route.findSeason != null) p.set('findseason', route.findSeason);
      } else if (route.section === 'games') p.set('status', route.status);
      if (route.section === 'games' && !route.finder) {
        if (route.week != null) p.set('week', route.week);
        if (route.team) p.set('school', route.team);
        if (route.conf) p.set('conf', route.conf);
        if (route.game != null) p.set('game', route.game);
      }
      if (route.section === 'rankings' && route.subview === 'conference-standings' && route.conf) p.set('conf', route.conf);
      if (route.section === 'rankings' && STAGED_RANKINGS.includes(route.subview) && route.stage)
        p.set('stage', route.stage);
      if (route.section === 'rankings' && route.subview === 'elo-weekly') {
        if (route.stage) p.set('stage', route.stage);
        // `stage` already means the snapshot, so `span=week` beside it would be
        // a second way to say the same thing in the canonical URL.
        else if (route.span === 'week') p.set('span', 'week');
        if (route.track && route.track !== 'elo') p.set('track', route.track);
        if (route.conf) p.set('conf', route.conf);
      }
      if (route.section === 'matchups') {
        if (route.matchupAway != null) p.set('away', route.matchupAway);
        if (route.matchupHome != null) p.set('home', route.matchupHome);
        if (route.venue !== 'home') p.set('venue', route.venue);
      }
      if (route.section === 'people' && route.peopleKind) p.set('kind',route.peopleKind);
      if ((route.section === 'people' || route.section === 'teams' && route.subview !== 'stadiums') && route.query) p.set('q', route.query);
      if (route.section === 'teams' && route.subview !== 'stadiums' && route.allTeams) p.set('all', '1');
      if (route.section === 'teams' && route.subview !== 'stadiums' && route.teamOrder === 'rating') p.set('order', 'rating');
      if (route.section === 'teams' && route.subview === 'stadiums' && route.stadium != null) p.set('stadium', route.stadium);
    }
    return '#' + p.toString();
  }

  function normalizeSearch(value) {
    return String(value || '').normalize('NFKD').replace(/[\u0300-\u036f]/g, '')
      .toLowerCase().replace(/[^a-z0-9]/g, '');
  }

  // `sections` is the list of routes this module will accept, published so
  // that the page can be held to labelling all of them -- a section with a
  // route and no label renders the word "undefined" as its browser title.
  return { readRoute, hashFor, seasonsFor, seasonless, normalizeSearch, pageTabs,
    sections: Object.keys(views), views, stagedRankings: STAGED_RANKINGS };
});
