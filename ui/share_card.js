/* The picture a reader sends to a friend.
 *
 * A share button that hands over a LINK is a different thing: the receiver
 * taps it, waits for a single-page app to boot, and reads the screen the
 * sender was looking at. What Austin asked for is the screen itself, as an
 * image, in Messages. That cannot be a screenshot of the page -- a phone
 * screenshot of a long table crops at the fold, the marks are at whatever
 * size the layout gave them, and nothing about it says where it came from.
 *
 * So a share card is DRAWN, from the same numbers the page drew, at a fixed
 * size with the site's own palette and wordmark. This module is the drawing
 * with the canvas taken out of it: `layout()` turns a card into a flat list
 * of paint operations -- rectangles, text, images, rules -- and nothing
 * here touches a document, a canvas or the network. ui/share_button.js
 * paints that list and opens the share sheet.
 *
 * That split is what makes the geometry testable. A test can assert that a
 * 25-row board is 25 rows tall, that a long school name is clipped rather
 * than painted over the rating beside it, and that a team with no mark
 * leaves no image operation behind, with no canvas anywhere.
 *
 * THE CALLER RESOLVES THE LOGO. Each league keeps its marks somewhere
 * different -- football in ui/assets/logos via the manifest, the NFL and NBA
 * as data URIs, college basketball in ui/assets/ncaambb -- and all of them
 * are same-origin or inline, which is what keeps the canvas untainted and
 * `toBlob` legal. A card takes a `logo` that is already a URL; it never
 * guesses one.
 */
(function (root) {
  'use strict';

  /* The card is always the DARK palette, whatever theme the sender's device
   * is in. It is a branded picture leaving the site, not a view of the page:
   * two friends sharing the same game should send the same card. Values are
   * the site's own tokens from ui/dashboard_shell.html. */
  var PALETTE = {
    bg: '#0e1512',
    panel: '#161f1a',
    panel2: '#1c2621',
    line: '#2a352e',
    ink: '#eef1ec',
    inkDim: '#a8b3ac',
    amber: '#e8a33d',
    /* The wash a mark measured dim-on-dark sits on, exactly as the page's
     * `.plate-on-dark` does -- a wash of the page's own ink, never a brand
     * colour. */
    plate: 'rgba(238,241,236,0.13)',
    win: '#4f9d69',
    loss: '#8f5c5c'
  };

  var DISPLAY = "'Roboto Slab', Georgia, serif";
  var COLLEGIATE = "'Graduate', 'Roboto Slab', Georgia, serif";

  var WIDTH = 1080;
  var PAD = 56;
  var HEAD_H = 132;
  var FOOT_H = 104;
  var ROW_H = 58;
  /* A board card draws at most this many rows. Every board the site shares
   * is a Top 25, and a card that scrolls is not a card; a longer list is
   * cut and says so in the footnote rather than painting a 4,000px image
   * Messages will downscale into mush. */
  var MAX_ROWS = 25;

  function text(value) {
    return value === null || value === undefined ? '' : String(value);
  }

  /* An average glyph width, as a fraction of the font size.
   *
   * Only the FALLBACK measurer uses this. The painter passes the canvas's
   * own `measureText`, which is exact; this exists so that `layout()` runs
   * in a test with no canvas at all and still clips long names, rather than
   * silently returning the geometry of a browser-free world where nothing
   * ever overflows.
   */
  var AVERAGE_GLYPH = 0.56;

  function estimate(value, size) {
    return text(value).length * size * AVERAGE_GLYPH;
  }

  /* `value`, shortened with an ellipsis until it fits `maxWidth`.
   *
   * `measure(string, font)` returns a width in pixels. Returns the string
   * unchanged when it already fits, and never returns something wider than
   * the box: a name painted over the rating beside it is the failure this
   * exists to prevent, and canvas text does not clip itself.
   */
  function clip(value, font, maxWidth, measure) {
    var full = text(value);
    if (!full || !(maxWidth > 0)) return full;
    if (measure(full, font) <= maxWidth) return full;
    var cut = full;
    while (cut.length > 1) {
      cut = cut.slice(0, -1);
      if (measure(cut + '…', font) <= maxWidth) return cut.replace(/\s+$/, '') + '…';
    }
    return '…';
  }

  function font(weight, size, family) {
    return weight + ' ' + size + 'px ' + (family || DISPLAY);
  }

  /* The largest of `sizes` at which `value` fits the box, or the smallest
   * one when none does.
   *
   * A clipped heading is a card that says "San Francisco 49ers 31, Los
   * Angeles C…", which is a worse answer than the same sentence a few
   * points smaller. Shrinking is tried FIRST, and only a string that is too
   * long even at the smallest size is clipped.
   */
  function fit(measure, value, sizes, maxWidth, weight, family) {
    for (var i = 0; i < sizes.length; i += 1) {
      if (measure(text(value), font(weight, sizes[i], family)) <= maxWidth) {
        return sizes[i];
      }
    }
    return sizes[sizes.length - 1];
  }

  /* --------------------------------------------------------------- cards */

  /* A finished game, or one that has not kicked off.
   *
   * `sides` is away first, then home, which is the order every game page on
   * the site draws and the order a score is read aloud. A side carries the
   * name, the resolved mark, the number to show big (a score, or a win
   * chance before kickoff) and whether it won.
   */
  function gameCard(spec) {
    var s = spec || {};
    var sides = (s.sides || []).slice(0, 2).map(function (side) {
      var one = side || {};
      return {
        name: text(one.name) || 'Unknown team',
        detail: text(one.detail),
        value: text(one.value) || '—',
        logo: one.logo || null,
        plate: Boolean(one.plate),
        outcome: one.outcome === 'won' ? 'won'
          : one.outcome === 'lost' ? 'lost' : '',
        /* The side's last few results, oldest first, as 'W', 'L' or 'T'.
         * Anything else is dropped rather than drawn as an unknown letter:
         * a pip a reader cannot read is worse than one fewer pip. */
        form: (one.form || []).map(function (mark) {
          var letter = text(mark).trim().toUpperCase().slice(0, 1);
          return letter === 'W' || letter === 'L' || letter === 'T' ? letter : '';
        }).filter(Boolean).slice(-FORM_PIPS)
      };
    });
    return {
      kind: 'game',
      league: text(s.league),
      title: text(s.title),
      subtitle: text(s.subtitle),
      badges: (s.badges || []).map(text).filter(Boolean).slice(0, 3),
      sides: sides,
      separator: text(s.separator) || 'at',
      stats: normalStats(s.stats),
      periods: normalPeriods(s.periods),
      compare: normalCompare(s.compare),
      leaders: normalLeaders(s.leaders),
      footnote: text(s.footnote),
      url: text(s.url),
      slug: text(s.slug) || 'game'
    };
  }

  /* A ranked board: the Top 25, an Elo table, any list of rank-name-value. */
  function boardCard(spec) {
    var s = spec || {};
    var all = s.rows || [];
    var rows = all.slice(0, MAX_ROWS).map(function (row, index) {
      var one = row || {};
      return {
        rank: one.rank === undefined || one.rank === null
          ? String(index + 1) : text(one.rank),
        name: text(one.name) || 'Unknown team',
        note: text(one.note),
        value: text(one.value),
        logo: one.logo || null,
        plate: Boolean(one.plate)
      };
    });
    return {
      kind: 'board',
      league: text(s.league),
      title: text(s.title),
      subtitle: text(s.subtitle),
      badges: [],
      columns: (s.columns || []).map(text),
      rows: rows,
      /* A list longer than the card says so where the reader can see it,
       * rather than ending at 25 as if that were the whole board. */
      footnote: all.length > rows.length
        ? (text(s.footnote) ? text(s.footnote) + ' · ' : '')
          + 'Top ' + rows.length + ' of ' + all.length
        : text(s.footnote),
      url: text(s.url),
      slug: text(s.slug) || 'board'
    };
  }

  /* How many results of a side's recent form a card draws. Five is a
   * season's shape at a glance; more is a chart, and this is a pip row. */
  var FORM_PIPS = 5;

  /* How many decimals a number is written with, at most three: the strip
   * follows the page rather than imposing a precision of its own. */
  function decimalsOf(value) {
    var parts = String(value).split('.');
    return parts.length < 2 ? 0 : Math.min(parts[1].length, 3);
  }

  /* The typographic minus the rest of the site sets, not a hyphen. */
  var MINUS = '\u2212';

  /* The two teams measured against each other, as a `compare` spec.
   *
   * One signing rule for all four leagues: every gap is signed from the
   * FAVOURED team's point of view and the strip says whose, because a bare
   * difference on a row called "gap" has no direction. A team ahead on the
   * rating but behind on another measure gets a minus in that column
   * rather than a plus that would reverse what happened.
   *
   * `pct` is {away, home} whole percentages, or null. `extra` is an
   * optional further column, {label, away, home, decimals}; it is drawn
   * only when BOTH sides have a number, because a blank cell beside a real
   * one reads as a zero.
   */
  function matchup(awayName, homeName, awayElo, homeElo, pct, extra) {
    var hasElo = isFinite(Number(awayElo)) && awayElo !== null
      && awayElo !== undefined && isFinite(Number(homeElo))
      && homeElo !== null && homeElo !== undefined;
    var e = extra || {};
    var hasExtra = e.away !== null && e.away !== undefined && e.away !== ''
      && e.home !== null && e.home !== undefined && e.home !== '';
    if (!hasElo && !pct) return null;
    var homeFirst = pct ? pct.home >= pct.away : Number(homeElo) >= Number(awayElo);
    var columns = [], away = [], home = [], gap = [];
    /* The gap is taken from the numbers the card DRAWS, not from the raw
     * ones behind them: a reader who subtracts 1628 from 1837 must get the
     * 209 printed underneath, and raw values would have said 208. */
    var add = function (label, a, h, round, show) {
      var shownAway = round(a), shownHome = round(h);
      columns.push(label);
      away.push(show(shownAway));
      home.push(show(shownHome));
      var d = homeFirst ? shownHome - shownAway : shownAway - shownHome;
      gap.push((d < 0 ? MINUS : '+') + show(round(Math.abs(d))));
    };
    if (hasElo) {
      add('Elo', Number(awayElo), Number(homeElo), Math.round, String);
    }
    if (pct) {
      /* Shown with exactly the decimals the page itself gives: the sides
       * above read "83.1%" on one league and "83%" on another, and a strip
       * that rounded them would disagree with the card it is part of. */
      var places = Math.max(decimalsOf(pct.away), decimalsOf(pct.home));
      add('Win chance', Number(pct.away), Number(pct.home),
          function (v) { return Number(Number(v).toFixed(places)); },
          function (v) { return Number(v).toFixed(places) + '%'; });
      /* A difference in win chance is in PERCENTAGE POINTS, not percent:
       * 84% against 16% is 68 points, and "+68%" would be a different and
       * wrong claim. */
      gap[gap.length - 1] = gap[gap.length - 1].replace('%', ' pts');
    }
    if (hasExtra) {
      var places = e.decimals === undefined ? 1 : e.decimals;
      add(text(e.label) || 'Extra', Number(e.away), Number(e.home),
          function (v) { return Number(Number(v).toFixed(places)); },
          function (v) { return Number(v).toFixed(places); });
    }
    return { label: 'Matchup', columns: columns,
             awayName: text(awayName), homeName: text(homeName),
             away: away, home: home,
             gapName: homeFirst ? text(homeName) : text(awayName), gap: gap };
  }

  /* How many columns a matchup strip will carry. Four cells plus the team
   * name is what the card's width reads at 28px without crowding. */
  var COMPARE_COLUMNS = 4;

  /* The two teams side by side, or null.
   *
   * One column per measure, one row per team, and an optional third row
   * holding the gap between them. Every row must be as long as the column
   * headings: a strip whose cells have slipped a column by one is read as
   * fact and cannot be corrected once it has been sent.
   */
  function normalCompare(compare) {
    var c = compare || {};
    var columns = (c.columns || []).map(text).filter(Boolean)
      .slice(0, COMPARE_COLUMNS);
    var row = function (values) {
      return (values || []).map(text).slice(0, COMPARE_COLUMNS);
    };
    var away = row(c.away), home = row(c.home), gap = row(c.gap);
    if (!columns.length) return null;
    if (away.length !== columns.length || home.length !== columns.length) {
      return null;
    }
    if (gap.length && gap.length !== columns.length) return null;
    return { label: text(c.label) || 'Matchup', columns: columns,
             awayName: text(c.awayName), homeName: text(c.homeName),
             away: away, home: home,
             gapName: text(c.gapName), gap: gap };
  }

  /* The period-by-period score, or null.
   *
   * The guard is the game page's own, kept because a card is sent and never
   * corrected: both sides present, the same length as the labels, every
   * value a number. A strip that disagrees with the score above it is worse
   * than no strip, and this one cannot be questioned by whoever receives
   * it.
   */
  function normalPeriods(periods) {
    var p = periods || {};
    var labels = (p.labels || []).map(text);
    var row = function (values) {
      return (values || []).map(function (value) {
        /* `Number(null)` is 0 and `Number('')` is 0, so a missing period
         * would paint a real-looking nought. The null check comes FIRST --
         * this project has shipped that coercion bug three times. */
        if (value === null || value === undefined || value === '') return null;
        var n = Number(value);
        return isFinite(n) ? String(n) : null;
      });
    };
    var away = row(p.away), home = row(p.home);
    if (!labels.length || away.length !== labels.length
        || home.length !== labels.length) return null;
    if (away.indexOf(null) >= 0 || home.indexOf(null) >= 0) return null;
    return { labels: labels, away: away, home: home,
             awayTotal: text(p.awayTotal), homeTotal: text(p.homeTotal),
             awayName: text(p.awayName), homeName: text(p.homeName) };
  }

  /* The game's best performers: a label, who, and the line. At most three --
   * a card is read in a second, and a fourth row is a box score. */
  function normalLeaders(list) {
    return (list || []).filter(function (leader) {
      return leader && text(leader.name) && text(leader.detail);
    }).slice(0, 3).map(function (leader) {
      return { label: text(leader.label), name: text(leader.name),
               detail: text(leader.detail) };
    });
  }

  function normalStats(list) {
    return (list || []).filter(function (stat) {
      return stat && text(stat.label) && text(stat.value);
    }).slice(0, 4).map(function (stat) {
      return { label: text(stat.label), value: text(stat.value) };
    });
  }

  /* The name of the file the share sheet hands to Messages. A card with no
   * name of its own is still better than `image.png`. */
  function fileName(card) {
    var slug = text(card && card.slug).toLowerCase()
      .replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '');
    return 'elocast-' + (slug || 'card') + '.png';
  }

  /* -------------------------------------------------------------- layout */

  function painter(options) {
    var opts = options || {};
    var measure = opts.measure || function (value, spec) {
      /* The font is a CSS shorthand -- `600 40px 'Roboto Slab', serif` --
       * and the size is the part before `px`, not the weight in front of
       * it. Reading the first number instead gives every string the size of
       * its WEIGHT, which is how a fallback measurer comes to believe
       * nothing ever overflows. */
      var match = /([0-9]+(?:\.[0-9]+)?)px/.exec(String(spec));
      return estimate(value, match ? Number(match[1]) : 16);
    };
    var ops = [];
    return {
      ops: ops,
      measure: measure,
      fill: function (x, y, w, h, color, radius) {
        ops.push({ op: 'fill', x: x, y: y, w: w, h: h, color: color,
                   radius: radius || 0 });
        return this;
      },
      rule: function (x, y, w, color) {
        ops.push({ op: 'fill', x: x, y: y, w: w, h: 2, color: color, radius: 0 });
        return this;
      },
      write: function (value, x, y, spec) {
        var options2 = spec || {};
        var face = font(options2.weight || 400, options2.size || 28,
                        options2.family);
        var body = options2.maxWidth
          ? clip(value, face, options2.maxWidth, measure)
          : text(value);
        if (!body) return this;
        ops.push({ op: 'text', text: body, x: x, y: y, font: face,
                   color: options2.color || PALETTE.ink,
                   align: options2.align || 'left',
                   baseline: options2.baseline || 'alphabetic',
                   letterSpacing: options2.letterSpacing || 0 });
        return this;
      },
      image: function (src, x, y, size, plate) {
        if (!src) return this;
        if (plate) {
          ops.push({ op: 'fill', x: x - 6, y: y - 6, w: size + 12,
                     h: size + 12, color: PALETTE.plate, radius: 10 });
        }
        ops.push({ op: 'image', src: src, x: x, y: y, w: size, h: size });
        return this;
      }
    };
  }

  /* The masthead every card carries: the mark, the wordmark split at "cast"
   * exactly as the site's own head splits it, and the league on the right.
   * `mark` is the resolved URL of ui/brand/mark.svg, or null -- the wordmark
   * stands on its own without it rather than leaving a hole. */
  function header(p, card, mark) {
    p.fill(0, 0, WIDTH, HEAD_H, PALETTE.panel);
    var x = PAD;
    if (mark) {
      p.image(mark, PAD, (HEAD_H - 60) / 2, 60, false);
      x = PAD + 60 + 20;
    }
    var face = { size: 46, weight: 400, family: COLLEGIATE };
    p.write('Elo', x, HEAD_H / 2 + 16, face);
    p.write('cast', x + p.measure('Elo', font(400, 46, COLLEGIATE)),
            HEAD_H / 2 + 16, { size: 46, weight: 400, family: COLLEGIATE,
                               color: PALETTE.amber });
    if (card.league) {
      p.write(card.league.toUpperCase(), WIDTH - PAD, HEAD_H / 2 + 8, {
        size: 22, weight: 500, color: PALETTE.inkDim, align: 'right',
        letterSpacing: 2, maxWidth: 420
      });
    }
    p.rule(0, HEAD_H - 3, WIDTH, PALETTE.amber);
  }

  function footer(p, card, top) {
    p.fill(0, top, WIDTH, FOOT_H, PALETTE.panel);
    p.rule(0, top, WIDTH, PALETTE.line);
    if (card.footnote) {
      p.write(card.footnote, PAD, top + 40, {
        size: 22, color: PALETTE.inkDim, maxWidth: WIDTH - PAD * 2
      });
    }
    p.write(card.url || 'elocast', PAD, top + 76, {
      size: 22, weight: 500, color: PALETTE.amber,
      maxWidth: WIDTH - PAD * 2
    });
  }

  /* `value` split into at most `maxLines` lines that each fit `maxWidth`.
   *
   * Only the stat labels wrap. A label names a team -- "Los Angeles
   * Chargers pregame win chance" -- and no size small enough to fit that on
   * one line is still a label; two lines at the same size is what a reader
   * expects to see. The last line is clipped if even the wrap cannot
   * contain it, so the box is never overrun.
   */
  function wrap(measure, value, face, maxWidth, maxLines, clipper) {
    var words = text(value).split(/\s+/).filter(Boolean);
    var lines = [];
    var line = '';
    words.forEach(function (word) {
      var candidate = line ? line + ' ' + word : word;
      if (!line || measure(candidate, face) <= maxWidth) { line = candidate; return; }
      lines.push(line);
      line = word;
    });
    if (line) lines.push(line);
    if (lines.length <= maxLines) return lines;
    var kept = lines.slice(0, maxLines);
    kept[maxLines - 1] = clipper(kept[maxLines - 1] + ' '
      + lines.slice(maxLines).join(' '), face, maxWidth, measure);
    return kept;
  }

  /* The heading and the line under it, at the largest size that fits.
   * Returns how far down the card it reached. */
  function titleBlock(p, card, y) {
    var used = 0;
    if (card.title) {
      var size = fit(p.measure, card.title, [52, 46, 40, 34],
                     WIDTH - PAD * 2, 700);
      p.write(card.title, PAD, y + size / 3 + 1, {
        size: size, weight: 700, maxWidth: WIDTH - PAD * 2
      });
      used += size + 14;
    }
    if (card.subtitle) {
      p.write(card.subtitle, PAD, y + used + 12, {
        size: 24, color: PALETTE.inkDim, maxWidth: WIDTH - PAD * 2
      });
      used += 40;
    }
    return used;
  }

  /* A game card: the badges, the heading, then a row per team -- mark, name,
   * detail, and the number hard against the right edge where two scores read
   * as a score. A stat strip underneath when the game has one. */
  function layoutGame(card, p) {
    var y = HEAD_H + 44;
    if (card.badges.length) {
      var bx = PAD;
      card.badges.forEach(function (badge) {
        var label = badge.toUpperCase();
        var w = p.measure(label, font(500, 20, DISPLAY)) + 28;
        p.fill(bx, y - 26, w, 36, PALETTE.panel2, 8);
        p.write(label, bx + 14, y, { size: 20, weight: 500,
                                     color: PALETTE.inkDim,
                                     letterSpacing: 1 });
        bx += w + 12;
      });
      y += 48;
    }
    y += titleBlock(p, card, y);
    y += 20;
    card.sides.forEach(function (side, index) {
      var h = 132;
      p.fill(PAD, y, WIDTH - PAD * 2, h, PALETTE.panel, 14);
      if (side.outcome) {
        p.fill(PAD, y, 8, h,
               side.outcome === 'won' ? PALETTE.amber : PALETTE.line, 0);
      }
      var markSize = 72;
      p.image(side.logo, PAD + 36, y + (h - markSize) / 2, markSize,
              side.plate);
      var textX = PAD + 36 + markSize + 28;
      /* The value is drawn first so the name knows how much room is left:
       * a 76px score of "34" and one of "127" take different widths, and a
       * name clipped to a guess is either short of the edge or over it. */
      var value = side.value;
      var valueWidth = p.measure(value, font(700, 76, DISPLAY));
      p.write(value, WIDTH - PAD - 36, y + h / 2 + 26, {
        size: 76, weight: 700, align: 'right',
        color: side.outcome === 'lost' ? PALETTE.inkDim : PALETTE.ink
      });
      var room = WIDTH - PAD - 36 - valueWidth - 32 - textX;
      var nameSize = fit(p.measure, side.name, [40, 35, 30], room, 600);
      p.write(side.name, textX, y + h / 2 + (side.detail ? -2 : 12), {
        size: nameSize, weight: 600, maxWidth: room
      });
      if (side.detail) {
        p.write(side.detail, textX, y + h / 2 + 36, {
          size: 24, color: PALETTE.inkDim, maxWidth: room
        });
      }
      /* The recent form, as pips after the detail line: a won game in the
       * site's amber, a lost one in the page's line colour, a tie between
       * the two. Oldest first, so the row reads left to right the way a
       * season does. Drawn only where the whole row fits beside the detail
       * -- a clipped form row would read as a shorter run than the team
       * actually had, which is a false statement rather than a tight fit. */
      if (side.form.length) {
        var pip = 26, gap = 7;
        var runWidth = side.form.length * pip + (side.form.length - 1) * gap;
        var formX = textX + (side.detail
          ? p.measure(side.detail, font(400, 24)) + 20 : 0);
        if (formX + runWidth <= textX + room) {
          side.form.forEach(function (mark, i) {
            var left = formX + i * (pip + gap);
            var top = y + h / 2 + 36 - pip + 6;
            p.fill(left, top, pip, pip,
                   mark === 'W' ? PALETTE.amber
                     : mark === 'T' ? PALETTE.panel2 : PALETTE.line, 6);
            p.write(mark, left + pip / 2, top + pip - 7, {
              size: 17, weight: 700, align: 'center',
              color: mark === 'W' ? PALETTE.bg : PALETTE.inkDim
            });
          });
        }
      }
      y += h;
      if (index === 0) {
        p.write(card.separator, WIDTH / 2, y + 30, {
          size: 22, color: PALETTE.inkDim, align: 'center', letterSpacing: 2
        });
        y += 44;
      }
    });
    y += 36;
    if (card.stats.length) {
      var cellW = (WIDTH - PAD * 2) / card.stats.length;
      var labelFace = font(400, 20);
      var wrapped = card.stats.map(function (stat) {
        return wrap(p.measure, stat.label.toUpperCase(), labelFace,
                    cellW - 24, 2, clip);
      });
      var labelLines = wrapped.reduce(function (most, lines) {
        return Math.max(most, lines.length);
      }, 1);
      var strip = 104 + labelLines * 26;
      p.fill(PAD, y, WIDTH - PAD * 2, strip, PALETTE.panel, 14);
      card.stats.forEach(function (stat, index) {
        var cx = PAD + cellW * index + cellW / 2;
        wrapped[index].forEach(function (line, row) {
          p.write(line, cx, y + 42 + row * 26, {
            size: 20, color: PALETTE.inkDim, align: 'center', letterSpacing: 1
          });
        });
        p.write(stat.value, cx, y + 56 + labelLines * 26 + 14, {
          size: fit(p.measure, stat.value, [40, 34, 28, 24], cellW - 24, 700),
          weight: 700, align: 'center', maxWidth: cellW - 24
        });
      });
      y += strip + 36;
    }
    y += compareStrip(p, card.compare, y);
    y += periodStrip(p, card.periods, y);
    y += leaderPanel(p, card.leaders, y);
    return y;
  }

  /* The two teams measured against each other: a heading row of column
   * names, a row per team, and the gap between them in the site's amber
   * where the eye lands last. Returns the height it took, or 0. */
  function compareStrip(p, compare, y) {
    if (!compare) return 0;
    var rows = compare.gap.length ? 3 : 2;
    var height = 46 + rows * 44 + 12;
    p.fill(PAD, y, WIDTH - PAD * 2, height, PALETTE.panel, 14);
    var nameW = 300;
    var cellW = (WIDTH - PAD * 2 - nameW - 28) / compare.columns.length;
    var columnX = function (index) {
      return PAD + 28 + nameW + cellW * index + cellW / 2;
    };
    p.write(compare.label.toUpperCase(), PAD + 28, y + 36, {
      size: 20, color: PALETTE.inkDim, letterSpacing: 1, maxWidth: nameW
    });
    compare.columns.forEach(function (label, index) {
      p.write(label.toUpperCase(), columnX(index), y + 36, {
        size: 20, color: PALETTE.inkDim, align: 'center', maxWidth: cellW - 12
      });
    });
    var lines = [[compare.awayName, compare.away, false],
                 [compare.homeName, compare.home, false]];
    if (compare.gap.length) {
      /* The gap is signed from ONE team's point of view, so the row says
       * whose: a bare "+209" on a row called Gap is a number without a
       * direction, which is the one thing a comparison must not be. */
      lines.push([compare.gapName ? compare.gapName + ' by' : 'Gap',
                  compare.gap, true]);
    }
    lines.forEach(function (line, index) {
      var top = y + 46 + index * 44;
      /* A long club name SHRINKS before it is clipped: "Portland Trail
       * Blazers" was ending in an ellipsis in a column 300px wide. */
      p.write(line[0], PAD + 28, top + 30, {
        size: fit(p.measure, line[0], [28, 25, 22, 20], nameW - 16,
                  line[2] ? 400 : 500),
        weight: line[2] ? 400 : 500, maxWidth: nameW - 16,
        color: line[2] ? PALETTE.inkDim : PALETTE.ink
      });
      line[1].forEach(function (value, column) {
        p.write(value, columnX(column), top + 30, {
          size: 28, align: 'center', maxWidth: cellW - 12,
          weight: line[2] ? 700 : 400,
          color: line[2] ? PALETTE.amber : PALETTE.inkDim
        });
      });
    });
    return height + 28;
  }

  /* The period-by-period score: a label row, then a row per side, with the
   * final in the site's amber where the eye lands last. Returns the height
   * it took, or 0 when the game has none. */
  function periodStrip(p, periods, y) {
    if (!periods) return 0;
    /* TWO rows, whatever the number of periods: the sides are the rows and
     * the periods are the COLUMNS. Sizing by the period count left a panel
     * with 130px of nothing under an overtime game's strip. */
    var height = 46 + 2 * 44 + 12;
    p.fill(PAD, y, WIDTH - PAD * 2, height, PALETTE.panel, 14);
    var nameW = 320;
    var columns = periods.labels.length + 1;
    var cellW = (WIDTH - PAD * 2 - nameW - 28) / columns;
    var columnX = function (index) {
      return PAD + 28 + nameW + cellW * index + cellW / 2;
    };
    p.write('BY ' + (periods.labels.length > 4 ? 'PERIOD' : 'QUARTER'),
            PAD + 28, y + 36, { size: 20, color: PALETTE.inkDim,
                                letterSpacing: 1, maxWidth: nameW });
    periods.labels.forEach(function (label, index) {
      p.write(label, columnX(index), y + 36, {
        size: 20, color: PALETTE.inkDim, align: 'center'
      });
    });
    p.write('T', columnX(periods.labels.length), y + 36, {
      size: 20, color: PALETTE.inkDim, align: 'center'
    });
    [['away', periods.awayName, periods.away, periods.awayTotal],
     ['home', periods.homeName, periods.home, periods.homeTotal]
    ].forEach(function (row, side) {
      var top = y + 46 + side * 44;
      p.write(row[1], PAD + 28, top + 30, {
        size: 28, weight: 500, maxWidth: nameW - 16
      });
      row[2].forEach(function (value, index) {
        p.write(value, columnX(index), top + 30, {
          size: 28, align: 'center', color: PALETTE.inkDim
        });
      });
      p.write(row[3] || '', columnX(periods.labels.length), top + 30, {
        size: 28, weight: 700, align: 'center', color: PALETTE.amber
      });
    });
    return height + 28;
  }

  /* Who played well: one row each, at most three. */
  function leaderPanel(p, leaders, y) {
    if (!leaders || !leaders.length) return 0;
    var height = 46 + leaders.length * 56;
    p.fill(PAD, y, WIDTH - PAD * 2, height, PALETTE.panel, 14);
    p.write('LEADERS', PAD + 28, y + 36, {
      size: 20, color: PALETTE.inkDim, letterSpacing: 1
    });
    leaders.forEach(function (leader, index) {
      var top = y + 46 + index * 56;
      if (leader.label) {
        p.write(leader.label.toUpperCase(), PAD + 28, top + 34, {
          size: 20, color: PALETTE.inkDim, maxWidth: 200
        });
      }
      /* The line is right-aligned and measured first, so the NAME takes
       * whatever is left rather than running under it. */
      var lineWidth = p.measure(leader.detail, font(500, 28));
      p.write(leader.detail, WIDTH - PAD - 28, top + 34, {
        size: 28, weight: 500, align: 'right'
      });
      var nameX = PAD + 28 + (leader.label ? 216 : 0);
      p.write(leader.name, nameX, top + 34, {
        size: 28, weight: 600,
        maxWidth: WIDTH - PAD - 28 - lineWidth - 24 - nameX
      });
    });
    return height + 28;
  }

  /* A board card: a heading, an optional column label row, then one row per
   * entry -- rank, mark, name, note, value. */
  function layoutBoard(card, p) {
    var y = HEAD_H + 44;
    y += titleBlock(p, card, y);
    y += 16;
    if (card.columns.length) {
      p.write(card.columns[0].toUpperCase(), PAD + 8, y + 18, {
        size: 20, color: PALETTE.inkDim, letterSpacing: 1
      });
      if (card.columns[1]) {
        p.write(card.columns[1].toUpperCase(), WIDTH - PAD - 8, y + 18, {
          size: 20, color: PALETTE.inkDim, letterSpacing: 1, align: 'right'
        });
      }
      y += 30;
      p.rule(PAD, y, WIDTH - PAD * 2, PALETTE.line);
      y += 14;
    }
    card.rows.forEach(function (row, index) {
      if (index % 2 === 1) {
        p.fill(PAD, y, WIDTH - PAD * 2, ROW_H, PALETTE.panel, 0);
      }
      var mid = y + ROW_H / 2;
      p.write(row.rank, PAD + 36, mid + 10, {
        size: 28, weight: 600, align: 'right', color: PALETTE.inkDim
      });
      var markSize = 36;
      p.image(row.logo, PAD + 56, mid - markSize / 2, markSize, row.plate);
      var textX = PAD + 56 + markSize + 16;
      var valueWidth = row.value
        ? p.measure(row.value, font(700, 30, DISPLAY)) : 0;
      if (row.value) {
        p.write(row.value, WIDTH - PAD - 16, mid + 11, {
          size: 30, weight: 700, align: 'right'
        });
      }
      var noteWidth = row.note
        ? p.measure(row.note, font(400, 22, DISPLAY)) + 16 : 0;
      var room = WIDTH - PAD - 16 - valueWidth - 24 - noteWidth - textX;
      var nameEnd = textX + Math.min(
        room, p.measure(row.name, font(500, 30, DISPLAY)));
      p.write(row.name, textX, mid + 11, {
        size: 30, weight: 500, maxWidth: room
      });
      if (row.note) {
        p.write(row.note, nameEnd + 16, mid + 10, {
          size: 22, color: PALETTE.inkDim
        });
      }
      y += ROW_H;
    });
    return y + 28;
  }

  /* The card as a width, a height and a flat list of paint operations.
   *
   * `options.measure(string, font)` measures text -- the painter passes the
   * canvas's own. `options.mark` is the resolved URL of the Elocast mark.
   */
  function layout(card, options) {
    var p = painter(options);
    var opts = options || {};
    header(p, card, opts.mark || null);
    var bodyEnd = card.kind === 'board' ? layoutBoard(card, p)
      : layoutGame(card, p);
    var height = Math.round(bodyEnd + FOOT_H);
    footer(p, card, height - FOOT_H);
    /* The background is painted FIRST but sized LAST: the height is not
     * known until the body has been laid out, and a card whose background
     * stops short of its content is a white band in Messages. */
    p.ops.unshift({ op: 'fill', x: 0, y: 0, w: WIDTH, h: height,
                    color: PALETTE.bg, radius: 0 });
    return { width: WIDTH, height: height, ops: p.ops };
  }

  /* Every image a laid-out card needs, deduplicated -- what the painter has
   * to load before it can paint. */
  function images(laid) {
    var seen = [];
    (laid.ops || []).forEach(function (op) {
      if (op.op === 'image' && seen.indexOf(op.src) === -1) seen.push(op.src);
    });
    return seen;
  }

  var api = {
    PALETTE: PALETTE,
    WIDTH: WIDTH,
    MAX_ROWS: MAX_ROWS,
    DISPLAY: DISPLAY,
    COLLEGIATE: COLLEGIATE,
    clip: clip,
    wrap: wrap,
    font: font,
    gameCard: gameCard,
    matchup: matchup,
    boardCard: boardCard,
    fileName: fileName,
    layout: layout,
    images: images
  };

  if (typeof module === 'object' && module.exports) module.exports = api;
  root.shareCard = api;
}(typeof globalThis === 'object' ? globalThis : this));
