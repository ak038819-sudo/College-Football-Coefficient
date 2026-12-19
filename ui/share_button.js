/* The Share button, and the canvas behind it.
 *
 * ui/share_card.js decides what a card looks like and returns a flat list of
 * paint operations. This paints that list and gets the picture off the
 * device: `navigator.share` with a file where the platform supports it --
 * which on an iPhone is the Messages sheet Austin asked for -- and a plain
 * download everywhere else.
 *
 * Three rules this file exists to keep:
 *
 * - A CARD IS NEVER HALF-PAINTED. Every image is loaded before anything is
 *   drawn, and an image that fails to load is dropped rather than left as a
 *   gap: a reader who shares a game at the moment a logo 404s gets a card
 *   without that mark, not a broken button.
 * - THE FONTS ARE LOADED FIRST. A canvas asks for 'Graduate' and gets the
 *   fallback serif if the face has not been fetched yet, so the first card a
 *   reader makes would be the only one in the wrong typeface.
 * - THE CANVAS STAYS UNTAINTED. Every mark on this site is same-origin or a
 *   data URI, and nothing here sets `crossOrigin`. A cross-origin image
 *   would paint fine and then make `toBlob` throw a SecurityError at the
 *   moment of sharing, which is the worst place to find out.
 *
 * A page builds a button with `control()` (a DOM node) or `html()` (markup,
 * for the one page that assembles its views as strings) and calls `attach()`
 * once. The spec is held here against a key rather than serialised into the
 * attribute, so a team called `Texas A&M "Aggies"` cannot break the markup.
 */
(function (root) {
  'use strict';

  var cards = require_shareCard();

  function require_shareCard() {
    if (root && root.shareCard) return root.shareCard;
    if (typeof module === 'object' && module.exports) {
      try { return require('./share_card.js'); } catch (err) { return null; }
    }
    return null;
  }

  var LABEL = 'Share';
  var ATTR = 'data-share-key';
  var registry = new Map();
  var next = 0;

  /* A card, or a function returning one.
   *
   * A function is what a live page wants: the button is built once when the
   * view renders, and the card is built from the numbers on screen at the
   * moment the reader taps it, not from the ones that were on screen when
   * the page loaded. */
  function register(spec) {
    var key = 's' + (++next);
    registry.set(key, spec);
    return key;
  }

  function resolve(key) {
    var spec = registry.get(key);
    if (!spec) return null;
    var card = typeof spec === 'function' ? spec() : spec;
    return card || null;
  }

  /* ------------------------------------------------------------ painting */

  function loadImage(src) {
    return new Promise(function (done) {
      if (!src || typeof Image !== 'function') { done(null); return; }
      var img = new Image();
      /* No crossOrigin: see the note at the top. A mark that is not
       * same-origin is a bug in the caller, and failing here as a missing
       * mark is better than tainting the canvas. */
      img.onload = function () { done(img); };
      img.onerror = function () { done(null); };
      img.src = src;
    });
  }

  function loadImages(sources) {
    return Promise.all(sources.map(function (src) {
      return loadImage(src).then(function (img) { return [src, img]; });
    })).then(function (pairs) {
      var map = new Map();
      pairs.forEach(function (pair) { if (pair[1]) map.set(pair[0], pair[1]); });
      return map;
    });
  }

  /* The two faces a card draws in. `document.fonts` is absent in a test
   * document and in an old browser; the card then paints in whatever the
   * fallback stack resolves to, which is the behaviour this guard chooses
   * over throwing. */
  function loadFonts(doc) {
    var fonts = doc && doc.fonts;
    if (!fonts || typeof fonts.load !== 'function') return Promise.resolve();
    return Promise.all([
      fonts.load("400 46px 'Graduate'"),
      fonts.load("700 52px 'Roboto Slab'"),
      fonts.load("500 30px 'Roboto Slab'")
    ]).catch(function () { return null; });
  }

  function roundedRect(ctx, x, y, w, h, r) {
    var radius = Math.min(r, w / 2, h / 2);
    ctx.beginPath();
    if (!radius) { ctx.rect(x, y, w, h); ctx.closePath(); return; }
    ctx.moveTo(x + radius, y);
    ctx.arcTo(x + w, y, x + w, y + h, radius);
    ctx.arcTo(x + w, y + h, x, y + h, radius);
    ctx.arcTo(x, y + h, x, y, radius);
    ctx.arcTo(x, y, x + w, y, radius);
    ctx.closePath();
  }

  /* A mark drawn to fit its box without stretching: a wide wordmark logo
   * squeezed into a square is the one thing a reader notices instantly. */
  function drawContained(ctx, img, x, y, w, h) {
    var iw = img.naturalWidth || img.width || w;
    var ih = img.naturalHeight || img.height || h;
    if (!(iw > 0) || !(ih > 0)) { ctx.drawImage(img, x, y, w, h); return; }
    var scale = Math.min(w / iw, h / ih);
    var dw = iw * scale, dh = ih * scale;
    ctx.drawImage(img, x + (w - dw) / 2, y + (h - dh) / 2, dw, dh);
  }

  function paint(canvas, laid, loaded) {
    var ctx = canvas.getContext('2d');
    canvas.width = laid.width;
    canvas.height = laid.height;
    laid.ops.forEach(function (op) {
      if (op.op === 'fill') {
        ctx.fillStyle = op.color;
        roundedRect(ctx, op.x, op.y, op.w, op.h, op.radius || 0);
        ctx.fill();
        return;
      }
      if (op.op === 'image') {
        var img = loaded.get(op.src);
        if (img) drawContained(ctx, img, op.x, op.y, op.w, op.h);
        return;
      }
      if (op.op === 'text') {
        ctx.font = op.font;
        ctx.fillStyle = op.color;
        ctx.textAlign = op.align;
        ctx.textBaseline = op.baseline;
        /* `letterSpacing` is recent; where it is missing the text simply
         * draws tight, which is a small typographic loss and not a broken
         * card. It is reset every time because it is canvas state, not a
         * property of this call. */
        if ('letterSpacing' in ctx) {
          ctx.letterSpacing = (op.letterSpacing || 0) + 'px';
        }
        ctx.fillText(op.text, op.x, op.y);
        if ('letterSpacing' in ctx) ctx.letterSpacing = '0px';
      }
    });
    return canvas;
  }

  function measurer(canvas) {
    var ctx = canvas.getContext('2d');
    return function (value, face) {
      ctx.font = face;
      return ctx.measureText(value).width;
    };
  }

  /* The card as a canvas: fonts loaded, geometry measured with the canvas's
   * own metrics, images fetched, everything painted. */
  function draw(card, options) {
    var opts = options || {};
    var doc = opts.document || (typeof document === 'object' ? document : null);
    if (!doc) return Promise.reject(new Error('no document'));
    var canvas = opts.canvas || doc.createElement('canvas');
    return loadFonts(doc).then(function () {
      var laid = cards.layout(card, {
        measure: measurer(canvas),
        mark: opts.mark === undefined ? markUrl(doc) : opts.mark
      });
      return loadImages(cards.images(laid)).then(function (loaded) {
        return paint(canvas, laid, loaded);
      });
    });
  }

  /* The Elocast mark, taken from the masthead the page is already drawing
   * rather than hard-coded: ui/brand/mark.svg sits at a different depth
   * relative to ui/dashboard.html than it does to the published root, and
   * the masthead has already resolved it correctly. */
  function markUrl(doc) {
    var img = doc.querySelector('.masthead-mark img, img.masthead-mark');
    if (img && img.src) return img.src;
    var any = doc.querySelector('link[rel="icon"][href$=".svg"]');
    return any ? any.href : null;
  }

  function toBlob(canvas) {
    return new Promise(function (done, fail) {
      if (typeof canvas.toBlob !== 'function') {
        fail(new Error('canvas cannot export'));
        return;
      }
      canvas.toBlob(function (blob) {
        if (blob) done(blob); else fail(new Error('canvas produced no image'));
      }, 'image/png');
    });
  }

  /* Can this device hand a PNG to another app?
   *
   * `navigator.share` alone is not the question: desktop Chrome has it and
   * refuses files, and a `share` call it rejects throws AFTER the user
   * gesture is spent. `canShare` with the real file is the only answer the
   * platform gives, so it is asked with the file in hand. */
  function canShareFile(nav, file) {
    return Boolean(nav && typeof nav.share === 'function'
      && typeof nav.canShare === 'function' && nav.canShare({ files: [file] }));
  }

  function download(doc, blob, name) {
    var url = URL.createObjectURL(blob);
    var link = doc.createElement('a');
    link.href = url;
    link.download = name;
    doc.body.appendChild(link);
    link.click();
    link.remove();
    /* Revoked on a timer rather than at once: Safari has cancelled an
     * in-flight download when the URL went away in the same tick. */
    setTimeout(function () { URL.revokeObjectURL(url); }, 10000);
  }

  /* Make the card and get it off the device. Resolves with what happened --
   * 'shared', 'downloaded' or 'cancelled' -- which is what lets a test
   * assert the branch a platform took. */
  function shareImage(card, options) {
    var opts = options || {};
    var doc = opts.document || (typeof document === 'object' ? document : null);
    var nav = opts.navigator || (typeof navigator === 'object' ? navigator : null);
    var name = cards.fileName(card);
    return draw(card, opts).then(toBlob).then(function (blob) {
      var file = null;
      if (typeof File === 'function') {
        try { file = new File([blob], name, { type: 'image/png' }); }
        catch (err) { file = null; }
      }
      if (file && canShareFile(nav, file)) {
        return nav.share({ files: [file], title: card.title || 'Elocast',
                           text: card.url || '' })
          .then(function () { return 'shared'; })
          .catch(function (err) {
            /* AbortError, and ONLY AbortError, is the reader dismissing the
             * sheet. That is not a failure and must not be answered with a
             * surprise file in their Downloads.
             *
             * NotAllowedError is NOT a dismissal, which this treated as one
             * until Codex caught it on #296: it is the permission or the
             * TRANSIENT ACTIVATION failing, and the tap's activation is
             * exactly what a cold cache can outlive while the fonts and the
             * marks load. Treating it as a cancel left the reader with no
             * sheet, no file and a button that had quietly given up. It
             * falls back like every other failure, because the picture
             * exists and the point was to get it out. */
            if (err && err.name === 'AbortError') return 'cancelled';
            download(doc, blob, name);
            return 'downloaded';
          });
      }
      download(doc, blob, name);
      return 'downloaded';
    });
  }

  /* ------------------------------------------------------------- buttons */

  function buttonAttributes(key, label) {
    return ' type="button" class="share-button action-button" ' + ATTR + '="'
      + key + '" aria-label="' + (label || 'Share this as an image') + '"';
  }

  /* Markup, for ui/dashboard.html, which builds its views as strings. */
  function html(spec, options) {
    var opts = options || {};
    var key = register(spec);
    return '<button' + buttonAttributes(key, opts.ariaLabel) + '>'
      + (opts.label || LABEL) + '</button>';
  }

  /* A node, for the three pages that build their views as elements. */
  function control(spec, options) {
    var opts = options || {};
    var doc = opts.document || document;
    var button = doc.createElement('button');
    button.type = 'button';
    button.className = 'share-button action-button';
    button.textContent = opts.label || LABEL;
    button.setAttribute(ATTR, register(spec));
    button.setAttribute('aria-label', opts.ariaLabel || 'Share this as an image');
    return button;
  }

  /* One delegated listener for every share button on the page, now and
   * later. Called once per page; calling it twice would double-handle a
   * click, so it marks the root it bound. */
  function attach(target, options) {
    var opts = options || {};
    var host = target || document;
    if (host.__shareBound) return host;
    host.__shareBound = true;
    host.addEventListener('click', function (event) {
      var button = event.target && event.target.closest
        ? event.target.closest('[' + ATTR + ']') : null;
      if (!button) return;
      event.preventDefault();
      run(button, opts);
    });
    return host;
  }

  /* A tap: the card is built, drawn and handed over, and the button says
   * where that got to. It is disabled while it works, because drawing a
   * 25-row board takes a moment and two taps would make two files. */
  function run(button, options) {
    if (button.disabled) return Promise.resolve('busy');
    var card = resolve(button.getAttribute(ATTR));
    var label = button.textContent;
    var settle = function (message, ms) {
      button.disabled = false;
      button.textContent = message;
      if (message !== label) {
        setTimeout(function () { button.textContent = label; }, ms || 2600);
      }
    };
    if (!card) { settle('Unavailable'); return Promise.resolve('missing'); }
    button.disabled = true;
    button.textContent = 'Preparing…';
    return shareImage(card, options).then(function (outcome) {
      settle(outcome === 'downloaded' ? 'Saved' : label);
      return outcome;
    }).catch(function (err) {
      settle('Couldn’t share');
      if (typeof console === 'object' && console.warn) {
        console.warn('share card failed', err);
      }
      return 'failed';
    });
  }

  var api = {
    ATTR: ATTR,
    register: register,
    resolve: resolve,
    html: html,
    control: control,
    attach: attach,
    run: run,
    draw: draw,
    paint: paint,
    shareImage: shareImage,
    canShareFile: canShareFile,
    loadImages: loadImages,
    markUrl: markUrl
  };

  if (typeof module === 'object' && module.exports) module.exports = api;
  root.shareButton = api;
}(typeof globalThis === 'object' ? globalThis : this));
