// Page d'entrée : un atelier, un vieil ordinateur, le nom de l'entreprise sur l'écran. On plonge dedans, et l'accueil rouge est derrière.
// La vidéo ne montre qu'un écran vide : tout ce qui est écrit dessus est dessiné ici, image par image, à la place mesurée de l'écran.
const Entree = (() => {
  const root = document.querySelector('#entree'), q = (s) => root.querySelector(s), cv = q('canvas'), g = cv.getContext('2d');
  const tube = document.createElement('canvas').getContext('2d'), halo = document.createElement('canvas').getContext('2d'), dark = document.createElement('canvas').getContext('2d');
  const calm = matchMedia('(prefers-reduced-motion: reduce)'), poster = new Image(), vids = {};
  const VW = 1920, VH = 1080, OPEN = 4.3, END = 5.05, LAST = 5.2, UNIT = 361, FACE = '"Sometype Mono", monospace';
  const clamp = (x, a = 0, b = 1) => Math.min(b, Math.max(a, x)), ss = (a, b, x) => (x = clamp((x - a) / (b - a)), x * x * (3 - 2 * x));
  const hash = (n) => { const v = Math.sin(n * 91.7 + 4.1) * 43758.5453; return v - Math.floor(v); }, poly = (c, t) => c.reduce((a, k) => a * t + k, 0);
  let state = 'off', W = 0, H = 0, born = 0, drawn = 0, seen = 0, slip = {at: 0, n: 0, by: 0}, live = '', lines = [], hooks = {}, watch = 0;

  // Position de l'écran dans la vidéo de plongée, en pixels, selon la seconde t : ajustement des bords relevés image par image.
  const place = (t) => {
    const k = Math.min(t, 4), m = Math.min(t, 3.4), more = t > 4 ? 1 + .1 * ss(4, 5, t) : 1;
    const w = Math.exp(poly([.0015766, -.020257, .072583, -.022752, .2135, 5.8891], k)) * more, h = t > 3.4 ? w * .735 : Math.exp(poly([-.00028267, -.0053226, .031297, .021649, .20911, 5.5504], m));
    return {w, h, x: poly([-1.487, 8.039, -5.6846, 970.01], Math.min(t, 3.6)) - w / 2, y: poly([.33096, 1.9425, 3.0749, 498.49], m) - h / 2};
  };
  function video(name) {
    if (vids[name]) return vids[name];
    const v = vids[name] = document.createElement('video'); Object.assign(v, {src: `/static/intro/${name}.mp4`, muted: true, playsInline: true, preload: 'auto', loop: name === 'atelier'}); v.t = 0;
    // L'heure exacte de l'image affichée, quand le navigateur la donne : le nom reste collé au verre.
    const tick = (_, m) => { v.t = m.mediaTime; v.requestVideoFrameCallback(tick); }; if (v.requestVideoFrameCallback) v.requestVideoFrameCallback(tick); else v.ontimeupdate = () => v.t = v.currentTime;
    return v;
  }
  function size() {
    const dpr = Math.min(devicePixelRatio || 1, 2); W = root.clientWidth; H = root.clientHeight; if (!W) return;
    cv.width = W * dpr; cv.height = H * dpr; g.setTransform(dpr, 0, 0, dpr, 0, 0); drawn = 0;
    // L'ombre sous les textes, préparée une fois en petit. Elle est posée avant l'écran, qui reste lumineux.
    dark.canvas.width = 160; dark.canvas.height = 100;
    for (const [x0, y0, x1, y1, stops] of [[0, 0, 160, 0, [[0, .72], [.42, .25], [.6, 0]]], [0, 100, 0, 0, [[0, .85], [.3, 0]]], [0, 0, 0, 100, [[0, .7], [.18, 0]]]]) { const f = dark.createLinearGradient(x0, y0, x1, y1); stops.forEach(([p, o]) => f.addColorStop(p, `rgba(10,8,7,${o})`)); dark.fillStyle = f; dark.fillRect(0, 0, 160, 100); }
  }

  // Ce que montre l'écran, à plat. Une unité vaut un 361e de sa largeur, quelle que soit la distance de la caméra.
  function screen(w, h, t, now) {
    const c = tube, k = w / UNIT, high = h / k, age = (now - born) / 1000, away = ss(.2, 1.1, t), row = 5.6;
    c.setTransform(1, 0, 0, 1, 0, 0); c.globalCompositeOperation = 'source-over'; c.clearRect(0, 0, w, h); c.setTransform(k, 0, 0, k, 0, 0); c.textBaseline = 'middle'; c.textAlign = 'left';
    const boot = ['lecture des journaux', '60 jours chargés', '5,4 millions de lignes', 'prêt'], typed = calm.matches ? 999 : (age - .7) * 34, all = boot.join('').length, on = state !== 'idle' ? 1 : calm.matches ? 1 : clamp((typed - all - 14) / 6);
    c.font = `500 17px ${FACE}`;
    if (!on) {   // le démarrage, tapé lettre par lettre
      let left = typed;
      boot.forEach((s, i) => { if (left < 0) return; c.fillStyle = '#ff8a3d'; c.fillText('>', 28, 46 + i * 27); c.fillStyle = '#ffd0a0'; c.fillText(s.slice(0, Math.floor(left)) + (left < s.length ? '_' : ''), 46, 46 + i * 27); left -= s.length; });
      return;
    }
    // Le nom, puis les lignes de journal dont il est fait : illisibles de loin, elles apparaissent en s'approchant.
    c.font = `700 100px ${FACE}`; if ('letterSpacing' in c) c.letterSpacing = '-5px';
    const px = 100 * UNIT * .87 / (c.measureText('ChimouPay').width + 5), y = high * .47; c.font = `700 ${px}px ${FACE}`; if ('letterSpacing' in c) c.letterSpacing = `${-.05 * px}px`;
    c.globalAlpha = on < 1 ? .35 + .65 * hash(Math.floor(now / 40)) : 1; c.fillStyle = '#ffe9cf'; c.fillText('ChimouPay', (UNIT - c.measureText('ChimouPay').width - .05 * px) / 2 + .025 * px, y); c.globalAlpha = 1;
    if ('letterSpacing' in c) c.letterSpacing = '0px';
    const near = ss(1.7, 3.3, t);
    if (near > 0 && lines.length) for (const [mode, ink] of [['source-atop', `rgba(120,34,0,${.8 * near})`], ['destination-over', `rgba(255,150,80,${.42 * near})`]]) {
      c.globalCompositeOperation = mode; c.fillStyle = ink; c.font = `600 ${row * .62}px ${FACE}`;
      for (let i = 2; i < high / row - 2.5; i++) { const l = lines[i % lines.length]; [.05, .185, .355, .5, .62, .74].forEach((x, j) => c.fillText(String(l[j] ?? '').slice(0, 26), UNIT * x, (i + .5) * row)); }
    }
    c.globalCompositeOperation = 'source-over';
    if (away < 1) {
      c.globalAlpha = 1 - away; c.font = `600 17px ${FACE}`; c.textAlign = 'center'; c.fillStyle = '#ffdcb4';
      c.fillText(live || 'connexion au direct', UNIT / 2, high * .74);
      c.fillStyle = '#ffab63'; c.fillText('> entrer', UNIT / 2 - 5, high * .86); if (calm.matches || Math.floor(now / 560) % 2) c.fillRect(UNIT / 2 + 40, high * .86 - 7, 9, 14); c.globalAlpha = 1;
    }
    // Lignes de balayage, tant qu'elles ont une épaisseur visible.
    const gap = 2.8; if (k * gap > 2.4) { c.globalCompositeOperation = 'destination-out'; c.fillStyle = 'rgba(0,0,0,.24)'; for (let i = 0; i < high / gap; i++) c.fillRect(0, i * gap, UNIT, gap * .38); c.globalCompositeOperation = 'source-over'; }
  }
  function paint(now, t) {
    const v = video(state === 'dive' ? 'plongee' : state === 'back' ? 'retour' : 'atelier'), still = v.readyState < 2, s = Math.max(W / VW, H / VH), ox = (W - VW * s) / 2, oy = (H - VH * s) / 2;
    g.globalCompositeOperation = 'source-over'; g.globalAlpha = 1; g.imageSmoothingQuality = 'low';
    if (!still) g.drawImage(v, ox, oy, VW * s, VH * s); else if (state === 'idle' && poster.complete && poster.naturalWidth) g.drawImage(poster, ox, oy, VW * s, VH * s); else if (state === 'idle') { g.fillStyle = '#0b0908'; g.fillRect(0, 0, W, H); }

    const shade = 1 - ss(.2, 1.8, t); if (shade > 0) { g.globalAlpha = shade; g.drawImage(dark.canvas, 0, 0, W, H); g.globalAlpha = 1; }

    // L'écran : le texte passe par une surface plate, puis il est posé bande par bande pour suivre le verre bombé.
    const r = place(t), x = ox + r.x * s, y = oy + r.y * s, w = r.w * s, h = r.h * s, res = Math.min(cv.width / W, 1900 / w), tw = Math.round(w * res), th = Math.round(h * res), power = 1 - ss(4.35, 4.95, t);
    if (power > 0 && !(still && state !== 'idle')) {
      if (tube.canvas.width !== tw || tube.canvas.height !== th) { tube.canvas.width = tw; tube.canvas.height = th; }
      screen(tw, th, t, now);
      const hw = 120, hh = Math.round(120 * h / w); halo.canvas.width = hw; halo.canvas.height = hh; halo.imageSmoothingQuality = 'high'; halo.drawImage(tube.canvas, 0, 0, hw, hh); halo.globalCompositeOperation = 'source-atop'; halo.fillStyle = 'rgba(255,84,14,.72)'; halo.fillRect(0, 0, hw, hh);
      g.globalCompositeOperation = 'lighter'; const beat = calm.matches ? 1 : .94 + .06 * Math.sin(now / 90) * Math.sin(now / 37);
      const jump = now - slip.at < 420, burst = ss(3.7, 4.8, t); g.globalAlpha = .4 * power * beat * (jump ? .3 : 1 - burst); for (const [dx, dy] of [[-.007, 0], [.007, 0], [0, -.01], [0, .01]]) g.drawImage(halo.canvas, x + dx * w, y + dy * h, w, h);
      g.globalCompositeOperation = 'source-over'; g.globalAlpha = power * beat;
      if (!calm.matches && state === 'idle' && now - slip.at > 5200 && now - born > 6000) slip = {at: now, n: 20 + Math.floor(Math.random() * 8), by: (Math.random() < .5 ? -1 : 1) * (.03 + .05 * Math.random())};
      const n = Math.max(24, Math.round(h / 4)), rows = r.h / r.w * UNIT / 5.6;
      for (let i = 0; i < n; i++) {
        const a = i / n, line = Math.floor(a * rows), bow = 1 - .022 * (2 * a - 1) ** 2, bw = w * bow;
        const dx = (jump && line >= slip.n && line < slip.n + 3 ? slip.by * w : 0) + (burst ? (hash(line) - .5) * 2.4 * burst * burst * W : 0);
        g.drawImage(tube.canvas, 0, a * th, tw, th / n, x + (w - bw) / 2 + dx, y + a * h, bw, h / n + .4);
      }
      g.globalAlpha = 1;
    }
    // Le passage : la neige de l'écran s'ouvre ligne par ligne sur la page rouge, qui est déjà en dessous.
    if (t > OPEN) { const u = clamp(H / 32, 22, 32), p = (t - OPEN) / (END - OPEN); for (let i = 0; i * u < H; i++) { const k = ss(0, 1, (p * 1.75 - hash(i + 2) * .75)); if (k > 0) g.clearRect(0, i * u + u * (1 - k) / 2 - .5, W, u * k + 1); } }
  }
  function frame(now) {
    if (state === 'off') return;
    requestAnimationFrame(frame); if (!W || (state === 'idle' && now - drawn < 30)) return; drawn = now;
    const v = vids[state === 'dive' ? 'plongee' : 'retour'], t = state === 'dive' ? v.t : state === 'back' ? LAST - v.t : 0;
    if (state === 'dive' && t >= OPEN && !seen) { seen = 1; root.classList.add('ouvert'); hooks.enter(); }
    paint(now, t);
    if (state === 'dive' && (t >= END || v.ended || now > watch)) leave();
    else if (state === 'back' && (t <= .06 || v.ended || now > watch)) land();
  }
  function leave() { if (!seen) hooks.enter(); state = 'off'; root.hidden = true; root.classList.remove('part', 'ouvert'); video('retour'); vids.atelier?.pause(); }
  function land() { state = 'idle'; born = -1e5; root.classList.remove('part', 'ouvert'); hooks.home(); const a = video('atelier'); a.currentTime = 0; a.play().catch(() => {}); decode(); video('plongee'); }
  function dive() {
    if (state !== 'idle' || !hooks.enter) return;
    if (calm.matches) return fade(true);
    const v = video('plongee'); v.currentTime = 0; v.t = 0; v.playbackRate = 1.15; seen = 0; watch = performance.now() + 9000;
    v.play().then(() => { state = 'dive'; root.classList.add('part'); }, () => fade(true));
  }
  function back() {   // depuis le haut de l'accueil, la caméra ressort de l'écran
    if (state !== 'off' || calm.matches) return hooks.home();
    const v = video('retour'); v.currentTime = 0; v.t = 0; v.playbackRate = 1.4; watch = performance.now() + 9000;
    v.play().then(() => { state = 'back'; root.hidden = false; root.classList.add('part', 'ouvert'); size(); requestAnimationFrame(frame); }, () => hooks.home());
  }
  function fade(go) { root.classList.add('fondu'); if (go) hooks.enter(); setTimeout(() => { state = 'off'; root.hidden = true; root.classList.remove('part', 'ouvert', 'fondu'); vids.atelier?.pause(); }, 500); }

  // Les textes arrivent en binaire et se décodent, lettre après lettre.
  function decode() {
    if (calm.matches) return;
    root.querySelectorAll('[data-code]').forEach((el) => {
      const full = el.dataset.full ??= el.textContent, step = +el.dataset.code, t0 = performance.now(); el.setAttribute('aria-label', full);
      const run = (now) => { const n = (now - t0) / step; el.textContent = [...full].map((c, i) => c === ' ' || n > i + 200 / step ? c : n > i ? (Math.random() < .5 ? '0' : '1') : '\u00a0').join(''); if (n < full.length + 200 / step) requestAnimationFrame(run); else el.textContent = full; };
      requestAnimationFrame(run);
    });
  }

  // Entrer : un clic, la molette, un geste ou le clavier. Rien ne part tout seul, pour laisser le temps de présenter.
  const busy = () => state === 'dive' || state === 'back'; let touch = null, last = 0, top = 0;
  q('.enter').onclick = dive;
  addEventListener('wheel', (e) => {
    const now = performance.now(), fresh = now - last > 260; last = now;
    if (busy()) return e.preventDefault();
    if (state === 'idle') { if (e.deltaY > 0 && now - born > 500) dive(); return; }
    if (state === 'off' && document.body.dataset.view === 'accueil' && e.deltaY < 0 && fresh && scrollY <= 0 && now - top > 500) back();
  }, {passive: false});
  addEventListener('scroll', () => { if (scrollY > 0) top = performance.now(); }, {passive: true});
  addEventListener('touchstart', (e) => { touch = e.touches[0].clientY; }, {passive: true});
  addEventListener('touchmove', (e) => { if (busy()) return e.preventDefault(); if (state === 'idle' && touch !== null && touch - e.touches[0].clientY > 24) { touch = null; dive(); } }, {passive: false});
  addEventListener('keydown', (e) => {
    const go = ['ArrowDown', 'PageDown', ' ', 'Enter'].includes(e.key);
    if (busy() && (go || ['ArrowUp', 'PageUp', 'End', 'Home'].includes(e.key))) e.preventDefault();
    else if (state === 'idle' && go && !e.target.closest?.('a,summary')) { e.preventDefault(); dive(); }
    else if (state === 'idle' && e.key === 'Escape') { const m = q('details'); if (m.open) m.open = false; else fade(true); }
  });
  q('details').onmouseleave = (e) => e.currentTarget.open = false;
  const bubble = q('.bulle'), at = {x: 0, y: 0}, goal = {x: 0, y: 0};
  root.addEventListener('pointermove', (e) => {
    if (e.pointerType !== 'mouse') return; goal.x = e.clientX; goal.y = e.clientY; const show = state === 'idle' && e.target.matches('.enter');
    if (show && !bubble.classList.contains('vu')) { Object.assign(at, goal); follow(); } bubble.classList.toggle('vu', show);
  });
  function follow() { at.x += (goal.x - at.x) * .15; at.y += (goal.y - at.y) * .15; bubble.style.transform = `translate(${at.x + 18}px,${at.y + 18}px)`; if (bubble.classList.contains('vu') && state === 'idle') requestAnimationFrame(follow); else bubble.classList.remove('vu'); }
  new ResizeObserver(size).observe(root);

  return {
    setup(h) { hooks = h; },
    lines(l) { lines = l; },
    live(text) { live = text; },
    run(v) {
      if (v) {
        if (state !== 'off') return; state = 'idle'; root.hidden = false; root.classList.remove('part', 'ouvert', 'fondu'); born = performance.now(); size();
        poster.src ||= '/static/intro/atelier.jpg'; video('atelier').play().catch(() => {}); video('plongee'); decode(); requestAnimationFrame(frame);
      } else if (state === 'idle') fade(false);
    },
  };
})();
