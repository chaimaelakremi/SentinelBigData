// Page d'accueil : un seul mouvement de caméra, d'une ligne de journal à soixante jours de trafic.
// Rien n'est préenregistré : chaque image est dessinée à partir de film.json, tiré de l'historique du projet (scripts/film.py).
const Film = (() => {
  const q = (s) => document.querySelector(s), all = (s) => [...document.querySelectorAll(s)];
  const track = q('.track'), cv = q('#film'), g = cv.getContext('2d'), mini = document.createElement('canvas').getContext('2d');
  const mot = document.createElement('canvas').getContext('2d'), layer = document.createElement('canvas').getContext('2d');
  const calm = matchMedia('(prefers-reduced-motion: reduce)');
  const RED = [219, 0, 0], INK = [13, 8, 6], BONE = [246, 239, 226], END = 30, DAY = 1440;
  const clamp = (x, a = 0, b = 1) => Math.min(b, Math.max(a, x)), ss = (a, b, x) => (x = clamp((x - a) / (b - a)), x * x * (3 - 2 * x));
  const ink = (c, a = 1) => `rgba(${c.map(Math.round).join()},${a})`, mix = (a, b, k) => a.map((v, i) => v + (b[i] - v) * k);
  const two = (n) => String(n).padStart(2, '0'), date = (d) => new Date(data.debut_ms + (d * DAY + 720) * 6e4);
  mini.canvas.width = mini.canvas.height = 5;
  let W = 0, H = 0, data, count, normal, hit, d0, x0, S0, cam, T = 0, on = false, drift = 0, before = 0, dirty = true;
  const pools = {}, boxes = Array.from({length: 7}, () => ({next: 0}));
  // Le nom de l'entreprise, découpé dans les lignes de journal : chaque ligne porte sa tranche de lettres et peut glisser seule.
  const NAME = ['Chimou', 'Pay'], slips = new Map(), COLS = [.03, .155, .30, .43, .54, .65];
  let born = 0, nameTop = 0, nameEnd = 0, gap = {n: 0, rows: 0, by: 0, at: 0};
  const hash = (n) => { const v = Math.sin(n * 127.1 + 11.7) * 43758.5453; return v - Math.floor(v); };

  // Courbe lisse et monotone entre des repères : la caméra ne s'arrête ni ne revient jamais en arrière.
  function curve(pts, log) {
    const y = pts.map((p) => log ? Math.log(p[1]) : p[1]), x = pts.map((p) => p[0]), n = x.length;
    const d = y.slice(1).map((v, i) => (v - y[i]) / (x[i + 1] - x[i])), m = y.map((_, i) => !i ? d[0] : i === n - 1 ? d[n - 2] : d[i - 1] * d[i] <= 0 ? 0 : 2 * d[i - 1] * d[i] / (d[i - 1] + d[i]));
    return (t) => {
      let i = 0; while (i < n - 2 && t > x[i + 1]) i++;
      const h = x[i + 1] - x[i], u = clamp((t - x[i]) / h), v = 1 - u;
      const r = v * v * (1 + 2 * u) * y[i] + u * v * v * h * m[i] + u * u * (3 - 2 * u) * y[i + 1] - u * u * v * h * m[i + 1];
      return log ? Math.exp(r) : r;
    };
  }
  function size() {
    W = cv.clientWidth; H = cv.clientHeight; if (!W || !data) return;
    const dpr = Math.min(devicePixelRatio || 1, 2), row = clamp(H / 32, 22, 32), e = H / 255;
    cv.width = W * dpr; cv.height = H * dpr; g.setTransform(dpr, 0, 0, dpr, 0, 0);
    S0 = .88 * Math.min(1, W / 1180);
    cam = {   // minutes visibles, pixels par événement, ligne de base, écart entre deux jours, jour du bas
      span: curve([[0, S0], [2.4, S0 * 1.2], [6, 7], [11, 75], [16.5, 1500], [END, 1500]], true),
      unit: curve([[0, row], [2.4, row * .7], [6, .46 * e], [11, .46 * e], [16.5, .42 * e], [21.5, .13 * e], [26.5, .05 * e], [END, .05 * e]], true),
      base: curve([[0, 1.02], [2.4, 1], [6, .7], [16.5, .7], [21.5, .715], [26.5, .73], [END, .73]]),
      pitch: curve([[0, 1.4], [16, 1.2], [21.5, .077], [26.5, .008], [END, .008]], true),
      last: curve([[0, d0], [21.5, d0], [26.5, data.jours - 1], [END, data.jours - 1]]),
    };
    for (const k in pools) delete pools[k];
    all('.big').forEach((el) => {
      if (W <= 760) { el.style.fontSize = '19vw'; return; }
      const s = el.firstElementChild; el.style.fontSize = '100px';
      el.style.fontSize = `${Math.min(100 * (W * .97) / s.offsetWidth, W * .19, H * .225)}px`;
    });
    lettering(dpr);
    dirty = true;
  }
  function lettering(dpr) {   // le nom entier, dessiné une fois ; draw() le reprend ligne par ligne
    const lines = W <= 760 ? NAME : [NAME.join('')], set = (px) => { mot.font = `${px}px "Instrument Serif"`; if ('letterSpacing' in mot) mot.letterSpacing = `${-.022 * px}px`; };
    for (const c of [mot, layer]) { c.canvas.width = W * dpr; c.canvas.height = H * dpr; }
    set(100); const m = mot.measureText(lines[0]), px = Math.min(100 * W * .955 / (m.actualBoundingBoxLeft + m.actualBoundingBoxRight), H * (lines.length > 1 ? .26 : .5));
    mot.setTransform(dpr, 0, 0, dpr, 0, 0); set(px); mot.fillStyle = ink(BONE);
    const a = mot.measureText(lines[0]), z = mot.measureText('y'), wide = a.actualBoundingBoxLeft + a.actualBoundingBoxRight, foot = H - Math.max(14, H * .022) - z.actualBoundingBoxDescent;
    lines.forEach((l, i) => mot.fillText(l, (W - wide) / 2 + a.actualBoundingBoxLeft, foot - (lines.length - 1 - i) * px * .8));
    nameTop = foot - (lines.length - 1) * px * .8 - a.actualBoundingBoxAscent; nameEnd = H;
    q('.hero h1').style.bottom = `${H - nameTop + H * .012}px`;
  }
  function pool(step) {   // maximum par paquet de minutes : une pointe reste visible quand le jour tient sur l'écran
    return pools[step] ??= Array.from({length: data.jours}, (_, d) => Array.from({length: Math.ceil(DAY / step)}, (_, i) => Math.max(...count.subarray(d * DAY + i * step, Math.min((d + 1) * DAY, d * DAY + (i + 1) * step)))));
  }
  function usual(m) {   // normale à la minute m du jour d0, interpolée entre les médianes horaires
    const h = m / 60 - .5, a = Math.floor(h), at = (k) => { const n = d0 * 24 + k; return normal[date(Math.floor(n / 24)).getUTCDay() * 24 + ((n % 24) + 24) % 24]; };
    return at(a) + (at(a + 1) - at(a)) * (h - a);
  }

  function draw(now) {
    const aside = ss(17, 21, T), S = cam.span(T) * (1 + .12 * aside), cw = W / S, u = cam.unit(T), base = cam.base(T) * H, pitch = cam.pitch(T) * H, low = cam.last(T);
    const mid = x0 + .45 + (720 - x0 - .45) * clamp((S - S0) / (1500 - S0)) - 80 * aside, X = (m) => (m - mid) * cw + W / 2;
    g.globalAlpha = 1; g.fillStyle = ink(RED); g.fillRect(0, 0, W, H);

    // 1. Les minutes, une colonne chacune ; de près, une colonne est une pile de lignes de journal.
    const solid = 1 - ss(150, 420, S), text = ss(5, 11, u);
    if (solid > 0) for (let m = Math.floor(mid - S / 2) - 1; m <= mid + S / 2 + 1; m++) {
      const i = d0 * DAY + m, c = count[i] || 0, x = X(m), w = cw * (cw > 5 ? .9 : 1), star = m === x0;
      if (u > 2.6) {
        const f = star ? drift % 1 : 0;
        g.fillStyle = ink(INK, star ? .92 - .84 * text : .92);
        for (let k = Math.max(0, Math.floor((base - H) / u) - 1); k < Math.min(c, base / u + 1); k++) g.fillRect(x, base - (k + 1 - f) * u + u * .12, w, u * .76);
        if (star && text > 0) {
          const L = data.lignes, px = Math.min(u * .6, cw / 82); g.font = `600 ${px}px Manrope`; g.textBaseline = 'middle'; g.textAlign = 'left';
          for (let k = Math.max(0, Math.floor((base - H) / u) - 1); k < base / u + 1; k++) {
            const l = L[(k + Math.floor(drift)) % L.length], y = base - (k + .5 - f) * u;
            g.fillStyle = ink(INK, (/fail/i.test(l[3]) ? .95 : .5) * text);
            COLS.forEach((at, j) => g.fillText(String(l[j] ?? '').slice(0, 58), x + w * at, y));
          }
        }
      } else {
        g.fillStyle = ink(INK, solid); g.fillRect(x, base - c * u, w, c * u);
        if (hit[i]) { const lit = c * u * ss(6.2, 8.6, T); g.fillStyle = ink(BONE, solid); g.fillRect(x, base - lit, w, lit); }
      }
    }

    // 2. Les jours, une crête chacun, du plus ancien au plus récent.
    const ridge = ss(110, 320, S), step = Math.max(1, Math.ceil(1.6 * S / W)), hollow = ss(17, 20.5, T);
    if (ridge > 0) for (let d = 0; d < data.jours; d++) {
      const y = base + (d - low) * pitch, a = ridge * (d > low ? clamp(1 - (d - low)) : Math.max(ss(22, 24.5, T), clamp(d - low + 7)));
      if (y < -H * .02 || a <= 0) continue;
      const p = pool(step)[d], px = (i) => X((i + .5) * step), py = (i) => y - p[i] * u;
      g.globalAlpha = a; g.beginPath(); g.moveTo(px(0), y);
      for (let i = 0; i < p.length; i++) g.lineTo(px(i), py(i));
      g.lineTo(px(p.length - 1), y); g.fillStyle = ink(mix(INK, RED, hollow)); g.fill();
      g.strokeStyle = ink(INK); g.lineWidth = 1.3; g.stroke();
      for (const [m, n, kind] of data.attaques) {
        const slow = kind === 'attaque_lente'; if (slow && !hollow) continue;   // sous les seuils : rien à voir dans le volume
        const s = Math.max(m, d * DAY) - d * DAY, e = Math.min(m + n, (d + 1) * DAY) - d * DAY; if (e <= s || e < 0) continue;
        const i0 = Math.floor(s / step), i1 = Math.min(p.length - 1, Math.max(i0 + 1, Math.ceil(e / step)));
        g.beginPath(); g.moveTo(px(i0), y); for (let i = i0; i <= i1; i++) g.lineTo(px(i), py(i)); g.lineTo(px(i1), y);
        if (hollow < 1 && !slow) { g.fillStyle = ink(BONE, 1 - hollow); g.fill(); }
        g.strokeStyle = ink(BONE, slow ? .45 * hollow : 1); g.lineWidth = slow ? 1 : 1.7; g.stroke();
      }
    }
    g.globalAlpha = 1; g.textBaseline = 'alphabetic';

    // 3. La normale, l'heure, la date : de quoi lire l'image.
    const nrm = ss(8, 9.5, T) * (1 - ss(17, 18.6, T));
    if (nrm > 0) {
      const a = Math.max(0, mid - S / 2), b = Math.min(DAY, mid + S / 2);
      g.globalAlpha = nrm; g.strokeStyle = ink(BONE); g.lineWidth = 2; g.setLineDash([7, 6]); g.beginPath();
      for (let k = 0; k <= 120; k++) { const m = a + (b - a) * k / 120; g[k ? 'lineTo' : 'moveTo'](X(m), base - usual(m) * u); }
      g.stroke(); g.setLineDash([]); g.globalAlpha = 1;
    }
    const axis = ss(4.5, 6.5, T), fs = W < 760 ? 11 : 13; g.font = `600 ${fs}px Manrope`; g.fillStyle = ink(BONE, axis);
    if (axis > 0) {
      const every = S < 20 ? (cw < 48 ? 2 : 1) : S < 150 ? 15 : S < 600 ? 60 : W < 760 ? 360 : 180; g.textAlign = 'center';
      for (let m = Math.ceil(Math.max(0, mid - S / 2) / every) * every; m <= Math.min(DAY - 1, mid + S / 2); m += every) if (X(m) > 24 && X(m) < W - 24) g.fillText(`${two(m / 60 | 0)}:${two(m % 60)}`, X(m) + (every < 3 ? cw * .45 : 0), base + fs + 8);
    }
    const days = ss(18.5, 20.5, T), tight = pitch < 20; g.textAlign = 'right'; g.fillStyle = ink(BONE, days);
    if (days > 0) for (let d = 0; d < data.jours; d++) {
      const y = base + (d - low) * pitch, t = date(d); if (y < 60 || d > low + .4 || (!tight && d < low - 6.5) || (tight && ![1, 11, 21].includes(t.getUTCDate()))) continue;
      g.fillText(new Intl.DateTimeFormat('fr-FR', {timeZone: 'UTC', ...(W < 760 ? {day: '2-digit', month: '2-digit'} : tight ? {day: 'numeric', month: 'long'} : {weekday: 'long', day: 'numeric'})}).format(t), X(0) - 8, y + 3);
    }

    // 4. Les 90 attaques, encadrées l'une après l'autre. Celle que les règles ont manquée est en pointillé.
    const found = Math.round(data.attaques.length * clamp((T - 24.9) / 2.6)), side = clamp(W * .012, 10, 18); g.lineWidth = 1.2; g.strokeStyle = ink(BONE);
    data.attaques.slice(0, found).forEach(([m, n, , ok]) => {
      const c = m + n / 2, d = Math.floor(c / DAY), top = Math.max(...count.subarray(m, m + n + 1)), x = X(c - d * DAY), y = base + (d - low) * pitch - top * u;
      g.setLineDash(ok ? [] : [3, 3]); g.strokeRect(x - side / 2, y - side / 2, side, side);
      if (!ok) { g.setLineDash([]); g.textAlign = 'left'; const w = g.measureText('manquée').width; g.fillStyle = ink(RED); g.fillRect(x + side - 4, y - 9, w + 8, 18); g.fillStyle = ink(BONE); g.fillText('manquée', x + side, y + 4); }
    });
    g.setLineDash([]);

    // 5. L'ouverture : le haut se fond dans le rouge, des cadres inspectent les lignes.
    const veil = 1 - ss(1, 5, T);
    if (veil > 0) { const f = g.createLinearGradient(0, H * .2, 0, H * .46); f.addColorStop(0, ink(RED, veil)); f.addColorStop(1, ink(RED, 0)); g.fillStyle = f; g.fillRect(0, 0, W, H * .46); }
    const eye = 1 - ss(.1, 1.8, T); if (eye > 0) inspect(now, eye, u, base);
    if (T < 2.5) brand(now, u, base, X(x0), cw * .9, Math.min(u * .6, cw / 82));
  }
  function slide(n, now) {   // décalage d'une ligne : arrivée, écart passager, souris, puis départ avec le défilement
    if (calm.matches) return 0;
    const way = hash(n + 3) < .5 ? -1 : 1, come = 1 - clamp((now - born - 150 - 550 * hash(n)) / 1150), go = clamp((T - .1 - .55 * hash(n + 9)) / 1.55);
    const t = now - gap.at, off = n >= gap.n && n < gap.n + gap.rows && t > 0 ? gap.by * (t < 110 ? t / 110 : t < 1500 ? 1 : (1 - clamp((t - 1500) / 380)) ** 3) : 0;
    return way * W * (come ** 4 * (.5 + .7 * hash(n + 5)) + go * go * 1.3) + off + (slips.get(n)?.p || 0);
  }
  function brand(now, u, base, x, w, px) {
    const dpr = cv.width / W, f = drift % 1, whole = Math.floor(drift), L = data.lignes, l = layer;
    const k0 = Math.floor((base - nameEnd) / u) - 1, k1 = Math.ceil((base - nameTop) / u) + 1, at = (k) => base - (k + 1 - f) * u;
    if (!calm.matches && T < .1 && now - gap.at > 4600 && now - born > 3200) {
      const n = Math.round((base - nameTop - (nameEnd - nameTop) * (.3 + .4 * Math.random())) / u) + whole;
      gap = {n, rows: W <= 760 ? 1 : 2, by: (Math.random() < .5 ? -1 : 1) * W * (.035 + .035 * Math.random()), at: now};
    }
    l.setTransform(dpr, 0, 0, dpr, 0, 0); l.globalCompositeOperation = 'source-over'; l.clearRect(0, 0, W, H);
    for (let k = k0; k <= k1; k++) {
      const y = Math.max(0, at(k) + u * .05), h = Math.min(H - y, u * .9); if (h <= 0) continue;
      l.drawImage(mot.canvas, 0, y * dpr, W * dpr, h * dpr, slide(k + whole, now), y, W, h);
    }
    l.globalCompositeOperation = 'source-atop'; l.font = `600 ${px}px Manrope`; l.textBaseline = 'middle';
    for (let k = k0; k <= k1; k++) {
      const r = L[(((k + whole) % L.length) + L.length) % L.length], dx = slide(k + whole, now); l.fillStyle = ink(RED, .5);
      COLS.forEach((c, j) => l.fillText(String(r[j] ?? '').slice(0, 58), x + dx + w * c, at(k) + u / 2));
    }
    g.globalAlpha = calm.matches ? 1 - ss(.3, 1.6, T) : 1; g.drawImage(l.canvas, 0, 0, W, H); g.globalAlpha = 1;
    // La bande qui s'écarte est repérée, comme le ferait la plateforme.
    const t = now - gap.at; if (!gap.rows || t < 260 || t > 1500 || T > .3) return;
    const top = at(gap.n + gap.rows - 1 - whole), pad = clamp(W * .012, 8, 20), tag = 'écart à la normale';
    g.strokeStyle = '#fff'; g.lineWidth = 1.4; g.strokeRect(pad, top, W - 2 * pad, gap.rows * u);
    g.font = `600 ${W <= 760 ? 11 : 13}px Manrope`; g.textBaseline = 'middle'; g.textAlign = 'left'; const wide = g.measureText(tag).width + 16;
    g.fillStyle = '#fff'; g.fillRect(W - pad - wide, top - 22, wide, 22); g.fillStyle = ink(RED); g.fillText(tag, W - pad - wide + 8, top - 10.5); g.textBaseline = 'alphabetic';
  }
  function settle() {   // retour élastique des lignes poussées par la souris
    for (const [n, s] of slips) { s.v = (s.v - s.p * .045) * .87; s.p += s.v; if (Math.abs(s.p) < .2 && Math.abs(s.v) < .2) slips.delete(n); }
  }
  cv.parentElement.addEventListener('pointermove', (e) => {
    if (!cam || calm.matches || T > 1.2 || !e.movementX) return;
    const y = e.clientY - cv.getBoundingClientRect().top, u = cam.unit(T); if (y < nameTop - 2 * u) return;
    const c = (cam.base(T) * H - y) / u + drift - .5;
    for (let n = Math.floor(c) - 4; n <= c + 5; n++) { const s = slips.get(n) || {p: 0, v: 0}; s.v = clamp(s.v + e.movementX * .34 * Math.exp(-((n - c) ** 2) / 4), -60, 60); slips.set(n, s); }
  });
  function inspect(now, a, u, base) {
    const dpr = cv.width / W;
    for (const b of boxes) {
      if (now > b.next) {
        let k = 0; do { b.x = (W <= 760 ? .12 : .36) + Math.random() * (W <= 760 ? .78 : .5); b.y = (H * .27 + Math.random() * Math.max(40, nameTop - H * .33)) / H; } while (k++ < 12 && boxes.some((o) => o !== b && o.s && Math.hypot((o.x - b.x) * W, (o.y - b.y) * H) < 90));
        b.s = Math.max(34, W * (.036 + Math.random() * .02)); b.next = calm.matches ? Infinity : now + 350 + Math.random() * 1150;
        // Le nombre est la seconde exacte de l'événement encadré, lue dans la ligne.
        const l = data.lignes[(Math.max(0, Math.floor((base - b.y * H) / u)) + Math.floor(drift)) % data.lignes.length]; b.label = l[0].slice(6).replace('.', ',');
      }
    }
    g.globalAlpha = a; g.strokeStyle = ink(BONE, .7); g.lineWidth = 1;
    for (const [i, j] of [[0, 3], [1, 5], [2, 6]]) { g.beginPath(); g.moveTo(boxes[i].x * W, boxes[i].y * H); g.lineTo(boxes[j].x * W, boxes[j].y * H); g.stroke(); }
    g.textAlign = 'center'; g.textBaseline = 'middle';
    for (const b of boxes) {
      const x = b.x * W - b.s / 2, y = b.y * H - b.s / 2;
      mini.drawImage(cv, x * dpr, y * dpr, b.s * dpr, b.s * dpr, 0, 0, 5, 5);
      g.imageSmoothingEnabled = false; g.drawImage(mini.canvas, 0, 0, 5, 5, x, y, b.s, b.s);
      g.fillStyle = 'rgba(255,255,255,.1)'; g.fillRect(x, y, b.s, b.s); g.strokeStyle = '#fff'; g.strokeRect(x + .5, y + .5, b.s, b.s);
      g.font = `600 ${clamp(b.s * .2, 10, 14)}px Manrope`; g.fillStyle = '#fff'; g.fillText(b.label, b.x * W, b.y * H + 1);
    }
    g.globalAlpha = 1; g.textAlign = 'left'; g.textBaseline = 'alphabetic';
  }

  function words(scroll) {
    const out = clamp(scroll / (H * .55)), hero = q('.hero');
    hero.firstElementChild.style.opacity = q('.cue').style.opacity = hero.querySelector('h1').style.opacity = 1 - out;
    q('.top .org').style.opacity = ss(.9, 2.2, T);   // le nom passe des grandes lettres à l'en-tête
    for (const c of all('.cap[data-t]')) {
      const [a, b] = c.dataset.t.split(' ').map(Number), k = (T - a) / ((b || END + 4) - a);
      const v = k <= 0 ? 0 : Math.min(1 - (1 - clamp((k - .06) / .16)) ** 3, b ? 1 - clamp((k - .83) / .12) ** 3 : 1);
      c.style.visibility = v ? 'visible' : 'hidden'; c.firstElementChild.style.opacity = v; c.querySelector('.big span').style.transform = `translateY(${112 * (1 - v)}%)`;
    }
  }
  function frame(now) {
    if (!on) return;
    requestAnimationFrame(frame); if (!data || !W) return;
    const scroll = -track.getBoundingClientRect().top, goal = END * clamp((scroll - H * .12) / (track.offsetHeight - H * 1.12)), was = T;
    if (scroll > track.offsetHeight) return;
    T = calm.matches || Math.abs(goal - T) < .002 ? goal : T + (goal - T) * .14;
    if (!calm.matches) drift += clamp((now - before) / 1000, 0, .1) * .55 * (1 - ss(0, 1.5, T));
    before = now; born ||= now; settle();
    if (dirty || T !== was || (T < 2.5 && !calm.matches)) { draw(now); dirty = false; }
    words(scroll);
    const near = clamp((track.offsetHeight - scroll) / H); q('.lake.front').style.transform = `translateY(${calm.matches ? 0 : 5 * near}vh)`; q('.lake.back').style.transform = `translateY(${calm.matches ? 0 : 5 * near - 4 * (1 - near)}vh) scaleX(-1)`;
  }
  async function load() {   // une seule fois, dès la page d'entrée, qui montre les mêmes lignes
    data = await (await fetch('/static/film.json')).json();
    count = new Uint16Array(Uint8Array.from(atob(data.minutes), (c) => c.charCodeAt(0)).buffer);
    Entree.lines(data.lignes); d0 = Math.floor(data.minute / DAY); x0 = data.minute % DAY;
    hit = new Uint8Array(count.length); for (const [m, n, kind] of data.attaques) if (kind !== 'attaque_lente') hit.fill(1, m, m + n);
    data.attaques.sort((a, b) => a[0] - b[0]);
    const slots = Array.from({length: 168}, () => []); count.forEach((c, i) => c && slots[date(Math.floor(i / DAY)).getUTCDay() * 24 + Math.floor(i % DAY / 60)].push(c));
    normal = slots.map((s) => s.sort((a, b) => a - b)[s.length >> 1] || 0);
    // Les deux vagues de la fin sont le rythme moyen d'une journée du projet.
    const mean = Array.from({length: 17}, (_, i) => { let s = 0; for (let d = 1; d < data.jours - 1; d++) for (let k = 0; k < 90; k++) s += count[d * DAY + (i % 16) * 90 + k]; return s; }), top = Math.max(...mean);
    const pts = mean.map((v, i) => [i * 90, 292 - 270 * v / top]);
    all('.lake path').forEach((p) => p.setAttribute('d', `M0 300L${pts[0]}` + pts.slice(1).map(([x, y], i) => `C${x - 45} ${pts[i][1]} ${x - 45} ${y} ${x} ${y}`).join('') + 'L1440 300Z'));
    await document.fonts.ready; await Promise.all(['600 16px Manrope', '100px "Instrument Serif"', 'italic 100px "Instrument Serif"'].map((f) => document.fonts.load(f)));
    size();
  }
  addEventListener('resize', size);
  const ready = load().catch((e) => console.error('film', e));
  return {run(v) { if (v === on) return; on = v; if (!v) return; born = T = 0; ready.then(size); before = performance.now(); requestAnimationFrame(frame); }};
})();
