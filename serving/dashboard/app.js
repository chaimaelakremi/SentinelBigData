// Tableau de bord Sentinel Lake. Aucune dépendance distante : tout est servi par l'API locale.
const $ = (s) => document.querySelector(s);
const TZ = 'Africa/Tunis', nf = new Intl.NumberFormat('fr-FR'), nf1 = new Intl.NumberFormat('fr-FR', {maximumFractionDigits: 1});
const fmt = (o) => new Intl.DateTimeFormat('fr-FR', {timeZone: TZ, ...o});
const hm = fmt({hour: '2-digit', minute: '2-digit'}), hms = fmt({hour: '2-digit', minute: '2-digit', second: '2-digit'});
const dhm = fmt({day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit'}), dl = fmt({weekday: 'long', day: 'numeric', month: 'long', hour: '2-digit', minute: '2-digit'});
const SERVICES = ['site-web', 'api-paiement', 'portail-marchand', 'back-office', 'authentification', 'base-donnees', 'stockage-fichiers'];
const RULES = {force_brute: 'Force brute', credential_stuffing: 'Credential stuffing', scan_ports: 'Scan de ports', balayage_web: 'Balayage web', exfiltration: 'Exfiltration', ecart_normale: 'Écart à la normale'};
const SEV = {critique: 'Critique', elevee: 'Élevée', moyenne: 'Moyenne'};
const JOBS = {agregats: 'Agrégats à la minute', detection: 'Détection', bronze_web_access: 'Bronze, accès web', bronze_auth_events: 'Bronze, authentification', bronze_network_flows: 'Bronze, flux réseau', dead_letter: 'Messages illisibles'};
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);
const css = (v) => getComputedStyle(document.documentElement).getPropertyValue(v).trim();
const ago = (s) => s == null ? 'inconnu' : s < 90 ? `${Math.round(s)} s` : s < 5400 ? `${Math.round(s / 60)} min` : s < 172800 ? `${nf1.format(s / 3600)} h` : `${Math.round(s / 86400)} j`;
const sev = (s) => `<span class="sev ${esc(s)}">${SEV[s] ?? esc(s)}</span>`;
const charts = {}, last = {};
let tab = '', socket, kind = 'source';

function table(cols, rows, empty = 'Aucune donnée') {
  if (!rows.length) return `<p class="empty">${empty}</p>`;
  return `<table><thead><tr>${cols.map(([t, c]) => `<th scope="col" class="${c || ''}">${t}</th>`).join('')}</tr></thead><tbody>${rows.map((r) => `<tr>${r.map((v, i) => `<td class="${cols[i][1] || ''}">${v}</td>`).join('')}</tr>`).join('')}</tbody></table>`;
}
async function get(url) {
  const r = await fetch(url);
  if (!r.ok) throw new Error((await r.json().catch(() => ({}))).detail || `Erreur ${r.status}`);
  return r.json();
}
function fail(msg) { const b = $('#banner'); b.hidden = !msg; if (msg) b.textContent = `${msg}. Nouvel essai automatique.`; }
function chart(id) { return charts[id] ??= echarts.init(document.getElementById(id), null, {renderer: 'svg'}); }
function base(extra = {}) {
  const ink2 = css('--ink2'), line = css('--line');
  return {animation: false, textStyle: {fontFamily: 'Manrope, system-ui, sans-serif', fontSize: 15, color: ink2}, grid: {left: 8, right: 16, top: 34, bottom: 6, containLabel: true},
    tooltip: {trigger: 'axis', backgroundColor: css('--surface'), borderColor: line, textStyle: {color: css('--ink'), fontSize: 15}, axisPointer: {lineStyle: {color: ink2}}},
    xAxis: {type: 'time', axisLine: {lineStyle: {color: line}}, axisTick: {show: false}, axisLabel: {color: ink2, fontSize: 14, hideOverlap: true, formatter: (v) => hm.format(v)}, splitLine: {show: false}},
    yAxis: {type: 'value', axisLabel: {color: ink2, fontSize: 14, formatter: (v) => nf.format(v)}, splitLine: {lineStyle: {color: line}}}, ...extra};
}
// Deux séries qui partagent leur point de contact : la frontière se voit, la courbe reste continue.
function split(points, value) {
  const b = [], s = []; let prev = null;
  for (const p of points) {
    const v = [Date.parse(p.t), value(p)], side = p.origin === 'speed' ? s : b;
    if (side === s && prev && !s.length) s.push(prev);
    side.push(v); if (v[1] != null) prev = v;
  }
  return [b, s];
}
const line = (name, data, color, extra = {}) => ({name, type: 'line', data, showSymbol: false, lineStyle: {width: 2.5, color}, itemStyle: {color}, connectNulls: false, ...extra});
function seam(cu, lo) {
  const t = Date.parse(cu); if (!cu || t < lo) return undefined;
  return {silent: true, symbol: 'none', lineStyle: {color: css('--ink'), type: 'solid', width: 1.5}, label: {formatter: `Frontière ${hm.format(t)}`, color: css('--ink'), fontSize: 14, position: 'end', align: 'right'}, data: [{xAxis: t}]};
}

function renderLive(d) {
  last.live = d;
  const s = $('#situation'), stale = d.stream_age_s == null || d.stream_age_s > 45, state = stale ? 'stale' : d.open_incidents ? 'alert' : 'ok';
  const txt = stale ? 'Flux temps réel interrompu' : d.open_incidents ? `${d.open_incidents} incident${d.open_incidents > 1 ? 's' : ''} en cours` : 'Activité normale';
  $('#home-state').textContent = `En ce moment : ${txt.toLowerCase()}`; Entree.live(txt.toLowerCase()); $('#entree-state').textContent = `En direct : ${nf1.format(d.events_per_second)} événements par seconde`; document.body.dataset.state = state;   // le rouge ne sert qu'aux incidents
  if (tab !== 'direct') return;
  s.className = 'situation ' + state; s.querySelector('.txt').textContent = txt;
  $('#eps').textContent = nf1.format(d.events_per_second); $('#lastmin').textContent = nf.format(d.events_last_minute);
  $('#expmin').textContent = d.expected_last_minute == null ? 'inconnue' : nf.format(Math.round(d.expected_last_minute));
  $('#lat').textContent = d.latency_p95_ms == null ? 'inconnue' : `${nf1.format(d.latency_p95_ms / 1000)} s`;
  // La minute en cours est incomplète : la tracer ferait croire à une chute.
  const pts = d.curve.slice(0, -1), [b, sp] = split(pts, (p) => p.events), t = (p) => Date.parse(p.t), band = css('--band');
  chart('c-live').setOption({...base(), tooltip: {...base().tooltip, formatter: (ps) => {
    const p = pts.find((x) => t(x) === ps[0].value[0]); if (!p) return '';
    return `<b>${hm.format(t(p))}</b><br>${p.events == null ? 'Aucune mesure' : `${nf.format(p.events)} événements, ${nf.format(p.errors)} en erreur`}<br>Normale : ${nf.format(p.low ?? 0)} à ${nf.format(p.high ?? 0)}<br>Source : vue ${p.origin ?? 'absente'}`; }},
    series: [{name: 'bas', type: 'line', stack: 'n', data: pts.map((p) => [t(p), p.low]), showSymbol: false, lineStyle: {opacity: 0}, silent: true},
      {name: 'normale', type: 'line', stack: 'n', data: pts.map((p) => [t(p), p.high == null ? null : p.high - p.low]), showSymbol: false, lineStyle: {opacity: 0}, areaStyle: {color: band, opacity: .55}, silent: true},
      line('Vue batch', b, css('--batch')), line('Vue speed', sp, css('--speed'), {markLine: seam(d.covered_until, t(pts[0]))})]}, true);
  $('#live-inc').innerHTML = d.incidents.length ? d.incidents.slice(0, 8).map((i) => `<article class="inc"><h3>${esc(i.libelle)}${sev(i.severity)}</h3><p>${esc(i.explication)}</p>
    <p class="meta">${i.open ? '<span class="open">En cours</span>, depuis' : 'Terminé,'} ${hms.format(Date.parse(i.started_at))}. Source : ${esc(i.source)}</p></article>`).join('')
    : '<p class="empty">Aucun incident sur la dernière heure. Les alertes apparaissent ici dès leur détection.</p>';
  $('#services').innerHTML = table([['Service'], ['Observé', 'n'], ['Normale', 'n'], ['Écart', 'n'], ['Erreurs', 'n']], d.services.map((x) => [esc(x.service), nf.format(x.events),
    x.expected == null ? 'inconnue' : nf.format(x.expected), x.deviation == null ? '' : `${x.deviation > 0 ? '+' : ''}${nf1.format(x.deviation)} σ${Math.abs(x.deviation) >= 6 ? ' <span class="open">hors norme</span>' : ''}`, `${nf1.format(100 * x.error_rate)} %`]));
  if ($('#direct details').open) $('#live-table').innerHTML = table([['Minute'], ['Observé', 'n'], ['Normale', 'n'], ['Vue']], [...pts].reverse().map((p) => [hm.format(t(p)), p.events == null ? '' : nf.format(p.events), nf1.format(p.expected ?? 0), p.origin ?? 'absente']));
}
function connect() {
  const service = $('#service').value;
  socket?.close();
  const ws = socket = new WebSocket(`${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/ws/live?service=${service}`);
  const link = (ok) => { $('#link').textContent = ok ? 'Direct' : 'Déconnecté'; $('#link').classList.toggle('off', !ok); };
  ws.onmessage = (m) => { const d = JSON.parse(m.data); link(d.ok); fail(d.ok ? '' : d.error); if (d.ok) renderLive(d.data); };
  ws.onclose = () => { if (ws !== socket) return; link(false); fail('Connexion au serveur perdue'); setTimeout(connect, 2000); };
}

async function loadAlerts() {
  const q = new URLSearchParams({hours: $('#f-hours').value, rule: $('#f-rule').value, severity: $('#f-sev').value, text: $('#f-text').value});
  const a = await get(`/api/alerts?${q}`);
  $('#al-count').textContent = `${nf.format(a.length)} alerte${a.length > 1 ? 's' : ''}`;
  $('#al-table').innerHTML = table([['Début', 'nw'], ['Gravité'], ['Technique'], ['Source'], ['Cible'], ['Pourquoi cette alerte'], ['Événements', 'n'], ['État', 'nw']], a.slice(0, 300).map((i) => [dhm.format(Date.parse(i.started_at)), sev(i.severity), esc(i.libelle), esc(i.source), esc(i.target), esc(i.explication), nf.format(i.events), i.open ? '<span class="open">En cours</span>' : 'Terminé']), 'Aucune alerte ne correspond à ces filtres.');
}
async function loadRisk() {
  const days = $('#h-days').value, r = await get(`/api/risk?kind=${kind}&period=${{7: '7j', 30: '30j', 60: 'tout'}[days]}`);
  const info = {source: (d) => (d.techniques || '').split(', ').map((x) => RULES[x] ?? (x === 'attaque_lente' ? 'Attaque lente' : x)).join(', '), actif: (d) => `${nf.format(d.evenements_hostiles)} événements hostiles, criticité ${d.criticite}`, compte: (d) => `${nf.format(d.echecs)} échecs depuis ${d.sources} adresse${d.sources > 1 ? 's' : ''}, ${d.role ?? ''}`}[kind];
  $('#risk').innerHTML = table([['Rang', 'n'], [{source: 'Adresse', actif: 'Serveur', compte: 'Compte'}[kind]], ['Score', 'n'], [''], ['Motif']], r.slice(0, 25).map((x) => [x.rank, esc(x.entity), nf1.format(x.score), `<span class="bar" style="width:${Math.max(2, x.score)}px"></span>`, esc(info(x.detail || {}))]));
}
async function loadHistory() {
  const days = +$('#h-days').value, service = $('#service').value, start = new Date(Math.floor(Date.now() / 36e5) * 36e5 - days * 864e5).toISOString();
  const [tr, heat, att] = await Promise.all([get(`/api/traffic?service=${service}&grain=hour&start=${encodeURIComponent(start)}`), get(`/api/heatmap?service=${service}`), get(`/api/attacks?days=${days}`), loadRisk()]);
  const pts = tr.points.slice(0, -1), [b, s] = split(pts, (p) => p.events), o = base();
  o.xAxis.axisLabel.formatter = (v) => fmt({day: '2-digit', month: '2-digit'}).format(v);
  o.tooltip.formatter = (ps) => { const p = pts.find((x) => Date.parse(x.t) === ps[0].value[0]); return p ? `<b>${dl.format(Date.parse(p.t))}</b><br>${nf.format(p.events)} événements<br>${nf.format(p.errors)} en erreur<br>Source : vue ${p.origin}` : ''; };
  chart('c-hist').setOption({...o, series: [line('Vue batch', b, css('--batch'), {lineStyle: {width: 1.6, color: css('--batch')}}), line('Vue speed', s, css('--speed'), {markLine: seam(tr.covered_until, 0)})]}, true);
  // La référence est en UTC ; l'écran est à l'heure de Tunis, UTC+1 toute l'année.
  const cells = heat.map((c) => { const h = (c.hour + 1) % 24, d = c.hour === 23 ? c.dow % 7 + 1 : c.dow; return [h, 7 - d, c.value]; }), D = ['dim.', 'sam.', 'ven.', 'jeu.', 'mer.', 'mar.', 'lun.'];
  const h = base({grid: {left: 8, right: 8, top: 6, bottom: 48, containLabel: true}});
  chart('c-heat').setOption({...h, tooltip: {...h.tooltip, trigger: 'item', formatter: (p) => `${D[p.value[1]]} ${p.value[0]} h<br><b>${nf.format(p.value[2])}</b> événements par minute`},
    xAxis: {type: 'category', data: [...Array(24).keys()], axisLabel: {...h.xAxis.axisLabel, interval: 2, formatter: (v) => `${v} h`}, axisLine: {show: false}, axisTick: {show: false}}, yAxis: {type: 'category', data: D, axisLabel: {color: css('--ink2'), fontSize: 14}, axisLine: {show: false}, axisTick: {show: false}},
    visualMap: {min: 0, max: Math.max(...cells.map((c) => c[2]), 1), orient: 'horizontal', left: 'center', bottom: 0, itemHeight: 160, itemWidth: 12, text: ['Élevé', 'Faible'], textStyle: {color: css('--ink2'), fontSize: 14}, inRange: {color: [css('--heat0'), css('--heat1'), css('--heat2'), css('--heat3')]}},
    series: [{type: 'heatmap', data: cells, itemStyle: {borderColor: css('--surface'), borderWidth: 2}}]}, true);
  $('#attacks').innerHTML = table([['Début', 'nw'], ['Gravité'], ['Technique'], ['Source'], ['Cible'], ['Durée', 'n'], ['Événements', 'n']], att.map((a) => [dhm.format(Date.parse(a.started_at)), sev(a.severity), esc(a.libelle), esc(a.source), esc(a.target), `${nf.format(a.duration_min)} min`, nf.format(a.events)]), 'Aucune attaque sur la période.');
}
async function loadPlatform() {
  const p = await get('/api/platform'), st = p.state;
  $('#frontier').innerHTML = st ? `<div class="rail" aria-hidden="true"><i class="batch"></i><i class="speed"></i></div><div class="lab"><p><strong>Batch, complet jusqu'au ${dl.format(Date.parse(st.covered_until))}</strong><br><span class="meta">Lot ${esc(st.batch_id)}, publié il y a ${ago((Date.parse(p.now) - Date.parse(st.published_at)) / 1000)}</span></p><p><strong>Speed, ${ago((Date.parse(p.now) - Date.parse(st.covered_until)) / 1000)} à couvrir</strong><br><span class="meta">De la frontière à maintenant</span></p></div>` : '<p class="empty">Aucun batch publié. Lancez make batch.</p>';
  $('#jobs').innerHTML = table([['Job'], ['Dernier signe', 'n'], ['En attente', 'n'], ['Délai p95', 'n'], ['Micro-lot', 'n'], ['État']], p.jobs.map((j) => [JOBS[j.job] ?? esc(j.job), j.age_s == null ? '' : ago(j.age_s), j.lag == null ? '' : `${nf.format(j.lag)} msg`, j.latency_p95 == null ? '<span class="meta">non mesuré</span>' : `${nf.format(Math.round(j.latency_p95 / 100) / 10)} s`, j.batch_ms == null ? '' : `${nf.format(j.batch_ms)} ms`, j.age_s != null && j.age_s < 60 ? '<span class="pass">Actif</span>' : '<span class="fail">Silencieux</span>']));
  const o = base({grid: {left: 8, right: 16, top: 12, bottom: 6, containLabel: true}});
  chart('c-lag').setOption({...o, tooltip: {...o.tooltip, valueFormatter: (v) => `${nf.format(v)} ms`}, series: [line('Durée', p.lag_history.map((x) => [Date.parse(x.t), x.batch_ms]), css('--speed'))]}, true);
  const ko = p.quality.filter((q) => !q.passed).length;
  $('#q-title').textContent = p.quality.length ? `Contrôles qualité, ${p.quality.length - ko} réussis sur ${p.quality.length}` : 'Contrôles qualité';
  $('#quality').innerHTML = table([['Couche'], ['Contrôle'], ['Dimension'], ['Table'], ['Observé', 'n'], ['Attendu', 'n'], ['Bloquant'], ['Résultat']], p.quality.map((q) => [q.layer, esc(q.rule.replaceAll('_', ' ')), q.dimension, esc(q.table_name), nf.format(Math.round(q.observed * 1e4) / 1e4), esc(q.threshold), q.critical ? 'Oui' : 'Non', q.passed ? '<span class="pass">Réussi</span>' : '<span class="fail">Échec</span>']), 'Aucun contrôle publié.');
}
const loaders = {entree: async () => {}, accueil: async () => {}, direct: async () => last.live && renderLive(last.live), alertes: loadAlerts, historique: loadHistory, plateforme: loadPlatform};
async function refresh() { try { await loaders[tab](); if (tab !== 'direct' && socket?.readyState === 1) fail(''); } catch (e) { fail(e.message); } Object.values(charts).forEach((c) => c.resize()); }
function show(name) {
  if (!loaders[name] && tab) return;   // une ancre de la page, pas une vue
  const from = tab; tab = loaders[name] ? name : 'entree';
  document.body.dataset.view = tab; $('#accueil').hidden = tab !== 'accueil'; $('#tableau').hidden = ['entree', 'accueil'].includes(tab);
  if (from !== tab || tab === 'accueil') scrollTo(0, 0);
  Film.run(tab === 'accueil'); Entree.run(tab === 'entree');
  for (const b of document.querySelectorAll('nav button')) { const on = b.id === `t-${tab}`; b.setAttribute('aria-selected', on); b.tabIndex = on ? 0 : -1; $('#' + b.getAttribute('aria-controls')).hidden = !on; }
  history.replaceState(null, '', `#${tab}`); refresh();
}
$('#service').innerHTML = `<option value="tous">Tous les services</option>${SERVICES.map((s) => `<option>${s}</option>`).join('')}`;
$('#f-rule').insertAdjacentHTML('beforeend', Object.entries(RULES).map(([k, v]) => `<option value="${k}">${v}</option>`).join(''));
document.querySelectorAll('nav button').forEach((b) => b.onclick = () => show(b.id.slice(2)));
$('nav').onkeydown = (e) => { const d = {ArrowRight: 1, ArrowLeft: -1}[e.key]; if (!d) return; const all = [...document.querySelectorAll('nav button')], n = all[(all.findIndex((b) => b.tabIndex === 0) + d + all.length) % all.length]; n.click(); n.focus(); };
$('#service').onchange = () => { connect(); refresh(); };
for (const id of ['#f-hours', '#f-rule', '#f-sev', '#h-days']) $(id).onchange = refresh;
let timer; $('#f-text').oninput = () => { clearTimeout(timer); timer = setTimeout(refresh, 250); };
document.querySelectorAll('.seg button').forEach((b) => b.onclick = () => { kind = b.dataset.kind; document.querySelectorAll('.seg button').forEach((x) => x.setAttribute('aria-pressed', x === b)); loadRisk().catch((e) => fail(e.message)); });
// Certains navigateurs refusent le stockage local : le thème n'est alors pas retenu, et le reste fonctionne.
const theme = (v) => { try { return v ? localStorage.theme = v : localStorage.theme; } catch { return v; } };
$('#theme').onclick = () => { const dark = document.documentElement.dataset.theme !== 'dark'; document.documentElement.dataset.theme = dark ? 'dark' : 'light'; $('#theme').textContent = dark ? 'Clair' : 'Sombre'; theme(dark ? 'dark' : 'light'); refresh(); };
if (theme() === 'dark') { document.documentElement.dataset.theme = 'dark'; $('#theme').textContent = 'Clair'; }
$('#direct details').ontoggle = refresh;
window.addEventListener('resize', () => Object.values(charts).forEach((c) => c.resize()));
// La plongée ajoute une étape à l'historique du navigateur : le bouton Précédent ramène à l'ordinateur.
Entree.setup({enter: () => { history.pushState(null, '', '#accueil'); show('accueil'); }, home: () => { if (tab !== 'entree') { history.pushState(null, '', '#entree'); show('entree'); } }});
window.addEventListener('hashchange', () => show(location.hash.slice(1)));
setInterval(() => $('#clock').textContent = hms.format(Date.now()), 1000);
setInterval(() => ['alertes', 'plateforme'].includes(tab) && refresh(), 5000); setInterval(() => tab === 'historique' && refresh(), 60000);
document.fonts.ready.then(() => { show(location.hash.slice(1)); connect(); });
