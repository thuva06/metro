// Haven on the phone. Everything comes from the TV (/api/state, every 30 s while open; kept on the phone, so it opens
// at once and still shows the last of it while the TV is off); the remote and the actions go back to the TV.
// An Android app as a Pixel draws one: cards on Home in the order you like, a large title that folds into the bar as a
// page scrolls, chips for a page's parts, a navigation bar, light and dark, in the colour the TV wears.
'use strict';
const $ = (s) => document.querySelector(s);
let code = localStorage.getItem('metro-code') || '';
let token = localStorage.getItem('metro-token') || '';
const auth = () => (token ? 'token=' + encodeURIComponent(token) : 'code=' + encodeURIComponent(code));
let S = null;           // what the TV knows
let seen = 0;           // when the TV last answered
let page = null;        // the page open: { id, at, show }
const stack = [];       // the pages under it

/* ---------------------------------------------------------------- talking to the TV */
async function call(p, a, ms) {
  if (AWAY) {
    // a match, a scorecard or a story: from ESPN straight when the TV is off (or doesn't answer)
    const cq = CLOUD[p] && Object.fromEntries(new URLSearchParams(a || ''));
    if (cq && Date.now() - seen > 300000) return CLOUD[p](cq);
    try { return await Relay.call(p, a, cq ? Math.min(ms || 12000, 8000) : ms); } catch (e) { if (cq) return CLOUD[p](cq); throw e; }
  }
  const ctl = new AbortController();
  const t = setTimeout(() => ctl.abort(), ms || 12000);
  try {
    const r = await fetch('/api/' + p + '?' + auth() + (a ? '&' + a : ''), { cache: 'no-store', signal: ctl.signal });
    const j = clean(await r.json());
    // paired: the token from now on (the code was good for this once); a token the TV no longer knows is dropped
    if (j.token && /^[0-9a-f]{32}$/.test(j.token)) { token = j.token; code = ''; try { localStorage.setItem('metro-token', token); localStorage.removeItem('metro-code'); } catch (e) { } }
    // a token the TV no longer knows, or a code that isn't the one on show: dropped, so it isn't sent again (each wrong
    // code counts towards the TV's lock) and the code screen asks for the one the TV shows now
    if (j.need === 'code' && (token || code)) { token = ''; code = ''; try { localStorage.removeItem('metro-token'); localStorage.removeItem('metro-code'); } catch (e) { } }
    return j;
  } finally { clearTimeout(t); }
}
/* ---------------------------------------------------------------- away from home: through the relay */
// Served by the TV (port 8796), Haven talks to it straight. From its public address (thuva06.github.io/metro) it goes
// through a public MQTT broker instead, which only ever carries sealed messages (AES-GCM, with the key the TV made and
// gave this phone once, at home): to the TV, and to the AC's hub, so the AC answers with the TV off. The broker also
// keeps the last of what the TV knows, so the app opens with everything even when the TV is off.
const AWAY = location.port !== '8796';
const daysSaid = (d) => d === 127 ? 'every day' : d === 31 ? 'weekdays' : d === 96 ? 'weekends' : ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'].filter((_, i) => d & (1 << i)).join(' ');
const Relay = (() => {
  const BROKERS = ['wss://broker.hivemq.com:8884/mqtt', 'wss://broker.emqx.io:8084/mqtt'];
  const NAMES = ['HiveMQ', 'EMQX'];
  const te = new TextEncoder(), td = new TextDecoder();
  const rand = (n) => crypto.getRandomValues(new Uint8Array(n));
  const hex = (b) => Array.from(b, (x) => x.toString(16).padStart(2, '0')).join('');
  const cat = (...a) => { const o = new Uint8Array(a.reduce((n, x) => n + x.length, 0)); let i = 0; a.forEach((x) => { o.set(x, i); i += x.length; }); return o; };
  const str = (s) => { const b = te.encode(s); return cat(new Uint8Array([b.length >> 8, b.length & 255]), b); };
  const unb64 = (s) => Uint8Array.from(atob(s.replace(/-/g, '+').replace(/_/g, '/') + '==='.slice((s.length + 3) % 4)), (c) => c.charCodeAt(0));
  const b64 = (b) => { let s = ''; for (let i = 0; i < b.length; i += 32768) s += String.fromCharCode.apply(null, b.subarray(i, i + 32768)); return btoa(s); };
  const packet = (type, body) => { const l = []; let n = body.length; do { let d = n % 128; n = Math.floor(n / 128); if (n) d |= 128; l.push(d); } while (n); return cat(new Uint8Array([type].concat(l)), body); };
  const store = (k, v) => { try { v == null ? localStorage.removeItem(k) : localStorage.setItem(k, v); } catch (e) { } };
  const kept = (k) => { try { return localStorage.getItem(k) || ''; } catch (e) { return ''; } };
  let key = null, base = '', me = '', order = Promise.resolve(), keyHub = null, baseHub = '';
  // the hub has its own key, made from this one (the TV gives the hub only that): its topic and its seal
  const kOf = (topic) => (baseHub && topic.startsWith(baseHub + '/') ? keyHub : key);
  const waiting = new Map(), icons = new Map();
  // both brokers at once: everything is sent on each (the TV and the hub take a message once, by its one-off number),
  // so whichever the hub is on, and the faster of the two, answers
  const conns = BROKERS.map((url, n) => ({ url, n, ws: null, up: null, buf: new Uint8Array(0), ping: 0, live: false, heard: 0 }));
  const R = { onState: null, get on() { return conns.some((c) => c.live); }, get via() { return conns.filter((c) => c.live).map((c) => NAMES[c.n]).join(' and ') || 'none'; } };

  // the key: from the pairing link (#pair=…), or pasted; kept on this phone only
  // a new TV: what the last one said is dropped with its key
  const fresh = () => { ['metro-state', 'metro-seen', 'metro-me'].forEach((x) => store(x, null)); };
  R.take = (k) => { k = String(k || '').trim().replace(/^.*pair=/, ''); if (!/^[A-Za-z0-9_-]{43}$/.test(k)) return false; if (k !== kept('metro-key')) fresh(); store('metro-key', k); key = null; readying = null; return true; };
  R.forget = () => { store('metro-key', null); store('metro-state', null); key = null; readying = null; conns.forEach((c) => { try { c.ws && c.ws.close(); } catch (e) { } }); };
  R.paired = () => !!kept('metro-key') || /pair=[A-Za-z0-9_-]{43}/.test(location.hash);
  // made once, however many ask at once (at the start, the fonts, the first answer and the state all do): each
  // making its own would give this phone more than one address for its answers
  let readying = null;
  function ready() {
    if (key) return Promise.resolve(true);
    if (!readying) readying = prepare().then((ok) => { if (!ok) readying = null; return ok; }, (e) => { readying = null; throw e; });
    return readying;
  }
  async function prepare() {
    if (key) return true;
    // a pairing link: the key never stays in the address, and one that would put another TV in place of this one asks
    const m = location.hash.match(/pair=([A-Za-z0-9_-]{43})/);
    if (m) {
      history.replaceState(null, '', location.pathname + location.search);
      const had = kept('metro-key');
      if (had !== m[1] && (!had || confirm('This link pairs Haven with a TV, in place of the one it is paired with now. Go on?'))) {
        fresh(); store('metro-key', m[1]);
        if (had) { location.replace(location.pathname + location.search); return false; }
      }
    }
    const k = kept('metro-key');
    if (!k) return false;
    const raw = unb64(k);
    if (raw.length !== 32) return false;
    key = await crypto.subtle.importKey('raw', raw, 'AES-GCM', false, ['encrypt', 'decrypt']);
    base = 'metro/' + hex(new Uint8Array(await crypto.subtle.digest('SHA-256', cat(te.encode('metro-topic'), raw)))).slice(0, 24);
    const hk = await crypto.subtle.importKey('raw', raw, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
    const hubRaw = new Uint8Array(await crypto.subtle.sign('HMAC', hk, te.encode('metro-hub')));
    keyHub = await crypto.subtle.importKey('raw', hubRaw, 'AES-GCM', false, ['encrypt', 'decrypt']);
    baseHub = 'metro/' + hex(new Uint8Array(await crypto.subtle.digest('SHA-256', cat(te.encode('metro-topic'), hubRaw)))).slice(0, 24);
    me = kept('metro-me') || hex(rand(6));
    store('metro-me', me);
    return true;
  }
  R.ready = ready;

  // MQTT 3.1.1 over a WebSocket: connect, subscribe to this phone's answers and the TV's kept state, ping
  function drop(c, s) { if (c.ws !== s) return; c.ws = null; c.up = null; c.live = false; clearInterval(c.ping); }
  function link(c) {
    if (c.up) return c.up;
    c.up = new Promise((ok, no) => {
      let done = false;
      const s = new WebSocket(c.url, ['mqtt']);
      s.binaryType = 'arraybuffer';
      c.buf = new Uint8Array(0);
      const give = (e) => { if (done) return; done = true; clearTimeout(t); if (e) no(e); else { c.live = true; ok(c); } };
      const t = setTimeout(() => { drop(c, s); try { s.close(); } catch (e) { } give(new Error('slow')); }, 8000);
      s.onopen = () => s.send(packet(0x10, cat(str('MQTT'), new Uint8Array([4, 2, 0, 60]), str('metro-ph-' + hex(rand(6))))));
      s.onmessage = (e) => { c.heard = Date.now(); c.buf = cat(c.buf, new Uint8Array(e.data)); parse(c, s, give); };
      s.onclose = s.onerror = () => { drop(c, s); give(new Error('closed')); };
      c.ws = s;
    });
    c.up.catch(() => { });
    return c.up;
  }
  const connect = () => Promise.any(conns.map(link));
  function parse(c, s, give) {
    for (;;) {
      if (c.buf.length < 2) return;
      let n = 0, mul = 1, i = 1, d;
      do { if (i >= c.buf.length) return; d = c.buf[i++]; n += (d & 127) * mul; mul *= 128; } while (d & 128);
      if (c.buf.length < i + n) return;
      const type = c.buf[0], body = c.buf.slice(i, i + n);
      c.buf = c.buf.slice(i + n);
      if (type >> 4 === 2) {
        if (body[1] !== 0) { s.close(); continue; }
        s.send(packet(0x82, cat(new Uint8Array([0, 1]), str(base + '/ph/' + me), new Uint8Array([0]), str(base + '/state'), new Uint8Array([0]), str(baseHub + '/ph/' + me), new Uint8Array([0]))));
        clearInterval(c.ping);
        // a ping every 25 s, answered by the broker: a link that has heard nothing for 65 s is dead (a phone closes
        // them quietly in the background), so it is closed and made again
        c.ping = setInterval(() => { if (Date.now() - c.heard > 65000) { try { s.close(); } catch (e) { } drop(c, s); return; } try { s.send(new Uint8Array([0xc0, 0])); } catch (e) { } }, 25000);
        give();
      } else if (type >> 4 === 3) {
        const tl = (body[0] << 8) | body[1];
        got(td.decode(body.subarray(2, 2 + tl)), body.subarray(2 + tl + ((type >> 1) & 3 ? 2 : 0)));
      }
    }
  }

  // the seal: [1, flags] + 12 random bytes + AES-GCM, bound to the topic (flag 1: gzipped inside)
  async function seal(topic, o) {
    const head = new Uint8Array([1, 0]), iv = rand(12);
    const ct = await crypto.subtle.encrypt({ name: 'AES-GCM', iv, additionalData: cat(head, te.encode(topic)) }, kOf(topic), te.encode(JSON.stringify(o)));
    return cat(head, iv, new Uint8Array(ct));
  }
  async function open(topic, m) {
    if (m.length < 30 || m[0] !== 1) return null;
    const plain = new Uint8Array(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: m.subarray(2, 14), additionalData: cat(m.subarray(0, 2), te.encode(topic)) }, kOf(topic), m.subarray(14)));
    const text = m[1] & 1 ? await new Response(new Blob([plain]).stream().pipeThrough(new DecompressionStream('gzip'))).text() : td.decode(plain);
    return JSON.parse(text);
  }
  async function got(topic, m) {
    let j;
    try { j = await open(topic, m); } catch (e) { return; }
    if (!j) return;
    if (topic === base + '/state') { if (j.state && R.onState && +j.t < Date.now() + 300000) R.onState(clean(j.state), +j.t); return; }
    if (Math.abs(Date.now() - j.t) > 300000) return;
    const f = waiting.get(j.i);
    if (f) { waiting.delete(j.i); f(j); }
  }
  async function ask(to, p, q, ms, body) {
    if (!(await ready())) throw new Error('unpaired');
    await connect();
    const b = to === 'hub' ? baseHub : base, i = hex(rand(6)), topic = b + '/' + to;
    return new Promise((ok, no) => {
      const t = setTimeout(() => { waiting.delete(i); no(new Error('no answer')); }, ms || 12000);
      waiting.set(i, (j) => { clearTimeout(t); ok(j); });
      order = order.then(async () => {
        const m = packet(0x30, cat(str(topic), await seal(topic, { t: Date.now(), n: hex(rand(8)), i, p, q: q || {}, r: b + '/ph/' + me, b: body })));
        let sent = 0;
        conns.forEach((c) => { if (c.live && c.ws) try { c.ws.send(m); sent++; } catch (e) { } });
        if (!sent) throw new Error('down');
      }).catch((e) => { clearTimeout(t); waiting.delete(i); no(e); });
    });
  }
  const json = (r) => clean(r.j || JSON.parse(r.b || '{}'));
  // the hub first for the AC (so it works with the TV off), the TV only if the hub isn't on the relay: never both
  // (a second press turns the AC back)
  const hub = () => ask('hub', '/health', {}, 5000).then(() => true, () => false);
  R.call = async (p, a, ms) => {
    if (!(await ready())) return { ok: false, need: 'pair' };
    const q = Object.fromEntries(new URLSearchParams(a || ''));
    if (p === 'ac' && await hub()) {
      // the hub presses (the TV may be off): the TV's card is told too, pressing and then how it went
      const note = (o) => ask('tv', '/api/acnote', o, 8000).catch(() => { });
      note({ state: 'pressing', line: 'From your phone' });
      let j;
      try { j = json(await ask('hub', '/press', q, 40000)); } catch (e) { note({ state: 'fail', line: "The hub didn't answer" }); throw e; }
      note({ state: j.ok ? 'ok' : j.sent ? 'sent' : 'fail', line: j.line || '' });
      return j;
    }
    if (p === 'schedules' && await hub()) {
      const j = json(await ask('hub', '/schedules', q, 10000));
      j.ok = true;
      (j.items || []).forEach((it) => (it.said = it.said || daysSaid(it.days)));
      return j;
    }
    return json(await ask('tv', '/api/' + p, q, ms));
  };
  R.photo = async (blob, keep) => json(await ask('tv', '/api/photo', keep ? { keep: '1' } : {}, 60000, b64(new Uint8Array(await blob.arrayBuffer()))));
  R.icon = (pkg) => {
    if (!icons.has(pkg)) icons.set(pkg, ask('tv', '/api/icon', { pkg }, 15000).then((r) => (isB64(r.x) ? 'data:image/png;base64,' + r.x : ''), () => { icons.delete(pkg); return ''; }));
    return icons.get(pkg);
  };
  // back from the background: a link quiet for over 30 s may be gone without a word, so it is made again
  R.wake = () => {
    if (!key) return;
    conns.forEach((c) => {
      if (c.live && Date.now() - c.heard > 30000) { const s = c.ws; try { s && s.close(); } catch (e) { } drop(c, s); }
      if (!c.up) link(c);
    });
  };
  return R;
})();
let busyN = 0, busyT = 0;
function busy(pr) {
  busyN++;
  clearTimeout(busyT);
  busyT = setTimeout(() => { if (busyN) $('#dots').classList.add('on'); }, 250);
  const done = () => { busyN = Math.max(0, busyN - 1); if (!busyN) { clearTimeout(busyT); $('#dots').classList.remove('on'); } };
  return Promise.resolve(pr).then((v) => { done(); return v; }, (e) => { done(); throw e; });
}
async function act(p, a, quiet) {
  if (p === 'ac') return acPress();
  try {
    const j = await (p === 'key' ? call(p, a) : busy(call(p, a)));
    if (j.need) return j.need === 'wait' ? toast(j.line) : gate();
    if (!quiet || !j.ok) toast(j.line || (j.ok ? 'Done' : "That didn't work"));
    return j;
  } catch (e) { toast(AWAY ? (Relay.on ? "The TV didn't answer: it may be off" : "The relay can't be reached: is this phone online?") : S ? 'The TV is off or away from the Wi-Fi' : "The TV didn't answer"); trouble(); }
}
const q = (k, v) => k + '=' + encodeURIComponent(v);
function toast(t, stay, ms) {
  if (!t) return;
  const m = $('#toast'); m.textContent = t; m.classList.add('on');
  m.classList.toggle('hold', !!stay);
  clearTimeout(m.t);
  if (!stay) m.t = setTimeout(() => m.classList.remove('on', 'hold'), ms || 2800);
}
// the AC: "pressing" stays until the press is done, then how it went (the TV's card says the same)
let acBusy = false;
async function acPress() {
  if (acBusy) return toast('A press is already on its way');
  acBusy = true;
  toast('Pressing the AC…', true);
  let j = null;
  try { j = await busy(call('ac', '', 45000)); } catch (e) { }
  acBusy = false;
  if (j && j.need) { $('#toast').classList.remove('on', 'hold'); return gate(); }
  const line = j ? String(j.line || '').replace(/^Pressed\s*/i, '') : '';
  if (j && j.ok) toast('AC pressed' + (line ? ' · ' + line : ''), false, 3500);
  else toast(j && j.sent ? 'Sent to the AC, not confirmed' + (j.line ? ': ' + j.line : '') : (j && j.line) || (AWAY ? "The AC didn't answer through the relay" : "The TV didn't answer"), false, 7000);
  if (j && S) { S.ac = { at: Date.now(), ok: !!j.ok, line: j.line || '' }; if (page && page.id === 'ac' && pivot) redrawPanel(pivot.at); }
  return j;
}
let fails = 0;
function trouble() { fails++; if (fails >= 2 || !S) offline(true); }
function fine() { fails = 0; offline(false); }
function offline(on) {
  const o = $('#offline');
  o.hidden = !on;
  const live = AWAY && (cloudAt || sportsAt);
  if (on) o.textContent = (AWAY && !Relay.on ? 'Offline' : 'The TV is off') + (live ? ' · weather, scores, news and money live; the rest' : ' · showing what it said') +
    (seen ? (live ? ' from ' : ' at ') + (Date.now() - seen > 864e5 ? dayOf(seen) + ' ' : '') + hm(seen) : ' last');
  else { cloudAt = 0; sportsAt = 0; }
}
async function load() {
  try {
    const j = await call('state', '', 20000);
    if (j.need) return j.need === 'wait' ? toast(j.line) : gate();
    const sig = sigOf(j), same = sig === lastSig;
    lastSig = sig;
    S = j; seen = Date.now();
    try { localStorage.setItem('metro-state', JSON.stringify(j)); localStorage.setItem('metro-seen', String(seen)); } catch (e) { }
    fine();
    applyAccent();
    drawNow();
    shopSend();
    if (same) return;
    if (page && page.id === 'shopping') shopDraw();
    if (page && page.id === 'reminders') remDraw();
    if (page) { if (!STILL.includes(page.id) && pivot) pivot.panels().forEach((_, i) => redrawPanel(i)); }
    else drawStart();
  } catch (e) { trouble(); if (fails === 1) setTimeout(load, 2500); if (!S) $('#startBody').innerHTML = '<p class="sub" style="margin-top:40px">' + (AWAY ? 'The TV didn\'t answer through the relay, and nothing is kept from it yet. Is it on?' : 'The TV didn\'t answer. Is it on, and this phone on the home Wi-Fi?') + '</p>'; }
}
// what a redraw depends on (not the clock, which ticks on its own)
// pages with something being typed, dragged or picked: never drawn again under the finger
const STILL = ['remote', 'title', 'photos', 'films', 'settings', 'money', 'timer', 'apps', 'night', 'tvnotes', 'style', 'usage', 'arrange', 'search', 'dates', 'shopping', 'reminders'];
let lastSig = '';
function sigOf(j) { const c = Object.assign({}, j); delete c.now; delete c.clocks; delete c.timer; delete c.net; return JSON.stringify(c); }
/* ---------------------------------------------------------------- the look: light or dark, in the TV's colour */
// Automatic follows the phone. The colour is the one the TV wears (its wallpaper's, or the one picked): only its hue
// and strength are taken, and every tone of the page is made from them (app.css).
const store = (k, v) => { try { v == null ? localStorage.removeItem(k) : localStorage.setItem(k, v); } catch (e) { } };
const keptIn = (k) => { try { return localStorage.getItem(k) || ''; } catch (e) { return ''; } };
const nightMq = matchMedia('(prefers-color-scheme: dark)');
const themeOf = () => keptIn('metro-theme') || 'auto';
function hueOf(hex) {
  const [r, g, b] = [1, 3, 5].map((i) => parseInt(hex.substr(i, 2), 16) / 255), hi = Math.max(r, g, b), lo = Math.min(r, g, b), d = hi - lo, l = (hi + lo) / 2;
  if (!d) return [0, 0];
  const h = hi === r ? ((g - b) / d + 6) % 6 : hi === g ? (b - r) / d + 2 : (r - g) / d + 4;
  return [Math.round(h * 60), d / (1 - Math.abs(2 * l - 1))];
}
function applyTheme() {
  const t = themeOf(), dark = t === 'dark' || (t === 'auto' && nightMq.matches), el = document.documentElement;
  el.dataset.theme = dark ? 'dark' : 'light';
  const st = S && S.style, c = st && (st.colours || []).find((x) => x.name === st.on);
  const [h, s] = c && /^#[0-9a-f]{6}$/i.test(c.a) ? hueOf(c.a) : [217, 1];
  el.style.setProperty('--h', h);
  el.style.setProperty('--k', s < .12 ? .08 : 1);
  const m = document.querySelector('meta[name=theme-color]');
  if (m) m.content = getComputedStyle(el).getPropertyValue('--ink-said').trim() || (dark ? '#101115' : '#eef0f8');
}
const applyAccent = applyTheme;
if (nightMq.addEventListener) nightMq.addEventListener('change', applyTheme);
applyTheme();
const cap = (s) => String(s == null ? '' : s).replace(/^\s*[a-z]/, (c) => c.toUpperCase()).replace(/\b(uae|tv|ac|ipl|odi|bbc|espn)\b/gi, (c) => c.toUpperCase()).replace(/\byoutube\b( music)?/gi, (c, m) => 'YouTube' + (m ? ' Music' : ''));
function gate() {
  if (AWAY) return pairGate();
  $('#gate').hidden = false; call('hello').catch(() => {}); setTimeout(() => $('#code').focus(), 300);
}
// the four digits stand in cells of their own; the fourth sends them
(() => {
  const inp = $('#code'), cells = inp.parentNode, say = $('#gsay');
  const draw = () => {
    const v = inp.value, on = document.activeElement === inp;
    cells.querySelectorAll('i').forEach((c, i) => { c.textContent = v[i] || ''; c.className = (v[i] ? 'in' : '') + (on && i === Math.min(v.length, 3) ? ' at' : ''); });
  };
  inp.onfocus = inp.onblur = draw;
  inp.oninput = async () => {
    inp.value = inp.value.replace(/\D/g, '').slice(0, 4); draw();
    if (inp.value.length < 4) { if (inp.value) say.textContent = ''; return; }
    code = inp.value; inp.disabled = true; say.textContent = 'Asking the TV…';
    const j = await call('hello').catch(() => null);
    inp.disabled = false;
    if (j && j.ok) { say.textContent = ''; $('#gate').hidden = true; load(); return; }
    say.textContent = !j ? "The TV doesn't answer. Is it on, and on the same Wi-Fi?" : j.line || 'Not that one. Look at the TV again.';
    cells.classList.remove('no'); void cells.offsetWidth; cells.classList.add('no');
    inp.value = ''; inp.focus(); draw();
  };
})();
// away from home, unpaired: the key from Haven at home (its settings › anywhere opens this page with it, and copies it)
function pairGate() {
  const g = $('#gate');
  g.hidden = false;
  g.innerHTML = '<span class="gmark">' + ico('key') + '</span><h1 class="h1">Pair this phone</h1><p class="dim">At home, on the Wi-Fi, open Haven from the TV, then Settings › Anywhere › ' +
    'Use Haven anywhere. It opens this page paired, and copies the key: if this page asks, paste it here.</p>' +
    '<div class="row gkey"><input id="key" placeholder="The key" autocomplete="off" autocapitalize="off" autocorrect="off" spellcheck="false"><button class="go" id="keygo">OK</button></div>' +
    (navigator.clipboard && navigator.clipboard.readText ? '<button class="btn" id="paste" style="margin-top:18px">' + ico('copy') + 'Paste the key</button>' : '');
  const go = async (k) => {
    if (!Relay.take(k)) return toast("That isn't Haven's key");
    g.hidden = true;
    toast('Paired · asking the TV…');
    boot();
  };
  $('#keygo').onclick = () => go($('#key').value);
  const p = $('#paste');
  if (p) p.onclick = async () => { try { const t = await navigator.clipboard.readText(); $('#key').value = t; go(t); } catch (e) { toast('Paste it into the box'); } };
}
// the relay's last copy of what the TV knows: drawn at once if newer than what this phone kept
if (AWAY) Relay.onState = (st, t) => {
  if (t <= seen && S) return;
  const fresh = !S;
  S = st; seen = t;
  try { localStorage.setItem('metro-state', JSON.stringify(st)); localStorage.setItem('metro-seen', String(t)); } catch (e) { }
  applyAccent();
  if (fresh || !page) drawStart();
};

/* ---------------------------------------------------------------- small helpers */
const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const TZ = { timeZone: 'Asia/Dubai' };
const hm = (ms) => new Date(ms).toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit', ...TZ });
const dayOf = (ms) => new Date(ms).toLocaleDateString('en-GB', { weekday: 'short', day: 'numeric', month: 'short', ...TZ });
const num = (v) => (isFinite(+v) ? +v : 0);
const n0 = (v) => Math.round(num(v)).toLocaleString('en-GB');
const n2 = (v) => num(v).toLocaleString('en-GB', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
/* ---------------------------------------------------------------- everything that comes in, made safe */
// Whatever reaches the app (the TV's answers, the relay, ESPN, the feeds, what was kept) passes through here first: text
// can't carry < > " ' ` (quotes become curly ones), links must be https and are percent-encoded, colours must be #hex,
// numbers must be finite, and keys must be plain. So nothing from outside can ever become markup, whatever draws it.
const SAFE = { '<': '‹', '>': '›', '`': '‘' };
const smart = (s) => s.replace(/[<>`]/g, (c) => SAFE[c]).replace(/(^|[\s([{—–-])"/g, '$1“').replace(/"/g, '”').replace(/(^|[\s([{—–-])'/g, '$1‘').replace(/'/g, '’');
function safeUrl(u) {
  try {
    const x = new URL(u.replace(/^http:/i, 'https:'));
    return x.protocol === 'https:' ? x.href.replace(/['"()\\\s<>`]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase().padStart(2, '0')) : '';
  } catch (e) { return ''; }
}
function clean(v, k) {
  if (Array.isArray(v)) return v.map((x) => clean(x, k));
  if (v && typeof v === 'object') {
    const o = {};
    Object.keys(v).forEach((key) => { if (/^[A-Za-z0-9_.:-]{1,64}$/.test(key) && key !== '__proto__' && key !== 'constructor' && key !== 'prototype') o[key] = clean(v[key], key); });
    return o;
  }
  if (typeof v === 'number') return isFinite(v) ? v : 0;
  if (typeof v !== 'string') return v;
  if (k && /colou?r$|tone$|^accent$|^svcColor$/i.test(k)) return /^#[0-9a-f]{3,8}$/i.test(v) ? v : '';
  if (/^https?:\/\//i.test(v)) return safeUrl(v);
  return smart(v);
}
const isB64 = (s) => typeof s === 'string' && /^[A-Za-z0-9+/=]+$/.test(s);

function when(ms) {
  const m = Math.round((ms - Date.now()) / 60000);
  if (m < 0) return 'now';
  if (m < 60) return 'in ' + m + ' min';
  if (m < 24 * 60) return 'in ' + Math.floor(m / 60) + ' h ' + (m % 60) + ' min';
  return dayOf(ms) + ' ' + hm(ms);
}
function ago(ms) { const m = Math.round((Date.now() - ms) / 60000); return m < 1 ? 'just now' : m < 60 ? m + ' min ago' : m < 1440 ? Math.round(m / 60) + ' h ago' : Math.round(m / 1440) + ' d ago'; }
// a crest or flag; a cricket side's carries its nation's flag to stand in when its own is missing ("Pakistan A")
const crest = (url, cls, team) => {
  const alt = team ? nationFlag(team) : '';
  return url || alt ? '<img class="' + (cls || 'crest') + '" src="' + esc(url || alt) + '"' + (alt && alt !== url ? ' data-alt="' + esc(alt) + '"' : '') + ' alt="" loading="lazy">' : '';
};
// ESPN's flags for the nations (its team numbers), as on the TV
const NATION_IDS = { 'Sri Lanka': 8, India: 6, England: 1, Australia: 2, 'South Africa': 3, 'West Indies': 4, 'New Zealand': 5, Pakistan: 7, Zimbabwe: 9,
  Bangladesh: 25, Afghanistan: 40, Ireland: 29, Scotland: 30, Netherlands: 15, 'United Arab Emirates': 27, UAE: 27, 'United States of America': 11, USA: 11,
  Namibia: 28, Oman: 37, Canada: 17, 'Hong Kong': 19, 'Papua New Guinea': 20, Nepal: 33, Kenya: 26, Uganda: 35 };
const SIDE_ALIASES = { 'Pakistan Shaheens': 'Pakistan', 'England Lions': 'England', 'Ireland Wolves': 'Ireland', 'West Indies Academy': 'West Indies' };
const SIDE_WORDS = /\s+(A|XI|Emerging|Emerging Players|Development|Academy|Select|Women|Under-?\s?\d\ds?|U-?\d\d|Board President's XI|President's XI|High Performance|Rising Stars|Legends|Masters)$/i;
// the nation behind a side ("Pakistan A", "England Lions", "Sri Lanka Under-19s") and its flag; '' for a club
function nationFlag(name) {
  let n = String(name || '').trim();
  n = SIDE_ALIASES[n] || n;
  for (let i = 0; i < 3 && !NATION_IDS[n]; i++) n = n.replace(SIDE_WORDS, '').trim();
  if (!NATION_IDS[n]) n = Object.keys(NATION_IDS).filter((k) => n.startsWith(k + ' ')).sort((a, b) => b.length - a.length)[0] || '';
  return n ? 'https://a.espncdn.com/i/teamlogos/cricket/500/' + NATION_IDS[n] + '.png' : '';
}
// a picture that won't load gives way to the one it carries to stand in (once)
document.addEventListener('error', (e) => {
  const t = e.target;
  if (!(t instanceof HTMLImageElement) || !t.dataset.alt) return;
  const alt = t.dataset.alt;
  delete t.dataset.alt;
  t.src = alt;
}, true);
const bg = (url) => url ? "background-image:url('" + esc(url) + "')" : '';
function spark(arr) {
  if (!arr || arr.length < 2) return '';
  const lo = Math.min(...arr), hi = Math.max(...arr), span = hi - lo || 1;
  const pts = arr.map((v, i) => (i / (arr.length - 1) * 300).toFixed(1) + ',' + (64 - (v - lo) / span * 56).toFixed(1)).join(' ');
  return '<svg class="spark" viewBox="0 0 300 70" preserveAspectRatio="none"><polyline points="' + pts + '" stroke-width="2.5" vector-effect="non-scaling-stroke"/></svg>';
}
function press(el) {
  let t = 0, x = 0, y = 0, moved = false;
  const off = () => { clearTimeout(t); t = 0; el.classList.remove('press'); };
  el.addEventListener('touchstart', (e) => {
    off(); moved = false;
    x = e.touches[0].clientX; y = e.touches[0].clientY;
    t = setTimeout(() => { if (!moved) el.classList.add('press'); }, 110);
  }, { passive: true });
  el.addEventListener('touchmove', (e) => {
    if (Math.abs(e.touches[0].clientX - x) > 6 || Math.abs(e.touches[0].clientY - y) > 6) { moved = true; off(); }
  }, { passive: true });
  // a quick tap still answers: a brief press as it lifts
  el.addEventListener('touchend', () => { clearTimeout(t); if (!moved) { el.classList.add('press'); setTimeout(off, 120); } else off(); }, { passive: true });
  el.addEventListener('touchcancel', off, { passive: true });
}

/* ---------------------------------------------------------------- glyphs (Lucide, ISC) */
const I = {
  thumbup: '<path d="M7 10v12M15 5.9 14 10h5.8a2 2 0 0 1 1.9 2.6l-2.3 8a2 2 0 0 1-1.9 1.4H4a2 2 0 0 1-2-2v-8a2 2 0 0 1 2-2h2.8a2 2 0 0 0 1.8-1.1L12 2a3.1 3.1 0 0 1 3 3.9z"/>',
  thumbdown: '<path d="M17 14V2M9 18.1 10 14H4.2a2 2 0 0 1-1.9-2.6l2.3-8A2 2 0 0 1 6.5 2H20a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2h-2.8a2 2 0 0 0-1.8 1.1L12 22a3.1 3.1 0 0 1-3-3.9z"/>',
  pause: '<path d="M8 5v14M16 5v14"/>', info: '<circle cx="12" cy="12" r="10"/><path d="M12 16v-4M12 8h.01"/>', heart: '<path d="M19 14c1.5-1.5 3-3.2 3-5.5A5.5 5.5 0 0 0 16.5 3c-1.8 0-3 .5-4.5 2-1.5-1.5-2.7-2-4.5-2A5.5 5.5 0 0 0 2 8.5c0 2.3 1.5 4 3 5.5l7 7z"/>',
  grip: '<path d="M4 9h16M4 15h16"/>', eye: '<path d="M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7-10-7-10-7z"/><circle cx="12" cy="12" r="3"/>', eyeoff: '<path d="M9.9 4.2A9 9 0 0 1 12 4c7 0 10 8 10 8a13 13 0 0 1-1.7 2.7M6.6 6.6A13.5 13.5 0 0 0 2 12s3 8 10 8a9.7 9.7 0 0 0 5.4-1.6M2 2l20 20M9.9 9.9a3 3 0 1 0 4.2 4.2"/>',
  coffee: '<path d="M10 2v2M14 2v2M6 2v2M16 8a1 1 0 0 1 1 1v8a4 4 0 0 1-4 4H7a4 4 0 0 1-4-4V9a1 1 0 0 1 1-1h14a4 4 0 1 1 0 8h-1"/>', palette: '<path d="M12 22a10 10 0 1 1 10-10c0 2.8-2.2 4-4 4h-2.5a2 2 0 0 0-1.5 3.3 1.7 1.7 0 0 1-1.3 2.7z"/><path d="M13.5 6.5h.01M17.5 10.5h.01M8.5 7.5h.01M6.5 12.5h.01"/>', chart: '<path d="M4 20V10M12 20V4M20 20v-7"/>',
  note: '<path d="M16 3H5a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2V8z"/><path d="M15 3v6h6"/>', waves: '<path d="M2 6c.6.500 1.2 1 2.5 1C7 7 7 5 9.5 5s2.5 2 5 2 2.5-2 5-2c1.3 0 1.9.500 2.5 1M2 12c.6.500 1.2 1 2.5 1 2.5 0 2.5-2 5-2s2.5 2 5 2 2.5-2 5-2c1.3 0 1.9.500 2.5 1M2 18c.6.500 1.2 1 2.5 1 2.5 0 2.5-2 5-2s2.5 2 5 2 2.5-2 5-2c1.3 0 1.9.500 2.5 1"/>',
  flame: '<path d="M8.5 14.5A2.5 2.5 0 0 0 11 12c0-1.4-.5-2-1-3-1.1-2.1-.2-4 2-6 .5 2.5 2 4.9 4 6.5s3 3.5 3 5.5a7 7 0 1 1-14 0c0-1.2.400-2.3 1-3a2.5 2.5 0 0 0 2.5 2.5z"/>', wind: '<path d="M17.7 7.7a2.5 2.5 0 1 1 1.8 4.3H2M9.6 4.6A2 2 0 1 1 11 8H2M12.6 19.4A2 2 0 1 0 14 16H2"/>',
  fan: '<path d="M10.8 16.4a6.1 6.1 0 0 1-8.6-7.2A7 7 0 0 1 9.2 13 6.1 6.1 0 0 1 16.5 2.2 7 7 0 0 1 13 9.2a6.1 6.1 0 0 1 8.7 7.3A7 7 0 0 1 14.8 13a6.1 6.1 0 0 1-7.3 8.7 7 7 0 0 1 3.3-5.3z"/><path d="M12 12h.01"/>',
  list: '<path d="M8 6h13M8 12h13M8 18h13M3 6h.01M3 12h.01M3 18h.01"/>',
  book: '<path d="M4 19.5A2.5 2.5 0 0 1 6.5 17H20V3H6.5A2.5 2.5 0 0 0 4 5.5z"/>',
  cal: '<rect x="3" y="4" width="18" height="18"/><path d="M16 2v4M8 2v4M3 10h18"/>',
  sun: '<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41"/>',
  moon: '<path d="M12 3a6 6 0 0 0 9 9 9 9 0 1 1-9-9Z"/>',
  cloud: '<path d="M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z"/>',
  partly: '<path d="M12 2v2M4.93 4.93l1.41 1.41M20 12h2M19.07 4.93l-1.41 1.41M15.95 12.65a4 4 0 0 0-5.93-4.13"/><path d="M13 22H7a5 5 0 1 1 4.9-6H13a3 3 0 0 1 0 6Z"/>',
  rain: '<path d="M4 14.9A7 7 0 1 1 15.71 8h1.79a4.5 4.5 0 0 1 2.5 8.24"/><path d="M16 14v6M8 14v6M12 16v6"/>',
  storm: '<path d="M6 16.33A7 7 0 1 1 15.71 8h1.79a4.5 4.5 0 0 1 .5 8.97"/><path d="m13 12-3 5h4l-3 5"/>',
  fog: '<path d="M4 14.9A7 7 0 1 1 15.71 8h1.79a4.5 4.5 0 0 1 2.5 8.24"/><path d="M16 17H7M17 21H9"/>',
  snow: '<path d="M2 12h20M12 2v20M20 16l-4-4 4-4M4 8l4 4-4 4M16 4l-4 4-4-4M8 20l4-4 4 4"/>',
  back: '<path d="m12 19-7-7 7-7M19 12H5"/>',
  refresh: '<path d="M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8"/><path d="M21 3v5h-5"/><path d="M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16"/><path d="M8 16H3v5"/>',
  tv: '<rect width="20" height="15" x="2" y="7" rx="2"/><path d="m17 2-5 5-5-5"/>',
  power: '<path d="M12 2v10"/><path d="M18.4 6.6a9 9 0 1 1-12.77.04"/>',
  pad: '<rect x="2" y="6" width="20" height="12" rx="2"/><path d="M6 12h4M8 10v4M15 13h.01M18 11h.01"/>',
  home: '<path d="m3 9 9-7 9 7v11a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z"/><path d="M9 22V12h6v10"/>',
  play: '<path d="M6 3l14 9-14 9z"/>',
  stop: '<rect x="5" y="5" width="14" height="14"/>',
  rew: '<path d="M11 19 2 12l9-7zM22 19l-9-7 9-7z"/>',
  ff: '<path d="m13 19 9-7-9-7zM2 19l9-7-9-7z"/>',
  volup: '<path d="M11 5 6 9H2v6h4l5 4zM15.54 8.46a5 5 0 0 1 0 7.07M19.07 4.93a10 10 0 0 1 0 14.14"/>',
  voldown: '<path d="M11 5 6 9H2v6h4l5 4zM15.54 8.46a5 5 0 0 1 0 7.07"/>',
  mute: '<path d="M11 5 6 9H2v6h4l5 4zM22 9l-6 6M16 9l6 6"/>',
  up: '<path d="m18 15-6-6-6 6"/>', down: '<path d="m6 9 6 6 6-6"/>', left: '<path d="m15 18-6-6 6-6"/>', right: '<path d="m9 18 6-6-6-6"/>',
  search: '<circle cx="11" cy="11" r="8"/><path d="m21 21-4.3-4.3"/>',
  sliders: '<path d="M4 21v-7M4 10V3M12 21v-9M12 8V3M20 21v-5M20 12V3M2 14h4M10 8h4M18 16h4"/>',
  yt: '<path d="M2.5 17a24 24 0 0 1 0-10 2 2 0 0 1 1.4-1.4 49.6 49.6 0 0 1 16.2 0A2 2 0 0 1 21.5 7a24 24 0 0 1 0 10 2 2 0 0 1-1.4 1.4 49.6 49.6 0 0 1-16.2 0A2 2 0 0 1 2.5 17"/><path d="m10 15 5-3-5-3z"/>',
  chat: '<path d="M7.9 20A9 9 0 1 0 4 16.1L2 22z"/>',
  hdmi: '<rect width="20" height="14" x="2" y="3" rx="2"/><path d="M8 21h8M12 17v4"/>',
  again: '<path d="m17 2 4 4-4 4M3 11v-1a4 4 0 0 1 4-4h14M7 22l-4-4 4-4M21 13v1a4 4 0 0 1-4 4H3"/>',
  ring: '<path d="M10.268 21a2 2 0 0 0 3.464 0M22 8c0-2.3-.8-4.3-2-6M3.262 15.326A1 1 0 0 0 4 17h16a1 1 0 0 0 .74-1.673C19.41 13.956 18 12.499 18 8A6 6 0 0 0 6 8c0 4.499-1.411 5.956-2.738 7.326M4 2C2.8 3.7 2 5.7 2 8"/>',
  bell: '<path d="M6 8a6 6 0 0 1 12 0c0 7 3 9 3 9H3s3-2 3-9M10.3 21a1.94 1.94 0 0 0 3.4 0"/>',
  trophy: '<path d="M6 9H4.5a2.5 2.5 0 0 1 0-5H6M18 9h1.5a2.5 2.5 0 0 0 0-5H18M4 22h16M10 14.66V17c0 .55-.47.98-.97 1.21C7.85 18.75 7 20.24 7 22M14 14.66V17c0 .55.47.98.97 1.21C16.15 18.75 17 20.24 17 22M18 2H6v7a6 6 0 0 0 12 0V2Z"/>',
  moonstar: '<path d="M12 3a6 6 0 0 0 9 9 9 9 0 1 1-9-9ZM20 3v4M22 5h-4"/>',
  keyboard: '<rect width="20" height="16" x="2" y="4" rx="2"/><path d="M6 8h.01M10 8h.01M14 8h.01M18 8h.01M8 12h.01M12 12h.01M16 12h.01M7 16h10"/>',
  music: '<path d="M9 18V5l12-2v13"/><circle cx="6" cy="18" r="3"/><circle cx="18" cy="16" r="3"/>',
  radio: '<path d="M4.9 19.1C1 15.2 1 8.8 4.9 4.9M7.8 16.2c-2.3-2.3-2.3-6.1 0-8.5M16.2 7.8c2.3 2.3 2.3 6.1 0 8.5M19.1 4.9C23 8.8 23 15.1 19.1 19"/><circle cx="12" cy="12" r="2"/>',
  image: '<rect width="18" height="18" x="3" y="3" rx="2"/><circle cx="9" cy="9" r="2"/><path d="m21 15-3.09-3.09a2 2 0 0 0-2.82 0L6 21"/>',
  film: '<rect width="18" height="18" x="3" y="3" rx="2"/><path d="M7 3v18M3 7.5h4M3 12h18M3 16.5h4M17 3v18M17 7.5h4M17 16.5h4"/>',
  gear: '<path d="M12.22 2h-.44a2 2 0 0 0-2 2v.18a2 2 0 0 1-1 1.73l-.43.25a2 2 0 0 1-2 0l-.15-.08a2 2 0 0 0-2.73.73l-.22.38a2 2 0 0 0 .73 2.73l.15.1a2 2 0 0 1 1 1.72v.51a2 2 0 0 1-1 1.74l-.15.09a2 2 0 0 0-.73 2.73l.22.38a2 2 0 0 0 2.73.73l.15-.08a2 2 0 0 1 2 0l.43.25a2 2 0 0 1 1 1.73V20a2 2 0 0 0 2 2h.44a2 2 0 0 0 2-2v-.18a2 2 0 0 1 1-1.73l.43-.25a2 2 0 0 1 2 0l.15.08a2 2 0 0 0 2.73-.73l.22-.39a2 2 0 0 0-.73-2.73l-.15-.08a2 2 0 0 1-1-1.74v-.5a2 2 0 0 1 1-1.74l.15-.09a2 2 0 0 0 .73-2.73l-.22-.38a2 2 0 0 0-2.73-.73l-.15.08a2 2 0 0 1-2 0l-.43-.25a2 2 0 0 1-1-1.73V4a2 2 0 0 0-2-2z"/><circle cx="12" cy="12" r="3"/>',
  grid: '<rect width="7" height="7" x="3" y="3"/><rect width="7" height="7" x="14" y="3"/><rect width="7" height="7" x="14" y="14"/><rect width="7" height="7" x="3" y="14"/>',
  clock: '<circle cx="12" cy="12" r="10"/><path d="M12 6v6l4 2"/>',
  coins: '<circle cx="8" cy="8" r="6"/><path d="M18.09 10.37A6 6 0 1 1 10.34 18M7 6h1v4M16.71 13.88l.7.71-2.82 2.82"/>',
  plus: '<path d="M12 5v14M5 12h14"/>', check: '<path d="M20 6 9 17l-5-5"/>', cart: '<circle cx="8" cy="21" r="1"/><circle cx="19" cy="21" r="1"/><path d="M2 2h2l2.7 12.4a2 2 0 0 0 2 1.6h9.8a2 2 0 0 0 2-1.6L22 7H5.100"/>',
  close: '<path d="M18 6 6 18M6 6l12 12"/>',
  globe: '<circle cx="12" cy="12" r="10"/><path d="M2 12h20M12 2a15 15 0 0 1 0 20M12 2a15 15 0 0 0 0 20"/>',
  copy: '<rect x="9" y="9" width="12" height="12" rx="1"/><path d="M5 15H4a1 1 0 0 1-1-1V4a1 1 0 0 1 1-1h10a1 1 0 0 1 1 1v1"/>',
  key: '<circle cx="7.5" cy="15.5" r="4.5"/><path d="m10.7 12.3 9.8-9.8M16 7l3 3M14 9l2 2"/>',
};
const ico = (n, size) => '<svg viewBox="0 0 24 24"' + (size ? ' style="width:' + size + 'px;height:' + size + 'px"' : '') + '>' + (I[n] || '') + '</svg>';
function skyIcon(sky, day) {
  switch (sky) {
    case 'Clear': return day === false ? 'moon' : 'sun';
    case 'PartlyCloudy': return day === false ? 'cloud' : 'partly';
    case 'Cloudy': return 'cloud';
    case 'Fog': return 'fog';
    case 'Storm': return 'storm';
    case 'Snow': return 'snow';
    default: return 'rain';
  }
}

/* ---------------------------------------------------------------- Windows Phone's accents, as on the TV */
const C = { cyan: '#1ba1e2', cobalt: '#0050ef', red: '#b3121b', crimson: '#a20025', steel: '#647687', navy: '#0b4a9e', teal: '#00aba9',
  amber: '#f0a30a', mauve: '#76608a', magenta: '#d80073', graphite: '#333333', orange: '#fa6800', emerald: '#008a00', violet: '#aa00ff', ytred: '#cc0000', indigo: '#6a00ff' };
const SVC = { Netflix: '#e50914', 'Prime Video': '#1399ff', Shahid: '#00a651' };
const svcTag = (t) => t.svc ? '<span class="svc" style="--sc:' + (SVC[t.svc] || t.svcColor || '#444') + '">' + esc(t.svc) + '</span>' : '';
const films = () => (S && S.films) || {};

/* ---------------------------------------------------------------- Start */
function greeting() {
  const h = +new Date().toLocaleString('en-GB', { hour: '2-digit', hour12: false, ...TZ });
  return h < 5 ? 'good night' : h < 12 ? 'good morning' : h < 17 ? 'good afternoon' : h < 22 ? 'good evening' : 'good night';
}
function drawStatus() {
  const tv = S && S.tv;
  // lit when the TV is off: a tap turns it on
  const off = tv && tv.on === false;
  $('#status').innerHTML = (off ? '<button class="ib lit" data-power="on" aria-label="Turn the TV on">' + ico('power') + '</button>' : '') + '<button class="ib" data-settings aria-label="Settings">' + ico('gear') + '</button>';
  $('.brand').textContent = cap(greeting());
}
// the TV's power row, on the remote: whether it is on and what it shows, and the key that turns it on or off
function tvPower() {
  const tv = (S && S.tv) || {}, on = tv.on !== false, p = S && S.playing;
  const what = on ? (p ? p.title + ' · ' + p.app : tv.away ? 'On another input' : tv.metro ? 'Haven on the screen' : '') : 'The Streamer wakes it';
  return '<div class="tvpow' + (on ? '' : ' off') + '">' + ico(p && on ? 'music' : 'tv') + '<div class="grow"><div class="t">' + (on ? 'TV is on' : 'TV is off') + '</div>' +
    (what ? '<div class="s">' + esc(what) + '</div>' : '') + '</div><button class="pw' + (on ? '' : ' go') + '" data-power="' + (on ? 'off' : 'on') + '">' + ico('power') + (on ? 'Turn off' : 'Turn on') + '</button></div>';
}
// the power key, wherever it shows; the state changes at once here, and the TV confirms it within seconds
document.addEventListener('click', async (e) => {
  if (e.target.closest('[data-tvremote]')) return open('remote', 0);
  if (e.target.closest('[data-search]')) return open('search', 0);
  if (e.target.closest('[data-settings]')) return open('settings', 0);
  const b = e.target.closest('[data-power]');
  if (!b || b.classList.contains('busy')) return;
  const on = b.dataset.power === 'on';
  b.classList.add('busy');
  const j = await act('power', q('do', b.dataset.power));
  b.classList.remove('busy');
  if (!j || !j.ok || !S) return;
  S.tv = Object.assign({}, S.tv, { on });
  drawStatus();
  if (page && page.id === 'remote' && pivot) redrawPanel(pivot.at);
});

// the hero's slides: the film at No. 1, the verse of the day, Bayern's match, the cricket, the weather, the rupee; the phone scrolls them
function slides() {
  const L = [];
  const f = films();
  const top = (f.netflix || [])[0] || (f.trending || [])[0];
  if (top) L.push({ name: (top.svc || 'films').toLowerCase(), open: () => openTitle(top), html: '<div class="hcard" style="' + bg(top.backdrop) + '"><div class="words"><div class="k">' +
    (top.rank ? 'No. ' + top.rank + ' film on Netflix · UAE' + (f.netflixWeek ? ', ' + esc(f.netflixWeek) : '') : 'trending on your services') + '</div><div class="ti">' + esc(top.title) + '</div><div class="ln">' +
    esc([top.year, (top.genres || []).slice(0, 2).join(' · ')].filter(Boolean).join(' · ')) + '</div></div></div>' });
  // the verse of the day, as on the TV: its own quotation marks kept, the app's round it only when it has none
  const v = S.verse;
  if (v && v.text) L.push({ name: 'verse', open: () => open('verse'), html: '<div class="hcard flat" style="--c:' + C.mauve + '"><div class="vmark">“</div><div class="words"><div class="k">verse of the day</div><div class="vq">' +
    esc(/["“”]/.test(v.text) ? v.text : '“' + v.text + '”') + '</div><div class="ln">' + esc(v.ref + ' · ' + v.version) + '</div></div></div>' });
  const b = S.bayern, g = b && (b.live || b.next);
  if (g) L.push({ name: 'bayern', open: () => openGame(g), html: '<div class="hcard flat" style="--c:' + C.red + '"><div class="body"><div class="vsbig">' + crest(g.home.logo, '') +
    '<div class="sc">' + esc(g.state === 'pre' ? hm(g.start) : g.home.score + '–' + g.away.score) + '</div>' + crest(g.away.logo, '') + '</div></div><div class="words"><div class="k">' +
    esc((g.state === 'in' ? 'live · ' : 'next · ') + g.league) + '</div><div class="ti" style="font-size:28px">' + esc(g.home.name + ' v ' + g.away.name) + '</div><div class="ln">' +
    esc(g.state === 'in' ? g.status : when(g.start)) + '</div></div></div>' });
  const ck = cricketNow();
  if (ck) L.push({ name: 'cricket', open: () => openGame(ck), html: '<div class="hcard flat" style="--c:' + C.steel + '"><div class="body" style="flex-direction:column;align-items:stretch">' +
    [ck.home, ck.away].map((s) => '<div class="cside">' + crest(s.logo, 'flag', s.name) + '<span class="nm">' + esc(s.name) +
    '</span><span class="sc">' + esc((s.score || '–').split('(')[0].trim()) + (s.score && s.score.includes('(') ? '<small>' + esc(s.score.split('(')[1].replace(')', '')) + '</small>' : '') + '</span></div>').join('') + '</div><div class="words"><div class="k">' + esc((ck.state === 'in' ? 'live · ' : 'next · ') + ck.league) +
    '</div><div class="ln">' + esc(ck.state === 'pre' ? when(ck.start) : (ck.note || ck.status)) + '</div></div></div>' });
  const w = S.weather;
  if (w) L.push({ name: 'weather', open: () => open('weather'), html: '<div class="hcard flat" style="--c:' + (w.day === false ? C.cobalt : C.cyan) + '"><div class="body" style="justify-content:flex-start;gap:16px">' +
    '<div class="big" style="font-size:96px">' + w.temp + '°</div>' + ico(skyIcon(w.sky, w.day), 64) + '</div><div class="words"><div class="k">' + esc(w.city) + '</div><div class="ti" style="font-size:28px">' +
    esc(w.condition.toLowerCase()) + '</div><div class="ln">' + w.high + '° / ' + w.low + '° · humidity ' + w.humidity + '%</div></div></div>' });
  const m = S.money;
  if (m) L.push({ name: 'rupees', open: () => open('money'), html: '<div class="hcard flat" style="--c:' + C.teal + '"><div class="body" style="flex-direction:column;align-items:flex-start;justify-content:center">' +
    '<div class="sub">AED 1,000 in Sri Lanka</div><div class="big" style="font-size:64px">' + n0(m.lkr * 1000) + '</div><div class="sub" style="margin-top:8px">in India ' +
    n0(m.inr * 1000) + '</div></div><div class="words"><div class="k">rupees</div>' + (m.gold ? '<div class="ln">gold 22K · AED ' + n2(m.gold.k22) + ' a gram</div>' : '') + '</div></div>' });
  return L;
}
/* ---------------------------------------------------------------- the pager */
// Items side by side on a track the finger moves. The page still scrolls up and down by itself (touch-action: pan-y), so
// only a sideways drag is the pager's: the track follows the finger and settles on Material's curve. Home's highlights go
// round; a page's parts stop at both ends and give a little there.
const GLIDE = 'transform .42s cubic-bezier(.2,0,0,1)';
class Pivot {
  constructor(box, html, o) {
    this.box = box; this.n = html.length; this.o = o || {}; this.loop = this.n > 1 && !this.o.ends;
    const copy = (h) => '<section class="panel copy" aria-hidden="true">' + h.replace(/ id="/g, ' data-cid="') + '</section>';
    box.innerHTML = '<div class="track">' + (this.loop ? copy(html[this.n - 1]) : '') + html.map((h) => '<section class="panel">' + h + '</section>').join('') + (this.loop ? copy(html[0]) : '') + '</div>';
    this.track = box.firstChild;
    this.at = Math.max(0, Math.min(this.o.at || 0, this.n - 1));
    this.pos = this.at + (this.loop ? 1 : 0);
    this.draw(this.pos, false);
    if (!box.pv) {
      box.addEventListener('pointerdown', (e) => box.pv && box.pv.down(e));
      box.addEventListener('pointermove', (e) => box.pv && box.pv.move(e));
      box.addEventListener('pointerup', (e) => box.pv && box.pv.up(e));
      box.addEventListener('pointercancel', () => box.pv && box.pv.cancel());
    }
    box.pv = this;
  }
  get w() { return this.box.clientWidth || innerWidth; }
  draw(p, glide) {
    this.track.style.transition = glide ? GLIDE : 'none';
    this.track.style.transform = 'translate3d(' + (-p * this.w) + 'px,0,0)';
    if (this.o.onMove) this.o.onMove(p - (this.loop ? 1 : 0), glide);
  }
  down(e) {
    if (this.n < 2 || (e.pointerType === 'mouse' && e.button) || e.target.closest('input,select,textarea,.pad,.keys,.touch,.row-x,.deck,[data-grip]')) return;
    this.settle();
    this.s = { x: e.clientX, y: e.clientY, t: performance.now(), id: e.pointerId }; this.mode = null;
  }
  // still on a copy (a glide round the end not yet done): onto the item itself, which looks the same, so a drag or a
  // tap straight after never runs off the end
  settle() { if (this.loop && (this.pos <= 0 || this.pos >= this.n + 1)) { this.pos = this.pos <= 0 ? this.n : 1; this.draw(this.pos, false); } }
  move(e) {
    const s = this.s;
    if (!s || e.pointerId !== s.id) return;
    const dx = e.clientX - s.x, dy = e.clientY - s.y;
    if (!this.mode) {
      if (Math.abs(dx) > 9 && Math.abs(dx) > Math.abs(dy) * 1.15) { this.mode = 'x'; try { this.box.setPointerCapture(s.id); } catch (_) { } if (this.o.onGrab) this.o.onGrab(); }
      else if (Math.abs(dy) > 9) { this.s = null; return; }
    }
    if (this.mode === 'x') {
      // at the ends of a list that doesn't go round, it gives a little and no more
      let p = this.pos - dx / this.w;
      if (!this.loop) p = p < 0 ? p / 3 : p > this.n - 1 ? this.n - 1 + (p - this.n + 1) / 3 : p;
      cancelAnimationFrame(this.raf); this.raf = requestAnimationFrame(() => this.draw(p, false));
    }
  }
  up(e) {
    const s = this.s; this.s = null;
    if (!s || this.mode !== 'x') return;
    cancelAnimationFrame(this.raf);
    const dx = e.clientX - s.x, v = dx / Math.max(1, performance.now() - s.t);
    this.go(Math.abs(dx) > this.w * 0.2 || Math.abs(v) > 0.3 ? (dx < 0 ? 1 : -1) : 0);
    // the lift that ends a drag isn't a tap on what is under it
    const stop = (ev) => { ev.stopPropagation(); ev.preventDefault(); };
    addEventListener('click', stop, { capture: true, once: true });
    setTimeout(() => removeEventListener('click', stop, { capture: true }), 60);
  }
  cancel() { if (this.mode === 'x') this.go(0); this.s = null; }
  go(by) {
    if (by) this.settle();
    let p = this.pos + by;
    if (!this.loop) p = Math.max(0, Math.min(this.n - 1, p));
    this.pos = p;
    this.draw(p, true);
    const at = ((p - (this.loop ? 1 : 0)) % this.n + this.n) % this.n;
    if (this.o.onAt) this.o.onAt(at);
    clearTimeout(this.done);
    this.done = setTimeout(() => {
      // on a copy: straight on to the item itself
      if (this.loop && this.pos === 0) { this.pos = this.n; this.draw(this.pos, false); }
      else if (this.loop && this.pos === this.n + 1) { this.pos = 1; this.draw(this.pos, false); }
      if (at !== this.at) { this.at = at; if (this.o.onChange) this.o.onChange(at); }
    }, 430);
  }
  // to item i: from where the pivot is going (not where it was), the short way round when that is one step over the
  // end (there is one copy at each end), else straight along
  to(i) {
    const cur = this.loop ? ((this.pos - 1) % this.n + this.n) % this.n : this.pos;
    let d = i - cur;
    if (this.loop && Math.abs(d) > this.n / 2 && Math.abs(d - Math.sign(d) * this.n) === 1) d -= Math.sign(d) * this.n;
    if (d) this.go(d);
  }
  panel(i) { return this.track.querySelectorAll('.panel:not(.copy)')[i]; }
  panels() { return [...this.track.querySelectorAll('.panel:not(.copy)')]; }
}
addEventListener('resize', () => document.querySelectorAll('.pv').forEach((b) => b.pv && b.pv.draw(b.pv.pos, false)));

// a page's parts, as chips
function strip(el, list) {
  el.innerHTML = list.length > 1 ? list.map((t, i) => '<span data-at="' + i + '">' + esc(cap(t)) + '</span>').join('') : '';
  return [...el.querySelectorAll('span')];
}
function stripMove(el, spans, f) {
  const s = spans[Math.max(0, Math.min(spans.length - 1, Math.round(f)))], box = el.parentElement;
  if (!s) return;
  const x = Math.max(0, Math.min(s.offsetLeft - (box.clientWidth - s.offsetWidth) / 2, el.scrollWidth - box.clientWidth + 16));
  el.style.transform = 'translate3d(' + (-x) + 'px,0,0)';
}
function stripOn(spans, n, loop, at) { spans.forEach((s, j) => s.classList.toggle('on', loop ? j % n === at : j === at)); }

let heroL = [], heroPv = null, heroSpans = [], heroAt = 0, heroGrab = 0;
const HERO_MS = 7000;
function drawHero() {
  heroL = slides();
  const el = $('#hero');
  if (!el) return;
  if (!heroL.length) { el.innerHTML = ''; return; }
  const n = heroL.length;
  el.innerHTML = '<div class="pv hpv" id="hpv"></div><div class="hdots" id="hstrip">' + (n > 1 ? heroL.map((x, i) => '<span data-at="' + i + '" aria-label="' + esc(x.name) + '"></span>').join('') : '') + '</div>';
  heroSpans = [...document.querySelectorAll('#hstrip span')];
  heroAt = Math.min(heroAt, n - 1);
  heroPv = new Pivot($('#hpv'), heroL.map((x) => x.html), {
    at: heroAt,
    onAt: (i) => { heroAt = i; stripOn(heroSpans, n, false, i); heroTime(); },
    onGrab: () => { heroGrab = Date.now(); },
  });
  stripOn(heroSpans, n, false, heroAt);
  // a name goes straight to its slide (the short way round)
  heroSpans.forEach((sp) => (sp.onclick = () => { heroGrab = Date.now(); heroPv.to(+sp.dataset.at); }));
  heroPv.panels().concat([...$('#hpv').querySelectorAll('.copy')]).forEach((p) => {
    const c = p.querySelector('.hcard');
    if (!c) return;
    press(c);
    c.onclick = () => heroL[heroPv.at].open();
  });
  heroTime();
}
// the next slide, after this one's time
function heroTime() {
  clearTimeout(heroTime.t);
  heroTime.t = setTimeout(() => {
    if (page || document.hidden || !heroPv || Date.now() - heroGrab < 4000) return heroTime();
    heroPv.go(1);
  }, HERO_MS);
}
let picked = [];   // the titles shown, by the index their cards carry
// a poster, with the title's wide picture under it: when the poster is missing or doesn't load, the picture shows
const bg2 = (a, b) => { const l = [a, b].filter(Boolean).map((u) => "url('" + esc(u) + "')"); return l.length ? 'background-image:' + l.join(',') : ''; };
const posterCard = (t, ranked) => { picked.push(t); return '<div class="poster' + (ranked ? ' ranked' : '') + '" data-t="' + (picked.length - 1) + '">' + (ranked ? '<div class="num">' + t.rank + '</div>' : '') +
  '<div class="art" style="' + bg2(t.poster, t.wide) + '"><b class="alt">' + esc(t.title) + '</b>' + (ranked ? '' : svcTag(t)) + '</div><div class="n">' + esc(t.title) + '</div><div class="s">' + esc([t.year || '', t.kind].filter(Boolean).join(' · ')) + '</div></div>'; };
const wideCard = (t) => { picked.push(t); return '<div class="card" data-t="' + (picked.length - 1) + '"><div class="art" style="' + bg2(t.wide, t.poster) + '">' + svcTag(t) + '</div><div class="n">' + esc(t.title) + '</div><div class="s">' +
  esc(t.label || [t.kind, (t.genres || [])[0]].filter(Boolean).join(' · ')) + '</div></div>'; };
// the films' pages: trending as one large card and wide cards two across; a top 10 as ranked rows; the rest as larger posters, two across
function filmsWide(l) {
  if (!l || !l.length) return none('Nothing here yet');
  const a = l[0];
  picked.push(a);
  return '<div class="flead" data-t="' + (picked.length - 1) + '" style="' + bg2(a.backdrop || a.wide, a.poster) + '"><div class="words">' + svcTag(a) + '<div class="ti">' + esc(a.title) + '</div><div class="ln">' +
    esc([a.year, (a.genres || []).slice(0, 2).join(' · ')].filter(Boolean).join(' · ')) + '</div></div></div><div class="gwide">' + l.slice(1).map(wideCard).join('') + '</div>';
}
function filmsRanked(l) {
  if (!l || !l.length) return none('Nothing here yet');
  return '<div class="ranks">' + l.map((t, i) => { picked.push(t); return '<div class="rk" data-t="' + (picked.length - 1) + '"><div class="rkn">' + (t.rank || i + 1) + '</div><div class="rkp" style="' + bg2(t.poster, t.wide) + '"></div><div class="grow"><div class="t">' +
    esc(t.title) + '</div><div class="s">' + esc([t.year, t.kind, (t.genres || [])[0]].filter(Boolean).join(' · ')) + '</div>' + (t.label ? '<div class="s">' + esc(t.label) + '</div>' : '') +
    (t.imdb ? '<div class="s">IMDb ' + (+t.imdb).toFixed(1) + '</div>' : '') + '</div>' + chev + '</div>'; }).join('') + '</div>';
}
// before anything is typed: what people watch now, three across (the TV's search opens the same way)
function popular() {
  const f = films(), seen = new Set();
  const l = [].concat(f.trending || [], f.netflix || [], f.prime || [], f.netflixShows || []).filter((t) => t.poster && !seen.has(t.title) && seen.add(t.title)).slice(0, 15);
  return l.length ? '<div class="sec">Popular now</div><div class="grid2p three">' + l.map((t) => posterCard(t)).join('') + '</div>' : '';
}
const filmsGrid = (l) => (l && l.length ? '<div class="grid2p">' + l.map((t) => posterCard(t)).join('') + '</div>' : none('Nothing here yet'));
function filmRow(key, title, note, l, kind, at) {
  if (!l || !l.length) return '';
  return '<section class="wrow" data-card="' + key + '"><div class="head"><b>' + title + '</b><span>' + esc(note) + '</span><em data-go="films|' + at + '">All</em></div><div class="row-x' + (kind === 'ranked' ? ' ranked-row' : '') + '">' + l.map((t) => kind === 'wide' ? wideCard(t) : posterCard(t, kind === 'ranked')).join('') + '</div></section>';
}

/* ---------------------------------------------------------------- Home's cards */
// One card for each thing, everything it has to say on it at once. The order, and which are put away, are this phone's
// own (Arrange Home).
const CARDS = [['quick', 'Quick settings'], ['hero', 'Highlights'], ['weather', 'Weather'], ['bayern', 'FC Bayern'], ['cricket', 'Cricket'], ['money', 'Money'], ['reminders', 'Reminders'], ['calendar', 'Calendar and dates'],
  ['picks', 'Picked for you'], ['trending', 'Trending'], ['night', 'Film night'], ['radio', 'Radio and sounds'], ['netflix', 'Netflix top 10'], ['news', 'News'], ['prime', 'Prime top 10'], ['clocks', 'World clocks'], ['shopping', 'Shopping list'], ['scores', 'Live scores'],
  ['fresh', 'New on your services'], ['mine', 'My list'], ['tvnotes', 'Notes on the TV'], ['notes', 'Notifications'], ['youtube', 'YouTube'], ['series', 'Netflix series'], ['germany', 'Germany'], ['photos', 'Photos to the TV'],
  ['indian', 'Indian films'], ['verse', 'Verse of the day'], ['rated', 'Highly rated']];
const CARDS_KEY = 'metro-home';
function homePlan() {
  let p = {};
  try { p = JSON.parse(keptIn(CARDS_KEY) || '{}') || {}; } catch (e) { }
  const all = CARDS.map((c) => c[0]), order = (Array.isArray(p.order) ? p.order : []).filter((k) => all.includes(k));
  // a card newer than the order kept: after the one it follows by default
  all.forEach((k, i) => { if (!order.includes(k)) { const at = order.indexOf(all[i - 1]); order.splice(at < 0 ? (i ? order.length : 0) : at + 1, 0, k); } });
  return { order, hidden: (Array.isArray(p.hidden) ? p.hidden : []).filter((k) => all.includes(k)) };
}
const cardOf = (key, wide, icon, label, body, o) => { o = o || {}; return '<section class="wc' + (wide ? ' wide' : '') + (o.cls ? ' ' + o.cls : '') + '" data-card="' + key + '" data-go="' + (o.go || key) + '" style="--c:' + (o.c || C.steel) + '">' +
  '<header><i class="wi">' + ico(icon) + '</i><span class="ellip">' + esc(label) + '</span>' + (o.side ? '<em>' + esc(o.side) + '</em>' : '') + '</header>' + body + '</section>'; };
const waiting = (line) => '<p class="wsoft">' + esc(line) + '</p>';
const pill = (icon, name, line, attr, on) => '<button class="qs' + (on ? ' on' : '') + '" ' + attr + '>' + ico(icon) + '<span><b>' + esc(name) + '</b><small>' + esc(line) + '</small></span></button>';
const sideOfGame = (s, sc) => '<div class="gl">' + crest(s.logo, '', s.name) + '<span class="ellip">' + esc(s.short && s.name.length > 16 ? s.short : s.name) + '</span><b>' + esc(sc) + '</b></div>';
// a club's card: the match on now or next, how the last five went, where it stands
function clubCard(key, t, label, c, go, wide) {
  if (!t) return cardOf(key, wide, 'trophy', label, waiting('Fixtures, results and tables'), { go, c });
  const g = t.live || t.next, us = t.table && t.table.rows.find((x) => x.us), five = (t.results || []).slice(0, 5);
  return cardOf(key, wide, 'trophy', label, (g ? '<div class="game">' + '<div class="gside">' + crest(g.home.logo, '', g.home.name) + '<span>' + esc(g.home.short || g.home.name) + '</span></div><div class="gmid"><b>' +
    esc(t.live ? g.home.score + '–' + g.away.score : hm(g.start)) + '</b><small>' + esc(t.live ? g.status : whenDay(g.start)) + '</small></div><div class="gside">' + crest(g.away.logo, '', g.away.name) + '<span>' + esc(g.away.short || g.away.name) + '</span></div></div>' : '') +
    '<div class="wfoot"><span>' + (five.length ? five.map((x) => '<span class="sq ' + x.outcome + '">' + x.outcome + '</span>').join('') : '') + '</span>' + (us && wide ? '<span class="wsoft">' + us.rank + ordinal(us.rank) + ' · ' + us.points + ' points</span>' : '') + '</div>',
    { go, c, side: t.live ? 'Live' : g && wide ? g.league : '', cls: t.live ? 'live' : '' });
}
const whenDay = (ms) => { const d = dayIn(ms), n = dayIn(Date.now()); return d === n ? 'Today' : d === dayIn(Date.now() + 864e5) ? 'Tomorrow' : new Date(ms).toLocaleDateString('en-GB', { weekday: 'short', day: 'numeric', month: 'short', ...TZ }); };
const DRAW = {
  hero: () => '<section class="wrow hero" data-card="hero" id="hero"></section>',
  quick: () => {
    const tv = S.tv || {}, on = tv.on !== false, p = S.playing, t = S.timer || {}, run = t.phase === 'Running', n = (S.notes_tv || []).length;
    return '<section class="wrow quick" data-card="quick">' +
      pill(on ? 'tv' : 'power', 'TV', on ? (p ? p.app : tv.away ? 'Another input' : 'On') : 'Off · tap for on', on ? 'data-go="remote"' : 'data-power="on"', on) +
      pill('power', 'Air con', 'Press or plan', 'data-go="ac"') +
      pill('clock', 'Timer', run ? Math.max(1, Math.ceil((t.left - (Date.now() - seen)) / 60000)) + ' min left' : 'On the TV', 'data-go="timer"', run) +
      pill('film', 'Film night', 'Pick together', 'data-go="night"') +
      pill('chat', 'Message', 'Over what is on', 'data-go="remote|send"') +
      pill('note', 'Notes', n ? n + ' on the TV' : 'For the TV', 'data-go="tvnotes"', n > 0) + '</section>';
  },
  weather: () => { const w = S.weather;
    if (!w) return cardOf('weather', true, 'sun', 'Weather', waiting('Getting the weather'), { c: C.cyan });
    return cardOf('weather', true, skyIcon(w.sky, w.day), w.city, '<div class="wnow"><b class="wbig">' + w.temp + '°</b><div><div class="wt">' + esc(w.condition) + '</div><div class="wsoft">High ' + w.high + '° · low ' + w.low + '°</div></div></div>' +
      '<div class="cols">' + w.hours.filter((_, i) => i % 2 === 1).slice(0, 6).map((h) => '<div>' + esc(h.label) + ico(skyIcon(h.sky, h.day)) + '<b>' + h.temp + '°</b></div>').join('') + '</div>', { c: w.day === false ? C.cobalt : C.cyan }); },
  bayern: () => clubCard('bayern', S.bayern, 'FC Bayern', C.red, 'bayern', true),
  germany: () => clubCard('germany', S.germany, 'Germany', C.graphite, 'bayern|germany', false),
  cricket: () => { const ck = S.cricket || [], g = ck.find(inPlay) || cricketNow() || ck.find((x) => x.state === 'pre') || [...ck].reverse().find((x) => x.state === 'post');
    if (!g) return cardOf('cricket', false, 'trophy', 'Cricket', waiting('No matches right now'), { c: C.emerald });
    const pre = g.state === 'pre', cut = (s) => String(s || '').split('(')[0].trim();
    return cardOf('cricket', false, 'trophy', 'Cricket', '<div class="gls">' + sideOfGame(g.home, pre ? '' : cut(g.home.score)) + sideOfGame(g.away, pre ? '' : cut(g.away.score)) + '</div><p class="wsoft two">' + esc(pre ? when(g.start) : (g.note || g.status)) + '</p>',
      { c: C.emerald, side: inPlay(g) ? 'Live' : '', cls: inPlay(g) ? 'live' : '' }); },
  scores: () => { const l = S.live || [];
    return cardOf('scores', false, 'trophy', 'Scores', l.length ? '<div class="gls small">' + l.slice(0, 3).map((g) => '<div class="gl"><span class="ellip">' + esc((g.home.short || g.home.name) + ' v ' + (g.away.short || g.away.name)) + '</span><b>' +
      esc(g.sport === 'Cricket' ? g.status : g.home.score + '–' + g.away.score) + '</b></div>').join('') + '</div>' : waiting('Nothing live right now'), { go: 'cricket|scores', c: C.emerald, side: l.length ? l.length + ' live' : '' }); },
  money: () => { const m = S.money;
    if (!m) return cardOf('money', false, 'coins', 'Money', waiting('Getting the rates'), { c: C.teal });
    const row = (a, b) => '<div class="gl"><span>' + a + '</span><b>' + b + '</b></div>';
    return cardOf('money', false, 'coins', 'AED 1,000', '<div class="gls">' + row('Sri Lanka', n0(m.lkr * 1000)) + row('India', n0(m.inr * 1000)) + (m.gold ? row('Gold 22K', n2(m.gold.k22)) : '') + '</div>', { c: C.teal }); },
  calendar: () => { const now = new Date(), ev = (S.calendar || [])[0], due = (S.dates || [])[0];
    return cardOf('calendar', false, 'cal', now.toLocaleDateString('en-GB', { weekday: 'long', ...TZ }), '<div class="wbig">' + now.toLocaleDateString('en-GB', { day: 'numeric', ...TZ }) + '</div><p class="wsoft two">' +
      esc(due ? due.title + ', ' + (due.days === 0 ? 'today' : due.days === 1 ? 'tomorrow' : 'in ' + due.days + ' days') : ev ? ev.name + ', ' + ev.when : 'Nothing coming up') + '</p>', { go: due ? 'dates' : 'calendar', c: C.cobalt }); },
  clocks: () => { const l = (S.clocks || []).filter((x) => x.city !== 'Dubai').slice(0, 3);
    return l.length ? cardOf('clocks', false, 'clock', 'World clocks', '<div class="gls">' + l.map((x) => '<div class="gl"><span class="ellip">' + esc(x.city) + '</span><b>' + esc(x.time) + '</b></div>').join('') + '</div>', { c: C.cobalt }) : ''; },
  night: () => cardOf('night', false, 'film', 'Film night', '<div class="wt">What shall we watch?</div><p class="wsoft two">Everyone swipes on their own phone. The TV shows what you agree on.</p>', { c: C.magenta }),
  radio: () => { const r = S.radio || {};
    return cardOf('radio', false, 'radio', r.on ? (r.playing ? 'On now' : r.tuning ? 'Tuning in' : 'Paused') : 'Radio', '<div class="wt two">' + esc(r.on ? r.name : 'Stations and calm sounds') + '</div><p class="wsoft two">' + esc(r.on ? r.song || '' : 'Tamil, Hindi, Sinhala, English, rain and the sea') + '</p>', { c: C.orange }); },
  news: () => { const l = (S.news || []).slice(0, 3);
    return cardOf('news', true, 'globe', 'News', l.length ? '<div class="heads">' + l.map((n) => '<div><div class="grow"><div class="wt two">' + esc(n.title) + '</div><div class="wsoft">' + esc([n.source, storyAgo(n)].filter(Boolean).join(' · ')) + '</div></div>' +
      (n.image ? '<i style="' + bg(n.image) + '"></i>' : '') + '</div>').join('') + '</div>' : waiting('Getting the news'), { c: C.crimson }); },
  shopping: () => { const l = shopList().need;
    return cardOf('shopping', false, 'cart', 'Shopping list', l.length ? '<div class="wt two">' + esc(l.slice(0, 4).map((x) => x.text).join(', ')) + '</div><p class="wsoft">' + (l.length > 4 ? 'and ' + (l.length - 4) + ' more' : l.length === 1 ? '1 thing to get' : l.length + ' things to get') + '</p>' : waiting('Nothing to get. Add what the house needs'), { c: C.emerald }); },
  reminders: () => { if (remOld()) return '';
    const l = S.reminders || [], w = l.filter((r) => r.due), n = w[0] || l[0];
    return cardOf('reminders', false, 'ring', w.length ? 'Reminder' : 'Reminders', n ? '<div class="wt two">' + esc(n.text) + '</div><p class="wsoft">' + esc(w.length ? n.was + (w.length > 1 ? ', and ' + (w.length - 1) + ' more' : '') : n.said) + '</p>' : waiting('The TV reminds you at the time you say'), { c: C.violet }); },
  tvnotes: () => { const l = S.notes_tv || [];
    return cardOf('tvnotes', false, 'note', 'Notes', l.length ? '<div class="wt two">' + esc(l[0].text) + '</div><p class="wsoft">' + esc((l[0].by ? l[0].by + ' · ' : '') + (l.length > 1 ? 'and ' + (l.length - 1) + ' more' : 'on the TV')) + '</p>' : waiting('Leave a note on the TV for whoever sits down next'), { c: C.amber }); },
  notes: () => { const l = S.notes || [];
    return cardOf('notes', false, 'bell', 'Notifications', l.length ? '<div class="wt two">' + esc(l[0].title) + '</div><p class="wsoft ellip">' + esc(l[0].app) + '</p>' : waiting("You're all caught up"), { c: C.violet, side: l.length || '' }); },
  youtube: () => { const l = (S.videos || []).slice(0, 8);
    return l.length ? '<section class="wrow" data-card="youtube"><div class="head"><b>YouTube</b><span>From your channels</span><em data-go="youtube">All</em></div><div class="row-x">' + l.map((v) => '<div class="card" data-video="' + esc(v.id) + '"><div class="art" style="' + bg(v.pic) +
      '"></div><div class="n">' + esc(v.title) + '</div><div class="s ellip">' + esc(v.channel) + ' · ' + ago(v.at) + '</div></div>').join('') + '</div></section>' : ''; },
  photos: () => cardOf('photos', false, 'image', 'Photos', '<div class="wt">Show photos on the TV</div><p class="wsoft two">Full screen, straight from this phone</p>', { c: C.magenta }),
  verse: () => S.verse ? cardOf('verse', true, 'book', 'Verse of the day', '<p class="wverse">' + esc(/["“”]/.test(S.verse.text) ? S.verse.text : '“' + S.verse.text + '”') + '</p><p class="wsoft">' + esc(S.verse.ref) + '</p>', { c: C.mauve }) : '',
  picks: () => filmRow('picks', 'Picked for you', 'From what you liked and watched', films().picks, 'wide', 'for you'),
  mine: () => filmRow('mine', 'My list', 'The same as on the TV', films().mine, 'poster', 'my list'),
  trending: () => filmRow('trending', 'Trending', 'Netflix · Prime Video · Shahid', films().trending, 'wide', 'trending'),
  netflix: () => filmRow('netflix', 'Netflix top 10', 'Films in the UAE' + (films().netflixWeek ? ' · ' + films().netflixWeek : ' · weekly'), films().netflix, 'ranked', 'netflix'),
  prime: () => filmRow('prime', 'Prime top 10', 'Films in the UAE', films().prime, 'ranked', 'prime video'),
  fresh: () => filmRow('fresh', 'New on your services', 'Just added in the UAE', films().fresh, 'wide', 'new'),
  series: () => filmRow('series', 'Netflix series', 'Top 10 this week', films().netflixShows, 'ranked', 'series'),
  indian: () => filmRow('indian', 'Indian films', 'On your services', films().indian, 'poster', 'indian'),
  rated: () => filmRow('rated', 'Highly rated', 'IMDb 8 and above', films().rated, 'poster', 'highly rated'),
};
// what each card said when it was drawn: a card is only drawn again when it says something else
let said = {};
function drawCard(k) { try { return DRAW[k](); } catch (e) { console.error(e); return ''; } }
function wireHome(box) {
  box.querySelectorAll('[data-go]').forEach((el) => { el.onclick = (e) => { e.stopPropagation(); const [id, at] = el.dataset.go.split('|'); open(id, at || 0); }; });
  box.querySelectorAll('[data-t]').forEach((el) => { el.onclick = () => openTitle(picked[+el.dataset.t]); });
  box.querySelectorAll('[data-video]').forEach((b) => (b.onclick = () => act('youtube', q('url', 'https://www.youtube.com/watch?v=' + b.dataset.video))));
}
function redrawTiles() {
  const box = $('#tiles');
  if (!box) return drawStart();
  const p = homePlan();
  p.order.filter((k) => !p.hidden.includes(k) && k !== 'hero').forEach((k) => {
    const old = box.querySelector(':scope > [data-card="' + k + '"]'), html = drawCard(k), was = said[k];
    if (plainOf(html) === was) return;
    said[k] = plainOf(html);
    if (!old || !html) return void (old ? old.remove() : 0);
    const row = old.querySelector('.row-x'), x = row ? row.scrollLeft : 0;
    old.insertAdjacentHTML('afterend', html);
    const now = old.nextElementSibling;
    old.remove();
    now.classList.add('fresh');
    if (x && now.querySelector('.row-x')) now.querySelector('.row-x').scrollLeft = x;
    wireOne(now);
  });
}
const plainOf = (h) => h.replace(/ data-t="\d+"/g, '');
function wireOne(el) { const b = document.createElement('div'); wireHome({ querySelectorAll: (s) => [...(el.matches(s) ? [el] : []), ...el.querySelectorAll(s)] }); return b; }
function drawStart() {
  drawStatus();
  const p = homePlan();
  picked = []; games = []; storyList = []; said = {};
  const d = new Date().toLocaleDateString('en-GB', { weekday: 'long', day: 'numeric', month: 'long', ...TZ }), w = S.weather;
  const html = p.order.filter((k) => !p.hidden.includes(k)).map((k) => { const h = drawCard(k); said[k] = plainOf(h); return h; }).join('');
  $('#startBody').innerHTML = '<div class="greet">' + esc(d) + (w ? '<i></i>' + ico(skyIcon(w.sky, w.day)) + w.temp + '° ' + esc(w.condition) : '') + '</div>' +
    '<button class="sbar" data-search>' + ico('search') + '<span>Search films, scores, apps</span></button><section id="tiles" class="home">' + html + '</section>' +
    '<div class="btns ends"><button class="btn" data-go="all">' + ico('list') + 'Everything</button><button class="btn" data-go="arrange">' + ico('sliders') + 'Arrange Home</button></div>';
  wireHome($('#startBody'));
  drawHero();
  $('#foot').textContent = 'From your TV · Haven ' + (S.version || '') + (matchMedia('(display-mode: standalone)').matches || navigator.standalone ? '' : '. On an iPhone, Share › Add to Home Screen makes this an app.');
  drawBar(); drawNow();
}

/* ---------------------------------------------------------------- page pieces */
// YouTube Music on the TV, in its YouTube app (with the Premium it is signed in with): a song, an artist or a mood by
// name, or one of the TV's places and playlists (asked of the TV once). The radio pauses as YouTube starts.
let YTM = null;
const YTM_GROUPS = [['yours', 'yours'], ['hits', 'playlists'], ['charts', 'top charts']];
function ytmPage() {
  return '<div class="row"><input id="ytmq" type="search" enterkeyhint="go" maxlength="100" placeholder="a song, an artist, a mood" autocomplete="off"><button class="go" id="ytmgo">' + ico('play') + '</button></div>' +
    '<p class="sub" style="margin-top:8px">It plays on the TV in YouTube, with your Premium. The radio pauses.</p><div id="ytmlist">' + ytmList() + '</div>';
}
function ytmList() {
  if (!YTM) return '<div class="skel" style="height:64px;margin-top:16px"></div><div class="skel" style="height:64px;margin-top:8px"></div>';
  return YTM_GROUPS.map(([g, title]) => {
    const x = YTM.filter((i) => i.group === g);
    return x.length ? '<div class="sec">' + title + '</div>' + x.map((i) => '<div class="item tap" data-ytm="' + esc(i.id) + '">' +
      (safeUrl(i.picture || '') ? '<img class="logo" style="object-fit:cover" src="' + esc(safeUrl(i.picture)) + '" alt="" loading="lazy">' : '<div style="width:48px;height:48px;flex:none;background:' + (/^#[0-9a-f]{6}$/i.test(i.color) ? i.color : C.red) + '"></div>') +
      '<div class="grow"><div class="t">' + esc(i.title) + '</div><div class="s">' + esc(i.line) + '</div></div>' + ico('play') + '</div>').join('') : '';
  }).join('') || none('Nothing from YouTube yet');
}
function wireYtm(panel) {
  panel.querySelectorAll('[data-ytm]').forEach((b) => { press(b); b.onclick = () => act('ytm', q('list', b.dataset.ytm)); });
}
const SND = { rain: 'rain', sea: 'waves', fire: 'flame', stream: 'waves', wind: 'wind', night: 'moonstar', fan: 'fan', deep: 'waves' };
const TV = { shopping: 'Shopping', reminders: 'Reminders', style: 'Style', night: 'Night', usage: 'Usage', timer: 'Timer', apps: 'Apps', weather: 'Weather', bayern: 'Bayern', cricket: 'Sports', money: 'Money', news: 'Reader', calendar: 'Calendar', ac: 'Ac', clocks: 'Clocks', verse: 'Bible', notes: 'Notifications', radio: 'Music', city: 'Weather' };
// a station with no logo: its number, or its first letters ("92", "R1", "VR")
const mono = (n) => { const d = String(n).match(/\d{2,3}/); if (d) return d[0]; const w = String(n).split(/\s+/).filter(Boolean); return (w[1] && /^\d/.test(w[1]) ? w[0][0] + w[1][0] : w.length > 1 ? w[0][0] + w[1][0] : w[0].slice(0, 2)).toUpperCase(); };
const none = (t, ic) => '<div class="none"><i>' + ico(ic || 'coffee') + '</i><p>' + esc(t) + '</p></div>';
const cell = (s, v) => '<div class="cell"><div class="s">' + s + '</div><div class="v">' + v + '</div></div>';
const padBtn = (k) => '<button data-k="' + k + '">' + ico(k) + '</button>';
const keyBtn = (k, n) => '<button data-k="' + k + '">' + ico(k) + esc(cap(n)) + '</button>';
const tileBtn = (p, a, i, n, s, c) => '<div class="tilebtn" style="--c:' + c + '" data-act="' + p + '" data-arg="' + esc(a) + '">' + ico(i) + '<div><div class="n">' + esc(n) + '</div><div class="s">' + esc(s) + '</div></div></div>';
const field = (p, name, hint, arg, i) => '<div class="sec">' + esc(name) + '</div><div class="row"><input data-for="' + p + '" data-arg="' + arg + '" placeholder="' + esc(hint) + '"><button class="go" data-send="' + p + '">' + ico(i) + '</button></div>';
function rate(place, v, ago7, cur) {
  const ch = ago7 ? (v - ago7) / ago7 * 100 : null;
  return '<div class="sec">AED 1,000 in ' + place + '</div><div class="big" style="font-size:66px">' + n0(v * 1000) + '</div><div class="sub">' + cur +
    (ch == null ? '' : ' · ' + (ch >= 0 ? '▲ ' : '▼ ') + Math.abs(ch).toFixed(2) + '% on a week ago') + '</div>';
}
function matchBlock(g, c) {
  if (!g) return none('No match coming up');
  return '<div class="band match tap" data-g="' + gref(g) + '" style="--c:' + c + '"><div class="t-k">' + esc(g.league) + (g.detail ? ' · ' + esc(g.detail) : '') + '</div><div class="crests"><div>' + crest(g.home.logo, '') + esc(g.home.name) +
    '</div><div class="score">' + (g.state === 'pre' ? hm(g.start) : esc(g.home.score + '–' + g.away.score)) + '</div><div>' + crest(g.away.logo, '') + esc(g.away.name) + '</div></div><div class="t-line" style="text-align:center">' +
    esc(g.state === 'in' ? 'live · ' + g.status : g.state === 'pre' ? when(g.start) : g.status) + '</div></div>';
}
let games = [], storyList = [];
const gref = (g) => { games.push(g); return games.length - 1; };
const chev = '<svg class="chev" viewBox="0 0 24 24"><path d="m9 18 6-6-6-6"/></svg>';
function footItem(g, res) {
  return '<div class="item tap" data-g="' + gref(g) + '">' + crest(g.home.logo) + '<div class="grow"><div class="t ellip">' + esc(g.home.name + ' v ' + g.away.name) + '</div><div class="s">' + esc(g.league) + ' · ' +
    esc(g.state === 'pre' ? dayOf(g.start) + ' ' + hm(g.start) : g.status) + '</div></div><div class="r">' + (g.state === 'pre' ? '' : esc(g.home.score + '–' + g.away.score)) +
    (res && g.outcome ? ' <span class="sq ' + g.outcome + '">' + g.outcome + '</span>' : '') + '</div>' + chev + '</div>';
}
// a match being played now (not at stumps, lunch, tea or a rain break)
const inPlay = (g) => g.state === 'in' && !STOPPED.test((g.status || '') + ' ' + (g.note || ''));
// the cricket to lead with: Sri Lanka's or India's match being played, else one between sessions, else the next
function cricketNow() {
  const ck = S.cricket || [];
  return ck.find(inPlay) || ck.find((g) => g.state === 'in') || ck.find((g) => g.state === 'pre') || null;
}
// every section, with its panels to go straight to: nothing is more than two taps from Start
/* ---------------------------------------------------------------- film night: everyone swipes, the TV shows what you agree on */
const KINDS = ['Either', 'Film', 'Series'], MOODS = ['Anything', 'Funny', 'Exciting', 'Tense', 'Moving', 'Family', 'Indian'];
const WHO = (() => { let w = keptIn('metro-who'); if (!/^[a-z0-9]{12}$/.test(w)) { w = Array.from(crypto.getRandomValues(new Uint8Array(12)), (b) => (b % 36).toString(36)).join(''); store('metro-who', w); } return w; })();
let N = null, deck = [], deckAt = 0, nightT = 0, nk = 'Either', nm = 'Anything';
const pickRow = (list, on, attr) => '<div class="chips">' + list.map((x) => '<button class="chip pick' + (x === on ? ' on' : '') + '" data-' + attr + '="' + esc(x) + '">' + esc(x) + '</button>').join('') + '</div>';
function nightPage() {
  if (!N) return '<div class="skel" style="height:58vh;border-radius:28px;margin-top:6px"></div>';
  const name = keptIn('metro-name');
  if (!N.on) return '<div class="lead"><div class="mid">What shall we watch?</div><p class="sub">Start it here, then open this page on the other phones. Everyone swipes through the same titles, and the TV shows the ones you agree on.</p></div>' +
    '<div class="sec">Your name</div><div class="row"><input id="nname" maxlength="16" placeholder="So the others know who said yes" autocomplete="off" value="' + esc(name) + '"></div>' +
    '<div class="sec">Films or series</div>' + pickRow(KINDS, nk, 'nk') + '<div class="sec">In the mood for</div>' + pickRow(MOODS, nm, 'nm') +
    '<div class="btns"><button class="btn primary" id="nstart">' + ico('film') + 'Start film night</button></div>';
  if (!N.people.some((p) => p.you)) return '<div class="lead"><div class="mid">Film night is on</div><p class="sub">' + esc(N.people.map((p) => p.name).join(', ') || 'Nobody') + ' started it. ' + N.count + ' titles to swipe through.</p></div>' +
    '<div class="sec">Your name</div><div class="row"><input id="nname" maxlength="16" placeholder="So the others know who said yes" autocomplete="off" value="' + esc(name) + '"></div><div class="btns"><button class="btn primary" id="njoin">Join</button></div>';
  const left = deck.length - deckAt;
  return '<div class="who">' + N.people.map((p) => '<span class="' + (p.you ? 'me' : '') + '"><b>' + esc(p.name.slice(0, 1).toUpperCase()) + '</b>' + esc(p.you ? 'You' : p.name) + '<small>' + (p.seen >= N.count ? 'done' : p.seen + ' of ' + N.count) + '</small></span>').join('') + '</div>' +
    '<div class="deck" id="deck">' + (left > 0 ? [2, 1, 0].filter((i) => deck[deckAt + i]).map((i) => deckCard(deck[deckAt + i], i)).join('') : '<div class="dend"><div class="mid">That is all of them</div><p class="sub">' +
    (N.matches.length ? 'You agree on ' + N.matches.length + '. Look under Matches.' : 'Nothing agreed on yet: wait for the others, or start again in another mood.') + '</p></div>') + '</div>' +
    (left > 0 ? '<div class="dkeys"><button aria-label="No" data-dv="0">' + ico('close') + '</button><button aria-label="About it" data-dv="i">' + ico('info') + '</button><button aria-label="Yes" class="yes" data-dv="1">' + ico('heart') + '</button></div>' : '');
}
const deckCard = (t, i) => '<div class="dcard d' + i + '" data-id="' + esc(t.id) + '"><div class="dpic" style="' + bg2(t.poster, t.wide) + '"></div><span class="say yes">Yes</span><span class="say no">No</span><div class="words">' + svcTag(t) + '<div class="ti">' + esc(t.title) +
  '</div><div class="ln">' + esc([t.year, (t.genres || []).slice(0, 2).join(' · '), num(t.imdb) ? 'IMDb ' + num(t.imdb).toFixed(1) : ''].filter(Boolean).join(' · ')) + '</div></div></div>';
function nightMatches() {
  if (!N || !N.on) return none('Titles two of you want come here');
  if (!N.matches.length) return none('Nothing yet. A title comes here as soon as two of you say yes to it.');
  return N.matches.map((t) => { picked.push(t); return '<div class="item tap" data-t="' + (picked.length - 1) + '"><img class="thumb" src="' + esc(t.poster) + '" alt=""><div class="grow"><div class="t">' + esc(t.title) + '</div><div class="s">' +
    esc(t.all ? 'Everyone' : (t.names || []).join(' and ')) + ' · ' + esc([t.year, t.svc].filter(Boolean).join(' · ')) + '</div></div>' + chev + '</div>'; }).join('') +
    '<div class="btns"><button class="btn" id="nend">' + ico('close') + 'End film night</button></div>';
}
async function nightAsk(args, first) {
  const j = await call('night', q('who', WHO) + (args ? '&' + args : '')).catch(() => null);
  if (!j || !j.ok) { if (j && j.line) toast(j.line); else if (first) toast("The TV didn't answer"); return null; }
  if (j.deck) { deck = j.deck; deckAt = Math.min(j.seen || 0, deck.length); delete j.deck; }
  const was = N ? N.matches && N.matches.length : 0;
  N = Object.assign({ people: [], matches: [], count: 0 }, j);
  if (N.on && deckAt > deck.length) deckAt = deck.length;
  return { j, more: N.matches.length > was };
}
async function nightOpen() {
  clearInterval(nightT);
  await nightAsk('do=peek&deck=1', true);
  if (page && page.id === 'night') drawPage('');
  nightT = setInterval(async () => {
    if (document.hidden || !page || page.id !== 'night' || !N || !N.on) return;
    const before = JSON.stringify([N.on, N.people, N.matches.map((m) => m.id)]), at = N.at;
    if (!(await nightAsk('do=peek')) || !page || page.id !== 'night') return;
    if (N.at !== at || !deck.length) { await nightAsk('do=peek&deck=1'); return drawPage(''); }
    if (JSON.stringify([N.on, N.people, N.matches.map((m) => m.id)]) === before) return;
    if (!N.on) return drawPage('');
    const w = document.querySelector('.panel .who'); if (w) { const d = document.createElement('div'); d.innerHTML = nightPage(); const nw = d.querySelector('.who'); if (nw) w.replaceWith(nw); }
    matchesSaid();
  }, 4000);
}
function nightWire(panel) {
  panel.querySelectorAll('[data-nk],[data-nm]').forEach((b) => (b.onclick = () => { if (b.dataset.nk) nk = b.dataset.nk; else nm = b.dataset.nm; b.parentElement.querySelectorAll('.pick').forEach((x) => x.classList.toggle('on', x === b)); }));
  const name = () => { const v = (panel.querySelector('#nname') || {}).value; if (v != null) store('metro-name', v.trim()); return q('name', (v || '').trim()); };
  const start = panel.querySelector('#nstart'), join = panel.querySelector('#njoin'), end = panel.querySelector('#nend');
  if (start) start.onclick = async () => { if (await busy(nightAsk('do=start&deck=1&' + q('kind', nk) + '&' + q('mood', nm) + '&' + name()))) drawPage(''); };
  if (join) join.onclick = async () => { if (await busy(nightAsk('do=join&deck=1&' + name()))) drawPage(''); };
  if (end) end.onclick = async () => { await nightAsk('do=end'); deck = []; deckAt = 0; page.at = 0; drawPage(''); };
  const box = panel.querySelector('#deck');
  if (box) deckWire(panel, box);
}
// the matches' chip and list, as they grow
function matchesSaid() { if (!pivot || !page || page.id !== 'night' || !pivot.panels()[1]) return; if (spans[1]) spans[1].textContent = 'Matches' + (N.matches.length ? ' · ' + N.matches.length : ''); redrawPanel(1); }
function deckWire(panel, box) {
  const top = () => box.querySelector('.d0');
  const vote = async (yes, el) => {
    const t = deck[deckAt];
    if (!t || !el) return;
    deckAt++;
    el.classList.add('gone'); el.classList.toggle('y', yes); el.classList.toggle('n', !yes);
    el.style.transform = 'translate(' + (yes ? 130 : -130) + '%, 6%) rotate(' + (yes ? 16 : -16) + 'deg)';
    setTimeout(() => { const at = panel.scrollTop; redrawPanel(0); panel.scrollTop = at; }, 260);
    box.querySelectorAll('.dcard:not(.gone)').forEach((c) => { c.classList.toggle('d0', c.classList.contains('d1')); c.classList.toggle('d1', c.classList.contains('d2')); c.classList.remove('d2'); });
    const r = await nightAsk('do=vote&' + q('id', t.id) + '&yes=' + (yes ? 1 : 0));
    if (r && r.j.hit) sheet('<div class="hit"><div class="hpic" style="' + bg2(t.wide || t.backdrop, t.poster) + '"></div><div class="mid">You agree on this one</div><p class="sub">' + esc(t.title) + ' · ' + esc(((N.matches.find((m) => m.id === t.id) || {}).names || []).join(' and ')) +
      '</p><div class="btns"><button class="btn primary" data-hw>' + ico('play') + 'Watch it</button><button class="btn" data-hk>Keep going</button></div></div>', (b) => {
      b.querySelector('[data-hw]').onclick = () => { closeSheet(); act('play', q('id', t.id)); };
      b.querySelector('[data-hk]').onclick = () => closeSheet();
    });
    if (r && r.more) matchesSaid();
  };
  panel.querySelectorAll('[data-dv]').forEach((b) => (b.onclick = () => (b.dataset.dv === 'i' ? deck[deckAt] && openTitle(deck[deckAt]) : vote(b.dataset.dv === '1', top()))));
  let s = null;
  box.addEventListener('pointerdown', (e) => { const el = top(); if (!el || !el.contains(e.target)) return; s = { x: e.clientX, y: e.clientY, t: performance.now(), el, dx: 0 }; el.style.transition = 'none'; try { box.setPointerCapture(e.pointerId); } catch (_) { } });
  box.addEventListener('pointermove', (e) => { if (!s) return; s.dx = e.clientX - s.x; const dy = e.clientY - s.y;
    s.el.style.transform = 'translate(' + s.dx + 'px,' + dy * .25 + 'px) rotate(' + s.dx / 22 + 'deg)';
    s.el.style.setProperty('--y', Math.max(0, Math.min(1, s.dx / 110))); s.el.style.setProperty('--n', Math.max(0, Math.min(1, -s.dx / 110))); });
  const up = () => { if (!s) return; const { el, dx, t } = s, v = dx / Math.max(1, performance.now() - t); s = null; el.style.transition = '';
    if (Math.abs(dx) > box.clientWidth * .28 || (Math.abs(v) > .5 && Math.abs(dx) > 30)) return vote(dx > 0, el);
    if (Math.abs(dx) < 6) { const d = deck[deckAt]; el.style.transform = ''; if (d) openTitle(d); return; }
    el.style.transform = ''; el.style.setProperty('--y', 0); el.style.setProperty('--n', 0); };
  box.addEventListener('pointerup', up); box.addEventListener('pointercancel', () => { if (s) { s.el.style.transition = ''; s.el.style.transform = ''; s = null; } });
}

/* ---------------------------------------------------------------- notes on the TV's screensaver */
function memosPage() {
  const l = S.notes_tv || [];
  return '<div class="lead"><p class="sub">They stand on the TV while it rests, and at the top of Your day.</p></div><div class="nform"><textarea id="mtext" maxlength="140" rows="3" placeholder="Dinner is in the oven"></textarea>' +
    '<div class="row"><input id="mby" maxlength="16" placeholder="From" autocomplete="off" value="' + esc(keptIn('metro-name')) + '"><button class="go" id="mgo">Put it up</button></div></div>' +
    (l.length ? '<div class="sec">On the TV now</div>' + l.map((m) => '<div class="item"><div class="grow"><div class="t">' + esc(m.text) + '</div><div class="s">' + esc((m.by ? m.by + ' · ' : '') + ago(m.at)) + '</div></div><button class="ib" aria-label="Take it down" data-mrm="' + esc(m.id) + '">' + ico('close') + '</button></div>').join('') : '') +
    '<p class="sub" style="margin:14px 4px 0">' + (l.length >= 3 ? 'Three at most: a new one takes the oldest down.' : '') + '</p>';
}
function memosWire(panel) {
  const go = panel.querySelector('#mgo');
  if (!go) return;
  const took = (j) => { if (!j || !j.ok) return; S.notes_tv = j.notes || []; redrawPanel(0); };
  go.onclick = async () => { const t = panel.querySelector('#mtext').value.trim(), by = panel.querySelector('#mby').value.trim(); if (!t) return toast('Write something first'); store('metro-name', by); const j = await act('notes', 'do=add&' + q('text', t) + '&' + q('by', by), true); if (j && j.ok) toast('On the TV'); took(j); };
  panel.querySelectorAll('[data-mrm]').forEach((b) => (b.onclick = async () => took(await act('notes', 'do=delete&' + q('id', b.dataset.mrm), true))));
}

/* ---------------------------------------------------------------- the shopping list */
// One list, kept on the TV, shared by every phone. In the shop there may be no signal, and at night the TV is off: what is
// done here counts at once, is kept on this phone, and goes to the TV as soon as it answers (each step can safely be
// sent twice).
const SHOP_KEY = 'haven-shop';
let shopTodo = [], shopBusy = false;
try { shopTodo = JSON.parse(keptIn(SHOP_KEY) || '[]') || []; } catch (e) { }
const sameName = (a, b) => String(a).toLowerCase() === String(b).toLowerCase();
// the TV's list with what it hasn't heard yet
function shopList() {
  const from = (S && S.shopping) || {}, l = (from.items || []).map((x) => Object.assign({}, x));
  let out = l;
  shopTodo.forEach((o) => {
    const it = out.find((x) => x.id === o.id) || out.find((x) => sameName(x.text, o.text));
    if (o.do === 'add') { if (it) { it.got = 0; } else out.push({ id: o.id, text: o.text, by: o.by, at: o.at, got: 0 }); }
    else if (o.do === 'tick') { if (it) it.got = o.got ? o.at : 0; }
    else if (o.do === 'delete') out = out.filter((x) => x !== it);
    else if (o.do === 'clear') out = out.filter((x) => !x.got);
  });
  const here = out.filter((x) => !x.got);
  return { need: here.sort((a, b) => b.at - a.at), got: out.filter((x) => x.got).sort((a, b) => b.got - a.got), usual: (from.usual || []).filter((u) => !out.some((x) => sameName(x.text, u))) };
}
function shopDo(o) {
  o.at = Date.now();
  shopTodo.push(o); store(SHOP_KEY, JSON.stringify(shopTodo));
  shopDraw(); shopSend();
}
async function shopSend() {
  if (shopBusy || !shopTodo.length) return;
  shopBusy = true;
  try {
    while (shopTodo.length) {
      const o = shopTodo[0];
      const j = await call('shopping', ['do', 'id', 'text', 'by', 'got'].filter((k) => o[k] !== undefined).map((k) => q(k, k === 'got' ? (o.got ? 1 : 0) : o[k])).join('&'), 9000);
      if (j.need) break;
      shopTodo.shift(); store(SHOP_KEY, JSON.stringify(shopTodo));
      if (j.ok && S) S.shopping = { items: j.items || [], usual: j.usual || [] };
    }
  } catch (e) { }
  shopBusy = false;
  shopDraw();
}
const shopRow = (x) => '<button class="shi' + (x.got ? ' got' : '') + '" data-shid="' + esc(x.id) + '"><i>' + ico('check') + '</i><span>' + esc(x.text) + '</span>' + (x.by ? '<small>' + esc(x.by) + '</small>' : '') + '</button>';
function shopBody() {
  const l = shopList();
  return (l.need.length ? '<div class="shl">' + l.need.map(shopRow).join('') + '</div>' : '<div class="none"><i>' + ico('cart') + '</i><p>Nothing to get</p></div>') +
    (l.usual.length ? '<div class="sec">Bought before</div><div class="chips">' + l.usual.map((u) => '<button class="chip" data-shadd="' + esc(u) + '">' + esc(u) + '</button>').join('') + '</div>' : '') +
    (l.got.length ? '<div class="sec">Got</div><div class="shl">' + l.got.map(shopRow).join('') + '</div><button class="btn" data-shclear style="margin-top:14px">Clear what is ticked</button>' : '') +
    '<p class="sub note" style="margin:16px 4px 0">' + (shopTodo.length ? 'Kept on this phone; the TV hears it when it answers.' : 'On the TV and on every phone of the house.') + '</p>';
}
function shopPage() {
  return '<form class="shf" id="shform"><input id="shtext" maxlength="200" placeholder="Milk, eggs, bread" autocomplete="off" autocapitalize="sentences" enterkeyhint="done"><button class="go" aria-label="Add">' + ico('plus') + '</button></form><div id="shbody">' + shopBody() + '</div>';
}
function shopDraw() {
  const b = $('#shbody');
  if (b) b.innerHTML = shopBody();
  else if (S && !page) drawStart();
}
function shopAdd(text) {
  const by = keptIn('metro-name');
  text.split(/[,;\n]/).map((x) => x.trim().replace(/\s+/g, ' ').slice(0, 60)).filter(Boolean).forEach((x) => shopDo({ do: 'add', id: 'p' + Math.random().toString(36).slice(2, 9), text: x[0].toUpperCase() + x.slice(1), by }));
}
function shopWire(panel) {
  const f = panel.querySelector('#shform');
  if (!f) return;
  f.onsubmit = (e) => { e.preventDefault(); const t = panel.querySelector('#shtext'); if (t.value.trim()) shopAdd(t.value); t.value = ''; };
  // one listener for the list: its rows are drawn again whenever it changes
  panel.querySelector('#shbody').onclick = (e) => {
    const r = e.target.closest('[data-shid]'), a = e.target.closest('[data-shadd]');
    if (a) return shopAdd(a.dataset.shadd);
    if (e.target.closest('[data-shclear]')) return shopDo({ do: 'clear' });
    if (!r || r.classList.contains('off')) return;
    const l = shopList(), x = l.need.concat(l.got).find((y) => y.id === r.dataset.shid);
    if (!x) return;
    // the tick is seen before the row goes down to the others
    r.classList.add('off'); r.classList.toggle('got');
    if (navigator.vibrate) navigator.vibrate(8);
    setTimeout(() => shopDo({ do: 'tick', id: x.id, text: x.text, got: !x.got }), 260);
  };
}

/* ---------------------------------------------------------------- reminders */
// Said by the TV at their time, over whatever is on. Written as one would say it ("medicine every day at 9 pm") the TV
// works the time out; or a time is picked here. What has gone off waits, on the TV and here, until somebody ticks it off.
// A TV that hasn't been updated yet knows nothing of them.
const remOld = () => !!(S && S.version && !S.reminders);
const EVERY = [['Once', 'Once'], ['Day', 'Every day'], ['Weekdays', 'Weekdays'], ['Week', 'Weekly']];
const remForm = (r) => { const at = r && r.at ? new Date(r.at) : null, p = (n) => String(n).padStart(2, '0');
  return '<form class="rform" data-rid="' + esc(r ? r.id : '') + '"><input class="rtext" maxlength="90" placeholder="Medicine every day at 9 pm" autocomplete="off" autocapitalize="sentences" enterkeyhint="done" value="' + esc(r ? r.text : '') + '">' +
    '<div class="rwhen' + (r ? ' on' : '') + '"><div class="row"><input class="rtime" type="time" aria-label="Time" value="' + (at ? p(at.getHours()) + ':' + p(at.getMinutes()) : '') + '"><input class="rday" type="date" aria-label="Day" value="' + (at ? at.getFullYear() + '-' + p(at.getMonth() + 1) + '-' + p(at.getDate()) : '') + '"></div>' +
    '<div class="seg">' + EVERY.map(([k, n]) => '<button type="button" class="pick' + (k === (r ? r.every : 'Once') ? ' on' : '') + '" data-revery="' + k + '">' + n + '</button>').join('') + '</div></div>' +
    '<div class="row rgo">' + (r ? '<button type="button" class="btn" data-rdel="' + esc(r.id) + '">Remove</button>' : '<button type="button" class="btn" data-rwhen>Pick a time</button>') + '<button class="go wide">' + (r ? 'Keep' : 'Remind me') + '</button></div></form>'; };
function remBody() {
  const l = S.reminders || [], w = l.filter((r) => r.due), c = l.filter((r) => !r.due), now = Date.now();
  return (w.length ? '<div class="sec">Now</div>' + w.map((r) => '<div class="item rnow"><div class="grow"><div class="t">' + esc(r.text) + '</div><div class="s">' + esc([r.was, r.by && 'from ' + r.by, r.again > now && 'again at ' + hm(r.again)].filter(Boolean).join(', ')) + '</div>' +
      '<div class="row"><button class="go" data-rdone="' + esc(r.id) + '">Done</button><button class="btn" data-rlater="' + esc(r.id) + '" data-min="10">In 10 min</button><button class="btn" data-rlater="' + esc(r.id) + '" data-min="60">In an hour</button></div></div></div>').join('') : '') +
    (c.length ? '<div class="sec">Coming</div>' + c.map((r) => '<div class="item tap" data-redit="' + esc(r.id) + '"><div class="rt">' + hm(r.at) + '</div><div class="grow"><div class="t">' + esc(r.text) + '</div><div class="s">' + esc([r.every === 'Once' ? whenDay(r.at) : r.said.replace(/ at .*$/, ''), r.by && 'from ' + r.by].filter(Boolean).join(', ')) + '</div></div>' + (r.every === 'Once' ? '' : '<i class="rrep">' + ico('again') + '</i>') + '</div>').join('') : '') +
    (l.length ? '' : '<div class="none"><i>' + ico('ring') + '</i><p>Nothing to remember</p></div>') +
    '<p class="sub note">They show on the TV over any app. If the TV is off, it tells you when it wakes.</p>';
}
const remPage = () => remOld() ? '<div class="none"><i>' + ico('ring') + '</i><p>Reminders come with Haven 4.4.<br>The TV has ' + esc(S.version) + ' for now.</p></div>' : remForm() + '<div id="rembody">' + remBody() + '</div>';
function remDraw() {
  const b = $('#rembody');
  if (b) b.innerHTML = remBody();
  else if (S && !page) drawStart();
}
const remTook = (j) => { if (!j || !j.ok) return false; S.reminders = j.reminders || []; remDraw(); return true; };
async function remAdd(o) {
  const j = await act('reminders', ['do=add', q('by', keptIn('metro-name'))].concat(Object.keys(o).filter((k) => o[k]).map((k) => q(k, o[k]))).join('&'), true);
  if (!remTook(j)) return j;
  // the newest of them says when: the TV has worked it out
  const mine = (j.reminders || []).filter((r) => !r.due).find((r) => (o.id ? r.id === o.id : o.text.toLowerCase().includes(r.text.toLowerCase().slice(0, 12))));
  toast(mine ? mine.said : 'The TV will remind you');
  return j;
}
function remFormWire(f, done) {
  const text = f.querySelector('.rtext'), when = f.querySelector('.rwhen'), time = f.querySelector('.rtime'), day = f.querySelector('.rday');
  let every = (f.querySelector('.seg .on') || {}).dataset ? f.querySelector('.seg .on').dataset.revery : 'Once';
  const show = () => { const p = f.querySelector('[data-rwhen]'); when.classList.add('on'); if (p) p.hidden = true;
    if (!time.value) { const d = new Date(Date.now() + 36e5), z = (n) => String(n).padStart(2, '0'); time.value = z(d.getHours()) + ':00'; day.value = d.getFullYear() + '-' + z(d.getMonth() + 1) + '-' + z(d.getDate()); } };
  const pick = f.querySelector('[data-rwhen]');
  if (pick) pick.onclick = show;
  const days = () => { day.style.display = every === 'Once' || every === 'Week' ? '' : 'none'; };
  days();
  f.querySelectorAll('[data-revery]').forEach((b) => (b.onclick = () => { every = b.dataset.revery; f.querySelectorAll('[data-revery]').forEach((x) => x.classList.toggle('on', x === b)); days(); }));
  f.onsubmit = async (e) => {
    e.preventDefault();
    const t = text.value.trim(), picked = when.classList.contains('on') && time.value;
    if (!t) return toast('Write what to remind you of');
    const j = await remAdd(picked ? { text: t, time: time.value, day: every === 'Once' || every === 'Week' ? day.value : '', every, id: f.dataset.rid } : { text: t });
    if (!j) return;
    if (!j.ok) { if (!picked) show(); return; }
    text.value = ''; text.blur();
    if (done) done(); else redrawPanel(0);
  };
}
function remWire(panel) {
  const b = panel.querySelector('#rembody');
  if (!b) return;
  remFormWire(panel.querySelector('.rform'));
  b.onclick = async (e) => {
    const done = e.target.closest('[data-rdone]'), later = e.target.closest('[data-rlater]'), edit = e.target.closest('[data-redit]');
    if (done) { if (remTook(await act('reminders', 'do=done&' + q('id', done.dataset.rdone), true))) toast('Done'); return; }
    if (later) { if (remTook(await act('reminders', 'do=later&' + q('id', later.dataset.rlater) + '&' + q('min', later.dataset.min), true))) toast('Again at ' + hm(Date.now() + later.dataset.min * 6e4)); return; }
    if (!edit) return;
    const r = (S.reminders || []).find((x) => x.id === edit.dataset.redit);
    if (r) sheet('<div class="shead">Reminder</div>' + remForm(r), (s) => {
      remFormWire(s.querySelector('.rform'), () => closeSheet());
      s.querySelector('[data-rdel]').onclick = async () => { if (remTook(await act('reminders', 'do=delete&' + q('id', r.id), true))) { toast('The reminder is gone'); closeSheet(); } };
    });
  };
}

/* ---------------------------------------------------------------- wallpaper and style: the TV's and this app's */
const seg = (list, on, attr) => '<div class="seg">' + list.map(([k, n]) => '<button class="pick' + (k === on ? ' on' : '') + '" data-' + attr + '="' + k + '">' + esc(n) + '</button>').join('') + '</div>';
function stylePage() {
  const s = S.style || {}, st = S.settings || {}, t = hm(Date.now()), [hh, mm] = t.split(':');
  const clocks = { Large: '<b class="ck1">' + t + '</b>', Stacked: '<b class="ck2">' + hh + '<br>' + mm + '</b>', Small: '<b class="ck3">' + t + '</b>' };
  return '<div class="sec">This app</div>' + seg([['auto', 'Automatic'], ['light', 'Light'], ['dark', 'Dark']], themeOf(), 'theme') +
    '<div class="sec">Colour</div><div class="dots3">' + (s.colours || []).map((c) => '<button class="pick' + (c.name === s.on ? ' on' : '') + '" data-colour="' + esc(c.name) + '" style="--a:' + esc(c.a) + ';--b:' + esc(c.b) + ';--d:' + esc(c.c) + '"><i></i><span>' + esc(c.name === 'photo' ? 'Wallpaper' : c.name) + '</span></button>').join('') +
    '</div><p class="sub note">The TV and this app wear the same one. Wallpaper follows the picture the TV rests on.</p>' +
    '<div class="sec">What the remote is on</div><div class="dots1">' + (st.accents || []).map((a, i) => '<button class="pick' + (i === st.accent ? ' on' : '') + '" aria-label="' + esc(a.name) + '" data-accent="' + i + '" style="--c:' + (i === 0 ? '#fff' : esc(a.color)) + '"></button>').join('') + '</div>' +
    '<div class="sec">The clock while the TV rests</div><div class="clocks3">' + Object.keys(clocks).map((k) => '<button class="pick' + (s.clock === k ? ' on' : '') + '" data-clock="' + k + '"><i>' + clocks[k] + '</i><span>' + k + '</span></button>').join('') + '</div>' +
    '<div class="toggle" data-tint="' + (s.tint ? 1 : 0) + '" style="margin-top:10px"><div><div class="t">Coloured clock</div><div class="s">In the app\'s colour instead of white</div></div><div class="switch' + (s.tint ? ' on' : '') + '"></div></div>' +
    '<div class="sec">Pictures while the TV rests</div>' + [['all', 'Everything', 'Places, nature and yours'], ['places', 'Places', 'Cities and coasts'], ['nature', 'Nature', 'Mountains, water and light'], ['yours', 'Yours', s.mine ? s.mine + ' from your phones' : 'None yet: send some from Photos']]
      .map(([k, n, l]) => '<div class="item tap" data-photos="' + k + '"><span class="radio' + (s.photos === k ? ' on' : '') + '"></span><div class="grow"><div class="t">' + n + '</div><div class="s">' + esc(l) + '</div></div></div>').join('');
}
function styleWire(panel) {
  panel.querySelectorAll('[data-theme]').forEach((b) => (b.onclick = () => { store('metro-theme', b.dataset.theme === 'auto' ? null : b.dataset.theme); const f = () => { applyTheme(); redrawPanel(0); }; document.startViewTransition && !CALM.matches ? document.startViewTransition(f) : f(); }));
  const set = async (a) => { const j = await act('style', a, true); if (j && j.ok) { S.style = j; applyTheme(); redrawPanel(0); } };
  panel.querySelectorAll('[data-colour]').forEach((b) => (b.onclick = () => { S.style.on = b.dataset.colour; applyTheme(); redrawPanel(0); set(q('colour', b.dataset.colour)); }));
  panel.querySelectorAll('[data-clock]').forEach((b) => (b.onclick = () => set(q('clock', b.dataset.clock))));
  panel.querySelectorAll('[data-photos]').forEach((b) => (b.onclick = () => set(q('photos', b.dataset.photos))));
  panel.querySelectorAll('[data-tint]').forEach((b) => (b.onclick = () => set('tint=' + (b.dataset.tint === '1' ? 0 : 1))));
}

/* ---------------------------------------------------------------- how long the TV was watched */
let U = null, uDay = 0;
const spent = (ms) => { const m = Math.round(ms / 60000), h = Math.floor(m / 60); return h ? h + ' h' + (m % 60 ? ' ' + m % 60 + ' min' : '') : m + ' min'; };
function usagePage() {
  if (!U) return '<div class="skel" style="height:260px;margin-top:6px"></div>';
  if (!U.allowed) return '<div class="lead"><div class="mid">See how long the TV was watched</div><p class="sub">Android keeps the time each app was on the screen. Haven needs your yes on the TV to read it, and it stays on the TV.</p></div><div class="btns"><button class="btn primary" id="uask">Ask on the TV</button></div>';
  const l = U.days, d = l[uDay] || l[l.length - 1];
  if (!d) return none('Nothing counted yet');
  const most = Math.max(36e5, ...l.map((x) => x.ms)), top = Math.max(1, ...(d.uses || []).map((x) => x.ms)), full = l.filter((x) => x.ms > 0), avg = full.length ? full.reduce((a, x) => a + x.ms, 0) / full.length : 0;
  const nameOf = (x) => { const k = dayIn(Date.now()); return x.date === k ? 'Today' : x.date === dayIn(Date.now() - 864e5) ? 'Yesterday' : new Date(x.date + 'T12:00:00').toLocaleDateString('en-GB', { weekday: 'long', day: 'numeric', month: 'long' }); };
  return '<div class="uhead"><div class="sub">' + esc(nameOf(d)) + '</div><div class="ubig">' + spent(d.ms) + '</div><div class="sub">' + [avg ? spent(avg) + ' a day this week' : '', d.own > 6e4 ? 'Haven itself ' + spent(d.own) + ', not counted' : ''].filter(Boolean).join(' · ') + '</div></div><div class="ubars">' + l.map((x, i) => '<button class="' + (x === d ? 'on' : '') + '" data-uday="' + i + '" aria-label="' + esc(nameOf(x) + ', ' + spent(x.ms)) + '"><i style="height:' +
    Math.max(3, x.ms / most * 100).toFixed(1) + '%"></i><span>' + new Date(x.date + 'T12:00:00').toLocaleDateString('en-GB', { weekday: 'narrow' }) + '</span></button>').join('') + '</div><div style="height:16px"></div>' +
    ((d.uses || []).map((x) => '<div class="item"><img class="uic" ' + iconAttr(x.pkg) + ' alt="" loading="lazy"><div class="grow"><div class="t">' + esc(x.name) + '</div><div class="ubar"><i style="width:' + Math.max(2, x.ms / top * 100).toFixed(1) + '%"></i></div></div><div class="r">' + spent(x.ms) + '</div></div>').join('') || none(d.own > 0 ? 'No app was open: only Haven was on' : 'Nothing watched that day'));
}
const iconAttr = (pkg) => (AWAY ? 'data-icon="' + esc(pkg) + '"' : 'src="/api/icon?' + auth() + '&pkg=' + encodeURIComponent(pkg) + '"');
async function usageOpen(ask) {
  const j = await busy(call('usage', ask ? 'ask=1' : '')).catch(() => null);
  if (!j || !j.ok) return toast("The TV didn't answer");
  U = j; uDay = Math.max(0, (j.days || []).length - 1);
  if (ask && !j.allowed) toast('Turn Haven on in the list on the TV, then come back here', false, 5000);
  if (page && page.id === 'usage') redrawPanel(0);
}
function usageWire(panel) {
  const a = panel.querySelector('#uask'); if (a) a.onclick = () => usageOpen(true);
  panel.querySelectorAll('[data-uday]').forEach((b) => (b.onclick = () => { uDay = +b.dataset.uday; redrawPanel(0); }));
}

/* ---------------------------------------------------------------- arranging: this Home, the TV's Home and its quick settings */
let ARR = null;
const LISTS = { home: 'this Home', apps: 'apps on the TV', rows: 'rows on the TV', tiles: 'quick settings' };
const listOf = (what) => (what === 'home' ? (() => { const p = homePlan(), n = Object.fromEntries(CARDS); return [...p.order.filter((k) => !p.hidden.includes(k)), ...p.order.filter((k) => p.hidden.includes(k))].map((k) => ({ id: k, name: n[k], away: p.hidden.includes(k) })); })() : ARR && ARR[what]);
function sorter(what) {
  const l = listOf(what), said = { home: 'Drag to move a card. The eye puts it away or brings it back.', apps: 'The order of the apps row on Home.', rows: 'The order of the rows on the Home screen.', tiles: 'The order of the tiles in quick settings.' }[what];
  if (!l) return '<div class="skel" style="height:300px;margin-top:6px"></div>';
  return '<p class="sub note" style="margin-top:4px">' + said + '</p><div class="sorter" data-list="' + what + '">' + l.map((x) => '<div class="sit' + (x.away ? ' away' : '') + '" data-id="' + esc(x.id) + '"><span class="grip" data-grip>' + ico('grip') + '</span>' +
    (what === 'apps' ? '<img class="uic" ' + iconAttr(x.id) + ' alt="" loading="lazy">' : '') + '<span class="grow ellip">' + esc(x.name) + '</span><button class="eye" aria-label="' + (x.away ? 'Bring back' : 'Put away') + '">' + ico(x.away ? 'eyeoff' : 'eye') + '</button></div>').join('') +
    '</div><div class="btns"><button class="btn" data-reset="' + what + '">' + ico('refresh') + 'As it was at first</button></div>';
}
function saveList(what, box) {
  const its = [...box.querySelectorAll('.sit')], order = its.map((x) => x.dataset.id), hidden = its.filter((x) => x.classList.contains('away')).map((x) => x.dataset.id);
  if (what === 'home') return store(CARDS_KEY, JSON.stringify({ order, hidden }));
  if (ARR) { const by = Object.fromEntries(ARR[what].map((x) => [x.id, x])); ARR[what] = order.map((id) => Object.assign({}, by[id], { away: hidden.includes(id) })); }
  clearTimeout(saveList.t);
  saveList.t = setTimeout(() => act('arrange', q('what', what) + '&' + q('order', order.join(',')) + '&' + q('hidden', hidden.join(',')), true), 500);
}
function sorterWire(panel) {
  const box = panel.querySelector('.sorter');
  const rs = panel.querySelector('[data-reset]');
  if (rs) rs.onclick = async () => { const w = rs.dataset.reset; if (w === 'home') store(CARDS_KEY, null); else { const j = await act('arrange', q('what', w) + '&reset=1', true); if (j && j.ok) ARR = j; } redrawPanel(Object.keys(LISTS).indexOf(w)); toast('Back as it was'); };
  if (!box) return;
  const what = box.dataset.list;
  box.querySelectorAll('.eye').forEach((b) => (b.onclick = () => { const it = b.closest('.sit'), away = it.classList.toggle('away'); b.innerHTML = ico(away ? 'eyeoff' : 'eye'); b.setAttribute('aria-label', away ? 'Bring back' : 'Put away'); saveList(what, box); }));
  let s = null;
  const step = () => {
    if (!s) return;
    // near the top or the foot of the page the list runs on by itself
    const p = panel.getBoundingClientRect(), v = s.y < p.top + 90 ? -8 : s.y > innerHeight - 170 ? 8 : 0;
    if (v) { const was = panel.scrollTop; panel.scrollTop += v; s.y0 -= panel.scrollTop - was; }
    const h = s.el.offsetHeight + 2; let dy = s.y - s.y0;
    for (;;) {
      const next = s.el.nextElementSibling, prev = s.el.previousElementSibling;
      if (dy > h * .55 && next) { slip(next, h); box.insertBefore(next, s.el); s.y0 += h; dy -= h; s.moved = true; }
      else if (dy < -h * .55 && prev) { slip(prev, -h); box.insertBefore(prev, s.el.nextElementSibling); s.y0 -= h; dy += h; s.moved = true; }
      else break;
    }
    s.el.style.transform = 'translateY(' + dy + 'px) scale(1.02)';
    s.raf = requestAnimationFrame(step);
  };
  const slip = (el, by) => { el.style.transition = 'none'; el.style.transform = 'translateY(' + by + 'px)'; void el.offsetWidth; el.style.transition = ''; el.style.transform = ''; if (navigator.vibrate) navigator.vibrate(5); };
  box.addEventListener('pointerdown', (e) => {
    const g = e.target.closest('[data-grip]'); if (!g) return;
    e.preventDefault();
    s = { el: g.closest('.sit'), y0: e.clientY, y: e.clientY }; s.el.classList.add('lift');
    try { box.setPointerCapture(e.pointerId); } catch (_) { }
    s.raf = requestAnimationFrame(step);
  });
  box.addEventListener('pointermove', (e) => { if (s) s.y = e.clientY; });
  const done = () => { if (!s) return; const { el, raf, moved } = s; s = null; cancelAnimationFrame(raf); el.classList.remove('lift'); el.style.transform = ''; if (moved) saveList(what, box); };
  box.addEventListener('pointerup', done); box.addEventListener('pointercancel', done);
}
async function arrangeOpen() {
  const j = await busy(call('arrange', '')).catch(() => null);
  if (!j || !j.ok) return toast("The TV didn't answer: only this Home can be arranged now");
  ARR = j;
  if (page && page.id === 'arrange') [1, 2, 3].forEach((i) => redrawPanel(i));
}

/* ---------------------------------------------------------------- every page, in groups */
const GROUPS = [['Every day', [['weather', 'sun', C.cyan], ['news', 'globe', C.crimson], ['money', 'coins', C.teal], ['shopping', 'cart', C.emerald], ['reminders', 'ring', C.violet], ['calendar', 'cal', C.cobalt], ['dates', 'bell', C.magenta], ['clocks', 'clock', C.violet], ['verse', 'book', C.mauve]]],
  ['Sport', [['bayern', 'trophy', C.red], ['cricket', 'trophy', C.emerald]]],
  ['Watch and listen', [['films', 'film', C.crimson], ['night', 'heart', C.magenta], ['youtube', 'yt', C.ytred], ['radio', 'radio', C.orange]]],
  ['The TV', [['remote', 'pad', C.cobalt], ['apps', 'grid', C.emerald], ['tvnotes', 'note', C.amber], ['photos', 'image', C.violet], ['timer', 'clock', C.orange], ['notes', 'bell', C.steel], ['usage', 'chart', C.teal], ['ac', 'power', C.cyan]]],
  ['This app', [['style', 'palette', C.magenta], ['arrange', 'sliders', C.cobalt], ['settings', 'gear', C.steel], ['search', 'search', C.graphite]]]];
function allSections() {
  return GROUPS.map(([g, l]) => '<div class="sec">' + g + '</div>' + l.filter(([id]) => PAGES[id]).map(([id, icon, c]) => {
    let parts = [];
    try { parts = PAGES[id].items().map((it) => it[0]).filter(Boolean); } catch (e) { }
    return '<div class="item tap" data-sect="' + id + '"><span class="eic tone" style="--c:' + c + '">' + ico(icon) + '</span><div class="grow"><div class="t">' + esc(cap(PAGES[id].name)) + '</div>' + (parts.length > 1 ? '<div class="s ellip">' + esc(cap(parts.join(', '))) + '</div>' : '') + '</div></div>';
  }).join('')).join('');
}
// a match being played, large: both sides' flags and scores, where it stands; a tap opens its live scorecard
function liveCard(g) {
  const side = (s) => '<div class="ckside on">' + crest(s.logo, 'flag', s.name) + '<span class="nm">' + esc(s.name) + '</span><span class="sc">' + esc(String(s.score || '').replace(/\s*\(.*$/, '') || 'yet to bat') + '</span></div>';
  return '<div class="band ckband tap" style="--c:' + C.red + ';margin-bottom:10px" data-g="' + gref(g) + '"><div class="t-k"><span class="ldot"></span>' + esc([g.league, g.detail].filter(Boolean).join(' · ')) + '</div>' +
    side(g.home) + side(g.away) + '<div class="ckst" style="font-size:16px">' + esc(g.note || g.status) + '</div></div>';
}
function cricketItem(g) {
  return '<div class="item tap" data-g="' + gref(g) + '">' + ico('trophy') + '<div class="grow"><div class="t">' + esc(g.home.name) + ' <span class="dim">' + esc(g.home.score) + '</span></div><div class="t">' + esc(g.away.name) +
    ' <span class="dim">' + esc(g.away.score) + '</span></div><div class="s">' + esc(g.league) + ' · ' + esc(g.state === 'pre' ? dayOf(g.start) + ' ' + hm(g.start) : (g.note || g.status)) + '</div></div>' + chev + '</div>';
}
const list = (gs, title, res) => (gs && gs.length ? (title ? '<div class="sec">' + title + '</div>' : '') + gs.map((g) => footItem(g, res)).join('') : '');
function table(t, full) {
  const rows = t.rows, n = rows.length, us = rows.find((r) => r.us), ur = us ? us.rank : 0;
  const keep = (r) => full || n <= 10 || r.rank <= 4 || (ur && Math.abs(r.rank - ur) <= 2) || r.rank > n - 2;
  let last = 0, html = '';
  rows.forEach((r) => {
    if (!keep(r)) return;
    if (last && r.rank > last + 1) html += '<tr class="gap"><td colspan="4">· · ·</td></tr>';
    last = r.rank;
    html += '<tr class="' + (r.us ? 'us' : '') + '"><td class="n">' + r.rank + '</td><td>' + crest(r.logo, '') + esc(r.team) + '</td><td class="g">' + esc(r.gd) + '</td><td class="p">' + r.points + '</td></tr>';
  });
  return '<div class="tblbox" data-tname="' + esc(t.name) + '"><div class="tblhead"><span class="sub">' + esc(t.name) + '</span>' + (n > 10 ? '<button class="more" data-full="' + (full ? 0 : 1) + '">' +
    (full ? 'shorter' : 'all ' + n) + '</button>' : '') + '</div><table class="tbl">' + html + '</table></div>';
}
document.addEventListener('click', (e) => {
  const b = e.target.closest('[data-full]');
  if (!b || !S) return;
  const box = b.closest('.tblbox'), name = box.dataset.tname;
  const t = [].concat((S.bayern || {}).tables || [], (S.germany || {}).tables || []).find((x) => x.name === name);
  if (t) box.outerHTML = table(t, b.dataset.full === '1');
});
function board(m) {
  if (!m.board) return '';
  const v = (x) => x == null ? '–' : n2(x);
  return '<div class="sec">The Dubai board · AED a gram</div><table class="tbl board"><tr class="hd"><td></td><td>morning</td><td>afternoon</td><td>evening</td><td>change</td></tr>' +
    m.board.map((r) => '<tr' + (r.karat === '22K' ? ' class="us"' : '') + '><td class="n">' + esc(r.karat) + '</td><td>' + v(r.morning) + '</td><td>' + v(r.afternoon) + '</td><td>' + v(r.evening) + '</td><td>' +
      (r.change == null ? '–' : (r.change >= 0 ? '▲ ' : '▼ ') + n2(Math.abs(r.change))) + '</td></tr>').join('') + '</table>';
}
function fuel(m) {
  if (!m || !m.fuel) return none('No fuel prices yet');
  return '<div class="sub">' + esc(m.fuel.month) + ' · AED a litre</div>' + m.fuel.prices.map((p) => '<div class="item"><div class="grow"><div class="t">' + esc(p.grade) + '</div></div><div class="r" style="font-weight:300;font-size:30px">' +
    n2(p.now) + '</div><div class="s" style="width:64px;text-align:right">' + (p.change == null ? '' : (p.change > 0 ? '▲ ' : p.change < 0 ? '▼ ' : '') + n2(Math.abs(p.change))) + '</div></div>').join('') +
    '<p class="sub" style="margin-top:10px">against ' + esc(m.fuel.before) + '</p>';
}
function leaders(t) {
  if (!t || !t.leaders || !t.leaders.length) return none('No top scorers yet');
  return t.leaders.map((l) => '<div class="item"><div class="grow"><div class="t">' + esc(l.name) + '</div><div class="s">' + esc(l.what) + (l.number ? ' · #' + esc(l.number) : '') + '</div></div><div class="r" style="font-weight:300;font-size:30px">' + l.value + '</div></div>').join('');
}
function teamNews(l) {
  if (!l || !l.length) return none('No news yet');
  return l.map((n) => { storyList.push(n); return '<div class="news tap" data-story="' + (storyList.length - 1) + '">' + (n.image ? '<div class="pic" style="' + bg(n.image) + '"></div>' : '') + '<div class="s">' + ago(n.at) +
    (n.by ? ' · ' + esc(n.by) : '') + '</div><div class="t">' + esc(n.title) + '</div><p class="sub" style="margin:6px 0 0">' + esc(n.text) + '</p></div>'; }).join('');
}
function scoresByLeague() {
  const g = S.games || [];
  if (!g.length) return none('No games today');
  const by = {};
  g.forEach((x) => (by[x.league] = by[x.league] || []).push(x));
  return Object.keys(by).map((l) => '<div class="sec">' + esc(l) + '</div>' + by[l].map((x) => x.sport === 'Cricket' ? cricketItem(x) : footItem(x)).join('')).join('');
}
function rankings() {
  const r = S.rankings || [];
  if (!r.length) return none('No rankings yet');
  return r.map((t) => '<div class="sec">' + esc(t.format) + ' · ' + esc(t.updated) + '</div><table class="tbl">' + t.rows.map((x) => '<tr class="' + (/Sri Lanka|India/.test(x.team) ? 'us' : '') + '"><td class="n">' + x.rank + '</td><td>' +
    crest(x.flag, '', x.team) + esc(x.team) + '</td><td class="g">' + x.rating + '</td></tr>').join('') + '</table>').join('');
}
function net() {
  const n = S.net || {}, sp = S.speed;
  return '<div class="sec">network</div><div class="grid2">' + cell('connection', esc(n.kind || '–')) + cell('network', esc(n.ssid || '–')) + cell('signal', esc(n.signal || '–')) + cell('address', esc(n.ip || '–')) +
    (n.band ? cell('band', esc(n.band) + ' GHz') : '') + (n.link ? cell('link', n.link + ' Mbps') : '') + '</div>' + (sp ? '<div class="sec">last speed test · ' + ago(sp.at) + '</div><div class="grid2">' +
    cell('download', sp.down.toFixed(1) + ' Mbps') + cell('upload', sp.up.toFixed(1) + ' Mbps') + cell('ping', Math.round(sp.ping) + ' ms') + '</div>' : '');
}
// a game: football's match centre, or cricket's scorecard; fetched from the TV as it opens (live ones again every 30 s)
function openGame(g) { if (g) open('match', 0, g); }
async function loadMatch() {
  const g = page && page.id === 'match' && page.show;
  if (!g) return;
  const j = await act(g.sport === 'Cricket' ? 'cricket' : 'match', q('id', g.id) + (g.sport === 'Cricket' ? '&' + q('league', g.leagueId || '') : ''), true);
  if (!j || !j.ok || !page || page.id !== 'match' || page.show !== g) return;
  const had = page.data;
  // the ball just bowled, when it is new since the last look: it pops in, and a four, a six or a wicket is said
  const was = had && had.balls && had.balls[had.balls.length - 1], now = j.balls && j.balls[j.balls.length - 1];
  page.freshBall = was && now && was.k !== now.k ? now.k : null;
  page.data = j;
  if (had && pivot && PAGES.match.items().length === pivot.panels().length) pivot.panels().forEach((_, i) => redrawPanel(i));
  else drawPage('');
}
const ballIco = '<svg class="mi" viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M12 7l4 3-1.5 5h-5L8 10z"/></svg>';
function momentIcon(k) {
  if (/goal|pen|own/.test(k)) return ballIco;
  if (/red/.test(k)) return '<span class="cardi red"></span>';
  if (/yellow|card/.test(k)) return '<span class="cardi"></span>';
  if (/sub/.test(k)) return '<svg class="mi" viewBox="0 0 24 24"><path d="m16 3 4 4-4 4M20 7H4M8 21l-4-4 4-4M4 17h16"/></svg>';
  return '<span class="dot"></span>';
}
function matchHead(g, d) {
  const live = g.state === 'in';
  return '<div class="mhead"><div class="t-k">' + esc(g.league) + (d && d.venue ? ' · ' + esc(d.venue) : '') + '</div><div class="crests"><div>' + crest(g.home.logo, '') + '<span>' + esc(g.home.name) + '</span></div><div class="mscore">' +
    (g.state === 'pre' ? hm(g.start) : esc(g.home.score + '–' + g.away.score)) + '</div><div>' + crest(g.away.logo, '') + '<span>' + esc(g.away.name) + '</span></div></div><div class="mstate' + (live ? ' live' : '') + '">' +
    esc(live ? 'live · ' + g.status : g.state === 'pre' ? when(g.start) : g.status) + '</div></div>';
}
function lineupList(l, logo) {
  if (!l) return none('Not named yet');
  const kind = l.kind === 'Predicted' ? 'predicted' : l.kind === 'Likely' ? 'likely' + (l.note ? ' · ' + l.note : '') : 'official';
  const p = (x) => '<div class="pl"><span class="no">' + esc(x.n) + '</span><div class="grow"><div class="t">' + esc(x.name) + (x.goals ? ' ' + ballIco.repeat(Math.min(x.goals, 4)) : '') +
    (x.card ? '<span class="cardi' + (/red/i.test(x.card) ? ' red' : '') + '"></span>' : '') + '</div><div class="s">' + esc(x.pos) + (x.out && x.min ? ' · off ' + esc(x.min) : '') + (x.in && x.min ? ' · on ' + esc(x.min) + (x.for ? ' for ' + esc(x.for) : '') : '') +
    '</div></div>' + (x.rating ? '<span class="rt" style="--r:' + rateColor(+x.rating) + '">' + esc(x.rating) + '</span>' : '') + '</div>';
  return '<div class="lhead">' + crest(logo, '') + '<div><div class="t">' + esc(l.formation || '') + '</div><div class="s">' + kind + (l.coach ? ' · ' + esc(l.coach) : '') + '</div></div></div>' +
    l.starters.map(p).join('') + (l.bench.length ? '<div class="sec">bench</div>' + l.bench.map(p).join('') : '');
}
const rateColor = (r) => r >= 8 ? '#008a00' : r >= 7 ? '#60a917' : r >= 6 ? '#f0a30a' : '#b3121b';
function formBlock(name, logo, f) {
  if (!f) return '';
  return '<div class="lhead">' + crest(logo, '') + '<div><div class="t">' + esc(name) + '</div><div class="s">' + (f.rank ? f.rank + ordinal(f.rank) + ' · ' + f.points + ' pts' : '') + (f.record ? ' · ' + esc(f.record) : '') + '</div></div></div>' +
    (f.form.length ? '<div class="formrow">' + f.form.map((x) => '<div><span class="sq ' + esc(x.r) + '">' + esc(x.r) + '</span><div class="s">' + esc(x.score) + '</div><div class="s ellip">' + esc(x.opp) + '</div></div>').join('') + '</div>' : '') +
    (f.scored ? '<div class="sub" style="margin-top:6px">scored ' + esc(f.scored) + ' · conceded ' + esc(f.conceded) + '</div>' : '') +
    (f.out.length ? '<div class="sec">out</div>' + f.out.map((o) => '<div class="item"><div class="grow"><div class="t">' + esc(o.name) + '</div><div class="s">' + esc(o.why) + '</div></div></div>').join('') : '');
}
const ordinal = (n) => (n % 100 >= 11 && n % 100 <= 13) ? 'th' : ({ 1: 'st', 2: 'nd', 3: 'rd' })[n % 10] || 'th';
/* ---------------------------------------------------------------- cricket, swipeable */
// a cricket match as panels to swipe through: live (the score, the chase, every ball of the last overs, the crease),
// each innings' card, and every over ball by ball
function cricketItems(g, d) {
  const live = (d.state || g.state) === 'in', balls = d.balls || [];
  const items = [[live ? 'live' : 'summary', () => cricketHead(g, d) + (balls.length ? '<div class="sec">' + (live ? 'ball by ball' : 'the last overs') + momentPill(balls) + '</div>' + ballStrip(balls, 5, live) : '') +
    crease(d, balls) + (d.toss || d.venue ? '<p class="sub" style="margin-top:16px">' + esc([d.toss, d.venue].filter(Boolean).join(' · ')) + '</p>' : '')]];
  const seen = {};
  (d.innings || []).forEach((i) => {
    seen[i.team] = (seen[i.team] || 0) + 1;
    const side = (d.sides || []).find((x) => x.name === i.team) || {};
    const twice = (d.innings || []).filter((x) => x.team === i.team).length > 1;
    items.push([((side.short || i.team) + (twice ? ' ' + seen[i.team] + ordinal(seen[i.team]) : '')).toLowerCase(), () => inningsCard(i)]);
  });
  if (balls.length) items.push(['overs', () => oversList(balls)]);
  return items;
}
// the band: each side's flag, name and score (the side batting bright, its overs on the score's line), where it
// stands, and the chase: what's needed, the run rates now and needed
function cricketHead(g, d) {
  const live = (d.state || g.state) === 'in';
  const side = (s) => {
    const x = (d.sides || []).find((y) => y.name === s.name) || {};
    const score = x.score || String(s.score || '').split(' (')[0];
    return '<div class="ckside' + (x.batting || !live ? ' on' : '') + '">' + crest(s.logo, 'flag', s.name) + '<span class="nm">' + esc(s.name) + '</span>' +
      (x.batting && x.overs ? '<span class="ov">' + esc(x.overs) + ' ov</span>' : '') + '<span class="sc">' + esc(score || 'yet to bat') + '</span></div>';
  };
  const rates = [d.chase, d.crr && 'CRR ' + d.crr, d.rrr && 'RRR ' + d.rrr].filter(Boolean).join(' · ');
  return '<div class="band ckband" style="--c:' + (live ? C.red : C.steel) + '"><div class="t-k">' + (live ? '<span class="ldot"></span>' : '') + esc([g.league, g.detail].filter(Boolean).join(' · ')) + '</div>' +
    side(g.home) + side(g.away) + '<div class="ckst">' + esc(d.status || g.note || g.status) + '</div>' + (rates ? '<div class="t-line" style="margin-top:4px">' + esc(rates) + '</div>' : '') + '</div>';
}
// the balls by over, newest over first: its number and runs, then its balls in the order bowled
function byOver(balls) {
  const out = [];
  balls.forEach((b) => { const o = out[out.length - 1]; if (o && o.o === b.o) o.balls.push(b); else out.push({ o: b.o, balls: [b] }); });
  return out.reverse();
}
// a ball's square ("k-four": the kinds' classes are prefixed, apart from the page's other chips and dots)
const chip = (b) => '<span class="bb k-' + esc(b.t) + (b.k === (page && page.freshBall) ? ' fresh' : '') + '">' + esc(b.c) + '</span>';
function overHead(ov, now, live) {
  const last = ov.balls[ov.balls.length - 1];
  return (ov.o === now && live ? 'this over' : ov.o + ordinal(ov.o)) + ' · <b>' + last.or + ' run' + (last.or === 1 ? '' : 's') + '</b>' + (last.ow ? ' · <b class="w">' + last.ow + ' wkt' + (last.ow === 1 ? '' : 's') + '</b>' : '');
}
function ballStrip(balls, max, live) {
  const now = balls[balls.length - 1].o;
  return '<div class="overs">' + byOver(balls).slice(0, max).map((ov) => '<div class="ov"><div class="ovh">' + overHead(ov, now, live) + '</div><div class="bbrow">' + ov.balls.map(chip).join('') + '</div></div>').join('') + '</div>';
}
// a four, a six or a wicket just now: said beside "ball by ball" as it pops in
function momentPill(balls) {
  const b = balls[balls.length - 1];
  const word = { four: 'four', six: 'six', wicket: 'wicket' }[b && b.t];
  return word && b.k === (page && page.freshBall) ? '<span class="moment k-' + esc(b.t) + '">' + word + '</span>' : '';
}
// at the crease: the two batters (runs, balls, boundaries) and the bowler of the last ball (his figures)
function crease(d, balls) {
  const inn = (d.innings || []).find((i) => i.current);
  if (!inn) return '';
  const bat = inn.batters.filter((b) => b.notOut && b.out === 'batting');
  const who = balls.length ? String(balls[balls.length - 1].line || '').split(' to ')[0].trim() : '';
  const bowler = who && inn.bowlers.find((b) => b.name === who || b.name.endsWith(' ' + who) || who.endsWith(b.name.split(' ').pop()));
  if (!bat.length && !bowler) return '';
  return '<div class="sec">at the crease</div>' + bat.map((b) => '<div class="item"><div class="grow"><div class="t">' + esc(b.name) + '</div><div class="s">' + b.balls + ' balls · ' + b.fours + ' fours · ' + b.sixes + ' sixes</div></div><div class="r ckr">' + b.runs + '*</div></div>').join('') +
    (bowler ? '<div class="item"><div class="grow"><div class="t">' + esc(bowler.name) + '</div><div class="s">bowling · ' + esc(bowler.overs) + ' overs · ' + bowler.maidens + ' maidens</div></div><div class="r ckr">' + bowler.wickets + '/' + bowler.runs + '</div></div>' : '');
}
// one innings' card: the total, the batting, the bowling
function inningsCard(i) {
  return '<div class="sec">' + esc(i.team) + ' · ' + esc(i.total) + (i.overs ? ' (' + esc(i.overs) + ' ov)' : '') + (i.current ? ' · batting' : '') + '</div>' +
    '<table class="tbl card"><tr class="hd"><td>batting</td><td>R</td><td>B</td><td>4s</td><td>6s</td></tr>' + i.batters.map((b) => '<tr' + (b.notOut && b.out === 'batting' ? ' class="us"' : '') + '><td><div>' + esc(b.name) + (b.notOut ? ' *' : '') + '</div><div class="s">' + esc(b.out) +
    '</div></td><td><b>' + b.runs + '</b></td><td>' + b.balls + '</td><td>' + b.fours + '</td><td>' + b.sixes + '</td></tr>').join('') + '</table>' +
    '<table class="tbl card"><tr class="hd"><td>bowling</td><td>O</td><td>M</td><td>R</td><td>W</td></tr>' + i.bowlers.map((b) => '<tr><td>' + esc(b.name) + '</td><td>' + esc(b.overs) + '</td><td>' + b.maidens + '</td><td>' + b.runs +
    '</td><td><b>' + b.wickets + '</b></td></tr>').join('') + '</table>';
}
// every over of the innings, newest first: its runs, then each ball, newest first, with what happened
function oversList(balls) {
  const now = balls[balls.length - 1].o;
  return byOver(balls).map((ov) => '<div class="ovh ovsep">' + overHead(ov, now, true) + '</div>' + ov.balls.slice().reverse().map((b) =>
    '<div class="bl">' + chip(b) + '<div class="grow"><div class="t">' + esc(b.l) + '</div><div class="s">' + esc(b.line) + '</div></div></div>').join('')).join('');
}
function matchItems() {
  const g = page.show, d = page.data;
  if (!d) {
    setTimeout(loadMatch, 0);
    const wait = '<div class="skel" style="height:44px;margin-top:16px"></div><div class="skel" style="height:220px;margin-top:8px"></div>';
    if (g.sport === 'Cricket') return [[g.state === 'in' ? 'live' : 'summary', () => '<div class="band" style="--c:' + C.steel + '"><div class="t-k">' + esc(g.league) + '</div><div class="mid" style="font-size:24px;margin-top:4px">' +
      esc(g.detail || g.home.name + ' v ' + g.away.name) + '</div>' + [g.home, g.away].map((s) => '<div class="cside">' + crest(s.logo, '', s.name) + '<span class="nm">' + esc(s.name) + '</span><span class="sc">' + esc(s.score || '') + '</span></div>').join('') +
      '<div class="t-line" style="margin-top:6px">' + esc(g.note || g.status) + '</div></div>' + wait]];
    return [['summary', () => matchHead(g) + wait]];
  }
  if (g.sport === 'Cricket') return cricketItems(g, d);
  const G = d.game || g;
  // in the order they happened: half time after 45 and its added minutes, 90'+2' as 92
  const at = (m) => /^HT/i.test(m.min) || m.kind === 'ht' ? 45.9 : /^FT/i.test(m.min) ? 999 : (m.min.match(/\d+/g) || [0]).reduce((x, y) => +x + +y, 0);
  const moments = d.moments.slice().sort((a, b) => at(a) - at(b));
  const items = [['summary', () => matchHead(G, d) + (moments.length ? '<div class="sec">the match</div>' + moments.map((m) => (m.kind === 'ht' || /^(HT|FT)$/i.test(m.min) ? '<div class="msep">' + (/^FT/i.test(m.min) ? 'full time' : 'half time') + '</div>' : '<div class="mom ' + (m.home ? 'h' : 'a') + '"><span class="min">' + esc(m.min) + '</span>' +
    momentIcon(m.kind) + '<div class="grow"><div class="t">' + esc(m.who) + '</div>' + (m.extra ? '<div class="s">' + esc(m.extra) + '</div>' : '') + '</div>' + crest(m.home ? G.home.logo : G.away.logo, 'mc') + '</div>')).join('') :
    (G.state === 'pre' ? none('Kick-off ' + when(G.start)) : none('Nothing yet')))]];
  if (d.stats.length) items.push(['stats', () => '<div class="shead">' + crest(G.home.logo, '') + '<span></span>' + crest(G.away.logo, '') + '</div>' + d.stats.map((x) => '<div class="stat"><div class="sl"><b>' + esc(x.home) +
    '</b><span>' + esc(x.label) + '</span><b>' + esc(x.away) + '</b></div><div class="sb"><i style="width:' + Math.round(x.share * 100) + '%;background:' + esc(d.homeTone || '#fff') + '"></i><i style="width:' + Math.round((1 - x.share) * 100) +
    '%;background:' + esc(d.awayTone || 'var(--accent)') + '"></i></div></div>').join('')]);
  if (d.homeLineup || d.awayLineup) {
    items.push([(G.home.short || G.home.name).toLowerCase(), () => lineupList(d.homeLineup, G.home.logo)]);
    items.push([(G.away.short || G.away.name).toLowerCase(), () => lineupList(d.awayLineup, G.away.logo)]);
  }
  if (d.commentary.length) items.push(['commentary', () => d.commentary.map((c) => '<div class="com"><span class="min">' + esc(c.min) + '</span><div class="grow">' + (c.kind && c.kind !== 'comment' ? '<div class="t-k" style="color:var(--dim)">' + esc(c.kind) + '</div>' : '') +
    '<div>' + esc(c.text) + '</div></div></div>').join('')]);
  items.push(['form', () => formBlock(G.home.name, G.home.logo, d.homeFacts) + '<div style="height:20px"></div>' + formBlock(G.away.name, G.away.logo, d.awayFacts) +
    (d.h2h ? '<div class="sec">head to head · since ' + d.h2h.since + '</div><div class="grid2" style="grid-template-columns:1fr 1fr 1fr">' + cell(esc(G.home.short || G.home.name) + ' won', d.h2h.wins) + cell('drawn', d.h2h.draws) +
      cell(esc(G.away.short || G.away.name) + ' won', d.h2h.losses) + '</div>' + d.h2h.meetings.map((x) => '<div class="item"><div class="grow"><div class="t">' + (x.homeAtHome ? esc(G.home.name) + ' ' + x.hg + '–' + x.ag + ' ' + esc(G.away.name) :
      esc(G.away.name) + ' ' + x.ag + '–' + x.hg + ' ' + esc(G.home.name)) + '</div><div class="s">' + esc(x.comp) + ' · ' + new Date(x.at).toLocaleDateString('en-GB', { day: 'numeric', month: 'short', year: 'numeric' }) + '</div></div></div>').join('') : '')]);
  return items;
}
// a news story in full, as the TV's reader has it
function storyPage(n) {
  if (!page.data) setTimeout(async () => { const j = await act('story', q('id', n.id), true); if (page && page.id === 'story' && page.show === n && j) { page.data = j; drawPage(''); } }, 0);
  const paras = (page.data && page.data.paras) || [];
  return (n.image ? '<div class="title-hero" style="' + bg(n.image) + '"></div>' : '<div style="height:30px"></div>') + '<div class="title-name" style="font-size:32px;line-height:1.12;margin-top:' + (n.image ? '-30px' : '0') + '">' + esc(n.title) + '</div>' +
    '<div class="sub" style="margin-top:8px">' + ago(n.at) + (n.by ? ' · ' + esc(n.by) : '') + '</div>' + (paras.length ? paras.map((p) => p.head ? '<div class="sec">' + esc(p.text) + '</div>' : '<p class="para">' + esc(p.text) + '</p>').join('') :
    '<p class="para">' + esc(n.text) + '</p>' + (page.data ? '' : '<p class="sub">getting the whole story…</p>'));
}

// the next 24 hours as a line, with the temperatures over it and the hours under it
function hoursChart(hours) {
  const h = hours.slice(0, 24).filter((_, i) => i % 2 === 0);
  if (h.length < 2) return '';
  const lo = Math.min(...h.map((x) => x.temp)), hi = Math.max(...h.map((x) => x.temp)), span = hi - lo || 1;
  const X = (i) => 10 + i * (340 / (h.length - 1)), Y = (t) => 78 - (t - lo) / span * 46;
  return '<svg class="chart" viewBox="0 0 360 120"><polyline points="' + h.map((x, i) => X(i).toFixed(1) + ',' + Y(x.temp).toFixed(1)).join(' ') + '" stroke-width="2"/>' +
    h.map((x, i) => (i % 2 === 0 ? '<text x="' + X(i) + '" y="' + (Y(x.temp) - 9) + '" text-anchor="middle">' + x.temp + '°</text><text x="' + X(i) + '" y="112" text-anchor="middle">' + esc(x.label) + '</text>' : '') +
      '<circle cx="' + X(i) + '" cy="' + Y(x.temp) + '" r="2.5" fill="currentColor" stroke="none"/>').join('') + '</svg>';
}
// this month as Windows Phone's calendar: today white, a day with something on it marked
function month() {
  const now = new Date(new Date().toLocaleString('en-US', TZ));
  const y = now.getFullYear(), m = now.getMonth(), first = new Date(y, m, 1), days = new Date(y, m + 1, 0).getDate();
  const lead = (first.getDay() + 6) % 7;
  const marked = new Set((S.calendar || []).map((e) => e.date));
  let cells = ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun'].map((d) => '<div class="h">' + d + '</div>').join('');
  for (let i = 0; i < lead; i++) cells += '<div class="x"></div>';
  for (let d = 1; d <= days; d++) {
    const iso = y + '-' + String(m + 1).padStart(2, '0') + '-' + String(d).padStart(2, '0');
    cells += '<div class="' + (d === now.getDate() ? 'today' : '') + '">' + d + (marked.has(iso) ? '<i></i>' : '') + '</div>';
  }
  return '<div class="mid" style="margin-top:4px">' + first.toLocaleDateString('en-GB', { month: 'long', year: 'numeric' }).toLowerCase() + '</div><div class="month">' + cells + '</div>';
}
// the converter: any currencies (the TV has every rate), kept on this phone; type in any of them
const CUR_KEY = 'metro-currencies';
const curList = () => { try { const l = JSON.parse(localStorage.getItem(CUR_KEY) || 'null'); return Array.isArray(l) && l.length ? l.filter((c) => /^[A-Z]{3}$/.test(c)) : ['LKR', 'INR']; } catch (e) { return ['LKR', 'INR']; } };
const curSave = (l) => { try { localStorage.setItem(CUR_KEY, JSON.stringify(l)); } catch (e) { } };
let curBase = 'AED', curAmt = 1000;
const curName = (c) => { try { return new Intl.DisplayNames(['en'], { type: 'currency' }).of(c); } catch (e) { return c; } };
const rateOf = (c) => { const m = S.money || {}; const r = c === 'AED' ? 1 : c === 'LKR' ? m.lkr : c === 'INR' ? m.inr : (m.rates || {})[c]; return isFinite(+r) && +r > 0 ? +r : 0; };
const fmtCur = (v) => { v = num(v); return v >= 100 ? n0(v) : v >= 1 ? n2(v) : v.toLocaleString('en-GB', { maximumSignificantDigits: 4 }); };
const isCur = (c) => /^[A-Z]{3}$/.test(c);
function converter() {
  const m = S.money;
  if (!m) return none('No rates yet');
  return '<div class="sec">amount</div><div class="row convin"><button class="curbtn" id="curbase">' + curBase + '</button><input id="aed" inputmode="decimal" value="' + curAmt + '"></div>' +
    '<div id="conv"></div><button class="btn" id="curadd" style="margin-top:14px">' + ico('plus') + 'add a currency</button>' +
    '<div id="curpick" hidden><div class="row" style="margin-top:12px"><input id="curfind" placeholder="find a currency or a country" autocomplete="off" autocapitalize="off"></div><div id="curall"></div></div>' +
    (m.gold ? '<div class="sec">gold · grams of 22K</div><div class="row"><input id="grams" inputmode="decimal" value="8"></div><div class="grid2" id="goldconv"></div>' : '') +
    '<p class="sub" style="margin-top:14px">At today\'s market rates. Tap a currency to type in it.</p>';
}
function convWire(panel) {
  const a = panel.querySelector('#aed'), g = panel.querySelector('#grams'), m = S.money;
  if (!a) return;
  const draw = () => {
    curAmt = parseFloat(a.value.replace(/,/g, '')) || 0;
    const aed = curAmt / (rateOf(curBase) || 1);
    const codes = ['AED'].concat(curList()).filter((c, i, l) => c !== curBase && l.indexOf(c) === i && rateOf(c));
    panel.querySelector('#conv').innerHTML = codes.map((c) => '<div class="crow" data-cur="' + c + '"><div class="grow"><div class="t">' + c + '</div><div class="s ellip">' + esc(curName(c)) + '</div></div><div class="cval">' +
      fmtCur(aed * rateOf(c)) + '</div>' + (c === 'AED' ? '<span class="rm"></span>' : '<button class="rm" data-currm="' + c + '" aria-label="Remove">' + ico('close') + '</button>') + '</div>').join('');
    panel.querySelectorAll('[data-cur]').forEach((r) => (r.onclick = (e) => {
      if (e.target.closest('[data-currm]')) { curSave(curList().filter((x) => x !== r.dataset.cur)); return draw(); }
      const v = aed * rateOf(r.dataset.cur);
      curBase = r.dataset.cur; curAmt = +(v >= 100 ? v.toFixed(0) : v.toFixed(2));
      a.value = curAmt; panel.querySelector('#curbase').textContent = curBase;
      draw();
    }));
    if (g && m.gold) { const x = parseFloat(g.value) || 0; panel.querySelector('#goldconv').innerHTML = cell('22K · AED', n0(x * m.gold.k22)) + cell('24K · AED', n0(x * m.gold.k24)); }
  };
  panel.querySelector('#curbase').onclick = () => { if (curBase === 'AED') return; const v = curAmt / (rateOf(curBase) || 1); curBase = 'AED'; curAmt = +v.toFixed(2); a.value = curAmt; panel.querySelector('#curbase').textContent = 'AED'; draw(); };
  const pick = panel.querySelector('#curpick'), find = panel.querySelector('#curfind'), all = panel.querySelector('#curall');
  const list = () => {
    const w = find.value.trim().toLowerCase(), have = curList();
    const codes = Object.keys(m.rates || {}).filter((c) => isCur(c) && c !== 'AED' && !have.includes(c) && rateOf(c)).map((c) => [c, curName(c)])
      .filter(([c, n]) => !w || c.toLowerCase().includes(w) || n.toLowerCase().includes(w)).sort((x, y) => x[1].localeCompare(y[1])).slice(0, 60);
    all.innerHTML = codes.map(([c, n]) => '<div class="item tap" data-curadd="' + c + '"><span class="eic" style="font-size:13px;font-weight:600">' + c + '</span><div class="grow"><div class="t">' + esc(n) + '</div><div class="s">1 AED = ' +
      fmtCur(m.rates[c]) + ' ' + c + '</div></div></div>').join('') || none(m.rates ? 'No currency by that name' : 'The rates come with the TV\'s next answer');
    all.querySelectorAll('[data-curadd]').forEach((el) => (el.onclick = () => { curSave(curList().concat([el.dataset.curadd])); pick.hidden = true; find.value = ''; toast(el.dataset.curadd + ' added'); draw(); }));
  };
  panel.querySelector('#curadd').onclick = () => { pick.hidden = !pick.hidden; if (!pick.hidden) { list(); find.focus(); } };
  find.oninput = list;
  a.oninput = draw; if (g) g.oninput = draw; draw();
}
const agoShort = (ms) => { if (!ms) return ''; const m = Math.max(0, Math.round((Date.now() - ms) / 60000)); return m < 1 ? 'just now' : m < 60 ? m + ' min ago' : m < 1440 ? Math.round(m / 60) + ' h ago' : Math.round(m / 1440) + ' d ago'; };
const storyAgo = (n) => (n.published ? agoShort(n.published) : n.ago ? n.ago + ' ago' : '');
const newsList = (l) => l.map((n) => '<div class="news">' + (n.image ? '<div class="pic" style="' + bg(n.image) + '"></div>' : '') + '<div class="s">' + esc(n.source) +
  (storyAgo(n) ? ' · ' + esc(storyAgo(n)) : '') +
  '</div><div class="t">' + esc(n.title) + '</div><div class="sum">' + esc(n.summary) + '</div></div>').join('') || none('No stories here yet');
function newsBy(cat) { return newsList((S.news || []).filter((n) => !cat || (n.cat || '').toLowerCase() === cat)); }
function newsItems() {
  const secs = (feeds && feeds.sections) || [];
  if (secs.length) return [['top stories', () => newsBy(null)]].concat(secs.map((s) => [s.name.toLowerCase(), () => newsList(s.stories)]));
  const cats = [...new Set((S.news || []).map((n) => (n.cat || '').toLowerCase()).filter(Boolean))];
  return [['top stories', () => newsBy(null)]].concat(cats.map((c) => [c, () => newsBy(c)]));
}

/* ---------------------------------------------------------------- the news and the money from Haven's feeds job */
// A GitHub job reads the papers and the rates every 20 minutes (as the TV does) and publishes them with the page as
// feeds.json: the news page's sections always come from it; with the TV off, the top stories and the money too.
let feeds = null, feedsAt = 0;
async function getFeeds() {
  if (Date.now() - feedsAt < 600000) return false;
  feedsAt = Date.now();
  try {
    const r = await fetch((AWAY ? '' : 'https://thuva06.github.io/metro/') + 'feeds.json', { cache: 'no-store' });
    if (!r.ok) return false;
    const j = clean(await r.json());
    if (!j || !j.at || (feeds && j.at <= feeds.at)) return false;
    feeds = j;
    return true;
  } catch (e) { return false; }
}
function feedsIn() {
  if (!feeds || !S || !AWAY || Date.now() - seen < 300000) return false;
  let changed = false;
  if (feeds.news && feeds.news.length) { S.news = feeds.news; changed = true; }
  if (feeds.money && feeds.money.lkr) { S.money = Object.assign({}, S.money, feeds.money, { gold: feeds.money.gold || (S.money || {}).gold, board: feeds.money.board || (S.money || {}).board, fuel: feeds.money.fuel || (S.money || {}).fuel }); changed = true; }
  return changed;
}

/* ---------------------------------------------------------------- the weather: the cities, then a city in full */
const allCities = () => [].concat(S.weather ? [Object.assign({ main: true }, S.weather)] : [], S.cities || []);
const cityOf = (i) => allCities()[+i || 0];
// a card's sky: day or night, clear, cloudy or wet
function skyTone(sky, day) {
  if (/Rain|Showers|Storm|Drizzle/.test(sky)) return day ? 'linear-gradient(160deg,#4b6274,#1d2b36)' : 'linear-gradient(160deg,#22303b,#0b1117)';
  if (/Cloudy|Fog/.test(sky)) return day ? 'linear-gradient(160deg,#6f8696,#33434f)' : 'linear-gradient(160deg,#2b3640,#10161b)';
  if (/Partly/.test(sky)) return day ? 'linear-gradient(160deg,#3a8fd6,#1f4f86)' : 'linear-gradient(160deg,#18294a,#070d1a)';
  return day ? 'linear-gradient(160deg,#2f9cf0,#0f5aa8)' : 'linear-gradient(160deg,#142650,#050a17)';
}
const localTime = (c) => (c.main ? hm(Date.now()) : c.time || '');
function cityCards() {
  const l = allCities();
  if (!l.length) return none('No weather yet');
  return '<div class="cities">' + l.map((c, i) => '<div class="ccard tap" data-city="' + i + '" style="background:' + skyTone(c.sky, c.day) + '"><div class="ctop"><div><div class="cname">' + esc(c.city) +
    '</div><div class="cmeta">' + esc([localTime(c), c.country || 'United Arab Emirates'].filter(Boolean).join(' · ')) + '</div></div><div class="ctemp">' + c.temp + '°</div></div>' +
    '<div class="cmid">' + ico(skyIcon(c.sky, c.day), 30) + '<span>' + esc(String(c.condition || '').toLowerCase()) + '</span><span class="chl">' + c.high + '° / ' + c.low + '°</span></div>' +
    '<div class="chours">' + (c.hours || []).slice(1, 7).map((h) => '<div><span>' + esc(h.label) + '</span>' + ico(skyIcon(h.sky, h.day), 20) + '<b>' + h.temp + '°</b></div>').join('') + '</div></div>').join('') + '</div>' +
    '<p class="sub" style="margin-top:12px">Tap a city for its hours, its week and the details.</p>';
}
function cityNow(c) {
  return '<div class="ccard full" style="background:' + skyTone(c.sky, c.day) + '"><div class="ctop"><div><div class="cname">' + esc(c.city) + '</div><div class="cmeta">' + esc(localTime(c)) + ' there</div></div></div>' +
    '<div class="cnow"><div class="ctemp">' + c.temp + '°</div><div>' + ico(skyIcon(c.sky, c.day), 54) + '<div class="ccond">' + esc(String(c.condition || '').toLowerCase()) + '</div></div></div>' +
    '<div class="cmeta" style="margin-top:6px">Feels like ' + c.feels + '° · ' + c.high + '° / ' + c.low + '°' + (c.humidity != null ? ' · humidity ' + c.humidity + '%' : '') + '</div></div>' +
    hoursChart(c.hours || []) + cityWeek(c, 3) + (c.at ? '<p class="sub" style="margin-top:12px">updated ' + ago(c.at) + '</p>' : '');
}
const cityHours = (c) => (c.hours || []).map((h) => '<div class="item">' + ico(skyIcon(h.sky, h.day)) + '<div class="grow"><div class="t">' + esc(h.label) + '</div>' +
  (h.rain ? '<div class="s">rain ' + h.rain + '%</div>' : '') + '</div><div class="r" style="font-weight:300;font-size:28px">' + h.temp + '°</div></div>').join('') || none('No forecast yet');
function cityWeek(c, only) {
  const days = (c.days || []).slice(0, only || 7);
  if (!days.length) return only ? '' : none('No forecast yet');
  const lo = Math.min(...days.map((d) => d.low)), hi = Math.max(...days.map((d) => d.high)), span = hi - lo || 1;
  return (only ? '<div class="sec">the next days</div>' : '') + days.map((d, i) => '<div class="item">' + ico(skyIcon(d.sky, true)) + '<div class="grow"><div class="t">' + (i === 0 && !only ? esc(d.day) : esc(d.day)) +
    (d.date ? ' <span class="s" style="display:inline">' + esc(d.date) + '</span>' : '') + '</div><div class="s">' + esc(d.condition || '') + (d.rain ? (d.condition ? ' · ' : '') + 'rain ' + d.rain + '%' : '') + '</div></div>' +
    '<div class="range"><span>' + d.low + '°</span><i><b style="left:' + ((d.low - lo) / span * 100).toFixed(0) + '%;right:' + ((hi - d.high) / span * 100).toFixed(0) + '%"></b></i><span>' + d.high + '°</span></div></div>').join('');
}
function cityDetails(c) {
  const cells = [['humidity', c.humidity != null && c.humidity + '%'], ['wind', c.wind != null && c.wind + ' km/h ' + esc(c.windFrom || '')], ['feels like', c.feels != null && c.feels + '°'],
    ['UV index', c.uv], ['air', c.aqi != null && c.aqi + ' <span style="font-size:14px">' + esc(c.aqiLabel || '') + '</span>'], ['PM2.5', c.pm25 != null && c.pm25 + ' µg'],
    ['sunrise', c.sunrise && esc(c.sunrise)], ['sunset', c.sunset && esc(c.sunset)], ['visibility', c.visibility != null && c.visibility + ' km'],
    ['pressure', c.pressure && c.pressure + ' hPa'], ['cloud', c.cloud != null && c.cloud + '%']].filter((x) => x[1] !== undefined && x[1] !== false && x[1] !== null && x[1] !== '');
  return '<div class="grid2">' + cells.map((x) => cell(x[0], x[1])).join('') + '</div>' + (c.main ? '' : '<p class="sub" style="margin-top:12px">The air, the sun and the rest are kept for Dubai.</p>');
}
document.addEventListener('click', (e) => { const c = e.target.closest('[data-city]'); if (c) open('city', 0, +c.dataset.city); });

/* ---------------------------------------------------------------- the pages */
const PAGES = {
  weather: { name: 'weather', items: () => [['cities', cityCards]] },
  // one city in full: swipe between now, the hours, the week and the details
  city: { get name() { const c = cityOf(page && page.show); return c ? c.city.toLowerCase() : 'weather'; }, items: () => { const c = cityOf(page.show); if (!c) return [['', () => none('No weather yet')]];
    return [['now', () => cityNow(c)], ['hourly', () => cityHours(c)], ['week', () => cityWeek(c)], ['details', () => cityDetails(c)]]; } },
  bayern: { name: 'bayern', items: () => [
    ['next', () => S.bayern ? matchBlock(S.bayern.live || S.bayern.next, C.red) + list(S.bayern.fixtures.slice(S.bayern.live ? 0 : 1), 'coming up') : none('No matches yet')],
    ['results', () => S.bayern ? list(S.bayern.results, null, true) : none('No results yet')],
    ['tables', () => S.bayern && S.bayern.tables && S.bayern.tables.length ? S.bayern.tables.map((t, i) => (i ? '<div style="height:18px"></div>' : '') + table(t)).join('') : none('No table yet')],
    ['scorers', () => leaders(S.bayern)],
    ['news', () => teamNews((S.teamNews || {}).bayern)],
    ['germany', () => S.germany ? matchBlock(S.germany.live || S.germany.next, C.graphite) + list(S.germany.fixtures, 'coming up') + list(S.germany.results, 'results', true) +
      (S.germany.tables || []).map((t) => '<div style="height:18px"></div>' + table(t)).join('') : none('No Germany matches yet')],
    ['germany news', () => teamNews((S.teamNews || {}).germany)],
  ] },
  all: { name: 'everything', items: () => [['sections', allSections]] },
  night: { name: 'film night', items: () => (N && N.on && N.people.some((p) => p.you) ? [['swipe', nightPage], ['matches' + (N.matches.length ? ' · ' + N.matches.length : ''), nightMatches]] : [['', nightPage]]) },
  shopping: { name: 'shopping list', items: () => [['', shopPage]] },
  reminders: { name: 'reminders', items: () => [['', remPage]] },
  tvnotes: { name: 'notes on the TV', items: () => [['', memosPage]] },
  style: { name: 'wallpaper and style', items: () => [['', stylePage]] },
  usage: { name: 'screen time', items: () => [['', usagePage]] },
  arrange: { name: 'arrange', items: () => Object.keys(LISTS).map((k) => [LISTS[k], () => sorter(k)]) },
  cricket: { name: 'cricket', items: () => [
    ['matches', () => { const g = S.cricket || []; if (!g.length) return none('No Sri Lanka or India matches in the next days');
      const live = g.filter(inPlay);
      const groups = [['stumps and breaks', g.filter((x) => x.state === 'in' && !inPlay(x))], ['coming up', g.filter((x) => x.state === 'pre')], ['results', g.filter((x) => x.state === 'post').reverse()]];
      return (live.length ? '<div class="sec">live</div>' + live.map(liveCard).join('') : '') +
        groups.map(([t, x]) => x.length ? '<div class="sec">' + t + '</div>' + x.map(cricketItem).join('') : '').join(''); }],
    ['scores', scoresByLeague],
    ['rankings', rankings],
  ] },
  money: { name: 'money', items: () => [
    ['rupees', () => { const m = S.money; if (!m) return none('No rates yet');
      return rate('Sri Lanka', m.lkr, m.lkrWeekAgo, 'LKR') + spark(m.lkrMonth) + rate('India', m.inr, m.inrWeekAgo, 'INR') + spark(m.inrMonth); }],
    ['gold', () => { const g = S.money && S.money.gold; if (!g) return none('No gold rate yet');
      return '<div class="sub">Dubai · ' + esc(g.session) + ' · a gram</div><div class="big" style="font-size:78px;margin-top:6px">' + n2(g.k22) + '</div><div class="sub">22K in dirhams</div><div class="grid2">' +
        cell('24K', n2(g.k24)) + cell('21K', n2(g.k21)) + cell('18K', n2(g.k18)) + cell('a poun of 22K', n0(g.poun)) + '</div>' + board(S.money) + '<div class="sec">24K over the month</div>' + spark(g.month); }],
    ['convert', converter],
    ['fuel', () => fuel(S.money)],
  ] },
  news: { name: 'news', items: newsItems },
  calendar: { name: 'calendar', items: () => [
    ['month', month],
    ['coming up', () => (S.calendar || []).map((e) => '<div class="item"><div style="width:52px;text-align:center;flex:none"><div style="font-weight:300;font-size:32px;line-height:1">' +
      +e.date.slice(8) + '</div><div class="s">' + new Date(e.date + 'T12:00:00').toLocaleDateString('en-GB', { month: 'short' }).toLowerCase() + '</div></div><div class="grow"><div class="t">' + esc(e.name) + '</div><div class="s">' +
      esc(e.when) + (e.start ? ' · ' + hm(e.start) : '') + (e.detail ? ' · ' + esc(e.detail) : '') + '</div></div></div>').join('') || none('Nothing in the next six weeks')],
  ] },
  dates: { name: 'dates', items: () => [
    ['coming up', () => '<div id="dlist"><div class="sub">asking the TV…</div></div>'],
    ['add', datesForm],
  ] },
  clocks: { name: 'clocks', items: () => [['world', () => (S.clocks || []).map((x) => '<div class="item"><div class="grow"><div class="t">' + esc(x.city) + '</div><div class="s">' + esc(x.day) +
    (x.city === 'Colombo' || x.city === 'Mumbai' ? ' · ' + (x.awake ? 'awake: a good time to call' : 'asleep') : '') + '</div></div><div class="r" style="font-weight:300;font-size:44px">' + x.time + '</div></div>').join('')]] },
  verse: { name: 'verse', items: () => [['today', () => S.verse ? '<div class="verse">“' + esc(S.verse.text) + '”</div><div class="sub" style="margin:14px 4px 0">' + esc(S.verse.ref) + ' · ' + esc(S.verse.version) + '</div>' : none('No verse yet')]] },
  notes: { name: 'notifications', items: () => [
    ['notifications', () => (S.notes || []).map((n) => '<div class="item">' + ico('bell') + '<div class="grow"><div class="s" style="text-transform:uppercase;letter-spacing:.08em;font-weight:600">' + esc(n.app) + ' · ' + hm(n.time) +
      '</div><div class="t">' + esc(n.title) + '</div><div class="s">' + esc(n.text) + '</div></div></div>').join('') || none("You're all caught up")],
    ['playing', () => S.playing ? '<div class="mid" style="margin-top:8px">' + esc(S.playing.title) + '</div><div class="sub">' + esc(S.playing.artist) + ' · ' + esc(S.playing.app) + '</div>' +
      '<div class="keys" style="margin-top:18px">' + keyBtn('rew', 'back') + keyBtn('play', 'play') + keyBtn('ff', 'forward') + keyBtn('mute', 'mute') + '</div>' : none('Nothing playing')],
  ] },
  films: { name: 'films', items: () => [
    ['search', () => '<div class="row" style="margin-top:4px"><input id="find" placeholder="Any film or series" enterkeyhint="search" autocomplete="off"><button class="go" id="findgo">' + ico('search') + '</button></div>' +
      '<p class="sub" id="findnote" style="margin-top:10px">Everything on JustWatch: where it streams in the UAE, or the VPN location that gets it.</p><div id="found">' + popular() + '</div>'],
    ['for you', () => (films().picks || []).length ? '<p class="sub" style="margin:4px 4px 16px">The TV learns from what you like, keep and play. Open a title to say what you think of it.</p><div class="gwide">' + films().picks.map(wideCard).join('') + '</div>' : none('Open a film or series and say what you think of it: the TV then picks more like it')],
    ['my list', () => (films().mine || []).length ? filmsGrid(films().mine) : none('Open a title and tap My list to keep it here and on the TV')],
    ['trending', () => filmsWide(films().trending)],
    ['netflix', () => filmsRanked(films().netflix)],
    ['prime video', () => filmsRanked(films().prime)],
    ['new', () => filmsGrid(films().fresh)],
    ['series', () => filmsRanked(films().netflixShows)],
    ['indian', () => filmsGrid(films().indian)],
    ['highly rated', () => filmsGrid(films().rated)],
  ] },
  radio: { name: 'radio', items: () => {
    const r = S.radio || { rows: [] };
    const st = (s, c) => '<div class="item tap" data-radio="' + esc(s.id) + '">' + (s.logo ? '<img class="logo" src="' + esc(s.logo) + '" alt="" loading="lazy">' : (/^snd\./.test(s.id) ? '<div class="mono" style="--c:' + c + '">' + ico(SND[s.id.slice(4)] || 'waves') + '</div>' : '<div class="mono" style="--c:' + c + '">' + esc(mono(s.name)) + '</div>')) +
      '<div class="grow"><div class="t">' + esc(s.name) + '</div><div class="s">' + esc(s.line) + '</div></div>' + (r.on === s.id ? '<div class="r" style="color:var(--accent)">' + ico('music') + '</div>' : '') + '</div>';
    const snd = S.sounds || [];
    return [['on now', () => r.on ? '<div class="onair' + (r.playing ? ' live' : '') + '"><i class="shape">' + ico(/^snd\./.test(r.on) ? SND[r.on.slice(4)] || 'waves' : 'radio') + '</i><div class="mid">' + esc(r.name) +
      '</div><div class="sub">' + esc(r.song || (r.playing ? 'On the TV now' : r.tuning ? 'Tuning in' : 'Paused')) + '</div></div><div class="btns"><button class="btn primary" data-radio-do="toggle">' + ico(r.playing ? 'stop' : 'play') + (r.playing ? 'Pause' : 'Play') +
      '</button><button class="btn" data-radio-do="stop">' + ico('power') + 'Off</button></div>' : (snd.length ? '<div class="sec">Calm sounds</div><div class="quick">' + snd.map((x) => pill(SND[x.id.slice(4)] || 'waves', x.name, x.line, 'data-radio="' + esc(x.id) + '"')).join('') + '</div>' : '') +
      (r.rows[0] ? '<div class="sec">Stations</div>' + r.rows[0].stations.slice(0, 5).map((s) => st(s, r.rows[0].color)).join('') : none('Pick a station: it plays on the TV'))],
      ['sounds', () => snd.length ? '<p class="sub note" style="margin-top:4px">They play on the TV, round and round, until you turn them off.</p>' + snd.map((x) => st(x, C.cobalt)).join('') : none('The TV did not send its sounds')],
      ['youtube music', ytmPage]]
      .concat(r.rows.map((row) => [row.title.toLowerCase(), () => row.stations.map((s) => st(s, row.color)).join('')]));
  } },
  youtube: { name: 'youtube', items: () => [['latest', () => (S.videos || []).map((v) => '<div class="item tap" data-video="' + esc(v.id) + '"><img class="thumb" style="width:120px;height:68px" src="' + esc(v.pic) + '" alt="" loading="lazy"><div class="grow"><div class="t" style="font-size:16px;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden">' +
    esc(v.title) + '</div><div class="s ellip">' + esc(v.channel) + ' · ' + ago(v.at) + '</div></div></div>').join('') || none('No videos yet: add channels on the TV')]] },
  settings: { name: 'settings', items: () => {
    const st = S.settings || {};
    const tog = (k, t, s, on) => '<div class="toggle" data-set="' + k + '" data-on="' + (on ? 1 : 0) + '"><div><div class="t">' + t + '</div><div class="s">' + s + '</div></div><div class="switch' + (on ? ' on' : '') + '"></div></div>';
    const way = (id, icon, c, t, l) => '<div class="item tap" data-sect="' + id + '"><span class="eic tone" style="--c:' + c + '">' + ico(icon) + '</span><div class="grow"><div class="t">' + t + '</div><div class="s">' + l + '</div></div></div>';
    return [['haven', () => way('style', 'palette', C.magenta, 'Wallpaper and style', 'Light or dark, the colour, the screensaver\'s clock and pictures') + way('arrange', 'sliders', C.cobalt, 'Arrange', 'This Home, the TV\'s apps and rows, quick settings') + '<div class="sec">On the TV</div>' +
      tog('alerts', 'match alerts', 'kick-off, goals and full time over any app; the score box', st.alerts) + tog('gold', 'gold alerts', 'each new Dubai gold rate over any app', st.gold) +
      tog('night', 'night mode', 'softer and calmer from 23:00 to 06:00', st.night)],
    ['this TV', () => net() + '<div class="sec">the TV</div><div class="grid3">' + tileBtn('sleep', '', 'moonstar', 'TV sleep', '30 · 60 · 90 min', C.graphite) + tileBtn('quick', '', 'sliders', 'quick settings', 'on the TV', C.graphite) +
      tileBtn('open', 'what=Briefing', 'sun', 'briefing', 'on the TV', C.graphite) + '</div><div class="sec">this phone</div><p class="sub">Haven ' + esc(S.version || '') + ' on the TV · ' +
      (AWAY ? 'the app comes from ' + esc(location.host) + ', everything else from the TV, sealed, through the relay' : 'the app comes from the TV at ' + esc(location.host)) + '. With the TV off it shows what it said last.</p>'],
    ['anywhere', () => anywhere()]];
  } },
  remote: { name: 'remote', items: () => [
    ['remote', () => tvPower() + '<div class="touch" id="touch">Swipe to move, tap for OK</div><div class="pad">' +
      '<button class="blank"></button>' + padBtn('up') + '<button class="blank"></button>' + padBtn('left') + '<button class="ok" data-k="ok">OK</button>' + padBtn('right') +
      '<button class="blank"></button>' + padBtn('down') + '<button class="blank"></button></div><div class="keys">' +
      keyBtn('back', 'back') + keyBtn('home', 'home') + '<button data-quick>' + ico('sliders') + 'Quick</button>' + keyBtn('play', 'play') +
      keyBtn('voldown', 'vol −') + keyBtn('mute', 'mute') + keyBtn('volup', 'vol +') + keyBtn('ff', 'forward') + '</div>'],
    ['inputs', () => '<div class="grid3">' + tileBtn('input', 'port=1', 'hdmi', 'Streamer', 'HDMI 1', C.navy) + tileBtn('input', 'port=2', 'hdmi', 'mini PC', 'HDMI 2', C.navy) +
      tileBtn('input', 'port=3', 'hdmi', 'HDMI 3', 'Poseidon', C.navy) + tileBtn('sleep', '', 'moonstar', 'TV sleep', '30 · 60 · 90', C.graphite) + tileBtn('quick', '', 'sliders', 'quick settings', 'on the TV', C.graphite) +
      tileBtn('ac', '', 'power', 'air con', 'press', C.steel) + '</div>'],
    ['send', () => field('search', 'Search on the TV', 'A film, a series or an app', 'q', 'search') + field('youtube', 'Play a YouTube link', 'Paste it here', 'url', 'yt') +
      field('alert', 'Show a message', 'Over whatever is on', 'text', 'chat') + field('type', 'Type on the TV', 'Into the box that is open', 'text', 'keyboard')],
  ] },
  apps: { name: 'apps', items: () => [['on the tv', () => '<div class="apps">' + (S.apps || []).map((a) => '<div class="app" data-launch="' + esc(a.pkg) + '"><img ' + (AWAY ? 'data-icon="' + esc(a.pkg) + '"' : 'src="/api/icon?' + auth() + '&pkg=' +
    encodeURIComponent(a.pkg) + '"') + ' alt="" loading="lazy"><span>' + esc(a.label) + '</span></div>').join('') + '</div>' || none('No apps')]] },
  search: { name: 'search', items: () => [['everything', searchPage]] },
  timer: { name: 'timer', items: () => [['timer', () => { const t = S.timer || {};
    const left = t.phase === 'Running' ? Math.max(0, t.left - (Date.now() - seen)) : t.left || 0;
    const mm = Math.floor(left / 60000), ss = Math.floor(left / 1000) % 60;
    return '<div class="big" id="tleft" data-end="' + (t.phase === 'Running' ? seen + t.left : 0) + '">' + mm + ':' + String(ss).padStart(2, '0') + '</div><div class="sub">' + esc((t.phase || 'Ready').toLowerCase()) + ' · on the TV</div>' +
      '<div class="btns"><button class="btn primary" data-timer="do=toggle">' + ico(t.phase === 'Running' ? 'stop' : 'play') + (t.phase === 'Running' ? 'Pause' : 'Start') + '</button><button class="btn" data-timer="do=reset">' + ico('refresh') + 'Reset</button></div>' +
      '<div class="sec">start one</div><div class="grid3">' + [1, 5, 10, 15, 20, 30, 45, 60, 90].map((m) => '<div class="tilebtn" style="--c:var(--high);min-height:74px" data-timer="min=' + m + '"><div class="mid" style="font-size:28px">' + m + '</div><div class="s">min</div></div>').join('') + '</div>'; }]] },
  photos: { name: 'photos', items: () => [['send', () => '<div class="tilebtn" style="--c:' + C.magenta + ';min-height:190px;margin-top:4px" id="pick">' + ico('image') +
    '<div><div class="mid">choose photos</div><div class="s">they show full screen on the TV; Left and Right there go through them</div></div></div>' +
    '<div class="toggle" id="keep" style="margin-top:10px" data-on="' + (keepOn() ? 1 : 0) + '"><div><div class="t">also on the screensaver</div><div class="s">they take turns with the photos of Dubai</div></div><div class="switch' + (keepOn() ? ' on' : '') + '"></div></div>' +
    '<input type="file" id="files" accept="image/*" multiple hidden><div id="sendlog" class="sub" style="margin-top:14px"></div>']] },
  ac: { name: 'air con', items: () => [
    ['press', () => '<div class="tilebtn" style="--c:' + C.steel + ';min-height:190px;margin-top:4px" data-act="ac">' + ico('power') + '<div><div class="mid">press</div><div class="s">' +
      'turns the AC on or off</div></div></div><p class="sub" style="margin-top:14px">One press turns it on or off: nothing can see which it is.</p>'],
    ['schedules', () => '<div id="sched" class="sub">asking the hub…</div><div id="slist"></div><div class="row"><input id="at" type="time" value="23:30"><select id="days">' +
      '<option value="127">Every day</option><option value="31">Weekdays</option><option value="96">Weekends</option></select><button class="go" id="add">Add</button></div>' +
      '<p class="sub" style="margin-top:12px">The hub presses at these times by itself, with the TV off too.</p>'],
  ] },
  title: { name: '', items: () => [['', () => titlePage(page.show)]] },
  match: { name: 'match', items: matchItems },
  story: { name: '', items: () => [['', () => storyPage(page.show)]] },
};

/* a film or series: its picture, what it is, where it streams, and the TV one press away */
function titlePage(t) {
  const len = t.runtime ? (t.runtime >= 60 ? Math.floor(t.runtime / 60) + ' h ' + (t.runtime % 60) + ' min' : t.runtime + ' min') : '';
  const meta = [t.year, t.kind, len, num(t.imdb) ? '★ ' + num(t.imdb).toFixed(1) : ''].filter(Boolean);
  setTimeout(() => where(t), 0);
  return '<div class="title-hero" style="' + bg(t.backdrop || t.wide) + '"></div><div class="title-name">' + esc(t.title) + '</div><div class="chips">' + meta.map((m) => '<span>' + esc(m) + '</span>').join('<span>·</span>') +
    (t.age ? '<span class="b">' + esc(t.age) + '</span>' : '') + (t.badges || []).map((b) => '<span class="b">' + esc(b) + '</span>').join('') + svcTag(t) + '</div>' +
    '<p class="sub" style="color:var(--text);font-size:17px;margin-top:14px">' + esc(t.synopsis || 'No synopsis yet.') + '</p>' +
    (t.cast && t.cast.length ? '<p class="sub">with ' + esc(t.cast.join(', ')) + '</p>' : '') + '<div id="where"></div><div class="btns">' +
    (t.svc ? '<button class="btn primary" data-play>' + ico('play') + 'Play on ' + esc(t.svc) + '</button>' : '') + '<button class="btn" data-show>' + ico('tv') + 'Show on TV</button>' +
    (t.trailer ? '<button class="btn" data-trailer>' + ico('yt') + 'Trailer on TV</button>' : '') + (films().mine ? '<button class="btn" data-mine>' + ico(onList(t) ? 'check' : 'plus') + 'My list</button>' : '') + '</div>' +
    // (a TV with an older Haven doesn't know what to do with an opinion: it isn't asked for one)
    (films().picks ? '<div class="sec">What did you think?</div><div class="seg say">' + SAYS.map(([k, icon, name]) => '<button data-say="' + k + '"' + (t.said === k ? ' class="on"' : '') + '>' + ico(icon) + name + '</button>').join('') + '</div>' : '');
}
const SAYS = [['liked', 'thumbup', 'Liked it'], ['seen', 'eye', 'Seen it'], ['not', 'thumbdown', 'Not for us']];
const onList = (t) => (films().mine || []).some((x) => x.id === t.id);
// what was said stands on the page at once, and in every list this title is in
async function sayOf(panel, t, k) {
  const j = await act('taste', q('id', t.id) + '&' + q('say', k));
  if (!j || !j.ok) return;
  t.said = j.said;
  Object.values(films()).forEach((l) => Array.isArray(l) && l.forEach((x) => { if (x.id === t.id) x.said = j.said; }));
  panel.querySelectorAll('[data-say]').forEach((b) => b.classList.toggle('on', b.dataset.say === j.said));
  setTimeout(load, 2500);
}
async function toMine(b, t) {
  const j = await act('list', q('id', t.id));
  if (!j || !j.ok) return;
  const f = films(); f.mine = j.on ? [t].concat(f.mine || []) : (f.mine || []).filter((x) => x.id !== t.id);
  b.innerHTML = ico(j.on ? 'check' : 'plus') + 'My list';
  setTimeout(load, 1500);
}
async function where(t) {
  if (t.svc) return;
  const j = await act('where', q('id', t.id), true);
  const box = $('#where');
  if (!box || !j || !j.ok) return;
  box.innerHTML = j.vpn ? '<div class="vpn"><div class="k">NOT ON YOUR SERVICES · VPN</div><div class="t">Connect your VPN to ' + esc(j.vpn) + ', then play it on ' + esc((j.on || []).join(' or ')) + '.</div>' +
    (j.netflix ? '<div class="sub" style="margin-top:6px">Netflix has it in ' + esc(j.netflix) + '</div>' : '') + (j.prime ? '<div class="sub">Prime Video has it in ' + esc(j.prime) + '</div>' : '') + '</div>'
    : '<div class="vpn plain"><div class="t">' + esc(j.line) + '</div></div>';
}

/* ---------------------------------------------------------------- moving between Home and pages, as Android does */
// From a card, the card grows into its page and Back puts it away into the card again (a container transform, drawn by
// the browser's view transitions where it has them). From anywhere else the page comes in from the side with a fade,
// and Back sends it the other way.
const CALM = matchMedia('(prefers-reduced-motion: reduce)');
let touched = null;      // what the finger last went down on, for the page that opens from it
document.addEventListener('pointerdown', (e) => {
  const el = e.target.closest && e.target.closest('#startBody [data-t], #startBody [data-card], #startBody .hcard');
  touched = el && !el.classList.contains('wrow') ? { el, at: Date.now() } : null;
}, { passive: true, capture: true });
const seenOn = (el) => { if (!el || !el.isConnected) return false; const r = el.getBoundingClientRect(); return r.width > 40 && r.bottom > 90 && r.top < innerHeight - 90; };
let vt = null;
function morph(from, change, to) {
  if (!document.startViewTransition || CALM.matches || !(from || to)) return false;
  if (vt) { try { vt.skipTransition(); } catch (e) { } }
  if (from) from.style.viewTransitionName = 'card';
  document.documentElement.classList.add('morph');
  const t = vt = document.startViewTransition(() => { if (from) from.style.viewTransitionName = ''; change(); const el = typeof to === 'function' ? to() : to; if (el) { el.style.viewTransitionName = 'card'; t.el = el; } });
  t.finished.catch(() => { }).then(() => { if (t.el) t.el.style.viewTransitionName = ''; if (vt === t) { vt = null; document.documentElement.classList.remove('morph'); } });
  return true;
}
let homeAt = 0;          // how far down Home was, to come back to
function open(id, at, show) {
  if (!PAGES[id]) return;
  // a panel by its name ("scores"): its place now, else the first
  if (typeof at === 'string') { const i = PAGES[id].items().findIndex((it) => it[0] === at); at = i < 0 ? 0 : i; }
  const from = !page && touched && Date.now() - touched.at < 1200 && seenOn(touched.el) ? touched.el : null;
  touched = null;
  if (!page) homeAt = scrollY;
  const card = from && from.closest('[data-card]');
  const go = (how) => () => { if (page) stack.push(page); page = { id, at: at || 0, show, from: from ? { card: card && card.dataset.card, t: from.dataset.t ? plainTitle(show) : '' } : null }; history.pushState({ p: id }, ''); drawPage(how); if (ENTER[id]) ENTER[id](); };
  if (!from || !morph(from, go(''), $('#page'))) go('in')();
}
const plainTitle = (t) => (t && t.id ? String(t.id) : '');
const openTitle = (t) => { if (t) open('title', 0, t); };
function cardBack(f) {
  if (!f) return null;
  let el = document.querySelector('#tiles > [data-card="' + f.card + '"]');
  if (f.t && el) el = [...el.querySelectorAll('[data-t]')].find((x) => plainTitle(picked[+x.dataset.t]) === f.t) || el;
  else if (f.card === 'hero' && heroPv) el = heroPv.panel(heroPv.at).querySelector('.hcard') || el;
  return seenOn(el) ? el : null;
}
function home(plain) {
  const f = page && page.from;
  const back = () => {
    page = null; stack.length = 0; clearInterval(nightT);
    $('#page').hidden = true; $('#start').hidden = false;
    if (S) drawStart();
    scrollTo(0, homeAt);
  };
  if (!plain && f && morph($('#page'), back, () => cardBack(f))) return;
  back();
  if (plain) return;
  const st = $('#start'); st.classList.remove('back-in'); void st.offsetWidth; st.classList.add('back-in');
}
window.onpopstate = (e) => {
  if (sheetUp) { closeSheet(true); if (page) history.pushState({ p: page.id }, ''); return; }
  if (!page) return;
  if (!(e.state && e.state.p)) stack.length = 0;   // all the way back: Home
  // a phone that has already drawn the way back itself (its edge swipe): nothing on top of that
  if (stack.length) { page = stack.pop(); drawPage(e.hasUAVisualTransition ? '' : 'out'); if (ENTER[page.id]) ENTER[page.id](); } else home(e.hasUAVisualTransition);
};

/* ---------------------------------------------------------------- a sheet from the foot of the screen */
let sheetUp = null;
function sheet(html, wireIt) {
  closeSheet(true);
  const s = document.createElement('div');
  s.className = 'sheet'; s.innerHTML = '<div class="scrim"></div><div class="sbody"><i class="grab"></i>' + html + '</div>';
  document.body.appendChild(s); sheetUp = s;
  s.querySelector('.scrim').onclick = () => closeSheet();
  const b = s.querySelector('.sbody'); let y0 = null;
  b.addEventListener('touchstart', (e) => { y0 = e.touches[0].clientY; b.style.transition = 'none'; }, { passive: true });
  b.addEventListener('touchmove', (e) => { if (y0 != null) b.style.transform = 'translateY(' + Math.max(0, e.touches[0].clientY - y0) + 'px)'; }, { passive: true });
  b.addEventListener('touchend', (e) => { const d = e.changedTouches[0].clientY - y0; y0 = null; b.style.transition = ''; b.style.transform = ''; if (d > 90) closeSheet(); });
  void s.offsetWidth; s.classList.add('up');
  if (wireIt) wireIt(b);
}
function closeSheet(now) { const s = sheetUp; sheetUp = null; if (!s) return; s.classList.remove('up'); setTimeout(() => s.remove(), now ? 0 : 300); }

/* ---------------------------------------------------------------- what is playing, over the navigation bar */
let nowSig = '';
function drawNow() {
  const el = $('#now'), p = S && S.playing, r = (S && S.radio) || {}, tvOn = !S || !S.tv || S.tv.on !== false;
  const up = !!(p && p.title && (tvOn || r.on)) && !(page && (page.id === 'remote' || (page.id === 'radio' && r.on)));
  document.body.classList.toggle('np', up);
  el.classList.toggle('up', up);
  const sig = up ? JSON.stringify([p, r.on]) : '';
  if (sig === nowSig) return;
  nowSig = sig;
  if (!up) return;
  el.innerHTML = '<i>' + ico(r.on ? 'radio' : 'music') + '</i><div class="grow"><div class="nt ellip">' + esc(p.title) + '</div><div class="ns ellip">' + esc([p.artist, p.app].filter(Boolean).join(' · ')) + '</div></div>' +
    '<button aria-label="' + (p.playing ? 'Pause' : 'Play') + '" data-np="toggle">' + ico(p.playing ? 'pause' : 'play') + '</button>' + (r.on ? '<button aria-label="Stop" data-np="stop">' + ico('close') + '</button>' : '');
}
$('#now').onclick = async (e) => {
  const b = e.target.closest('[data-np]'), r = (S && S.radio) || {};
  if (!b) return open(r.on ? 'radio' : 'notes', r.on ? 0 : 'playing');
  if (r.on) { await act('radio', q('do', b.dataset.np), true); if (b.dataset.np === 'stop') { S.radio.on = null; S.playing = null; drawNow(); } }
  else await act('key', q('k', 'play'), true);
  if (S.playing && b.dataset.np === 'toggle') { S.playing.playing = !S.playing.playing; drawNow(); }
  setTimeout(live, 1200);
};

/* ---------------------------------------------------------------- the ink that spreads from a finger */
const INKED = '.wc,.qs,.item.tap,.btn,.go,.pw,.chip,.dkind,.sbar,.toggle,.tilebtn,.rk,.crow,.news,.ccard.tap,.hcard,.flead,.card .art,.poster .art,.strip span,.pick,#now,.ib';
let inkT = 0;
document.addEventListener('pointerdown', (e) => {
  if (CALM.matches || !e.target.closest) return;
  const el = e.target.closest(INKED) || (e.target.closest('.card,.poster') || document.createElement('i')).querySelector('.art');
  if (!el || e.target.closest('[data-grip],input,select')) return;
  const x = e.clientX, y = e.clientY, id = e.pointerId;
  let ink = null;
  const make = () => { const r = el.getBoundingClientRect(), d = 2 * Math.hypot(Math.max(x - r.left, r.right - x), Math.max(y - r.top, r.bottom - y));
    ink = document.createElement('i'); ink.className = 'ink'; ink.style.cssText = 'width:' + d + 'px;height:' + d + 'px;left:' + (x - r.left - d / 2) + 'px;top:' + (y - r.top - d / 2) + 'px'; el.appendChild(ink); };
  clearTimeout(inkT); inkT = setTimeout(make, 90);
  const off = (ev) => {
    if (ev.type === 'pointermove') { if (ev.pointerId !== id || Math.hypot(ev.clientX - x, ev.clientY - y) < 9) return; }
    else if (ev.type === 'pointerup' && !ink) { clearTimeout(inkT); make(); }
    clearTimeout(inkT);
    ['pointerup', 'pointercancel', 'pointermove'].forEach((n) => document.removeEventListener(n, off, true));
    const k = ink; if (k) { k.classList.add('off'); setTimeout(() => k.remove(), 420); }
  };
  ['pointerup', 'pointercancel', 'pointermove'].forEach((n) => document.addEventListener(n, off, true));
}, { passive: true });

// a page: its name large over its parts, folding into the bar as the part scrolls
let pivot = null, spans = [];
const FOLDED = ['remote', 'search', 'match', 'city', 'night'];
const ENTER = { night: () => nightOpen(), usage: () => { U = null; usageOpen(); }, arrange: () => arrangeOpen() };
function fold() { const pn = page && pivot && pivot.panel(pivot.at), h = $('.phead'); if (!pn) return;
  const tight = FOLDED.includes(page.id) || (h.classList.contains('flat') ? pn.scrollTop > 4 : pn.scrollTop > 28 && pn.scrollHeight - pn.clientHeight > 110);
  h.classList.toggle('flat', tight); h.classList.toggle('raised', pn.scrollTop > 4); }
function drawPage(how) {
  const p = PAGES[page.id];
  const items = p.items();
  $('#start').hidden = true; $('#page').hidden = false;
  const isTitle = page.id === 'title' || page.id === 'story';
  $('#kicker').textContent = $('#ptitle').textContent = isTitle ? '' : cap(p.name);
  $('.phead').classList.toggle('over', isTitle);
  $('.phead').classList.toggle('flat', FOLDED.includes(page.id));
  $('#pact').hidden = !(page.id === 'title' || TV[page.id]);
  picked = []; games = []; storyList = [];
  const n = items.length;
  spans = isTitle ? strip($('#strip'), []) : strip($('#strip'), items.map((it) => it[0]));
  $('.pivots').hidden = spans.length < 2;
  const box = $('#panels');
  box.classList.add('pv');
  pivot = new Pivot(box, items.map((it) => safeDraw(it[1])), {
    at: page.at, ends: true,
    onMove: (f) => stripMove($('#strip'), spans, Math.max(0, Math.min(n - 1, Math.round(f)))),
    // a glide can end after the page was left (Back straight after a swipe): nothing to mark then
    onAt: (i) => { if (page) page.at = i; stripOn(spans, n, false, i); },
    onChange: (i) => { if (!page || !pivot) return; page.at = i; fold(); },
  });
  stripOn(spans, n, false, pivot.at);
  spans.forEach((sp) => (sp.onclick = () => pivot.to(+sp.dataset.at)));
  if (how === 'in' || how === 'out') { const pg = $('#page'); pg.classList.remove('in', 'out'); void pg.offsetWidth; pg.classList.add(how); }
  if (how && how !== true) scrollTo(0, 0);
  pivot.panels().forEach((pn) => { pn.addEventListener('scroll', () => pn === pivot.panel(pivot.at) && fold(), { passive: true }); try { wire(pn); } catch (e) { console.error(e); } });
  fold();
  drawBar(); drawNow();
  ticking();
}
function safeDraw(fn) {
  try { return fn(); } catch (e) { console.error(e); return none("This part couldn't be drawn just now: pull down to try again"); }
}
// one item again (what is playing changed, a timer started): only that panel is drawn anew
function redrawPanel(i) {
  if (!pivot || !page) return;
  const it = PAGES[page.id].items()[i];
  const pn = pivot.panel(i);
  if (!it || !pn) return;
  const top = pn.scrollTop;
  picked = picked.slice(0);
  pn.innerHTML = safeDraw(it[1]);
  pn.scrollTop = top;
  wire(pn);
}
// the timer's minutes count down while its page is open
function ticking() {
  clearInterval(ticking.t);
  ticking.t = setInterval(() => {
    const el = document.querySelector('.panel:not(.copy) #tleft');
    if (!el) return;
    const end = +el.dataset.end;
    if (!end) return;
    const left = Math.max(0, end - Date.now());
    el.textContent = Math.floor(left / 60000) + ':' + String(Math.floor(left / 1000) % 60).padStart(2, '0');
  }, 500);
}

/* ---------------------------------------------------------------- what a page's controls do */
// Haven anywhere: on the Wi-Fi, the link that pairs this phone's public Haven; away, how it is connected
function anywhere() {
  if (AWAY) return '<div class="tilebtn" style="--c:' + C.cobalt + ';min-height:150px;margin-top:4px">' + ico('globe') + '<div><div class="mid">' + (Relay.on ? 'connected' : 'connecting…') +
    '</div><div class="s">through the relay (' + esc(Relay.via) + ')' + (seen ? ' · the TV last answered ' + ago(seen) : '') + '</div></div></div>' +
    '<p class="sub" style="margin-top:14px">Everything goes sealed with the key only the TV, the AC hub and this phone have: the relay passes on what it can\'t read. ' +
    'The AC goes to its hub straight, so it answers with the TV off.</p><div class="btns"><button class="btn" id="unpair">' + ico('key') + 'forget the key</button></div>';
  return '<a class="tilebtn" style="--c:' + C.cobalt + ';min-height:150px;margin-top:4px;display:flex;color:inherit;text-decoration:none" id="anyw" target="_blank" rel="noopener">' + ico('globe') +
    '<div><div class="mid">use Haven anywhere</div><div class="s" id="anys">the same app away from home, no VPN</div></div></a>' +
    '<p class="sub" style="margin-top:14px">It opens Haven\'s public page already paired, and copies the key. There: Share › Add to Home Screen, and use that one from now on, at home and away. ' +
    'The TV and the AC hub reach it through a public relay that only ever carries sealed messages.</p><div id="anyst" class="sub"></div>' +
    '<div class="btns"><button class="btn" id="newkey">' + ico('key') + 'New key</button></div><p class="sub">A new key shuts out every phone paired before.</p>';
}
// copied on the Wi-Fi too (where the phone's clipboard API isn't allowed: the page isn't https)
function copyText(t) {
  try { if (navigator.clipboard && window.isSecureContext) { navigator.clipboard.writeText(t); return; } } catch (e) { }
  const a = document.createElement('textarea');
  a.value = t; a.setAttribute('readonly', ''); a.style.cssText = 'position:fixed;top:0;opacity:0';
  document.body.appendChild(a); a.select(); a.setSelectionRange(0, t.length);
  try { document.execCommand('copy'); } catch (e) { }
  a.remove();
}
function wireAnywhere(panel) {
  const any = panel.querySelector('#anyw');
  if (any) {
    let k = '';
    const show = (j) => {
      if (!j || !j.ok) return;
      panel.querySelector('#anyst').textContent = j.key ? 'relay ' + (j.online ? 'connected' : 'starting') + ' · the AC hub ' + (j.hub ? 'has the key' : j.hubForeign ?
        'has another key: unplug it and plug it back in, and the TV gives it this one within five minutes' : 'gets the key when it next answers the TV') : 'not set up yet';
      if (j.link) { any.href = j.link; k = j.key; panel.querySelector('#anys').textContent = 'opens Haven\'s public page, paired'; }
    };
    call('relay', 'peek=1').then(show, () => { });
    any.onclick = async (e) => {
      if (any.href) { copyText(k); return; }
      e.preventDefault();
      const j = await act('relay', '', true);
      show(j);
      if (j && j.link) toast('Set up: tap again to open it');
    };
    panel.querySelector('#newkey').onclick = async () => {
      if (!confirm('A new key: every phone paired before stops working away from home. Go on?')) return;
      show(await act('relay', 'do=new', true));
      toast('A new key: pair again');
    };
  }
  const un = panel.querySelector('#unpair');
  if (un) un.onclick = () => { if (confirm('Forget the key? This app stops working until it is paired again at home.')) { Relay.forget(); location.reload(); } };
}
function wire(panel) {
  wireAnywhere(panel);
  wireSearch(panel);
  panel.querySelectorAll('[data-k]').forEach((b) => {
    let rep = null;
    const go = () => key(b.dataset.k);
    b.addEventListener('touchstart', (e) => {
      e.preventDefault(); b.classList.add('down'); go();
      // a held arrow or volume repeats, as on the remote
      if (/up|down|left|right|volup|voldown/.test(b.dataset.k)) rep = setTimeout(function r() { go(); rep = setTimeout(r, 170); }, 450);
    }, { passive: false });
    ['touchend', 'touchcancel'].forEach((ev) => b.addEventListener(ev, () => { clearTimeout(rep); b.classList.remove('down'); }));
    b.addEventListener('click', () => { if (!('ontouchstart' in window)) go(); });
  });
  panel.querySelectorAll('[data-quick]').forEach((b) => (b.onclick = () => act('quick', '', true)));
  panel.querySelectorAll('[data-act]').forEach((b) => (b.onclick = () => act(b.dataset.act, b.dataset.arg || '')));
  panel.querySelectorAll('[data-send]').forEach((b) => (b.onclick = () => {
    const f = panel.querySelector('input[data-for="' + b.dataset.send + '"]');
    if (!f.value.trim()) return;
    act(b.dataset.send, q(f.dataset.arg, f.value.trim())).then((j) => { if (j && j.ok) f.value = ''; });
  }));
  panel.querySelectorAll('.news:not([data-story])').forEach((n) => (n.onclick = () => n.classList.toggle('open')));
  panel.querySelectorAll('[data-g]').forEach((b) => { press(b); b.onclick = () => openGame(games[+b.dataset.g]); });
  panel.querySelectorAll('[data-story]').forEach((b) => { press(b); b.onclick = () => open('story', 0, storyList[+b.dataset.story]); });
  panel.querySelectorAll('[data-t]').forEach((el) => { press(el); el.onclick = () => openTitle(picked[+el.dataset.t]); });
  const t = page && page.show;
  panel.querySelectorAll('[data-play]').forEach((b) => (b.onclick = () => act('play', q('id', t.id))));
  panel.querySelectorAll('[data-show]').forEach((b) => (b.onclick = () => act('show', q('id', t.id))));
  panel.querySelectorAll('[data-say]').forEach((b) => (b.onclick = () => sayOf(panel, t, b.dataset.say)));
  panel.querySelectorAll('[data-mine]').forEach((b) => (b.onclick = () => toMine(b, t)));
  panel.querySelectorAll('[data-trailer]').forEach((b) => (b.onclick = () => act('youtube', q('url', 'https://www.youtube.com/watch?v=' + t.trailer))));
  panel.querySelectorAll('[data-radio]').forEach((b) => (b.onclick = async () => { await act('radio', q('id', b.dataset.radio)); setTimeout(load, 2500); }));
  panel.querySelectorAll('[data-sect]').forEach((b) => { press(b); b.onclick = () => open(b.dataset.sect, b.dataset.panel || 0); });
  panel.querySelectorAll('[data-radio-do]').forEach((b) => (b.onclick = async () => { await act('radio', q('do', b.dataset.radioDo), true); setTimeout(load, 1500); }));
  const ytq = panel.querySelector('#ytmq');
  if (ytq) {
    const go = () => { const t = ytq.value.trim(); if (t) { ytq.blur(); act('ytm', q('q', t)); } };
    panel.querySelector('#ytmgo').onclick = go;
    ytq.onkeydown = (e) => { if (e.key === 'Enter') go(); };
    if (!YTM) call('ytm', '').then((j) => {
      if (!j || !Array.isArray(j.items)) return;
      YTM = j.items.filter((i) => i && typeof i.id === 'string' && /^[A-Za-z0-9_-]{2,64}$/.test(i.id));
      const l = panel.querySelector('#ytmlist');
      if (l) { l.innerHTML = ytmList(); wireYtm(panel); }
    }).catch(() => {});
  }
  wireYtm(panel);
  panel.querySelectorAll('[data-launch]').forEach((b) => (b.onclick = () => act('launch', q('pkg', b.dataset.launch))));
  panel.querySelectorAll('[data-timer]').forEach((b) => (b.onclick = async () => { await act('timer', b.dataset.timer); setTimeout(load, 800); }));
  panel.querySelectorAll('[data-video]').forEach((b) => (b.onclick = () => act('youtube', q('url', 'https://www.youtube.com/watch?v=' + b.dataset.video))));
  panel.querySelectorAll('[data-accent]').forEach((b) => (b.onclick = async () => {
    const i = +b.dataset.accent;
    panel.querySelectorAll('[data-accent]').forEach((x) => x.classList.toggle('on', x === b));
    S.accent = (S.settings.accents[i] || {}).tile || S.accent; S.settings.accent = i; applyAccent();
    await act('set', q('accent', i), true);
  }));
  panel.querySelectorAll('[data-set]').forEach((b) => (b.onclick = async () => {
    const on = b.dataset.on !== '1';
    b.dataset.on = on ? '1' : '0'; b.querySelector('.switch').classList.toggle('on', on);
    S.settings[b.dataset.set] = on;
    await act('set', q(b.dataset.set, on ? 'on' : 'off'), true);
  }));
  const pad = panel.querySelector('#touch');
  if (pad) {
    let x0 = 0, y0 = 0;
    pad.addEventListener('touchstart', (e) => { e.preventDefault(); x0 = e.touches[0].clientX; y0 = e.touches[0].clientY; }, { passive: false });
    pad.addEventListener('touchmove', (e) => e.preventDefault(), { passive: false });
    pad.addEventListener('touchend', (e) => {
      const tt = e.changedTouches[0], dx = tt.clientX - x0, dy = tt.clientY - y0, r = pad.getBoundingClientRect();
      const ping = document.createElement('i'); ping.style.left = (tt.clientX - r.left) + 'px'; ping.style.top = (tt.clientY - r.top) + 'px'; pad.appendChild(ping); setTimeout(() => ping.remove(), 500);
      if (Math.max(Math.abs(dx), Math.abs(dy)) < 24) return key('ok');
      key(Math.abs(dx) > Math.abs(dy) ? (dx > 0 ? 'right' : 'left') : (dy > 0 ? 'down' : 'up'));
    });
  }
  if (page && page.id === 'night') nightWire(panel);
  if (page && page.id === 'usage') usageWire(panel);
  memosWire(panel); shopWire(panel); remWire(panel); styleWire(panel); sorterWire(panel);
  if (panel.querySelector('#sched')) schedules();
  if (panel.querySelector('#dlist')) datesList();
  if (panel.querySelector('#dadd')) datesWire(panel);
  convWire(panel);
  const find = panel.querySelector('#find');
  if (find) {
    let timer = null;
    const go = async () => {
      const words = find.value.trim();
      const box = panel.querySelector('#found');
      if (words.length < 2) {
        if (words || box.querySelector('.poster')) return;
        panel.querySelector('#findnote').textContent = 'Everything on JustWatch: where it streams in the UAE, or the VPN location that gets it.';
        box.innerHTML = popular();
        box.querySelectorAll('[data-t]').forEach((el) => { press(el); el.onclick = () => openTitle(picked[+el.dataset.t]); });
        return;
      }
      panel.querySelector('#findnote').textContent = 'looking…';
      const j = await act('find', q('q', words), true);
      if (!j || !j.ok) return;
      panel.querySelector('#findnote').textContent = j.items.length ? j.items.length + ' for “' + words + '”' : 'nothing found for “' + words + '”';
      const base = picked.length;
      j.items.forEach((t) => picked.push(t));
      box.innerHTML = j.items.map((t, i) => '<div class="item tap" data-t="' + (base + i) + '"><img class="thumb" src="' + esc(t.poster) + '" alt="" loading="lazy"><div class="grow"><div class="t">' + esc(t.title) + '</div><div class="s">' +
        esc([t.kind, t.year, (t.genres || [])[0], num(t.imdb) ? 'IMDb ' + num(t.imdb).toFixed(1) : ''].filter(Boolean).join(' · ')) + '</div><div class="s" data-where="' + esc(t.id) + '">' + (t.svc ? svcTag(t) : 'finding where it streams…') + '</div></div></div>').join('');
      box.querySelectorAll('[data-t]').forEach((el) => { press(el); el.onclick = () => openTitle(picked[+el.dataset.t]); });
      // where each one not on the services streams, a few at a time
      for (const t of j.items.filter((x) => !x.svc).slice(0, 8)) {
        const w = await call('where', q('id', t.id)).catch(() => null);
        const el = box.querySelector('[data-where="' + CSS.escape(String(t.id)) + '"]');
        if (el && w && w.ok) el.innerHTML = w.vpn ? '<span class="svc" style="--sc:#fa6800">VPN</span> ' + esc(w.vpn) + ' · ' + esc((w.on || []).join(' or ')) : esc(w.line);
      }
    };
    find.addEventListener('input', () => { clearTimeout(timer); timer = setTimeout(go, 600); });
    panel.querySelector('#findgo').onclick = go;
    find.addEventListener('keydown', (e) => { if (e.key === 'Enter') { find.blur(); go(); } });
  }
  const pick = panel.querySelector('#pick');
  if (pick) {
    const files = panel.querySelector('#files');
    pick.onclick = () => files.click();
    const keepEl = panel.querySelector('#keep');
    if (keepEl) keepEl.onclick = () => { const on = keepEl.dataset.on !== '1'; keepEl.dataset.on = on ? '1' : '0'; keepEl.querySelector('.switch').classList.toggle('on', on); try { localStorage.setItem('metro-keep', on ? '1' : '0'); } catch (e) { } };
    files.onchange = async () => {
      const all = [...files.files], log = panel.querySelector('#sendlog');
      for (let i = 0; i < all.length; i++) {
        log.textContent = 'sending ' + (i + 1) + ' of ' + all.length + '…';
        try {
          const blob = await shrink(all[i], AWAY ? 1600 : 2048);
          const j = AWAY ? await Relay.photo(blob, keepOn()) : clean(await (await fetch('/api/photo?' + auth() + (keepOn() ? '&keep=1' : ''), { method: 'POST', body: blob })).json());
          if (!j.ok) { log.textContent = j.line || "The TV didn't take it"; return; }
        } catch (e) { log.textContent = "That photo couldn't be sent"; return; }
      }
      log.textContent = (all.length === 1 ? 'On the TV' : all.length + ' photos on the TV: Left and Right go through them') + (keepOn() ? ', and on the screensaver' : '');
      files.value = '';
    };
  }
}
// photos sent "also on the screensaver" (the switch on the photos page; on unless turned off)
function keepOn() { try { return localStorage.getItem('metro-keep') !== '0'; } catch (e) { return true; } }
// a photo at the TV's size (its longest side 2048), as a JPEG: the phone turns it the right way up as it draws it
function shrink(file, most) {
  return new Promise((ok, no) => {
    const img = new Image();
    img.onload = () => {
      const k = Math.min(1, (most || 2048) / Math.max(img.naturalWidth, img.naturalHeight));
      const c = document.createElement('canvas');
      c.width = Math.round(img.naturalWidth * k); c.height = Math.round(img.naturalHeight * k);
      c.getContext('2d').drawImage(img, 0, 0, c.width, c.height);
      URL.revokeObjectURL(img.src);
      c.toBlob((b) => (b ? ok(b) : no()), 'image/jpeg', 0.88);
    };
    img.onerror = no;
    img.src = URL.createObjectURL(file);
  });
}
let keyBusy = Promise.resolve();
function key(k) { if (AWAY) act('key', q('k', k), true); else keyBusy = keyBusy.then(() => act('key', q('k', k), true)); }

/* ---------------------------------------------------------------- your dates */
// kind: its word, its colour, how the TV reminds you, and how it comes round by itself
const DKIND = {
  Birthday: ['birthday', '#f472d0', 'The TV says it the day before and on the day.', 'Yearly'],
  Anniversary: ['anniversary', '#d80073', 'The TV says it three days before and on the day.', 'Yearly'],
  Renewal: ['renewal', '#fa6800', 'A visa, an Emirates ID, a passport, the car: the TV says it a month, a week and a day before.', 'Once'],
  Bill: ['bill', '#0050ef', 'The TV says it three days before and on the day.', 'Monthly'],
  Other: ['reminder', '#00aba9', 'The TV says it the day before and on the day.', 'Once'],
};
let DATES = [];
async function datesList(j) {
  j = j || await act('dates', '', true);
  const box = $('#dlist');
  if (!box) return;
  if (!j || !j.ok) { box.innerHTML = none((j && j.line) || "The TV didn't answer"); return; }
  DATES = Array.isArray(j.dates) ? j.dates : [];
  const day = (d) => new Date((d.next || d.day) + 'T12:00:00');
  box.innerHTML = DATES.length ? DATES.map((d, i) => { const k = DKIND[d.kind] || DKIND.Other, at = day(d);
    return '<div class="item dateit" style="--dc:' + k[1] + '"><div class="dday"><div class="ddn">' + at.getDate() + '</div><div class="s">' + at.toLocaleDateString('en-GB', { month: 'short' }).toLowerCase() +
      '</div></div><div class="grow"><div class="t">' + esc(d.title) + '</div><div class="s">' + esc([d.words || 'gone by', d.about || k[0]].join(' · ')) +
      '</div></div><button class="ib" aria-label="Remove" data-drm="' + i + '">' + ico('close') + '</button></div>'; }).join('')
    : none('No dates yet: add birthdays, renewals and bills in “add”, and the TV reminds you in time');
  box.querySelectorAll('[data-drm]').forEach((b) => (b.onclick = async () => {
    const d = DATES[+b.dataset.drm];
    if (!d) return;
    // a second tap to be sure: nothing asks twice elsewhere, but a date gone is a reminder missed
    if (b.dataset.sure !== '1') { b.dataset.sure = '1'; b.textContent = 'sure?'; b.classList.add('warn'); return; }
    datesList(await act('dates', q('do', 'delete') + '&' + q('id', d.id), true));
  }));
}
function datesForm() {
  return '<div class="sec">what</div><div class="row"><input id="dtitle" maxlength="60" placeholder="Amma’s birthday, Emirates ID, rent" autocomplete="off"></div>' +
    '<div class="sec">kind</div><div class="dkinds">' + Object.keys(DKIND).map((k, j) => '<button class="dkind' + (j === 0 ? ' on' : '') + '" style="--dc:' + DKIND[k][1] + '" data-dkind="' + k + '">' + DKIND[k][0] + '</button>').join('') + '</div>' +
    '<div class="sec">date</div><div class="row"><input id="dday" type="date"></div>' +
    '<div class="sec">comes round</div><div class="row"><select id="drep"><option value="Yearly">every year</option><option value="Monthly">every month</option><option value="Once">once</option></select></div>' +
    '<p class="sub" id="dhow" style="margin-top:12px"></p><div class="row" style="margin-top:14px"><button class="go wide" id="dadd">add</button></div>';
}
function datesWire(panel) {
  let kind = 'Birthday';
  const rep = panel.querySelector('#drep'), how = panel.querySelector('#dhow');
  const say = () => { how.textContent = DKIND[kind][2]; };
  panel.querySelectorAll('[data-dkind]').forEach((b) => (b.onclick = () => {
    kind = b.dataset.dkind;
    panel.querySelectorAll('[data-dkind]').forEach((x) => x.classList.toggle('on', x === b));
    rep.value = DKIND[kind][3]; say();
  }));
  say();
  panel.querySelector('#dadd').onclick = async () => {
    const title = panel.querySelector('#dtitle').value.trim(), day = panel.querySelector('#dday').value;
    if (!title) return toast('Give it a name');
    if (!/^\d{4}-\d{2}-\d{2}$/.test(day)) return toast('Pick the date');
    const j = await act('dates', [q('do', 'add'), q('title', title), q('kind', kind), q('day', day), q('repeat', rep.value)].join('&'), true);
    if (!j) return;
    if (!j.ok) return toast(j.line || "The TV didn't take it");
    toast('Added: the TV will remind you');
    panel.querySelector('#dtitle').value = '';
    open('dates', 'coming up');
  };
}

/* ---------------------------------------------------------------- the AC's schedules */
let items = [];
async function schedules(set) {
  const j = await act('schedules', set == null ? '' : q('set', set), true);
  const box = $('#slist'), head = $('#sched');
  if (!box) return;
  if (!j || !j.ok) { head.textContent = (j && j.line) || "The hub didn't answer"; return; }
  if (set != null) toast('Saved on the hub');
  items = j.items;
  head.textContent = "the hub's clock: " + j.now + (j.last ? ' · last: ' + j.last : '');
  box.innerHTML = items.length ? items.map((it, i) => '<div class="item"><div class="grow"><div class="t" style="font-size:34px;font-weight:300">' + it.at + '</div><div class="s">' + esc(it.said) +
    '</div></div><button class="ib" aria-label="Remove" data-rm="' + i + '">' + ico('close') + '</button></div>').join('') : none('No times yet');
  box.querySelectorAll('[data-rm]').forEach((b) => (b.onclick = () => save(items.filter((_, k) => k !== +b.dataset.rm))));
  $('#add').onclick = () => { const at = $('#at').value; if (at) save(items.concat([{ at, days: +$('#days').value }])); };
}
const save = (l) => schedules(l.map((i) => i.at.replace(':', '') + ':' + i.days).join(','));

/* ---------------------------------------------------------------- the navigation bar */
function drawBar() {
  const id = page ? page.id : '';
  $('#bar').innerHTML = [['tv', 'Home', ''], ['pad', 'Remote', 'remote'], ['film', 'Films', 'films'], ['radio', 'Radio', 'radio'], ['power', 'Air con', 'ac']]
    .map(([i, n, f]) => '<button data-b="' + f + '"' + (id === f ? ' class="on"' : '') + '><i>' + ico(i === 'tv' ? 'home' : i) + '</i><span>' + n + '</span></button>').join('');
  $('#bar').querySelectorAll('button').forEach((x) => (x.onclick = () => {
    const f = x.dataset.b;
    if (!f) { if (page) history.go(-(stack.length + 1)); else scrollTo({ top: 0, behavior: 'smooth' }); }
    else if (page && page.id === f && pivot) pivot.to(0);
    else open(f, 0);
  }));
}
$('#pback').onclick = () => history.back();
$('#pact').onclick = () => { if (!page) return; if (page.id === 'title') act('show', q('id', page.show.id)); else act('open', q('what', TV[page.id])); };

/* ---------------------------------------------------------------- scores and team news from the internet, with the TV off */
// ESPN as the TV reads it (it lets a page ask it straight): every game today in the big leagues and the men's
// internationals, Bayern's and Germany's next game, results and tables, their news, a match in full, a story. Away from
// home with the TV off, every two minutes while something is live, else ten.
const ESPN = 'https://site.api.espn.com/apis/site/v2/sports/soccer';
const ESPN_CRICKET = 'https://site.web.api.espn.com/apis';
const LEAGUES = [['eng.1', 'Premier League'], ['ger.1', 'Bundesliga'], ['esp.1', 'LaLiga'], ['uefa.champions', 'Champions League'], ['ita.1', 'Serie A'],
  ['ger.dfb_pokal', 'DFB-Pokal'], ['uefa.europa', 'Europa League'], ['fra.1', 'Ligue 1']];
const NATIONS = ['India', 'Sri Lanka', 'Australia', 'England', 'South Africa', 'New Zealand', 'Pakistan', 'Bangladesh', 'West Indies', 'Afghanistan', 'Ireland',
  'Zimbabwe', 'United Arab Emirates', 'Netherlands', 'Scotland', 'Nepal'];
const CRICKET_LEAGUES = ['Indian Premier League', 'World Cup', 'Asia Cup', 'Champions Trophy'];
const NOT_SENIOR = /under[- ]?\d\d|\bu-?\d\d\b|emerging|rising stars|legends|masters/i, YOUTH = /under[- ]?\d\d|\bu-?\d\d\b|legends|masters/i, A_TEAM = /\sA(\s|$)/;
const STOPPED = /\b(stumps|lunch|tea|rain|bad light|innings break|delayed)\b/i;
const OURS = ['Sri Lanka', 'India'];
const ourSide = (n) => OURS.some((x) => n === x || n === x + ' A');
const ourCricket = (g) => g.sport === 'Cricket' && (ourSide(g.home.name) || ourSide(g.away.name));
const kept = new Map();
// ESPN's answer, kept a while (a past or coming day's scoreboard for half an hour, today's for under a minute)
async function espn(u, keepMs) {
  const k = kept.get(u);
  if (k && Date.now() - k[0] < (keepMs || 50000)) return k[1];
  const r = await fetch(u);
  if (!r.ok) throw new Error('ESPN ' + r.status);
  const j = clean(await r.json());
  kept.set(u, [Date.now(), j]);
  return j;
}
const dayIn = (ms) => new Date(ms).toLocaleDateString('en-CA', TZ);
function kickoff(ms) {
  const d = dayIn(ms);
  return d === dayIn(Date.now()) ? 'Today ' + hm(ms) : d === dayIn(Date.now() + 864e5) ? 'Tomorrow ' + hm(ms) :
    new Date(ms).toLocaleDateString('en-GB', { weekday: 'short', day: 'numeric', month: 'short', ...TZ }) + ' · ' + hm(ms);
}
function whenLabel(ms) {
  const d = dayIn(ms);
  return (d === dayIn(Date.now()) ? 'Today' : d === dayIn(Date.now() + 864e5) ? 'Tomorrow' : new Date(ms).toLocaleDateString('en-GB', { weekday: 'short', ...TZ })) + ' ' + hm(ms);
}
const tidyLeague = (l) => { const s = String(l || '').replace(/^\d{4}([-/]\d{2,4})?\s+/, '');
  return /Bundesliga/.test(s) ? 'Bundesliga' : /Champions League/.test(s) ? 'Champions League' : /German Cup|DFB/.test(s) ? 'DFB-Pokal' : /super ?cup/i.test(s) ? 'Supercup' :
    /Club World Cup/.test(s) ? 'Club World Cup' : /friendl/i.test(s) ? 'Friendly' : s; };
const unent = (s) => { if (!s || s.indexOf('&') < 0) return s || ''; const t = document.createElement('textarea'); t.innerHTML = s; return t.value; };
const plainE = (s) => unent(s).trim().replace(/\binns\b/g, 'innings').replace(/\bwkts?\b/g, (w) => (w === 'wkt' ? 'wicket' : 'wickets'))
  .replace(/\((\d+)b rem\)/g, (_, n) => (+n === 0 ? 'off the last ball' : 'with ' + n + ' ' + (+n === 1 ? 'ball' : 'balls') + ' to spare'));
const shortScore = (s) => String(s || '').replace(/,\s*target \d+/, '').replace(/\/\d+ ov/, ' ov').trim();
const gameOf = (o) => Object.assign({ leagueId: '', note: '', detail: '' }, o, { live: o.state === 'in' && !STOPPED.test(o.status) });
function sideOf(o, club) {
  const t = o.team || o;
  const logo = (t.logos && t.logos[0] && t.logos[0].href) || t.logo || o.logo || '';
  const score = o.score == null ? '' : typeof o.score === 'object' ? o.score.displayValue || '' : String(o.score);
  const name = club && t.displayName === 'Bayern Munich' ? 'Bayern' : t.displayName || '';
  return { name, short: (club ? t.shortDisplayName || t.abbreviation : t.shortDisplayName || t.abbreviation) || '', score, logo, color: t.color ? '#' + t.color : '' };
}
// one event of a team's schedule (as the TV's Bayern.game)
function teamGame(e) {
  const c = e.competitions[0], cs = c.competitors, h = cs.find((x) => x.homeAway === 'home'), a = cs.find((x) => x.homeAway === 'away');
  const st = c.status || e.status, type = st.type, state = type.state, start = Date.parse(e.date);
  const status = state === 'in' ? st.displayClock || type.shortDetail : state === 'post' ? type.shortDetail || 'FT' : kickoff(start);
  return gameOf({ id: e.id, sport: 'Football', league: tidyLeague((e.league && e.league.name) || (e.season && e.season.displayName) || ''), home: sideOf(h, true), away: sideOf(a, true),
    state, status, detail: (c.venue && c.venue.fullName) || '', start });
}
const events = (j) => (j.events || []).map((e) => { try { return teamGame(e); } catch (x) { return null; } }).filter(Boolean);

// every game today: the leagues day by day (yesterday to four days on; the European nights yesterday to tomorrow), and cricket
async function soccer(code, league) {
  const days = code.startsWith('uefa.') ? [-1, 0, 1] : [-1, 0, 1, 2, 3, 4];
  const boards = await Promise.all(days.map((d) => espn(ESPN + '/' + code + '/scoreboard?dates=' + new Date(Date.now() + d * 864e5).toISOString().slice(0, 10).replace(/-/g, ''), d === 0 ? 50000 : 1800000).catch(() => null)));
  const out = [];
  boards.filter(Boolean).forEach((b) => (b.events || []).forEach((e) => { try {
    const c = e.competitions[0], h = c.competitors.find((x) => x.homeAway === 'home'), a = c.competitors.find((x) => x.homeAway === 'away');
    const type = e.status.type, state = type.state, start = Date.parse(e.date);
    const status = state === 'in' ? e.status.displayClock || type.shortDetail : state === 'post' ? type.shortDetail || 'FT' : whenLabel(start);
    out.push(gameOf({ id: e.id, sport: 'Football', league, home: sideOf(h), away: sideOf(a), state, status, detail: (c.venue && c.venue.fullName) || '', start }));
  } catch (x) { } }));
  return out;
}
async function cricketGames() {
  const j = await espn(ESPN_CRICKET + '/v2/scoreboard/header?sport=cricket&region=in&lang=en', 50000);
  const out = [];
  (j.sports[0].leagues || []).forEach((lg) => { const lname = lg.name || '';
    (lg.events || []).forEach((e) => { try {
      const cs = e.competitors || [];
      if (cs.length < 2) return;
      const names = cs.map((x) => x.displayName || '');
      if (/women/i.test(lname) || names.some((n) => /women/i.test(n))) return;
      const aSides = names.every((n) => A_TEAM.test(n) && NATIONS.includes(n.replace(/ A$/, '').trim()));
      if (aSides) { if ([lname].concat(names).some((n) => YOUTH.test(n))) return; }
      else if ([lname].concat(names).some((n) => NOT_SENIOR.test(n) || A_TEAM.test(n))) return;
      if (!(aSides || names.every((n) => NATIONS.includes(n)) || CRICKET_LEAGUES.some((l) => lname.toLowerCase().includes(l.toLowerCase())))) return;
      const side = (o) => ({ name: o.displayName || '', short: o.abbreviation || '', score: shortScore(o.score), logo: o.logo || '', color: o.color ? '#' + o.color : '' });
      const h = cs.find((x) => x.homeAway === 'home') || cs[0], a = cs.find((x) => x.homeAway === 'away') || cs[1];
      const state = e.status, start = Date.parse(e.date) || 0;
      const status = state === 'pre' ? whenLabel(start) : e.summary || (state === 'post' ? 'Result' : 'Live');
      const full = e.fullStatus || {};
      const note = state === 'pre' ? '' : plainE(full.longSummary || full.summary || '');
      out.push(gameOf({ id: e.id, sport: 'Cricket', league: lname.split(' 20')[0].trim(), home: side(h), away: side(a), state, status,
        detail: [e.title || e.eventType || '', (e.location || '').split(', ').pop()].filter(Boolean).join(' · '), start, leagueId: String(lg.id || ''), note: note !== status ? note : '' }));
    } catch (x) { } }); });
  return out;
}
async function cloudGames() {
  const all = (await Promise.all(LEAGUES.map(([c, n]) => soccer(c, n).catch(() => [])).concat([cricketGames().catch(() => [])]))).flat();
  const now = Date.now(), seenIds = new Set();
  const games = all.filter((g) => g.state === 'in' || (g.state === 'post' ? now - g.start < (g.sport === 'Cricket' ? 144 : 30) * 3600000 : g.start - now < (g.sport === 'Football' ? 5 : 4) * 864e5))
    .filter((g) => !seenIds.has(g.id) && seenIds.add(g.id));
  if (!games.length) return false;
  const rank = (g) => (g.state === 'in' ? 0 : g.state === 'post' ? 1 : 2);
  S.games = games.slice().sort((a, b) => (a.state !== 'in') - (b.state !== 'in') || a.league.localeCompare(b.league) || a.start - b.start).slice(0, 60);
  S.live = games.filter((g) => g.state === 'in').slice(0, 12);
  S.cricket = games.filter(ourCricket).sort((a, b) => a.start - b.start);
  return games.sort((a, b) => rank(a) - rank(b)).some((g) => g.live);
}

// Bayern (132) or Germany (481), as the TV's team page has it
const outcome = (g, team) => { const us = g.home.name.includes(team) ? g.home : g.away, them = us === g.home ? g.away : g.home;
  const a = parseInt(us.score, 10), b = parseInt(them.score, 10); return isNaN(a) || isNaN(b) ? '-' : a > b ? 'W' : a < b ? 'L' : 'D'; };
async function espnTable(code, name) {
  const j = await espn('https://site.api.espn.com/apis/v2/sports/soccer/' + code + '/standings', 600000);
  const g = (j.children && j.children[0]) || j;
  return { name, rows: g.standings.entries.map((e) => { const st = {}; (e.stats || []).forEach((s) => (st[s.name] = s));
    const n = (k) => (st[k] && isFinite(st[k].value) ? Math.round(st[k].value) : 0);
    const t = e.team, short = t.shortDisplayName === 'Bayern Munich' ? 'Bayern' : t.shortDisplayName || t.displayName;
    return { rank: n('rank'), team: short, logo: (t.logos && t.logos[0] && t.logos[0].href) || '', played: n('gamesPlayed'), gd: (st.pointDifferential && st.pointDifferential.displayValue) || '',
      points: n('points'), us: t.id === '132' }; }).sort((a, b) => a.rank - b.rank) };
}
async function espnLeaders() {
  const j = await espn(ESPN + '/ger.1/teams/132/roster', 3600000);
  const ps = (j.athletes || []).map((p) => { const st = {};
    (((p.statistics || {}).splits || {}).categories || []).forEach((c) => (c.stats || []).forEach((s) => (st[s.name] = Math.round(s.value || 0))));
    return { name: p.displayName, number: p.jersey || '', st }; });
  const top = (k, what) => ps.filter((p) => p.st[k] > 0).sort((a, b) => b.st[k] - a.st[k]).slice(0, 3).map((p) => ({ what, name: p.name, number: p.number, value: p.st[k] }));
  return top('totalGoals', 'Goals').concat(top('goalAssists', 'Assists'));
}
async function club(id, name) {
  const year = new Date().getFullYear();
  const fixtures = espn(ESPN + '/all/teams/' + id + '/schedule?fixture=true', 120000).then(events);
  const results = id === '132' ? Promise.all(['ger.1', 'uefa.champions', 'ger.dfb_pokal'].map((c) => espn(ESPN + '/' + c + '/teams/132/schedule', 600000).then(events).catch(() => [])))
    : Promise.all([year, year - 1].map((y) => espn(ESPN + '/all/teams/481/schedule?season=' + y, 600000).then(events).catch(() => [])));
  const tables = id === '132' ? Promise.all([espnTable('ger.1', 'Bundesliga').catch(() => null), espnTable('uefa.champions', 'Champions League').catch(() => null)]) : Promise.resolve([]);
  const lead = id === '132' ? espnLeaders().catch(() => []) : Promise.resolve([]);
  let fx = (await fixtures).filter((g) => g.state !== 'post').sort((a, b) => a.start - b.start);
  // around kick-off, the match's own summary has the live score
  const near = fx.find((g) => g.live || (g.start - Date.now() < 600000 && Date.now() - g.start < 3 * 3600000));
  if (near) { const m = await cloudMatch(near.id).catch(() => null); if (m && m.game) fx = fx.map((g) => (g.id === near.id ? m.game : g)).filter((g) => g.state !== 'post'); }
  const seenIds = new Set();
  const res = (await results).flat().filter((g) => g.state === 'post' && !seenIds.has(g.id) && seenIds.add(g.id)).sort((a, b) => b.start - a.start).slice(0, 8);
  const tl = (await tables).filter(Boolean);
  return { name, tables: tl, leaders: await lead, live: fx.find((g) => g.live) || null, next: fx.find((g) => g.state === 'pre') || null,
    fixtures: fx.filter((g) => g.state === 'pre').slice(0, 6), results: res.slice(0, 6).map((g) => Object.assign({}, g, { outcome: outcome(g, name) })), table: tl[0] || null };
}
async function espnNews(id) {
  const j = await espn(ESPN + '/all/news?limit=24&team=' + id, 1200000);
  const seenT = new Set();
  return (j.articles || []).filter((a) => a.type !== 'Media' && !a.premium && a.id && a.headline && !seenT.has(a.headline) && seenT.add(a.headline)).map((a) => {
    const im = (a.images || []).find((x) => /\/photo\//.test(x.url || '')) || (a.images || [])[0];
    return { id: String(a.id), title: a.headline.trim(), text: (a.description || '').trim(), image: (im && im.url) || '', at: Date.parse(a.published) || 0, by: (a.byline || '').trim() };
  }).sort((a, b) => b.at - a.at).slice(0, 10);
}
async function cloudTeams() {
  const [b, g, nb, ng] = await Promise.all([club('132', 'Bayern').catch(() => null), club('481', 'Germany').catch(() => null), espnNews('132').catch(() => null), espnNews('481').catch(() => null)]);
  if (b) S.bayern = b;
  if (g) S.germany = g;
  if (nb || ng) S.teamNews = { bayern: nb || (S.teamNews || {}).bayern || [], germany: ng || (S.teamNews || {}).germany || [] };
  return !!((b && b.live) || (g && g.live));
}

// a story in full: ESPN's text as paragraphs and headings
async function cloudStory(id) {
  const j = await espn('https://content.core.api.espn.com/v1/sports/news/' + encodeURIComponent(id), 86400000);
  const html = (((j.headlines || [])[0]) || {}).story || '';
  const doc = new DOMParser().parseFromString(html, 'text/html');
  const paras = [...doc.querySelectorAll('p, h2, h3, h4, li, blockquote')].filter((e) => !e.closest('li p, blockquote p') || e.tagName !== 'P')
    .map((e) => ({ text: e.textContent.replace(/[ \t ]+/g, ' ').trim(), head: /^H/.test(e.tagName) })).filter((p) => p.text);
  return clean({ ok: paras.length > 0, paras });
}

// a football match in full, from ESPN's summary (the TV adds FotMob's ratings and photos; the phone has ESPN's alone)
const STATS = [['possessionPct', 'possession'], ['totalShots', 'shots'], ['shotsOnTarget', 'shots on target'], ['wonCorners', 'corners'], ['saves', 'saves'], ['totalPasses', 'passes'],
  ['totalTackles', 'tackles'], ['offsides', 'offsides'], ['foulsCommitted', 'fouls'], ['yellowCards', 'yellow cards'], ['redCards', 'red cards']];
function kindOfPlay(type, text) {
  const t = (type || '').toLowerCase();
  if (t.includes('own-goal') || /^own goal/i.test(text)) return 'own';
  if (t.startsWith('goal') || t === 'penalty---scored' || text.startsWith('Goal!')) return t.includes('penalty') || /penalty(?! area)/i.test(text) ? 'pen' : 'goal';
  if (t.includes('red-card') || t.includes('second-yellow') || /second yellow/i.test(text) || (t.includes('card') && /red card/i.test(text))) return 'red';
  if (t.includes('yellow-card')) return 'yellow';
  if (t.startsWith('substitution')) return 'sub';
  if (t.startsWith('var') || text.startsWith('VAR')) return 'var';
  if (t === 'kickoff' || t === 'halftime' || ((t.startsWith('start-') || t.startsWith('end-')) && !t.includes('delay')) ||
    (!t && /^(Match ends|First Half begins|Second Half begins)|minutes? of added time/.test(text))) return 'whistle';
  if (/^(shot|attempt|penalty)|woodwork|post|bar/.test(t)) return 'chance';
  return null;
}
// each side's colour for the bars, as the TV's: readable on black (else white), and told apart from the other's
function tones(h, a) {
  const rgb = (x) => { const m = /^#?([0-9a-f]{6})$/i.exec(x || ''); if (!m) return null; const n = parseInt(m[1], 16); return [(n >> 16) / 255, ((n >> 8) & 255) / 255, (n & 255) / 255]; };
  const lum = (c) => { const f = (v) => (v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4)); return 0.2126 * f(c[0]) + 0.7152 * f(c[1]) + 0.0722 * f(c[2]); };
  const hex = (c) => '#' + c.map((v) => Math.round(v * 255).toString(16).padStart(2, '0')).join('');
  const ok = (c) => c && lum(c) > 0.04 && hex(c) !== '#8b8fa3';
  const near = (x, y) => Math.abs(x[0] - y[0]) + Math.abs(x[1] - y[1]) + Math.abs(x[2] - y[2]) < 0.5;
  const W = [1, 1, 1], B = [0x1b / 255, 0xa1 / 255, 0xe2 / 255];
  const home = ok(rgb(h)) ? rgb(h) : W;
  let away = ok(rgb(a)) ? rgb(a) : W;
  if (near(home, away)) away = near(home, W) ? B : W;
  return [hex(home), hex(away)];
}
async function cloudMatch(id) {
  const d = await espn(ESPN + '/all/summary?event=' + encodeURIComponent(id), 25000);
  const header = d.header, comp = header.competitions[0], cs = comp.competitors;
  const h = cs.find((x) => x.homeAway === 'home'), a = cs.find((x) => x.homeAway === 'away');
  const homeId = h.team.id, awayId = a.team.id, st = comp.status, type = st.type, state = type.state;
  const start = Date.parse(comp.date || header.date) || 0;
  const status = state === 'in' ? st.displayClock || type.shortDetail : state === 'post' ? type.shortDetail || 'FT' : kickoff(start);
  const venue = (((d.gameInfo || {}).venue) || {}).fullName || '';
  const game = gameOf({ id: String(id), sport: 'Football', league: tidyLeague((header.league || {}).name), home: sideOf(h, true), away: sideOf(a, true), state, status, detail: venue, start });
  const moments = (d.keyEvents || []).map((k) => {
    const t = k.type || {}, text = t.text || '';
    if (t.type === 'halftime') return { min: 'HT', kind: 'ht', who: '', extra: '', home: false };
    const kind = /Own Goal/i.test(text) ? 'own' : /Penalty/i.test(text) && (k.scoringPlay || /Scored/i.test(text)) ? 'pen' : k.scoringPlay || text.startsWith('Goal') ? 'goal' :
      /Red Card/i.test(text) ? 'red' : /Yellow Card/i.test(text) ? 'yellow' : /Substitution/i.test(text) ? 'sub' : null;
    if (!kind) return null;
    const who = (n) => ((((k.participants || [])[n] || {}).athlete) || {}).displayName || '';
    return { min: (k.clock || {}).displayValue || '', kind, who: who(0), extra: who(1), home: (k.team || {}).id === homeId };
  }).filter(Boolean);
  const box = {};
  ((d.boxscore || {}).teams || []).forEach((t) => { const side = t.homeAway || ((t.team || {}).id === homeId ? 'home' : 'away'); box[side] = {}; (t.statistics || []).forEach((s) => (box[side][s.name] = s.displayValue)); });
  const hs = box.home || {}, as = box.away || {};
  const num = (s) => parseFloat((/-?\d+(\.\d+)?/.exec(s || '') || [0])[0]) || 0;
  const stats = state === 'pre' ? [] : STATS.filter(([k]) => hs[k] != null && as[k] != null).map(([k, label]) => {
    const x = num(hs[k]), y = num(as[k]), pct = k === 'possessionPct';
    if (label === 'red cards' && x + y === 0) return null;
    return { label, home: pct ? Math.trunc(x) + '%' : hs[k], away: pct ? Math.trunc(y) + '%' : as[k], share: x + y ? x / (x + y) : 0.5 };
  }).filter(Boolean);
  const lineup = (side) => {
    const r = (d.rosters || []).find((x) => x.homeAway === side);
    if (!r) return null;
    const mine = moments.filter((m) => m.home === (side === 'home'));
    const last = {};
    (r.roster || []).forEach((p) => p.athlete && (last[p.athlete.displayName] = p.athlete.lastName || ''));
    const all = (r.roster || []).map((p) => {
      const name = (p.athlete || {}).displayName || '', subIn = !!p.subbedIn, subOut = !!p.subbedOut;
      const inFor = subIn ? ((mine.find((m) => m.kind === 'sub' && m.who === name) || {}).extra || '') : '';
      const subAt = (off) => ((mine.find((m) => m.kind === 'sub' && (off ? m.extra : m.who) === name) || {}).min || '');
      return { p: { n: p.jersey || '', name, pos: (p.position || {}).abbreviation || '', rating: '', goals: mine.filter((m) => (m.kind === 'goal' || m.kind === 'pen') && m.who === name).length,
        card: mine.some((m) => m.kind === 'red' && m.who === name) ? 'red' : mine.some((m) => m.kind === 'yellow' && m.who === name) ? 'yellow' : '',
        in: subIn, out: subOut, min: subIn ? subAt(false) : subOut ? subAt(true) : '', for: last[inFor] || inFor.split(' ').pop() }, starter: !!p.starter };
    });
    const xi = all.filter((x) => x.starter).map((x) => x.p);
    if (xi.length < 10) return null;
    return { formation: r.formation || '', coach: '', kind: 'Official', note: '', starters: xi, bench: all.filter((x) => !x.starter).map((x) => x.p).sort((p, q) => (q.in - p.in) || (parseInt(p.min, 10) || 0) - (parseInt(q.min, 10) || 0)) };
  };
  const rows = [];
  (((d.standings || {}).groups) || []).forEach((g) => (((g.standings || {}).entries) || []).forEach((e) => rows.push(e)));
  const facts = (teamId, bx) => {
    const row = rows.find((r) => r.id === teamId), rs = {};
    ((row || {}).stats || []).forEach((s) => (rs[s.name] = s.displayValue));
    const l5 = (d.lastFiveGames || []).find((x) => (x.team || {}).id === teamId);
    const form = ((l5 || {}).events || []).map((e) => { const home = e.homeTeamId === teamId, us = e[home ? 'homeTeamScore' : 'awayTeamScore'], them = e[home ? 'awayTeamScore' : 'homeTeamScore'];
      return e.gameResult ? { r: e.gameResult[0], score: us !== '' && them !== '' && us != null && them != null ? us + '–' + them : '', opp: (e.opponent || {}).abbreviation || (e.opponent || {}).displayName || '' } : null; }).filter(Boolean);
    return { rank: +rs.rank || 0, points: +rs.points || 0, record: row ? (rs.wins || 0) + 'W ' + (rs.ties || 0) + 'D ' + (rs.losses || 0) + 'L' : '',
      scored: state === 'pre' ? bx.totalGoals || '' : '', conceded: state === 'pre' ? bx.goalsConceded || '' : '', form, out: [] };
  };
  // the commentary, newest first: the key moments of ESPN's play-by-play (or its key events)
  const teamOf = {};
  (d.keyEvents || []).forEach((k) => (teamOf[k.id] = (k.team || {}).id));
  const line = (p, text, min, key) => { const t = String(text || '').trim(), kind = kindOfPlay(((p || {}).type || {}).type, t);
    if (!kind) return null;
    const tid = teamOf[(p || {}).id];
    return { key: (p && p.id) || key, min, kind, text: kind === 'sub' && /^Substitution/i.test(t) && t.includes('. ') ? t.slice(t.indexOf('. ') + 2) : t, home: tid === homeId ? true : tid === awayId ? false : null }; };
  const plays = d.commentary || [];
  const lines = state === 'pre' ? [] : (plays.length ? plays.map((c) => line(c.play, c.text || (c.play || {}).text, ((c.time || {}).displayValue) || (((c.play || {}).clock || {}).displayValue) || '', 'c' + c.sequence))
    : (d.keyEvents || []).map((k, i) => line(k, k.text, (k.clock || {}).displayValue || '', 'k' + i))).filter(Boolean).reverse();
  const keys = new Set();
  const commentary = lines.filter((l) => !keys.has(l.key) && keys.add(l.key)).slice(0, 80);
  // the earlier meetings (friendlies left out), from this match's sides
  let h2h = null;
  const series = (d.seasonseries || []).find((s) => s.type === 'head-to-head');
  if (series) {
    const ms = (series.events || []).map((e) => {
      if (!((e.statusType || {}).completed || e.status === 'post') || /friendl/i.test(e.competitionName || '')) return null;
      const eh = (e.competitors || []).find((x) => x.homeAway === 'home'), ea = (e.competitors || []).find((x) => x.homeAway === 'away');
      if (!eh || !ea) return null;
      const atHome = (eh.team || {}).id === homeId ? true : (eh.team || {}).id === awayId ? false : null;
      const hg = parseInt(eh.score, 10), ag = parseInt(ea.score, 10), t = Date.parse(e.date);
      if (atHome == null || isNaN(hg) || isNaN(ag) || !t || Math.abs(t - start) < 6 * 3600000) return null;
      return { at: t, comp: tidyLeague(e.competitionName || ''), homeAtHome: atHome, hg: atHome ? hg : ag, ag: atHome ? ag : hg };
    }).filter(Boolean).sort((x, y) => y.at - x.at);
    if (ms.length) h2h = { wins: ms.filter((m) => m.hg > m.ag).length, draws: ms.filter((m) => m.hg === m.ag).length, losses: ms.filter((m) => m.hg < m.ag).length,
      since: new Date(ms[ms.length - 1].at).getUTCFullYear(), meetings: ms.slice(0, 5) };
  }
  const [homeTone, awayTone] = tones(game.home.color, game.away.color);
  return { ok: true, game, venue, moments, stats, homeLineup: lineup('home'), awayLineup: lineup('away'), homeFacts: facts(homeId, hs), awayFacts: facts(awayId, as),
    commentary, h2h, homeTone, awayTone };
}

// a cricket scorecard, from ESPN's summary (as the TV's: each innings' batters with how they were out, and the bowlers)
async function cloudScorecard(leagueId, id, g) {
  const d = await espn(ESPN_CRICKET + '/site/v2/sports/cricket/' + encodeURIComponent(leagueId) + '/summary?event=' + encodeURIComponent(id), 45000);
  const header = d.header, comp = header.competitions[0], st = comp.status || {}, state = ((st.type || {}).state) || '', kind = ((st.type || {}).description) || '';
  const summary = plainE(st.summary || '').replace(/ & /g, ' and ') || kind;
  const playing = state === 'in' && !STOPPED.test(kind) && !STOPPED.test(summary);
  const statMap = (cats) => { const o = {}; (cats || []).forEach((c) => (c.stats || []).forEach((s) => (o[s.name] = s.displayValue))); return o; };
  const heads = {};
  (comp.competitors || []).forEach((c) => (c.linescores || []).filter((l) => l.isBatting).forEach((l) => {
    const allOut = /all out/i.test(l.description || '') || l.wickets >= 10, dec = /dec/i.test(l.description || '');
    heads[l.period] = { team: (c.team || {}).displayName || '', l, overs: l.overs, allOut, dec, text: (allOut ? '' + l.runs : l.runs + '/' + l.wickets) + (dec ? 'd' : '') };
  }));
  const last = Math.max(0, ...Object.keys(heads).map(Number));
  const lh = heads[last];
  const lgen = lh ? statMap(((lh.l.statistics || {}).categories)) : {};
  const current = lh && state === 'in' && !lh.allOut && !lh.dec && !(+lgen.ballLimit > 0 && +lgen.balls >= +lgen.ballLimit) ? last : -1;
  const howOut = (c, out) => ({ c: 'caught', b: 'bowled', lbw: 'lbw', st: 'stumped', ro: 'run out', 'run out': 'run out', 'not out': 'not out', hw: 'hit wicket' })[String(c || '').toLowerCase()] || (c || (out ? 'out' : 'not out'));
  const bat = {}, bowl = {};
  (d.rosters || []).forEach((r) => { const team = (r.team || {}).displayName || '';
    (r.roster || []).forEach((p) => { const a = p.athlete || {};
      (p.linescores || []).forEach((ls) => (ls.linescores || []).forEach((inner) => {
        const s = statMap(((inner.statistics || {}).categories));
        if (s.batted === '1') { const out = s.outs === '1';
          (bat[ls.period] = bat[ls.period] || []).push({ team, id: a.id, name: a.displayName || '', out: howOut(s.dismissalCard, out), runs: +s.runs || 0, balls: +s.ballsFaced || 0, fours: +s.fours || 0, sixes: +s.sixes || 0, notOut: !out, pos: +s.battingPosition || 99 }); }
        if (s.overs && s.overs !== '0') (bowl[ls.period] = bowl[ls.period] || []).push({ team, name: a.displayName || '', overs: s.overs, maidens: +s.maidens || 0, runs: +s.conceded || 0, wickets: +s.wickets || 0, econ: s.economyRate !== '-' ? s.economyRate || '' : '', pos: +s.bowlingPosition || 99 });
      }));
    });
  });
  const periods = [...new Set(Object.keys(heads).concat(Object.keys(bat)).map(Number))].sort((x, y) => x - y);
  const innings = periods.map((n) => {
    const h = heads[n], bs = bat[n] || [];
    const team = h ? h.team : (bs[0] || {}).team;
    if (!team) return null;
    const how = {}, outHow = {};
    ((((h || {}).l || {}).statistics || {}).overs || []).forEach((grp) => (grp || []).forEach((o) => (o.wicket || []).forEach((w) => { const t = plainE(w.shortText || ''); if (t) how[w.number] = t; })));
    (((h || {}).l || {}).fow || []).forEach((f) => { const a = f.athlete || {}; if (how[f.wicketNumber] && a.id) outHow[a.id] = how[f.wicketNumber]; });
    const ist = h ? statMap(((h.l.statistics || {}).categories)) : {};
    return { team, total: h ? h.text : '' + bs.reduce((s, b) => s + b.runs, 0), overs: h ? String(h.overs || '').replace(/\.0$/, '') : '', rate: ist.runRate && ist.runRate !== '-' ? ist.runRate : '', current: n === current,
      batters: bs.filter((b) => b.team === team).sort((x, y) => x.pos - y.pos).map((b) => ({ name: b.name, out: outHow[b.id] || (b.notOut ? (n === current && playing ? 'batting' : 'not out') : b.out), runs: b.runs, balls: b.balls, fours: b.fours, sixes: b.sixes, notOut: b.notOut })),
      bowlers: (bowl[n] || []).filter((b) => b.team !== team).sort((x, y) => x.pos - y.pos).map((b) => ({ name: b.name, overs: b.overs, maidens: b.maidens, runs: b.runs, wickets: b.wickets, econ: b.econ })) };
  }).filter(Boolean);
  const note = (t) => (((d.notes || []).find((x) => x.type === t)) || {}).text || '';
  const sides = (comp.competitors || []).map((c) => (c.team || {}).displayName || '');
  // each side's line: its innings ("216/9", "356 & 133/3"), its overs while batting
  const lines = (comp.competitors || []).map((c) => {
    const name = (c.team || {}).displayName || '', batting = current >= 0 && heads[current].team === name;
    return { name, short: (c.team || {}).abbreviation || '', score: Object.keys(heads).map(Number).sort((x, y) => x - y).filter((n) => heads[n].team === name).map((n) => heads[n].text).join(' & '),
      overs: batting ? String(heads[current].overs || '').replace(/\.0$/, '') : '', batting };
  });
  const bb = await cloudBalls(leagueId, id).catch(() => null);
  return { ok: true, title: comp.description || (header.title || '').split(' (')[0] || (g ? g.home.name + ' v ' + g.away.name : sides.join(' v ')), league: tidyLeague((header.league || {}).name),
    status: summary, live: playing, state, venue: (((d.gameInfo || {}).venue) || {}).fullName || '', toss: plainE(note('toss').replace(/ ,/g, ',')), innings, sides: lines,
    balls: bb ? bb.balls : [], crr: bb ? bb.crr : '', rrr: bb ? bb.rrr : '', chase: bb ? bb.chase : '' };
}
// ball by ball from ESPN's commentary, as the TV reads it: 25 balls a page, oldest first; the last page (remembered)
// and the one before
const ballPages = new Map();
async function cloudBalls(leagueId, id) {
  const base = ESPN_CRICKET + '/site/v2/sports/cricket/' + encodeURIComponent(leagueId) + '/playbyplay?event=' + encodeURIComponent(id);
  const page = async (p) => ((await espn(base + '&page=' + p, 8000)) || {}).commentary || {};
  let p = ballPages.get(id) || Math.max(1, +((await page(1)).pageCount) || 1);
  let last = await page(p);
  if ((+last.pageCount || p) > p) { p = +last.pageCount; last = await page(p); }
  ballPages.set(id, p);
  const items = (p > 1 ? ((await page(p - 1)).items || []) : []).concat(last.items || []);
  const fig = (n) => (Number.isFinite(+n) && +n > 0 ? (+n).toFixed(2) : '');
  const seen = new Set();
  const balls = items.map((o) => {
    const ov = o.over || {}, what = String((o.playType || {}).description || '').toLowerCase(), runs = +o.scoreValue || 0;
    if (!(+ov.number > 0)) return null;
    const out = ((o.dismissal || {}).dismissal) || what === 'out';
    const [t, c] = out ? ['wicket', 'W'] : /wide/.test(what) ? ['extra', runs > 1 ? runs + 'wd' : 'wd'] : /no ball/.test(what) ? ['extra', runs > 1 ? runs + 'nb' : 'nb'] :
      /leg bye/.test(what) ? ['extra', runs + 'lb'] : /bye/.test(what) ? ['extra', runs + 'b'] : what === 'six' || runs === 6 ? ['six', '6'] : what === 'four' || runs === 4 ? ['four', '4'] : runs === 0 ? ['dot', '•'] : ['runs', '' + runs];
    return { k: String(o.id || o.sequence), i: +((o.innings || {}).number) || +o.period || 0, o: +ov.number, l: Number.isFinite(+ov.overs) ? (+ov.overs).toFixed(1) : '', c, t, line: String(o.shortText || ''), or: +ov.runs || 0, ow: +ov.wickets || 0 };
  }).filter((b) => b && !seen.has(b.k) && seen.add(b.k));
  if (!balls.length) return null;
  const inn = balls[balls.length - 1].i, li = (items[items.length - 1] || {}).innings || {};
  // ("chase", never "need": that word in a reply means the TV wants the pairing code)
  const chase = +li.target > 0 && +li.remainingRuns > 0 && +li.remainingBalls > 0 ? 'need ' + li.remainingRuns + ' from ' + li.remainingBalls + ' balls' : '';
  return { balls: balls.filter((b) => b.i === inn).slice(-50), crr: fig(li.runRate), rrr: fig(li.requiredRunRate), chase };
}

// with the TV off: its pages that ask it for more (a match, a scorecard, a story) ask ESPN instead
const CLOUD = {
  match: (q) => cloudMatch(q.id),
  cricket: (q) => cloudScorecard(q.league, q.id),
  story: (q) => cloudStory(q.id),
};
let sportsAt = 0, sportsLive = false;
async function cloudSports() {
  if (!S || Date.now() - sportsAt < (sportsLive ? 110000 : 590000)) return false;
  sportsAt = Date.now();
  const [a, b] = await Promise.all([cloudGames().catch(() => false), cloudTeams().catch(() => false)]);
  sportsLive = !!(a || b);
  return true;
}

/* ---------------------------------------------------------------- the weather from the internet, with the TV off */
// Away from home with the TV off (no answer for five minutes), the weather comes from Open-Meteo straight, as the TV
// gets it (Dubai in full, Mannar and Mumbai), every half hour; the rest stays as the TV last said it.
const CITIES = [['Dubai', 'United Arab Emirates', 25.2048, 55.2708, 'Asia/Dubai'], ['Mannar', 'Sri Lanka', 8.981, 79.9044, 'Asia/Colombo'], ['Mumbai', 'India', 19.076, 72.8777, 'Asia/Kolkata']];
const skyOf = (c) => c <= 1 ? 'Clear' : c === 2 ? 'PartlyCloudy' : c === 3 ? 'Cloudy' : c === 45 || c === 48 ? 'Fog' : c >= 51 && c <= 57 ? 'Drizzle' : c >= 61 && c <= 67 ? 'Rain' :
  c >= 80 && c <= 82 ? 'Showers' : (c >= 71 && c <= 77) || c === 85 || c === 86 ? 'Snow' : c >= 95 ? 'Storm' : 'Cloudy';
const condOf = (c, day) => c === 0 ? (day ? 'Sunny' : 'Clear') : c === 1 ? (day ? 'Mostly sunny' : 'Mostly clear') : ({ 2: 'Partly cloudy', 3: 'Cloudy', 45: 'Fog', 48: 'Fog', 51: 'Drizzle', 53: 'Drizzle', 55: 'Drizzle',
  56: 'Freezing drizzle', 57: 'Freezing drizzle', 61: 'Light rain', 63: 'Rain', 65: 'Heavy rain', 66: 'Freezing rain', 67: 'Freezing rain', 71: 'Snow', 73: 'Snow', 75: 'Snow', 77: 'Snow',
  80: 'Showers', 81: 'Showers', 82: 'Heavy showers', 85: 'Snow showers', 86: 'Snow showers', 95: 'Thunderstorm', 96: 'Thunderstorm with hail', 99: 'Thunderstorm with hail' })[c] || 'Cloudy';
const compass = (d) => ['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW'][Math.round((((d % 360) + 360) % 360) / 45) % 8];
const aqiSaid = (a) => a <= 50 ? 'Good' : a <= 100 ? 'Moderate' : a <= 150 ? 'Unhealthy for some' : a <= 200 ? 'Unhealthy' : a <= 300 ? 'Very unhealthy' : 'Hazardous';
// Open-Meteo's code for the sky is now and then stuck at "clear" in the rain: checked against the rain and the cloud in
// the same answer, as the TV does it (Weather.trueCode)
const trueCode = (code, mm, cloud) => code > 3 ? code : mm >= 0.1 ? (mm < 0.25 ? 51 : mm < 2.5 ? 61 : mm < 7.6 ? 63 : 65) : Math.max(code, !(cloud >= 25) ? 0 : cloud < 50 ? 1 : cloud < 88 ? 2 : 3);
function trueCodes(c, h, d) {
  c.weather_code = trueCode(c.weather_code, (c.precipitation || 0) * 3600 / (c.interval || 3600), c.cloud_cover);
  h.weather_code = h.weather_code.map((x, i) => x == null ? x : trueCode(x, (h.precipitation || [])[i] || 0, (h.cloud_cover || [])[i]));
  d.weather_code = d.weather_code.map((x, i) => {
    const l = h.weather_code.filter((_, k) => h.time[k].startsWith(d.time[i]) && +h.time[k].slice(11, 13) >= 6 && +h.time[k].slice(11, 13) <= 21), wet = l.filter((y) => y > 48);
    if (x > 3 || !l.length) return x;
    if (wet.length && ((d.precipitation_sum || [])[i] >= 1 || wet.length >= 3)) return Math.max(...wet);
    return Math.max(x, [0, 1, 2, 3].reduce((a, y) => { const n = l.filter((z) => z === y).length * 10 + y; return n > a[1] && n > 9 ? [y, n] : a; }, [x, 0])[0]);
  });
}
async function skyFor([city, country, lat, lon, tz], full) {
  const at = '?latitude=' + lat + '&longitude=' + lon + '&timezone=' + encodeURIComponent(tz);
  const [f, air] = await Promise.all([
    fetch('https://api.open-meteo.com/v1/forecast' + at + '&current=temperature_2m,apparent_temperature,relative_humidity_2m,weather_code,wind_speed_10m,wind_direction_10m,is_day,uv_index,surface_pressure,cloud_cover,visibility,precipitation' +
      '&hourly=temperature_2m,weather_code,is_day,precipitation_probability,precipitation,cloud_cover&daily=weather_code,precipitation_sum,temperature_2m_max,temperature_2m_min,sunrise,sunset,precipitation_probability_max&forecast_days=8').then((r) => r.json()),
    full ? fetch('https://air-quality-api.open-meteo.com/v1/air-quality' + at + '&current=us_aqi,pm2_5').then((r) => r.json()).catch(() => null) : null]);
  const c = f.current, h = f.hourly, d = f.daily, day = c.is_day === 1, a = (air && air.current) || {};
  trueCodes(c, h, d);
  const start = Math.max(0, h.time.findIndex((t) => t.startsWith(c.time.slice(0, 13))));
  const hours = h.time.slice(start, start + 24).map((t, k) => ({ label: k ? t.slice(11) : 'Now', temp: Math.round(h.temperature_2m[start + k]), sky: skyOf(h.weather_code[start + k]),
    day: h.is_day[start + k] === 1, rain: (h.precipitation_probability || [])[start + k] || 0 }));
  const days = d.time.slice(1, 8).map((t, k) => { const i = k + 1, dt = new Date(t + 'T12:00:00Z');
    return { day: dt.toLocaleDateString('en-GB', { weekday: 'short', timeZone: 'UTC' }), date: dt.getUTCDate() + ' ' + dt.toLocaleDateString('en-GB', { month: 'short', timeZone: 'UTC' }),
      high: Math.round(d.temperature_2m_max[i]), low: Math.round(d.temperature_2m_min[i]), sky: skyOf(d.weather_code[i]), rain: (d.precipitation_probability_max || [])[i] || 0, condition: condOf(d.weather_code[i], true) }; });
  return { city, country, temp: Math.round(c.temperature_2m), feels: Math.round(c.apparent_temperature), condition: condOf(c.weather_code, day), sky: skyOf(c.weather_code), day,
    high: Math.round(d.temperature_2m_max[0]), low: Math.round(d.temperature_2m_min[0]), humidity: Math.round(c.relative_humidity_2m), wind: Math.round(c.wind_speed_10m), windFrom: compass(c.wind_direction_10m),
    uv: Math.round(c.uv_index || 0), sunrise: d.sunrise[0].slice(11), sunset: d.sunset[0].slice(11), aqi: a.us_aqi == null ? null : a.us_aqi, aqiLabel: a.us_aqi == null ? '' : aqiSaid(a.us_aqi),
    pm25: a.pm2_5 == null ? null : Math.round(a.pm2_5), at: Date.now(), visibility: Math.round((c.visibility || 0) / 1000), pressure: Math.round(c.surface_pressure || 0), cloud: Math.round(c.cloud_cover || 0),
    time: new Date().toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit', timeZone: tz }), hours, days };
}
let cloudAt = 0;
async function cloud() {
  if (!AWAY || !S || Date.now() - seen < 300000) return;
  let changed = false;
  if (Date.now() - cloudAt >= 1800000) {
    const all = await Promise.all(CITIES.map((c, i) => skyFor(c, i === 0).catch(() => null)));
    if (all[0]) {
      cloudAt = Date.now();
      S.weather = Object.assign({}, S.weather, all[0]);
      const cities = all.slice(1).filter(Boolean).map((w) => Object.assign({}, w, { hours: w.hours.slice(0, 12) }));
      if (cities.length) S.cities = cities;
      changed = true;
    }
  }
  if (await cloudSports()) changed = true;
  await getFeeds();
  if (feedsIn()) changed = true;
  if (!changed || Date.now() - seen < 300000) return;
  offline(true);
  if (!page) drawStart();
  else if (pivot && !STILL.concat(['match', 'story']).includes(page.id)) pivot.panels().forEach((_, i) => redrawPanel(i));
}

/* ---------------------------------------------------------------- pull to refresh */
// Down from the top of Start or of a page's item: the word at the top says when to let go; then what is on show is
// asked for again (a match its match, anything else the TV's whole state), with the dots while it comes.
function refreshNow() {
  if (page && page.id === 'match') return busy(loadMatch());
  if (page && page.id === 'story') { page.data = null; return drawPage(''); }
  lastSig = '';
  return busy(load()).then(() => { if (page && pivot) pivot.panels().forEach((_, i) => redrawPanel(i)); });
}
(() => {
  let y0 = null, x0 = 0, pulled = 0;
  const disc = $('#pull');
  const atTop = () => (page ? ((pivot && pivot.panel(pivot.at)) || {}).scrollTop || 0 : window.scrollY) <= 0;
  const reset = () => { pulled = 0; disc.classList.add('off'); disc.style.opacity = ''; disc.style.transform = ''; };
  addEventListener('touchstart', (e) => {
    y0 = null;
    if (e.touches.length !== 1 || !atTop() || !$('#gate').hidden || sheetUp || disc.classList.contains('spin') || e.target.closest('.touch,.pad,.keys,.deck,[data-grip],input,textarea,select,#bar,#now')) return;
    y0 = e.touches[0].clientY; x0 = e.touches[0].clientX; pulled = 0; disc.classList.remove('off');
  }, { passive: true });
  addEventListener('touchmove', (e) => {
    if (y0 == null) return;
    const dy = e.touches[0].clientY - y0, dx = e.touches[0].clientX - x0;
    if (dy < 0 || Math.abs(dx) > Math.max(12, dy)) { y0 = null; reset(); return; }
    pulled = dy;
    const p = Math.min(1, dy / 130);
    disc.style.opacity = Math.min(1, dy / 50);
    disc.style.transform = 'translateY(' + (-56 + Math.min(96, dy * .62)) + 'px)';
    disc.style.setProperty('--p', p);
  }, { passive: true });
  addEventListener('touchend', () => {
    if (y0 == null) return;
    const go = pulled > 120; y0 = null; reset();
    if (!go) return;
    disc.classList.add('spin'); disc.style.setProperty('--p', .8);
    const at = Date.now();
    Promise.resolve(refreshNow()).catch(() => { }).then(() => setTimeout(() => { disc.classList.remove('spin'); reset(); }, Math.max(0, 600 - (Date.now() - at))));
  }, { passive: true });
  addEventListener('touchcancel', () => { y0 = null; reset(); }, { passive: true });
})();

/* ---------------------------------------------------------------- search: everything Haven knows */
// As you type: the pages, the TV's apps, the games (Bayern's, Germany's, the cricket, today's), the news, the radio's
// stations, the cities; then the TV's catalogue for films and series. Each answer does what it says.
const PAGE_WORDS = {
  weather: 'weather forecast rain temperature hot humidity uv sunrise sunset', bayern: 'bayern football soccer bundesliga champions league germany table scorers',
  all: 'all sections everything pages menu list', cricket: 'cricket sri lanka india scores test odi t20 rankings scorecard', money: 'money rupee rupees lkr inr gold fuel petrol exchange rate convert dirham aed',
  news: 'news headlines stories', calendar: 'calendar holidays events month',
  dates: 'dates birthday birthdays anniversary renewal visa emirates id passport mulkiya registration insurance licence bill bills rent', reminders: 'reminders reminder remind remember alarm medicine alert', clocks: 'clocks time world zones', verse: 'verse bible scripture',
  notes: 'notifications', films: 'films movies series shows netflix prime shahid top 10', radio: 'radio stations music listen', youtube: 'youtube videos',
  settings: 'settings accent colour color night alerts anywhere pair key', remote: 'remote keys inputs hdmi type power on off volume mute', apps: 'apps launch',
  timer: 'timer countdown minutes', night: 'film night swipe match together vote pick', tvnotes: 'notes note memo message leave', shopping: 'shopping list groceries buy market supermarket', style: 'style theme dark light colour color wallpaper clock look', usage: 'screen time usage watched hours wellbeing', arrange: 'arrange order reorder hide move home rows apps tiles', photos: 'photos pictures images send', ac: 'air con ac aircon cool schedules press',
};
let everyList = [];
function everything(words) {
  const w = words.toLowerCase().trim(), has = (x) => String(x || '').toLowerCase().includes(w);
  const out = [];
  const add = (g, t, s, ic, go) => { everyList.push(go); out.push({ g, t, s, ic, i: everyList.length - 1 }); };
  everyList = [];
  if (!remOld() && /^(please )?(set (a )?)?remind(er)?\b.*\s\S/i.test(words)) add('reminder', words.replace(/^(please )?(set (a )?)?remind(er)?( me| us)?( to| for| about)?\s*/i, '').replace(/^./, (c) => c.toUpperCase()), 'the TV reminds you', 'ring', () => remAdd({ text: words }));
  Object.keys(PAGE_WORDS).filter((k) => PAGES[k] && (has(PAGES[k].name) || PAGE_WORDS[k].split(' ').some((x) => x.startsWith(w))))
    .slice(0, 5).forEach((k) => add('pages', PAGES[k].name, 'open', 'grid', () => open(k, 0)));
  (S.apps || []).filter((a) => has(a.label)).slice(0, 6).forEach((a) => add('apps on the TV', a.label, 'opens on the TV', 'tv', () => act('launch', q('pkg', a.pkg))));
  const seenG = new Set(), b = S.bayern || {}, de = S.germany || {};
  [].concat(S.live || [], S.cricket || [], b.live ? [b.live] : [], b.fixtures || [], b.results || [], de.fixtures || [], de.results || [], S.games || [])
    .filter((g) => g && g.home && !seenG.has(g.id) && seenG.add(g.id) && (has(g.home.name) || has(g.away.name) || has(g.league)))
    .slice(0, 8).forEach((g) => add('games', g.home.name + ' v ' + g.away.name, [g.league, g.state === 'pre' ? dayOf(g.start) + ' ' + hm(g.start) : g.home.score + '–' + g.away.score + ' · ' + g.status].join(' · '),
      g.sport === 'Cricket' ? 'trophy' : 'trophy', () => openGame(g)));
  const seenN = new Set(), tn = S.teamNews || {};
  [].concat((tn.bayern || []).map((n) => Object.assign({ espn: 1 }, n)), (tn.germany || []).map((n) => Object.assign({ espn: 1 }, n)), S.news || [], ...((feeds && feeds.sections) || []).map((sec) => sec.stories))
    .filter((n) => n && n.title && !seenN.has(n.title) && seenN.add(n.title) && (has(n.title) || has(n.summary || n.text)))
    .slice(0, 8).forEach((n) => add('news', n.title, [n.source || n.by || 'ESPN', storyAgo(n) || (n.at ? ago(n.at) : '')].filter(Boolean).join(' · '), 'chat',
      () => (n.espn ? open('story', 0, n) : open('news', 0))));
  ((S.radio && S.radio.rows) || []).forEach((row) => row.stations.filter((st) => has(st.name) || has(st.line)).forEach((st) =>
    out.length < 60 && add('radio', st.name, 'plays on the TV · ' + (st.line || row.title), 'radio', () => act('radio', q('id', st.id)))));
  const cities = [].concat(S.weather ? [S.weather] : [], S.cities || []);
  cities.forEach((c, i) => { if (has(c.city)) add('weather', c.city, c.temp + '° · ' + String(c.condition || '').toLowerCase(), 'sun', () => open('city', 0, i)); });
  (S.clocks || []).filter((c) => has(c.city)).slice(0, 4).forEach((c) => add('clocks', c.city, c.time + ' · ' + c.day, 'clock', () => open('clocks', 0)));
  return out;
}
const RECENT = 'metro-searches';
const recentSearches = () => { try { return JSON.parse(localStorage.getItem(RECENT) || '[]'); } catch (e) { return []; } };
function rememberSearch(w) { try { localStorage.setItem(RECENT, JSON.stringify([w].concat(recentSearches().filter((x) => x.toLowerCase() !== w.toLowerCase())).slice(0, 8))); } catch (e) { } }
function searchPage() {
  const r = recentSearches();
  return '<div class="row" style="margin-top:4px"><input id="every" type="search" placeholder="films, apps, teams, news, stations…" enterkeyhint="search" autocomplete="off" autocapitalize="off" spellcheck="false"></div>' +
    '<div id="everyout">' + (r.length ? '<div class="sec">lately</div><div class="chips">' + r.map((x) => '<button class="chip" data-again="' + esc(x) + '">' + esc(x) + '</button>').join('') + '</div>' :
    '<p class="sub" style="margin-top:14px">Everything Haven knows: the pages, the TV\'s apps, the games, the news, the radio, the cities; and every film and series, with where it streams.</p>') + '</div>';
}
function wireSearch(panel) {
  const input = panel.querySelector('#every');
  if (!input) return;
  const box = panel.querySelector('#everyout');
  let tLocal = 0, tFilms = 0, asked = '';
  const draw = (words, films, note) => {
    const local = everything(words);
    const groups = [];
    local.forEach((x) => { let g = groups.find((y) => y.g === x.g); if (!g) groups.push(g = { g: x.g, l: [] }); g.l.push(x); });
    let html = groups.map((g) => '<div class="sec">' + esc(g.g) + '</div>' + g.l.map((x) => '<div class="item tap" data-every="' + x.i + '"><span class="eic">' + ico(x.ic) + '</span><div class="grow"><div class="t ellip">' +
      esc(x.t) + '</div><div class="s ellip">' + esc(x.s) + '</div></div>' + chev + '</div>').join('')).join('');
    if (films && films.length) {
      const base = picked.length;
      films.forEach((t) => picked.push(t));
      html += '<div class="sec">films and series</div>' + films.map((t, i) => '<div class="item tap" data-t="' + (base + i) + '"><img class="thumb" src="' + esc(t.poster) + '" alt="" loading="lazy"><div class="grow"><div class="t">' +
        esc(t.title) + '</div><div class="s">' + esc([t.kind, t.year, (t.genres || [])[0]].filter(Boolean).join(' · ')) + '</div>' + (t.svc ? '<div class="s">' + svcTag(t) + '</div>' : '') + '</div>' + chev + '</div>').join('');
    }
    box.innerHTML = (html || '') + (note ? '<p class="sub" style="margin-top:12px">' + esc(note) + '</p>' : '') || none('Nothing for “' + words + '”');
    box.querySelectorAll('[data-every]').forEach((el) => { press(el); el.onclick = () => { rememberSearch(words); const go = everyList[+el.dataset.every]; if (go) go(); }; });
    box.querySelectorAll('[data-t]').forEach((el) => { press(el); el.onclick = () => { rememberSearch(words); openTitle(picked[+el.dataset.t]); }; });
  };
  const run = () => {
    const words = input.value.trim();
    clearTimeout(tLocal); clearTimeout(tFilms);
    if (words.length < 2) { box.innerHTML = words ? '' : searchPage().replace(/^[\s\S]*?<div id="everyout">/, '').replace(/<\/div>$/, ''); wireAgain(); return; }
    tLocal = setTimeout(() => draw(words, null, 'looking in the TV\'s catalogue…'), 120);
    tFilms = setTimeout(async () => {
      asked = words;
      const j = await call('find', q('q', words), 15000).catch(() => null);
      if (asked !== words || input.value.trim() !== words) return;
      draw(words, j && j.ok ? j.items : null, j && j.ok ? (j.items.length ? '' : '') : 'Films and series come from the TV: it didn\'t answer');
    }, 550);
  };
  const wireAgain = () => box.querySelectorAll('[data-again]').forEach((c) => (c.onclick = () => { input.value = c.dataset.again; run(); }));
  input.addEventListener('input', run);
  input.addEventListener('keydown', (e) => { if (e.key === 'Enter') { input.blur(); if (input.value.trim().length > 1) rememberSearch(input.value.trim()); } });
  wireAgain();
  // straight in: the keyboard comes up with the page (the tap that opened it lets the phone show it)
  try { input.focus({ preventScroll: true }); } catch (e) { }
}

/* ---------------------------------------------------------------- live */
// What is playing, the radio, the AC, the timer and the notifications, every four seconds while the app is open:
// only what changed is drawn again (the tiles that show it on Start; the page's item that shows it).
let liveSig = '';
async function live() {
  if (document.hidden || !S || (!code && !token && !AWAY)) return;
  const j = await call('live', '', 5000).catch(() => null);
  if (!j || j.need) return;
  fine(); seen = Date.now();
  const sig = JSON.stringify(j);
  if (sig === liveSig) return;
  const first = !liveSig;
  liveSig = sig;
  if (j.radio && S.radio) j.radio = Object.assign({}, S.radio, j.radio);
  Object.assign(S, j);
  drawNow();
  if (first) return;
  if (!page) { redrawTiles(); drawStatus(); }
  else if (['radio', 'remote', 'timer', 'notes', 'ac'].includes(page.id) && pivot) redrawPanel(pivot.at);
}
setInterval(live, 4000);

/* ---------------------------------------------------------------- start */
// the page's own check for a newer app (in index.html) leaves a page that is open alone
window.metroOnPage = () => !!page;
document.addEventListener('visibilitychange', () => { if (!document.hidden) { if (AWAY) Relay.wake(); load(); live(); } });
setInterval(() => {
  if (document.hidden) return;
  if (page && page.id === 'match' && page.show && page.show.state === 'in') return page.show.sport === 'Cricket' ? undefined : loadMatch();
  if (!(page && STILL.concat(['match', 'story']).includes(page.id))) load();
  cloud();
  getFeeds().then((got) => { if (got && page && page.id === 'news' && pivot) drawPage(''); });
}, 30000);
setInterval(() => { if (!page && S) drawStatus(); }, 15000);
// a live scorecard, ball by ball: every 10 s
setInterval(() => { if (!document.hidden && page && page.id === 'match' && page.show && page.show.sport === 'Cricket' && page.show.state === 'in') loadMatch(); }, 10000);
// away from home, the TV's app icons come through the relay too
if (AWAY) new MutationObserver(() => document.querySelectorAll('img[data-icon]:not([src])').forEach((im) => {
  im.setAttribute('src', 'data:,');
  Relay.icon(im.dataset.icon).then((u) => { if (u) im.src = u; });
})).observe(document.body, { childList: true, subtree: true });
async function boot() {
  getFeeds();
  if (AWAY) { if (!(await Relay.ready())) return pairGate(); }
  const j = await call('hello', '', AWAY ? 9000 : 6000).catch(() => null);
  if (!j) { offline(true); setTimeout(load, 3000); cloud(); return; }
  if (j.need) { gate(); if (j.need === 'wait') toast(j.line); } else load();
}
(async () => {
  // what the TV said last time, at once; then the TV's answer now
  try {
    const kept = (code || token || AWAY) && clean(JSON.parse(localStorage.getItem('metro-state') || 'null'));
    seen = +(localStorage.getItem('metro-seen') || 0);
    if (kept) { S = kept; applyAccent(); drawStart(); $('#start').classList.add('back-in'); }
    else $('#startBody').innerHTML = '<div class="greet"><b class="skel" style="width:60%;height:40px;display:block"></b></div><div class="skel" style="margin-top:20px;aspect-ratio:16/10"></div>' +
      '<p class="sub" style="margin-top:16px">getting everything from the TV…</p>';
  } catch (e) { }
  boot();
})();
