'use strict';
/* ===== Helfer ===== */
const $ = (s, r = document) => r.querySelector(s);
const $$ = (s, r = document) => [...r.querySelectorAll(s)];
const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
const sleep = ms => new Promise(r => setTimeout(r, ms));
const uid = () => Date.now().toString(36) + Math.random().toString(36).slice(2, 8);
const esc = s => String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const norm = s => String(s || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/[^a-z0-9äöüß\s]/g, ' ').replace(/\s+/g, ' ').trim();
const clock = () => new Date().toTimeString().slice(0, 5);
const fmtDist = m => m < 950 ? `${Math.max(5, Math.round(m / 10) * 10)} m` : `${(m / 1000).toFixed(1).replace('.', ',')} km`;
const fmtDur = s => { const m = Math.max(1, Math.round(s / 60)); return m < 60 ? `${m} Min.` : `${Math.floor(m / 60)} Std. ${m % 60} Min.`; };
const withTimeout = (p, ms, msg = 'timeout') => Promise.race([p, new Promise((_, no) => setTimeout(() => no(new Error(msg)), ms))]);
const short = (s, n = 170) => String(s || '').replace(/\s+/g, ' ').trim().slice(0, n);
const store = {
  get(k, d) { try { const v = localStorage.getItem(k); return v == null ? d : JSON.parse(v); } catch (_) { return d; } },
  set(k, v) { try { localStorage.setItem(k, JSON.stringify(v)); return true; } catch (_) { return false; } },
  del(k) { try { localStorage.removeItem(k); } catch (_) {} }
};
class Emitter {
  constructor() { this.h = {}; }
  on(e, f) { (this.h[e] = this.h[e] || []).push(f); return () => this.off(e, f); }
  off(e, f) { this.h[e] = (this.h[e] || []).filter(x => x !== f); }
  emit(e, ...a) { (this.h[e] || []).slice().forEach(f => { try { f(...a); } catch (err) { console.error(err); } }); }
}
const LANGS = [
  { code: 'de', name: 'Deutsch', tts: 'de-DE' }, { code: 'en', name: 'Englisch', tts: 'en-GB' },
  { code: 'es', name: 'Spanisch', tts: 'es-ES' }, { code: 'fr', name: 'Französisch', tts: 'fr-FR' },
  { code: 'it', name: 'Italienisch', tts: 'it-IT' }, { code: 'pt', name: 'Portugiesisch', tts: 'pt-PT' },
  { code: 'nl', name: 'Niederländisch', tts: 'nl-NL' }, { code: 'pl', name: 'Polnisch', tts: 'pl-PL' },
  { code: 'tr', name: 'Türkisch', tts: 'tr-TR' }, { code: 'ru', name: 'Russisch', tts: 'ru-RU' },
  { code: 'ar', name: 'Arabisch', tts: 'ar-SA' }, { code: 'ja', name: 'Japanisch', tts: 'ja-JP' },
  { code: 'zh', name: 'Chinesisch', tts: 'zh-CN' }, { code: 'ko', name: 'Koreanisch', tts: 'ko-KR' }
];
const langByName = s => { const n = norm(s); return LANGS.find(l => norm(l.name) === n || l.code === n || norm(l.name).startsWith(n)) || null; };

/* ===== Mikrofon (PCM) ===== */
const WORKLET_SRC = "class PcmCapture extends AudioWorkletProcessor {\n  process(inputs) { const c = inputs[0] && inputs[0][0]; if (c && c.length) this.port.postMessage(c.slice(0)); return true; }\n}\nregisterProcessor('pcm-capture', PcmCapture);\n";
let _wu = null; const WORKLET_URL = () => _wu || (_wu = URL.createObjectURL(new Blob([WORKLET_SRC], { type: 'application/javascript' })));
class Mic extends Emitter {
  constructor() { super(); this.ctx = null; this.stream = null; this.node = null; this.sr = 48000; this.level = 0; this.noise = 0.01; this.paused = false; this.caps = new Set(); this.mode = '–'; }
  prime() { try { const AC = window.AudioContext || window.webkitAudioContext; if (!this.ctx) this.ctx = new AC(); if (this.ctx.state !== 'running') this.ctx.resume(); this.sr = this.ctx.sampleRate; } catch (_) {} }
  get active() { return !!(this.stream && this.stream.active); }
  async open() {
    if (this.active) { this.prime(); return; } this.prime(); if (!this.ctx) throw { name: 'NoAudio' };
    if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) throw { name: 'NoAPI' };
    this.stream = await navigator.mediaDevices.getUserMedia({ audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true, channelCount: 1 } });
    this.stream.getAudioTracks()[0].onended = () => { this.stream = null; this.emit('ended'); };
    const src = this.ctx.createMediaStreamSource(this.stream), mute = this.ctx.createGain(); mute.gain.value = 0;
    if (this.ctx.audioWorklet && window.AudioWorkletNode) {
      try {
        if (!this._w) { await withTimeout(this.ctx.audioWorklet.addModule(WORKLET_URL()), 4000); this._w = true; }
        this.node = new AudioWorkletNode(this.ctx, 'pcm-capture'); this.node.port.onmessage = e => this._chunk(e.data); this.mode = 'AudioWorklet';
      } catch (_) { this.node = null; this._w = false; }
    }
    if (!this.node) { const sp = this.ctx.createScriptProcessor(4096, 1, 1); sp.onaudioprocess = e => this._chunk(new Float32Array(e.inputBuffer.getChannelData(0))); this.node = sp; this.mode = 'ScriptProcessor'; }
    src.connect(this.node); this.node.connect(mute); mute.connect(this.ctx.destination); this._src = src; this._mute = mute;
  }
  close() { try { this._src && this._src.disconnect(); this.node && this.node.disconnect(); } catch (_) {} if (this.stream) this.stream.getTracks().forEach(t => t.stop()); this.stream = null; this.node = null; }
  _chunk(f) {
    if (this.paused) return; let s = 0; for (let i = 0; i < f.length; i++) s += f[i] * f[i]; const rms = Math.sqrt(s / f.length), ms = f.length / this.sr * 1000;
    this.level += (clamp(rms * 7, 0, 1) - this.level) * .35;
    const thr = Math.max(.016, this.noise * 3);
    if (rms < thr) this.noise = clamp(this.noise * .97 + rms * .03, .003, .05);
    this.emit('level', this.level); this.caps.forEach(c => c(f, rms, ms, thr));
  }
  capture({ silenceMs = 1200, maxMs = 25000, noSpeechMs = 0, preMs = 450, minSpeechMs = 300, recordAll = false } = {}) {
    let resolve; const promise = new Promise(r => resolve = r);
    const chunks = []; let pre = [], preDur = 0, started = recordAll, voiced = 0, speechMs = 0, lastVoice = performance.now(), done = false; const t0 = performance.now();
    const finish = had => {
      if (done) return; done = true; this.caps.delete(h);
      const n = chunks.reduce((a, c) => a + c.length, 0), pcm = new Float32Array(n); let o = 0; for (const c of chunks) { pcm.set(c, o); o += c.length; }
      resolve({ pcm, sr: this.sr, hadSpeech: !!had && speechMs >= minSpeechMs, ms: performance.now() - t0 });
    };
    const h = (f, rms, ms, thr) => {
      const now = performance.now(), v = rms > thr;
      if (!started) {
        pre.push(f); preDur += ms; while (preDur > preMs && pre.length > 1) { preDur -= pre[0].length / this.sr * 1000; pre.shift(); }
        if (v) { voiced += ms; if (voiced >= 100) { started = true; chunks.push(...pre); pre = []; lastVoice = now; speechMs += voiced; } } else voiced = 0;
        if (noSpeechMs && now - t0 > noSpeechMs) finish(false);
      } else {
        chunks.push(f); if (v) { lastVoice = now; speechMs += ms; }
        if (speechMs > 0 && now - lastVoice > silenceMs) finish(true);
        else if (recordAll && speechMs === 0 && noSpeechMs && now - t0 > noSpeechMs) finish(false);
      }
      if (now - t0 > maxMs) finish(started && speechMs > 0);
    };
    this.caps.add(h); return { promise, stop: () => finish(speechMs > 0 || recordAll), cancel: () => finish(false) };
  }
}
function pcmToWavB64(pcm, sr) {
  const ratio = sr / 16000, n = Math.floor(pcm.length / ratio), out = new Int16Array(n); let pk = 0; const tmp = new Float32Array(n);
  for (let i = 0; i < n; i++) { const a = Math.floor(i * ratio), b = Math.min(pcm.length, Math.max(a + 1, Math.floor((i + 1) * ratio))); let s = 0; for (let j = a; j < b; j++) s += pcm[j]; s /= (b - a); tmp[i] = s; if (Math.abs(s) > pk) pk = Math.abs(s); }
  const g = pk > .01 && pk < .5 ? Math.min(8, .8 / pk) : 1; for (let i = 0; i < n; i++) out[i] = clamp(tmp[i] * g, -1, 1) * 32767;
  const buf = new ArrayBuffer(44 + n * 2), d = new DataView(buf), w = (o, s) => { for (let i = 0; i < s.length; i++) d.setUint8(o + i, s.charCodeAt(i)); };
  w(0, 'RIFF'); d.setUint32(4, 36 + n * 2, true); w(8, 'WAVE'); w(12, 'fmt '); d.setUint32(16, 16, true); d.setUint16(20, 1, true); d.setUint16(22, 1, true); d.setUint32(24, 16000, true); d.setUint32(28, 32000, true); d.setUint16(32, 2, true); d.setUint16(34, 16, true); w(36, 'data'); d.setUint32(40, n * 2, true);
  new Int16Array(buf, 44, n).set(out);
  const u8 = new Uint8Array(buf); let bin = ''; for (let i = 0; i < u8.length; i += 0x8000) bin += String.fromCharCode.apply(null, u8.subarray(i, i + 0x8000));
  return { mime: 'audio/wav', b64: btoa(bin), seconds: n / 16000 };
}

/* ===== Sprachausgabe ===== */
class Speaker extends Emitter {
  constructor() { super(); this.enabled = true; this.lang = 'de-DE'; this.q = []; this.buf = ''; this.busy = false; this.gen = 0; }
  get supported() { return 'speechSynthesis' in window && 'SpeechSynthesisUtterance' in window; }
  unlock() { if (!this.supported) return; try { speechSynthesis.getVoices(); const u = new SpeechSynthesisUtterance(' '); u.volume = 0; speechSynthesis.speak(u); } catch (_) {} }
  voices() { try { return speechSynthesis.getVoices(); } catch (_) { return []; } }
  pick(lang) {
    const pre = lang.slice(0, 2).toLowerCase(), m = this.voices().filter(v => v.lang.toLowerCase().replace('_', '-').startsWith(pre));
    const rank = v => (/premium|enhanced|erweitert/i.test(v.name + v.voiceURI) ? 3 : 0) + (v.lang.toLowerCase() === lang.toLowerCase() ? 2 : 0) + (v.localService ? 1 : 0);
    return m.sort((a, b) => rank(b) - rank(a))[0] || null;
  }
  feed(delta, lang) {
    if (!this.enabled || !this.supported) return; this.buf += delta;
    const re = /[.!?…]+["“”)]*\s/g; let m, last = 0;
    while ((m = re.exec(this.buf))) { const end = m.index + m[0].length, piece = this.buf.slice(last, end); if (/(?:^|\s)(?:z|b|d|h|ca|bzw|usw|nr|dr|st|str|evtl|ggf|u|a)\.\s$/i.test(piece)) continue; this._enq(piece, lang); last = end; }
    this.buf = this.buf.slice(last);
    if (this.buf.length > 220) { const i = this.buf.lastIndexOf(', ', 200); if (i > 40) { this._enq(this.buf.slice(0, i + 1), lang); this.buf = this.buf.slice(i + 2); } }
  }
  flush(lang) { if (this.buf.trim()) this._enq(this.buf, lang); this.buf = ''; }
  _enq(t, lang) { t = t.replace(/[*_#`§]/g, '').trim(); if (!t || !/[\p{L}\p{N}]/u.test(t)) return; this.q.push({ t, lang: lang || this.lang }); this._next(); }
  _next() {
    if (this.busy || !this.q.length) { if (!this.busy && !this.q.length && !this.buf) this.emit('idle'); return; }
    const { t, lang } = this.q.shift(), u = new SpeechSynthesisUtterance(t), v = this.pick(lang), g = this.gen; u.lang = lang; if (v) u.voice = v; u.rate = 1.03; u.pitch = 1;
    this.busy = true; this.emit('start');
    let ended = false; const end = () => { if (ended || g !== this.gen) return; ended = true; clearTimeout(wd); this.busy = false; if (this.q.length) this._next(); else this.emit('idle'); };
    u.onend = end; u.onerror = end; const wd = setTimeout(end, Math.max(4000, t.length * 120));
    try { speechSynthesis.speak(u); } catch (_) { end(); }
  }
  get speaking() { return this.busy || this.q.length > 0; }
  stop() { this.gen++; this.q = []; this.buf = ''; this.busy = false; try { speechSynthesis.cancel(); } catch (_) {} this.emit('idle'); }
  idle() { return new Promise(res => { if (!this.speaking && !this.buf) return res(); const f = () => { this.off('idle', f); res(); }; this.on('idle', f); }); }
}

/* ===== Navigation (echte Daten) ===== */
const NOMI = 'https://nominatim.openstreetmap.org', OVER = 'https://overpass-api.de/api/interpreter', OSRM = 'https://routing.openstreetmap.de/routed-foot';
const CATS = {
  supermarket: { label: 'Supermarkt', tags: ['shop=supermarket'] }, pharmacy: { label: 'Apotheke', tags: ['amenity=pharmacy'] },
  restaurant: { label: 'Restaurant', tags: ['amenity=restaurant', 'amenity=fast_food'] }, cafe: { label: 'Café', tags: ['amenity=cafe'] },
  bakery: { label: 'Bäckerei', tags: ['shop=bakery'] }, train_station: { label: 'Bahnhof', tags: ['railway=station', 'railway=halt', 'railway=tram_stop'] },
  bus_stop: { label: 'Haltestelle', tags: ['highway=bus_stop', 'railway=tram_stop'] }, atm: { label: 'Geldautomat', tags: ['amenity=atm', 'amenity=bank'] },
  hospital: { label: 'Krankenhaus', tags: ['amenity=hospital'] }, toilet: { label: 'Toilette', tags: ['amenity=toilets'] }, fuel: { label: 'Tankstelle', tags: ['amenity=fuel'] }
};
const R = 6371000, rad = d => d * Math.PI / 180, deg = r => r * 180 / Math.PI;
const dist = (a, b) => { const dLat = rad(b.lat - a.lat), dLon = rad(b.lon - a.lon), h = Math.sin(dLat / 2) ** 2 + Math.cos(rad(a.lat)) * Math.cos(rad(b.lat)) * Math.sin(dLon / 2) ** 2; return 2 * R * Math.asin(Math.sqrt(h)); };
const bearing = (a, b) => { const y = Math.sin(rad(b.lon - a.lon)) * Math.cos(rad(b.lat)), x = Math.cos(rad(a.lat)) * Math.sin(rad(b.lat)) - Math.sin(rad(a.lat)) * Math.cos(rad(b.lat)) * Math.cos(rad(b.lon - a.lon)); return (deg(Math.atan2(y, x)) + 360) % 360; };
const wrap180 = a => ((a % 360) + 540) % 360 - 180;
class NavError extends Error { constructor(kind, msg) { super(msg); this.kind = kind; } }
async function jget(url, opt = {}, ms = 15000) {
  const ac = new AbortController(), t = setTimeout(() => ac.abort(), ms);
  try { const r = await fetch(url, { ...opt, signal: ac.signal }); if (!r.ok) throw new NavError('http', `Kartendienst antwortet mit Fehler ${r.status}.`); return await r.json(); }
  catch (e) { if (e instanceof NavError) throw e; throw new NavError('net', navigator.onLine === false ? 'Kein Netz.' : 'Der Kartendienst ist gerade nicht erreichbar.'); }
  finally { clearTimeout(t); }
}
const Geo = Object.assign(new Emitter(), {
  last: null, watchId: null, compassOn: false, compass: null,
  permissionMessage(e) { return e && e.code === 1 ? 'Standortzugriff verweigert. Safari: „aA“ → Website-Einstellungen → Standort → Erlauben. Ohne Standort kann ich nicht navigieren.' : e && e.code === 3 ? 'Die Standortbestimmung hat zu lange gedauert. Geh kurz ins Freie und versuch es erneut.' : 'Dein Standort ist gerade nicht verfügbar.'; },
  get() {
    return new Promise((ok, no) => {
      if (!navigator.geolocation) return no(new NavError('geo', 'Dieses Gerät unterstützt keine Standortbestimmung.'));
      navigator.geolocation.getCurrentPosition(p => { this.last = this._p(p); ok(this.last); }, e => no(new NavError(e.code === 1 ? 'denied' : 'geo', this.permissionMessage(e))), { enableHighAccuracy: true, timeout: 12000, maximumAge: 5000 });
    });
  },
  _p(p) { return { lat: p.coords.latitude, lon: p.coords.longitude, acc: p.coords.accuracy, speed: p.coords.speed, heading: p.coords.heading, ts: p.timestamp }; },
  watch() {
    if (this.watchId != null || !navigator.geolocation) return;
    this.watchId = navigator.geolocation.watchPosition(p => { this.last = this._p(p); if (p.coords.speed > .7 && p.coords.heading != null && !isNaN(p.coords.heading)) this.gpsHeading = p.coords.heading; this.emit('pos', this.last); }, e => this.emit('error', new NavError(e.code === 1 ? 'denied' : 'geo', this.permissionMessage(e))), { enableHighAccuracy: true, maximumAge: 1000, timeout: 20000 });
  },
  unwatch() { if (this.watchId != null) navigator.geolocation.clearWatch(this.watchId); this.watchId = null; },
  async enableCompass() {
    if (this.compassOn) return true;
    try {
      if (typeof DeviceOrientationEvent !== 'undefined' && DeviceOrientationEvent.requestPermission) { const r = await DeviceOrientationEvent.requestPermission(); if (r !== 'granted') return false; }
      const h = e => { const v = e.webkitCompassHeading != null ? e.webkitCompassHeading : (e.alpha != null && e.absolute ? (360 - e.alpha) % 360 : null); if (v != null) { this.compass = v; this.compassTs = Date.now(); } };
      addEventListener('deviceorientationabsolute', h, true); addEventListener('deviceorientation', h, true); this.compassOn = true; return true;
    } catch (_) { return false; }
  },
  currentHeading() { if (this.compass != null && Date.now() - (this.compassTs || 0) < 3000) return this.compass; return this.gpsHeading != null ? this.gpsHeading : null; }
});
const viewbox = (p, d = .2) => `${p.lon - d},${p.lat + d},${p.lon + d},${p.lat - d}`;
async function geocode(q, near) {
  const j = await jget(`${NOMI}/search?format=jsonv2&limit=5&addressdetails=1&accept-language=de&q=${encodeURIComponent(q)}${near ? `&viewbox=${viewbox(near)}` : ''}`);
  return j.map(x => ({ name: (x.name || x.display_name.split(',')[0]).trim(), address: x.display_name, lat: +x.lat, lon: +x.lon, distance: near ? dist(near, { lat: +x.lat, lon: +x.lon }) : null })).sort((a, b) => (a.distance ?? 0) - (b.distance ?? 0));
}
async function reverse(p) { try { const j = await jget(`${NOMI}/reverse?format=jsonv2&zoom=18&accept-language=de&lat=${p.lat}&lon=${p.lon}`); return j && j.display_name || null; } catch (_) { return null; } }
async function nearby(cat, p, radius = 1500) {
  const c = CATS[cat]; if (!c) throw new NavError('arg', 'Unbekannte Ortskategorie.');
  const q = `[out:json][timeout:12];(${c.tags.map(t => { const [k, v] = t.split('='); return `nwr(around:${radius},${p.lat},${p.lon})["${k}"="${v}"];`; }).join('')});out center 40;`;
  try {
    const j = await withTimeout(jget(OVER, { method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' }, body: 'data=' + encodeURIComponent(q) }, 14000), 15000);
    const res = (j.elements || []).map(e => { const lat = e.lat ?? (e.center && e.center.lat), lon = e.lon ?? (e.center && e.center.lon); if (lat == null) return null; const t = e.tags || {}; const addr = [t['addr:street'] && (t['addr:street'] + ' ' + (t['addr:housenumber'] || '')).trim(), t['addr:city']].filter(Boolean).join(', ');
      return { name: t.name || t.brand || c.label, address: addr || null, lat, lon, distance: dist(p, { lat, lon }), category: c.label }; }).filter(Boolean).sort((a, b) => a.distance - b.distance);
    if (res.length) return res.slice(0, 6);
  } catch (_) {}
  const g = await geocode(c.label, p); return g.map(x => ({ ...x, category: c.label })).slice(0, 6);
}
const MOD = { left: ['links', -90], right: ['rechts', 90], 'slight left': ['leicht links', -45], 'slight right': ['leicht rechts', 45], 'sharp left': ['scharf links', -135], 'sharp right': ['scharf rechts', 135], straight: ['geradeaus', 0], uturn: ['zurück', 180] };
function describe(step) {
  const t = step.maneuver.type, mo = step.maneuver.modifier, n = step.name ? ` auf ${step.name}` : '', mm = MOD[mo] || ['geradeaus', 0];
  let text, angle = mm[1];
  if (t === 'depart') { text = `Los geht’s${step.name ? ' Richtung ' + step.name : ''}`; angle = 0; }
  else if (t === 'arrive') { text = mo === 'left' ? 'Ziel erreicht, es liegt links' : mo === 'right' ? 'Ziel erreicht, es liegt rechts' : 'Du hast dein Ziel erreicht'; angle = 0; }
  else if (t === 'roundabout' || t === 'rotary' || t === 'roundabout turn') { text = `Im Kreisverkehr die ${step.maneuver.exit || ''}. Ausfahrt nehmen${n}`.replace(' die . ', ' die '); angle = mm[1] || 90; }
  else if (mo === 'uturn') text = 'Bitte wenden';
  else if (['turn', 'end of road', 'fork', 'off ramp', 'on ramp', 'merge'].includes(t)) text = (mo === 'straight' || !mo ? 'Geradeaus weiter' : (mo.includes('slight') ? `Leicht ${mo.includes('left') ? 'links' : 'rechts'} halten` : `${mo.includes('sharp') ? 'Scharf ' : ''}${mo.includes('left') ? 'Links' : 'Rechts'} abbiegen`)) + n;
  else if (t === 'new name' || t === 'continue') text = `Weiter geradeaus${n}`;
  else text = `Weiter${n}`;
  return { text, angle, street: step.name || '' };
}
async function route(from, to) {
  const j = await jget(`${OSRM}/route/v1/foot/${from.lon},${from.lat};${to.lon},${to.lat}?steps=true&geometries=geojson&overview=full&annotations=false`, {}, 20000);
  if (j.code !== 'Ok' || !j.routes || !j.routes[0]) throw new NavError('noroute', j.code === 'NoRoute' ? 'Dorthin finde ich keinen Fußweg.' : 'Die Route konnte nicht berechnet werden.');
  const r = j.routes[0], pts = r.geometry.coordinates.map(c => ({ lon: c[0], lat: c[1] })), cum = [0];
  for (let i = 1; i < pts.length; i++) cum.push(cum[i - 1] + dist(pts[i - 1], pts[i]));
  const steps = []; let acc = 0; r.legs.forEach(l => l.steps.forEach(s => { acc += s.distance; steps.push({ ...describe(s), dist: s.distance, end: acc, type: s.maneuver.type }); }));
  return { distance: r.distance, duration: r.duration, pts, cum, total: cum[cum.length - 1] || r.distance, steps };
}
function snap(rt, p) {
  const k = Math.cos(rad(p.lat)), X = q => (q.lon - p.lon) * 111320 * k, Y = q => (q.lat - p.lat) * 110540; let best = { d: 1e9, along: 0 };
  for (let i = 0; i < rt.pts.length - 1; i++) {
    const ax = X(rt.pts[i]), ay = Y(rt.pts[i]), bx = X(rt.pts[i + 1]), by = Y(rt.pts[i + 1]), dx = bx - ax, dy = by - ay, l2 = dx * dx + dy * dy;
    const t = l2 ? clamp(-(ax * dx + ay * dy) / l2, 0, 1) : 0, d = Math.hypot(ax + t * dx, ay + t * dy);
    if (d < best.d) best = { d, along: rt.cum[i] + t * (rt.cum[i + 1] - rt.cum[i]) };
  }
  return best;
}
function pointAt(rt, along) { const a = clamp(along, 0, rt.total); let i = 1; while (i < rt.cum.length - 1 && rt.cum[i] < a) i++; const s = rt.cum[i] - rt.cum[i - 1] || 1, t = (a - rt.cum[i - 1]) / s, A = rt.pts[i - 1], B = rt.pts[i]; return { lat: A.lat + (B.lat - A.lat) * t, lon: A.lon + (B.lon - A.lon) * t }; }
class Navigator extends Emitter {
  constructor() { super(); this.active = false; this.rt = null; this.dest = null; this.state = null; this.off = 0; this.lastReroute = 0; this.said = {}; this.rerouting = false; }
  async start(dest, pos) {
    const from = pos || await Geo.get(), rt = await route(from, dest);
    this.stop(true); this.rt = rt; this.dest = dest; this.active = true; this.said = {}; this.off = 0; Geo.watch();
    this._h = p => this.onPos(p); Geo.on('pos', this._h); this.onPos(from, true);
    const mins = Math.round(rt.duration / 60);
    this.emit('say', `Route berechnet: ${fmtDist(rt.distance)}, etwa ${Math.max(1, mins)} Minuten zu Fuß. ${rt.steps[0] ? rt.steps[0].text : ''}.`);
    return { destination: dest.name, distance_m: Math.round(rt.distance), duration_min: Math.max(1, mins) };
  }
  stop(silent) { if (this._h) Geo.off('pos', this._h); this._h = null; const was = this.active; this.active = false; this.rt = null; this.state = null; if (was && !silent) this.emit('stop'); }
  onPos(p, first) {
    if (!this.active) return; const rt = this.rt, s = snap(rt, p), remaining = Math.max(0, rt.total - s.along);
    let i = rt.steps.findIndex(st => s.along < st.end - 0.5); if (i < 0) i = rt.steps.length - 1;
    const cur = rt.steps[i], next = rt.steps[i + 1] || null, toMan = Math.max(0, cur.end - s.along);
    const say = (key, txt) => { if (!this.said[key]) { this.said[key] = 1; this.emit('say', txt); } };
    if (next) { if (toMan < 60) say('n' + i, `Gleich: ${next.text}`); else if (toMan < 200 && cur.dist > 260) say('f' + i, `In ${fmtDist(toMan)}: ${next.text}`); }
    if ((remaining < 18 || dist(p, this.dest) < 18) && !first) { this.stop(true); this.emit('arrive', this.dest); return; }
    if (s.d > Math.max(35, p.acc * 1.2) && !first) this.off++; else this.off = 0;
    if (this.off >= 2 && !this.rerouting && Date.now() - this.lastReroute > 10000) this._reroute(p);
    const ahead = pointAt(rt, s.along + 25), tb = bearing(p, ahead), hd = Geo.currentHeading();
    this.state = { dest: this.dest, remaining, eta: remaining / 1.3, step: next || cur, toManeuver: next ? toMan : remaining, street: (next || cur).street, icon: (next || cur).angle, arrow: hd != null ? wrap180(tb - hd) : null, offRoute: this.off >= 2, hasHeading: hd != null, pos: p };
    this.emit('update', this.state);
  }
  async _reroute(p) {
    this.rerouting = true; this.lastReroute = Date.now(); this.emit('rerouting');
    try { const rt = await route(p, this.dest); this.rt = rt; this.said = {}; this.off = 0; this.emit('say', 'Ich habe die Route neu berechnet.'); this.onPos(p, true); }
    catch (e) { this.emit('error', e); } finally { this.rerouting = false; }
  }
}
