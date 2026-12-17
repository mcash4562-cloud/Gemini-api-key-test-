
/* ===== Gemini: Modellwahl, Fehlertexte, Streaming ===== */
const GB = 'https://generativelanguage.googleapis.com/v1beta';
const G = { key: store.get('iris2.key', ''), model: store.get('iris2.model', ''), cands: store.get('iris2.cands', []), ok: null, sent: 0, last: 0, lat: 0, err: '', noThink: {} };
if (!Array.isArray(G.cands)) G.cands = [];
class GErr extends Error { constructor(kind, msg, status) { super(msg); this.kind = kind; this.status = status; } }
const preferThink = mo => /gemini-(3|flash-latest)/.test(mo) && !G.noThink[mo];
async function gpost(model, body, streaming, signal) {
  let r;
  try { r = await fetch(`${GB}/models/${encodeURIComponent(model)}:${streaming ? 'streamGenerateContent?alt=sse' : 'generateContent'}`, { method: 'POST', headers: { 'content-type': 'application/json', 'x-goog-api-key': G.key }, body: JSON.stringify(body), signal }); }
  catch (e) { if (e && e.name === 'AbortError') throw e; throw new GErr('net', navigator.onLine === false ? 'Kein Internet.' : 'Gemini ist nicht erreichbar. Internet, VPN oder Werbeblocker prüfen.'); }
  if (!r.ok) {
    let msg = ''; try { msg = ((await r.json()).error || {}).message || ''; } catch (_) {}
    const s = r.status, lo = msg.toLowerCase();
    const kind = s === 400 && /api key not valid|api_key_invalid|api key expired|api key not found/.test(lo) ? 'key' : s === 400 && /think/.test(lo) ? 'think' : (s === 401 || s === 403) ? 'key' : s === 404 ? 'model' : s === 429 ? 'quota' : s >= 500 ? 'busy' : 'bad';
    const t = { key: `Der Gemini-Schlüssel wird abgelehnt (${s}).`, quota: `Gemini-Limit erreicht (429) bei „${model}“.`, busy: `Gemini ist gerade überlastet (${s}).`, model: `Modell „${model}“ nicht verfügbar (404).`, think: 'think', bad: `Gemini lehnt die Anfrage ab (${s}).` }[kind];
    throw new GErr(kind, kind === 'think' ? 'think' : t + (msg ? ' ' + short(msg) : ''), s);
  }
  return r;
}
async function readStream(r, onText) {
  const rd = r.body.getReader(), dec = new TextDecoder(); let buf = '', all = '', finish = '', block = '';
  const handle = ev => {
    const data = ev.split('\n').filter(l => l.startsWith('data:')).map(l => l.slice(5).trimStart()).join('\n'); if (!data || data === '[DONE]') return;
    let j; try { j = JSON.parse(data); } catch (_) { return; }
    if (j.error) throw new GErr('bad', short(j.error.message) || 'Gemini-Fehler');
    if (j.promptFeedback && j.promptFeedback.blockReason) block = j.promptFeedback.blockReason;
    const c = j.candidates && j.candidates[0]; if (!c) return; if (c.finishReason) finish = c.finishReason;
    for (const p of (c.content && c.content.parts) || []) if (typeof p.text === 'string' && !p.thought && p.text) { all += p.text; onText && onText(p.text); }
  };
  try {
    for (;;) { const { done, value } = await rd.read(); if (done) break; buf = (buf + dec.decode(value, { stream: true })).replace(/\r\n/g, '\n'); let i; while ((i = buf.indexOf('\n\n')) >= 0) { const ev = buf.slice(0, i); buf = buf.slice(i + 2); handle(ev); } }
    if (buf.trim()) handle(buf);
  } catch (e) { if (e && (e.name === 'AbortError' || e instanceof GErr)) throw e; throw new GErr('net', 'Die Verbindung zu Gemini wurde unterbrochen.'); }
  return { text: all, finish, block };
}
// Ruft Gemini auf. Probiert bei Modell-/Limit-/Überlastungsfehlern automatisch das nächste Modell und schaltet „Denken“ bei Bedarf ab.
async function gcall(body, { stream: st = false, signal, onText } = {}) {
  if (!G.key) throw new GErr('nokey', 'Es ist noch kein Gemini-Schlüssel hinterlegt.');
  const models = [...new Set([G.model, ...G.cands].filter(Boolean))]; if (!models.length) models.push('gemini-flash-latest');
  let firstErr = null;
  for (let mi = 0; mi < models.length; mi++) {
    const mo = models[mi]; let moveOn = false;
    for (let pass = 0; pass < 2; pass++) {
      body.generationConfig = Object.assign({}, body.generationConfig);
      if (pass === 0 && preferThink(mo)) body.generationConfig.thinkingConfig = { thinkingLevel: 'low' }; else delete body.generationConfig.thinkingConfig;
      try {
        const r = await gpost(mo, body, st, signal); G.ok = true; G.err = '';
        if (mo !== G.model) { G.model = mo; store.set('iris2.model', mo); }
        if (st) return await readStream(r, onText);
        const j = await r.json(), c = j.candidates && j.candidates[0];
        return { text: ((c && c.content && c.content.parts) || []).filter(p => typeof p.text === 'string' && !p.thought).map(p => p.text).join(''), finish: (c && c.finishReason) || '', block: (j.promptFeedback && j.promptFeedback.blockReason) || '' };
      } catch (e) {
        if (e.kind === 'think' && pass === 0) { G.noThink[mo] = true; continue; }
        firstErr = firstErr || e; if (e.kind === 'key') G.ok = false;
        if (['model', 'quota', 'busy'].includes(e.kind) && mi < models.length - 1) { moveOn = true; break; }
        throw (e.kind === 'model' || e.kind === 'quota' || e.kind === 'busy') && firstErr ? firstErr : e;
      }
    }
    if (!moveOn) break;
  }
  throw firstErr || new GErr('model', 'Kein passendes Gemini-Modell gefunden.');
}
const jparse = t => { try { const j = JSON.parse(String(t).replace(/^\s*```(?:json)?|```\s*$/g, '').trim()); return j && typeof j === 'object' ? j : null; } catch (_) { return null; } };
function rankModels(names) {
  const ok = names.filter(n => /^gemini-/.test(n) && !/(image|tts|audio|live|embed|robot|computer|thinking|exp\b|-exp|vision|learnlm|aqa|dialog|banana|customtools)/i.test(n));
  const ver = n => { const m = n.match(/gemini-(\d+(?:\.\d+)?)/); return m ? parseFloat(m[1]) : 0; };
  const sc = n => (/flash/.test(n) ? 1000 : 0) - (/lite/.test(n) ? 400 : 0) - (/preview/.test(n) ? 60 : 0) + ver(n) * 10;
  const r = ok.sort((a, b) => sc(b) - sc(a)), i = r.indexOf('gemini-flash-latest');
  if (i > 1) { r.splice(i, 1); r.splice(1, 0, 'gemini-flash-latest'); } return r;
}
async function tryModel(mo) {
  const body = { contents: [{ role: 'user', parts: [{ text: 'Antworte nur mit dem Wort OK.' }] }], generationConfig: { maxOutputTokens: 256 } };
  if (preferThink(mo)) { body.generationConfig.thinkingConfig = { thinkingLevel: 'low' }; try { await gpost(mo, body, false); return; } catch (e) { if (e.kind !== 'think') throw e; G.noThink[mo] = true; delete body.generationConfig.thinkingConfig; } }
  await gpost(mo, body, false);
}
// Prüft den Schlüssel bei Google, wählt ein funktionierendes Modell aus und merkt sich Ersatzmodelle.
async function checkKey(k) {
  const old = { k: G.key, m: G.model, c: G.cands }; G.key = k; G.ok = null;
  try {
    let r; try { r = await fetch(`${GB}/models?pageSize=1000`, { headers: { 'x-goog-api-key': k } }); } catch (e) { throw new GErr('net', 'Gemini ist nicht erreichbar. Internet, VPN oder Werbeblocker prüfen.'); }
    if (!r.ok) { let msg = ''; try { msg = ((await r.json()).error || {}).message || ''; } catch (_) {} throw new GErr('key', `Schlüssel-Check fehlgeschlagen (${r.status}). ${short(msg)}`); }
    const data = await r.json(), names = (data.models || []).filter(x => (x.supportedGenerationMethods || []).includes('generateContent')).map(x => x.name.replace(/^models\//, '')), ranked = rankModels(names);
    if (!ranked.length) throw new GErr('model', 'Für diesen Schlüssel liefert Google keine Gemini-Textmodelle.');
    let okm = null, fe = null;
    for (const mo of ranked.slice(0, 5)) { try { await tryModel(mo); okm = mo; break; } catch (e) { fe = fe || e; if (e.kind === 'key') throw e; } }
    if (!okm) throw fe;
    G.model = okm; G.cands = ranked.filter(x => x !== okm).slice(0, 5); G.ok = true; G.err = '';
    store.set('iris2.key', k); store.set('iris2.model', okm); store.set('iris2.cands', G.cands); return okm;
  } catch (e) { G.key = old.k; G.model = old.m; G.cands = old.c; throw e; }
}
function needKey() { toast('Gemini-Schlüssel fehlt. Trage ihn hier ein.', 5000); openSettings(); }
function fail(e) {
  if (e && e.name === 'AbortError') return; console.error(e); const msg = (e && e.message) || 'Etwas ist schiefgelaufen.'; G.err = msg;
  if (e instanceof GErr && (e.kind === 'nokey' || e.kind === 'key')) { toast(msg, 7000); openSettings(); return; }
  toast(msg + (e instanceof GErr && e.kind === 'quota' ? ' Warte kurz oder versuche es später erneut.' : ''), 7000);
}

/* ===== Zustand ===== */
const mic = new Mic(), Spk = new Speaker(), nav = new Navigator();
const S = Object.assign({ reply: 'de', target: 'de', voice: true, trSpeak: false, home: '', mins: 10 }, store.get('iris2.s', {}));
const saveS = () => store.set('iris2.s', S);
const lang = c => LANGS.find(l => l.code === c) || LANGS[0];
const MODES = ['Wegbeschreibung', 'Live-Übersetzung', 'Schild lesen', 'Merkzettel', 'Umgebung', 'Karteikarten', 'Iris Chat'];
const HINTS = [
  'Navigations-Modus: Nennt der Nutzer ein Ziel (Ort, Adresse, Kategorie wie Apotheke oder „nach Hause“), sende eine navigate-Aktion. Fragt er nur, wo etwas ist, sende places.',
  'Der Nutzer ist im Modus Live-Übersetzung. Übersetze, was er sagt oder fragt, nach Bedarf.',
  'Der Nutzer ist im Modus Schild lesen. Lies und übersetze den Text im Kamerabild, wenn er danach fragt.',
  'Merkzettel-Modus: Was der Nutzer sagt, ist meist eine Notiz. Sende dann eine note-Aktion mit dem bereinigten Inhalt (ohne „Merk dir“). Bei Aufgaben sende todo.',
  'Umgebungs-Modus: Beschreibe auf Wunsch, was im Kamerabild zu sehen ist.',
  'Karteikarten-Modus: Der Nutzer hält einen Vortrag. Antworte besonders kurz.', ''
];
const RING_HINT = ['Ring: tippen = Ziel sagen · halten = Menü', 'Ring: tippen = Live an/aus · halten = Menü', 'Ring: tippen = jetzt scannen · halten = Menü', 'Ring: tippen = Notiz sprechen · halten = Menü', 'Ring: tippen = Was sehe ich? · halten = Menü', 'Ring: tippen = nächste Karte · halten = Menü', 'Ring: tippen = sprechen · halten = Menü'];
let m = 6, T = [], face = 'environment', stream = null, camOn = false, camErr_ = null, menuOpen = false, editing = false, sel = null;
let turnBusy = false, tctl = null, capCur = null, liveOn = false, liveRun = false, state = 'idle', micTimer = null, started = false;
const later = (f, ms) => T.push(setTimeout(f, ms)), clr = () => { T.forEach(clearTimeout); T = []; };
const buzz = ms => { try { navigator.vibrate && navigator.vibrate(ms); } catch (_) {} };
let tt; function toast(t, ms = 3800) { const e = $('#toast'); e.textContent = t; e.classList.add('on'); clearTimeout(tt); tt = setTimeout(() => e.classList.remove('on'), ms); }
const setS = (id, t) => { const e = $(id); if (e) e.textContent = t; };
function setState(s) { state = s; document.body.dataset.st = s; stat(); }
function stat() {
  const live = Date.now() - G.last < 15000, off = navigator.onLine === false;
  const z = off ? 'OFFLINE' : state === 'listen' ? '● ICH HÖRE' : state === 'think' ? 'DENKT …' : state === 'speak' ? 'SPRICHT' : live ? '● LIVE' : G.key ? 'KI BEREIT' : 'KEIN SCHLÜSSEL';
  const e = $('#stat'); if (e) e.textContent = `IRIS · ${MODES[m].toUpperCase()} · ${clock()} · ${z}`;
}
const settle = () => setState(capCur ? 'listen' : turnBusy ? (Spk.speaking ? 'speak' : 'think') : Spk.speaking ? 'speak' : 'idle');
setInterval(stat, 1000);

/* ===== Mikrofon & Sprachausgabe ===== */
const micErr = e => { const k = e && e.name; return k === 'NotAllowedError' || k === 'SecurityError' ? 'Mikrofon verweigert. Safari: „aA“ → Website-Einstellungen → Mikrofon erlauben. Du kannst auch tippen (⌨).' : k === 'NoAPI' ? 'Das Mikrofon braucht eine https-Adresse.' : k === 'NotFoundError' ? 'Kein Mikrofon gefunden.' : 'Das Mikrofon konnte nicht starten. Du kannst auch tippen (⌨).'; };
async function ensureMic() { mic.prime(); if (mic.active) return true; try { await mic.open(); return true; } catch (e) { toast(micErr(e), 7000); return false; } }
const micIdle = () => { clearTimeout(micTimer); if (liveOn) return; micTimer = setTimeout(() => { if (!capCur && !turnBusy && !liveOn) mic.close(); }, 25000); };
let lvRaf = 0; mic.on('level', l => { if (!lvRaf) lvRaf = requestAnimationFrame(() => { lvRaf = 0; $('#ring').style.setProperty('--lvl', capCur ? l.toFixed(2) : '0'); }); });
Spk.on('start', () => { mic.paused = true; if (capCur && !capCur.ptt) capCur.cancel(); settle(); });
Spk.on('idle', () => { setTimeout(() => { if (!Spk.speaking) mic.paused = false; }, 350); settle(); });
const stopSpeech = () => { Spk.stop(); mic.paused = false; settle(); };
const say = (t, code) => { if (S.voice && t) { Spk.feed(String(t) + ' ', code || lang(S.reply).tts); Spk.flush(code || lang(S.reply).tts); } };
function interrupt() { if (tctl) tctl.abort(); stopSpeech(); if (capCur && capCur.ptt) capCur.cancel(); }

/* ===== Antwort-Karte ===== */
let ansT = null;
function showAns(q) { clearTimeout(ansT); $('#ans-q').textContent = q || ''; $('#ans-a').textContent = ''; $('#ans-act').innerHTML = ''; $('#ans').hidden = false; document.body.classList.add('ans'); }
function addAns(d) { const s = document.createElement('span'); s.className = 'fi'; s.textContent = d; $('#ans-a').append(s); $('#ans').scrollTop = 1e5; }
function hideAns() { clearTimeout(ansT); $('#ans').hidden = true; document.body.classList.remove('ans'); }
function ansLater(ms) { clearTimeout(ansT); ansT = setTimeout(() => { if (turnBusy || Spk.speaking) ansLater(3000); else hideAns(); }, ms); }
$('#ans').onclick = hideAns;
function chip(t, err) { if ($('#ans').hidden) { showAns(''); addAns(' '); ansLater(6000); } const s = document.createElement('span'); s.className = 'ac' + (err ? ' er' : ''); s.textContent = (err ? '⚠ ' : '✓ ') + t; $('#ans-act').append(s); }

/* ===== Notizen ===== */
let notes = store.get('iris2.notes', []); if (!Array.isArray(notes)) notes = [];
function saveNotes() { if (!store.set('iris2.notes', notes)) { notes.slice(12).forEach(x => delete x.img); if (!store.set('iris2.notes', notes)) toast('Speicher voll. Bitte alte Notizen löschen.'); } }
function addNote(t, o = {}) { const x = { id: uid(), t: String(t).trim().slice(0, 600), type: o.type || 'note', cat: o.cat || (o.type === 'todo' ? 'To-do' : 'Notiz'), ts: Date.now() }; if (o.type === 'todo') x.done = false; if (o.img) x.img = o.img; notes.unshift(x); notes = notes.slice(0, 200); saveNotes(); if (m === 3) render(); return x; }

/* ===== Kamera ===== */
async function startCam(f) {
  try {
    if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) throw { name: 'NoAPI' };
    if (stream) stream.getTracks().forEach(t => t.stop());
    try { stream = await navigator.mediaDevices.getUserMedia({ video: { facingMode: { ideal: f }, width: { ideal: 1920 }, height: { ideal: 1080 } }, audio: false }); }
    catch (e) { if (e.name === 'NotAllowedError') throw e; stream = await navigator.mediaDevices.getUserMedia({ video: true, audio: false }); }
    const v = $('#cam'); v.srcObject = stream; v.setAttribute('playsinline', ''); v.muted = true; await v.play();
    const tr = stream.getVideoTracks()[0], fm = tr.getSettings && tr.getSettings().facingMode; face = fm || f; v.classList.toggle('mir', face === 'user');
    try { tr.applyConstraints({ advanced: [{ focusMode: 'continuous' }] }).catch(() => {}); } catch (_) {}
    tr.onended = () => { camOn = false; toast('Die Kamera wurde unterbrochen.'); };
    camOn = true; $('#amb').style.opacity = 0; return true;
  } catch (e) { camErr_ = e; return false; }
}
const camErrText = e => { const k = e && e.name; return k === 'NotAllowedError' ? 'Kamera verweigert. Safari: „aA“ → Website-Einstellungen → Kamera → Erlauben, dann erneut tippen.' : k === 'NotFoundError' ? 'Es wurde keine Kamera gefunden.' : k === 'NotReadableError' ? 'Die Kamera wird von einer anderen App benutzt.' : 'Kamera nicht verfügbar. Bitte über die https-Adresse öffnen.'; };
function frameJpeg(max = 896, q = 0.72) { const v = $('#cam'); if (!camOn || !v.videoWidth) return null; try { const k = Math.min(1, max / Math.max(v.videoWidth, v.videoHeight)), c = document.createElement('canvas'); c.width = Math.round(v.videoWidth * k); c.height = Math.round(v.videoHeight * k); c.getContext('2d').drawImage(v, 0, 0, c.width, c.height); return c.toDataURL('image/jpeg', q).split(',')[1]; } catch (_) { return null; } }
function thumb() { const v = $('#cam'); if (!camOn || !v.videoWidth) return null; try { const c = document.createElement('canvas'); c.width = 160; c.height = Math.round(160 * v.videoHeight / v.videoWidth); c.getContext('2d').drawImage(v, 0, 0, c.width, c.height); return c.toDataURL('image/jpeg', 0.55); } catch (_) { return null; } }
let sigC = null; function sig() { const v = $('#cam'); if (!camOn || !v.videoWidth) return null; sigC = sigC || document.createElement('canvas'); sigC.width = 32; sigC.height = 24; const x = sigC.getContext('2d', { willReadFrequently: true }); x.drawImage(v, 0, 0, 32, 24); const d = x.getImageData(0, 0, 32, 24).data, o = new Float32Array(768); for (let i = 0, j = 0; j < 768; i += 4, j++) o[j] = (d[i] * .3 + d[i + 1] * .59 + d[i + 2] * .11) / 255; return o; }
const sigDiff = (a, b) => { if (!a || !b) return 1; let s = 0; for (let i = 0; i < a.length; i++) s += Math.abs(a[i] - b[i]); return clamp(s / a.length * 4, 0, 1); };
function cropSign() { const v = $('#cam'); if (!camOn || !v.videoWidth) return null; const r = $('#sf').getBoundingClientRect(), W = innerWidth, H = innerHeight, vw = v.videoWidth, vh = v.videoHeight, sc = Math.max(W / vw, H / vh), ox = (W - vw * sc) / 2, oy = (H - vh * sc) / 2; let sx = (r.left - ox) / sc, sy = (r.top - oy) / sc, sw = r.width / sc, sh = r.height / sc; if (!(sw > 8 && sh > 8)) return frameJpeg(900, .75); sx = clamp(sx, 0, vw - 8); sy = clamp(sy, 0, vh - 8); sw = Math.min(sw, vw - sx); sh = Math.min(sh, vh - sy); const cw = Math.min(900, Math.round(sw)), ch = Math.max(8, Math.round(sh * cw / sw)), c = document.createElement('canvas'); c.width = cw; c.height = ch; c.getContext('2d').drawImage(v, sx, sy, sw, sh, 0, 0, cw, ch); return c.toDataURL('image/jpeg', .78).split(',')[1]; }

/* ===== KI-Runde ===== */
let HIST = store.get('iris2.h', []); if (!Array.isArray(HIST)) HIST = [];
const pushHist = (r, t) => { HIST.push({ r, t: String(t).slice(0, 1500) }); HIST = HIST.slice(-60); store.set('iris2.h', HIST); };
// Gemini verlangt abwechselnd user/model, beginnend mit user. Alte oder defekte Verläufe werden hier bereinigt.
function histContents() {
  const out = [];
  for (const h of HIST.slice(-16)) { const role = h.r === 'model' ? 'model' : 'user'; if (!out.length && role !== 'user') continue; const last = out[out.length - 1]; if (last && last.role === role) last.parts[0].text += '\n' + h.t; else out.push({ role, parts: [{ text: h.t }] }); }
  while (out.length && out[out.length - 1].role === 'user') out.pop(); return out;
}
function sysPrompt(hint) {
  const now = new Date().toLocaleString('de-DE', { dateStyle: 'full', timeStyle: 'short' });
  const ns = notes.slice(0, 25).map(x => `- [${x.type === 'todo' ? (x.done ? 'To-do erledigt' : 'To-do offen') : x.cat}] ${x.t}`).join('\n') || '(noch nichts gespeichert)';
  return `Du bist IRIS, die KI hinter einer intelligenten Kontaktlinse. Du siehst durch die Kamera des Nutzers und sprichst mit ihm.
Jetzt ist ${now}. Zielsprache für Übersetzungen: ${lang(S.target).name}. Den Standort kennst du nur über die Aktion locate.

SEHEN: Mit jeder Nachricht kommt das aktuelle Kamerabild, oder der Hinweis, dass die Kamera aus ist. Beschreibe nur, was du auf dem Bild wirklich erkennst. Unterscheide „ich sehe“ von „ich vermute“. Ist etwas unscharf oder zu klein, sag es. Ist die Kamera aus, sag das offen. Erkenne keine Personen an ihrem Gesicht. Gebäude und Orte nennst du nur, wenn Schrift, Logo oder ein eindeutiges Wahrzeichen sichtbar ist.
TEXT: Bei Schildern, Menüs oder Etiketten: Text lesen, bei Fremdsprache die Sprache nennen und nach ${lang(S.target).name} übersetzen.
SPRECHEN: Antworte auf ${lang(S.reply).name}. Deine Antwort wird laut vorgelesen: kurze natürliche Sätze, meist 1 bis 3, kein Markdown, keine Aufzählungen, keine Emojis, keine Links. Ausführlicher nur auf Wunsch.
SPRACHEINGABE: Kommt die Frage als Audio, beginne mit einer Zeile „HÖRE: “ plus wörtlicher Transkription, dann Zeilenumbruch, dann deine Antwort. Verstehst du nichts, schreibe nur „HÖRE: –“.
AKTIONEN: Wenn die App etwas tun soll, hänge NACH deiner Antwort pro Aktion eine eigene Zeile an, die mit § beginnt, gefolgt von JSON. Die App führt aus und meldet das Ergebnis selbst; formuliere deshalb als Absicht („Ich speichere das“), nie als erledigt. Erlaubt sind:
§{"a":"note","text":"…","cat":"Adresse|Idee|Einkauf|Fakt|Notiz"}   Notiz speichern (Text aus dem Gesagten oder Bild, z. B. eine Adresse)
§{"a":"todo","text":"…"}   To-do hinzufügen
§{"a":"sethome","text":"Heimatadresse"}   Heimatadresse merken
§{"a":"navigate","to":"Ziel oder Adresse"}  oder  {"a":"navigate","home":true}  oder  {"a":"navigate","cat":"pharmacy"}   Fußnavigation starten. Kategorien: supermarket, pharmacy, restaurant, cafe, bakery, train_station, bus_stop, atm, hospital, toilet, fuel
§{"a":"places","cat":"pharmacy"}  oder  {"a":"places","q":"Suchbegriff"}   nur Orte in der Nähe auflisten
§{"a":"stop_nav"}   Navigation beenden
§{"a":"locate"}   Standort ansagen
§{"a":"mode","to":0}   Modus wechseln (0 Wegbeschreibung, 1 Live-Übersetzung, 2 Schild lesen, 3 Merkzettel, 4 Umgebung, 5 Karteikarten, 6 Chat)
§{"a":"target","lang":"en"}   Zielsprache der Übersetzung ändern
Entfernungen, Routen, Zeiten und Standorte erfindest du nie. Du hast keinen Zugriff auf das Web, auf Bewertungen oder Öffnungszeiten; sag das ehrlich.
${hint ? 'MODUS: ' + hint + '\n' : ''}
GESPEICHERTE NOTIZEN DES NUTZERS (für Fragen wie „Was habe ich dir gesagt?“):
${ns}`;
}
function parser(audio, cb) {
  let st = audio ? 0 : 2, pre = '', heard = '', body = '', emitted = 0; const MARK = 'HÖRE:';
  const flush = () => { const i = body.indexOf('§'), vis = i < 0 ? body : body.slice(0, i); if (vis.length > emitted) { cb.say(vis.slice(emitted)); emitted = vis.length; } };
  const resolve = final => {
    const nl = pre.indexOf('\n') >= 0, np = pre.trimStart().toUpperCase();
    if (!final && !nl && pre.length < 1200 && (MARK.startsWith(np) || np.startsWith(MARK) || 'HOERE:'.startsWith(np) || np.startsWith('HOERE:'))) return;
    st = 2; const mm = pre.match(/^\s*H(?:Ö|OE)RE:[ \t]*([^\n]*)(?:\n|$)/i);
    if (mm) { heard = mm[1].trim(); body = pre.slice(mm[0].length); } else body = pre;
    pre = ''; if (heard && !/^[–—\-\s.]*$/.test(heard)) cb.heard(heard); flush();
  };
  return {
    push(d) { if (st === 0) { pre += d; resolve(false); } else { body += d; flush(); } },
    end() {
      if (st === 0) resolve(true); const i = body.indexOf('§'), say_ = (i < 0 ? body : body.slice(0, i)).trim(), acts = [];
      if (i >= 0) for (const l of body.slice(i).split('\n')) { const t = l.trim(); if (t.startsWith('§')) { const j = jparse(t.slice(1)); if (j && typeof j.a === 'string') acts.push(j); } }
      return { heard: /^[–—\-\s.]*$/.test(heard) ? '' : heard, say: say_, actions: acts.slice(0, 4) };
    }
  };
}
async function ask(o) {
  if (!G.key) { needKey(); return; }
  stopSpeech(); if (tctl) tctl.abort(); const ctl = tctl = new AbortController(); turnBusy = true; setState('think');
  const fr = camOn ? frameJpeg(896, 0.72) : null, photo = fr ? thumb() : null; if (fr) { G.sent++; G.last = Date.now(); }
  const parts = [];
  if (fr) parts.push({ text: '[Aktuelles Kamerabild, soeben aufgenommen]' }, { inlineData: { mimeType: 'image/jpeg', data: fr } }); else parts.push({ text: '[Kein Kamerabild: Die Kamera ist aus.]' });
  if (o.audio) parts.push({ text: '[Sprachaufnahme des Nutzers]' }, { inlineData: { mimeType: o.audio.mime, data: o.audio.b64 } });
  if (o.text) parts.push({ text: o.text });
  const contents = [...histContents(), { role: 'user', parts }];
  showAns(o.text ? 'Du: ' + o.text : 'Du: …'); const tl = lang(S.reply).tts, t0 = performance.now(); let first = true;
  const P = parser(!!o.audio, { heard: t => { $('#ans-q').textContent = 'Du: ' + t; }, say: d => { if (first) { first = false; G.lat = performance.now() - t0; } addAns(d); if (S.voice) Spk.feed(d, tl); } });
  try {
    const res = await gcall({ systemInstruction: { parts: [{ text: sysPrompt(o.hint || '') }] }, contents, generationConfig: { maxOutputTokens: 2048 } }, { stream: true, signal: ctl.signal, onText: d => P.push(d) });
    const f = P.end(); if (S.voice) Spk.flush(tl);
    if (!f.say && !f.actions.length) {
      hideAns();
      if (o.audio && !f.heard) toast('Das habe ich nicht verstanden. Versuch es nochmal.', 3500);
      else toast(res.block ? `Gemini hat die Anfrage blockiert (${res.block}).` : res.finish && res.finish !== 'STOP' ? `Keine Antwort (${res.finish}).` : 'Gemini hat nichts geantwortet. Bitte nochmal versuchen.', 5000);
    } else {
      if (!f.say) addAns('Erledigt.');
      pushHist('user', f.heard || o.text || '(Sprache)'); pushHist('model', f.say || '(Aktion ausgeführt)');
      for (const a of f.actions) { try { await doAction(a, { photo }); } catch (e) { chip(e.message || 'Aktion fehlgeschlagen', true); if (S.voice) say(e.message); } }
    }
  } catch (e) { if (!(e && e.name === 'AbortError')) { hideAns(); fail(e); } }
  finally { if (tctl === ctl) { turnBusy = false; tctl = null; } settle(); await Spk.idle(); settle(); if (!$('#ans').hidden) ansLater(m === 6 ? 20000 : 11000); micIdle(); }
}
const clean = (s, n = 300) => typeof s === 'string' ? s.trim().slice(0, n) : '';
async function doAction(a, ctx) {
  switch (a.a) {
    case 'note': { const t = clean(a.text, 600); if (!t) return; addNote(t, { cat: clean(a.cat, 30) || 'Notiz', img: ctx.photo }); chip('Notiz gespeichert'); buzz(30); break; }
    case 'todo': { const t = clean(a.text); if (!t) return; addNote(t, { type: 'todo' }); chip('To-do hinzugefügt'); buzz(30); break; }
    case 'sethome': { const t = clean(a.text, 200); if (!t) return; S.home = t; saveS(); chip('Heimatadresse gespeichert'); break; }
    case 'navigate': { await navigateTo(a); break; }
    case 'places': { await showPlaces(a); break; }
    case 'stop_nav': { nav.stop(); chip('Navigation beendet'); break; }
    case 'locate': { const p = await Geo.get(), ad = await reverse(p); const t = ad ? `Du bist hier: ${ad}.` : `Dein Standort ist auf etwa ${Math.round(p.acc)} Meter genau bestimmt.`; chip('Standort ermittelt'); addAns('\n' + t); say(t); break; }
    case 'mode': { const k = Number(a.to); if (Number.isInteger(k) && k >= 0 && k < MODES.length) go(k); break; }
    case 'target': { const l = LANGS.find(x => x.code === clean(a.lang, 5).toLowerCase()) || langByName(clean(a.lang, 30)); if (l) { S.target = l.code; saveS(); chip('Zielsprache: ' + l.name); if (m === 1 || m === 2) render(); } break; }
    default: break;
  }
}
