/* Опознание — дуэль на двоих.
   Связь: два публичных MQTT-брокера по WebSocket (сообщения дублируются в оба).
   Ведущий (host) хранит общее состояние комнаты и публикует его retained-сообщением,
   второй игрок (guest) шлёт действия с порядковыми номерами. Загаданные персонажи
   никуда не отправляются до конца раунда: проверку догадки делает устройство соперника,
   а в конце обе загадки сверяются с хэшем, отправленным в начале. */
(() => {
'use strict';

const D = window.OPZ_DATA;
const ROOT = 'opoznanie-gw/v1/';
// HiveMQ хранит retained-сообщения, EMQX — нет (только живые). Поэтому ведущий ещё и
// переотправляет состояние, когда видит участника со старой версией: хватает любого одного брокера.
const ALL_BROKERS = ['wss://broker.hivemq.com:8884/mqtt', 'wss://broker.emqx.io:8084/mqtt'];
const ONLY = new URLSearchParams(location.search).get('broker'); // ?broker=0 или 1 — для проверки
const BROKERS = ONLY !== null && ALL_BROKERS[+ONLY] ? [ALL_BROKERS[+ONLY]] : ALL_BROKERS;
const CODE_ABC = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
const ANS = { y: 'Да', n: 'Нет', u: 'Не знаю' };
const COVER = {
  sopranos: ['tony', 'carmela', 'christopher', 'paulie', 'silvio', 'melfi'],
  hoc: ['frank', 'claire', 'doug', 'zoe', 'petrov', 'freddy'],
  lotr: ['frodo', 'gandalf', 'aragorn', 'legolas', 'gollum', 'galadriel'],
  bb: ['walt', 'jesse', 'saul', 'gus', 'mike', 'kim'],
};
const OTHER = r => (r === 'host' ? 'guest' : 'host');

/* ---------- утилиты ---------- */
const $ = (s, el = document) => el.querySelector(s);
const $$ = (s, el = document) => [...el.querySelectorAll(s)];
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const rnd = (n, abc = 'abcdefghijklmnopqrstuvwxyz0123456789') => [...crypto.getRandomValues(new Uint8Array(n))].map(x => abc[x % abc.length]).join('');
const clone = o => JSON.parse(JSON.stringify(o));
const clip = (s, n = 18) => String(s || '').replace(/\s+/g, ' ').trim().slice(0, n);
const defer = fn => setTimeout(fn, 0);
// ?as=имя — отдельный профиль на том же устройстве (удобно проверить игру в двух вкладках)
const NS = (new URLSearchParams(location.search).get('as') || '').replace(/[^\w-]/g, '').slice(0, 20);
const K = k => (NS ? 'opz.' + NS + '.' : 'opz.') + k;
const store = {
  get(k, d) { try { const v = localStorage.getItem(k); return v ? JSON.parse(v) : d; } catch { return d; } },
  set(k, v) { try { localStorage.setItem(k, JSON.stringify(v)); } catch {} },
};
async function sha(s) {
  const b = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(s));
  return [...new Uint8Array(b)].map(x => x.toString(16).padStart(2, '0')).join('');
}
const U = id => D.universes[id];
const ch = (uni, id) => (U(uni) ? U(uni).chars.find(c => c.id === id) : null);
const imgSrc = (uni, id) => `img/${uni}/${id}.webp`;
const roomUrl = code => location.origin + location.pathname + '#' + code;

const ME = store.get(K('me'), null) || { cid: rnd(14), name: '' };
store.set(K('me'), ME);
const saveMe = () => store.set(K('me'), ME);

let R = null;          // текущая комната
let MODAL = null;      // {type, render}
let home = { step: 'main', uni: null, wrong: 'lose' };

/* ---------- звук и уведомления ---------- */
let AC = null;
function beep() {
  try {
    AC = AC || new (window.AudioContext || window.webkitAudioContext)();
    if (AC.state === 'suspended') AC.resume();
    const t = AC.currentTime;
    [[660, 0], [880, 0.12]].forEach(([f, d]) => {
      const o = AC.createOscillator(), g = AC.createGain();
      o.type = 'sine'; o.frequency.value = f;
      g.gain.setValueAtTime(0.0001, t + d); g.gain.exponentialRampToValueAtTime(0.18, t + d + 0.02); g.gain.exponentialRampToValueAtTime(0.0001, t + d + 0.22);
      o.connect(g).connect(AC.destination); o.start(t + d); o.stop(t + d + 0.25);
    });
  } catch {}
}
function ping(text) {
  beep();
  try { navigator.vibrate && navigator.vibrate([40, 60, 40]); } catch {}
  if (document.hidden) document.title = '● ' + text;
}
document.addEventListener('visibilitychange', () => { if (!document.hidden) document.title = 'Опознание — дуэль на двоих'; });
document.addEventListener('pointerdown', () => { if (!AC) { try { AC = new (window.AudioContext || window.webkitAudioContext)(); } catch {} } }, { once: true });

let toastT = null;
function toast(t) {
  const el = $('#toast'); el.textContent = t; el.classList.add('show');
  clearTimeout(toastT); toastT = setTimeout(() => el.classList.remove('show'), 2200);
}

/* ---------- сеть ---------- */
function connectNet(code, onMsg, onStatus) {
  const base = ROOT + code + '/';
  const clients = BROKERS.map(url => {
    let c;
    try {
      c = mqtt.connect(url, { clientId: 'opz_' + rnd(12), keepalive: 25, reconnectPeriod: 2500, connectTimeout: 10000, clean: true });
    } catch { return null; }
    c.on('connect', () => { c.subscribe(base + '#', { qos: 1 }); onStatus(); });
    c.on('close', onStatus);
    c.on('offline', onStatus);
    c.on('error', () => {});
    c.on('message', (topic, payload, packet) => {
      let m; try { m = JSON.parse(payload.toString()); } catch { return; }
      onMsg(topic.slice(base.length), m, !!packet.retain);
    });
    return c;
  }).filter(Boolean);
  return {
    pub(sub, obj, retain = false) {
      const s = JSON.stringify(obj);
      clients.forEach(c => c.publish(base + sub, s, { qos: 1, retain }));
    },
    connected: () => clients.some(c => c.connected),
    end: () => clients.forEach(c => { try { c.end(true); } catch {} }),
  };
}

/* ---------- комната ---------- */
function genCode() { return rnd(6, CODE_ABC); }
function newState(code, uni, wrong) {
  return {
    v: 1, app: 1, code, uni, rules: { wrong },
    phase: 'lobby',
    players: { host: { cid: ME.cid, name: clip(ME.name) || 'Игрок 1' }, guest: null },
    ready: { host: false, guest: false }, commit: { host: null, guest: null },
    first: Math.random() < 0.5 ? 'host' : 'guest',
    turn: null, step: null, turnNo: 0, q: null, guess: null, undoEnd: null,
    log: [], open: { host: 24, guest: 24 },
    round: 1, score: { host: 0, guest: 0 }, winner: null, reason: null,
    reveal: { host: null, guest: null }, rematch: { host: false, guest: false },
    startAt: 0, ack: { guest: 0 }, t: Date.now(),
  };
}
function newRound(S, uni) {
  Object.assign(S, {
    uni, phase: S.players.guest ? 'pick' : 'lobby',
    ready: { host: false, guest: false }, commit: { host: null, guest: null },
    first: OTHER(S.first), turn: null, step: null, turnNo: 0, q: null, guess: null, undoEnd: null,
    log: [], open: { host: 24, guest: 24 }, round: S.round + 1, winner: null, reason: null,
    reveal: { host: null, guest: null }, rematch: { host: false, guest: false }, startAt: 0,
  });
}
function finish(S, winner, reason) {
  S.phase = 'over'; S.winner = winner; S.reason = reason; S.score[winner]++;
  S.step = null; S.q = null; S.guess = null; S.undoEnd = null;
}

/* Правила игры: единственное место, где меняется общее состояние. Вызывается только у ведущего. */
function apply(S, type, p, r, cid) {
  const o = OTHER(r);
  const play = S.phase === 'play';
  switch (type) {
    case 'join':
      S.players.guest = { cid, name: clip(p.name) || 'Игрок 2' };
      if (S.phase === 'lobby') S.phase = 'pick';
      break;
    case 'name':
      if (S.players[r]) S.players[r].name = clip(p.name) || S.players[r].name;
      break;
    case 'uni':
      if (r !== 'host' || !U(p.uni) || S.phase === 'play' || S.phase === 'start') return;
      newRound(S, p.uni);
      break;
    case 'ready':
      if (S.phase !== 'pick' || typeof p.commit !== 'string') return;
      S.ready[r] = true; S.commit[r] = p.commit;
      if (S.ready[o]) { S.phase = 'start'; S.startAt = Date.now() + 3200; }
      break;
    case 'unready':
      if (S.phase !== 'pick' && S.phase !== 'start') return;
      S.ready[r] = false; S.commit[r] = null; S.phase = 'pick';
      break;
    case 'go':
      if (S.phase !== 'start' || !S.ready.host || !S.ready.guest) return;
      S.phase = 'play'; S.turn = S.first; S.step = 'ask'; S.turnNo = 1;
      S.log.push({ k: 'sys', id: rnd(6), text: `Раунд ${S.round}. Первым ходит ${S.players[S.first].name}.` });
      break;
    case 'ask': {
      if (!play || S.turn !== r || S.step !== 'ask') return;
      const text = String(p.text || '').replace(/\s+/g, ' ').trim().slice(0, 140);
      if (!text) return;
      S.q = { id: rnd(6), text, ans: null };
      S.step = 'answer'; S.undoEnd = null;
      S.log.push({ k: 'q', id: S.q.id, by: r, n: S.turnNo, text, ans: null });
      break;
    }
    case 'unask':
      if (!play || S.turn !== r || S.step !== 'answer' || !S.q) return;
      S.log = S.log.filter(e => e.id !== S.q.id); S.q = null; S.step = 'ask';
      break;
    case 'answer': {
      if (!play || S.turn !== o || !S.q || !(S.step === 'answer' || S.step === 'flip') || !ANS[p.ans]) return;
      S.q.ans = p.ans; S.step = 'flip';
      const e = S.log.find(x => x.id === S.q.id); if (e) e.ans = p.ans;
      break;
    }
    case 'end':
      if (!play || S.turn !== r || S.step !== 'flip') return;
      S.undoEnd = { by: r, q: S.q, n: S.turnNo };
      S.turn = o; S.step = 'ask'; S.q = null; S.turnNo++;
      break;
    case 'unend':
      if (!play || !S.undoEnd || S.undoEnd.by !== r || S.turn !== o || S.step !== 'ask') return;
      S.turn = r; S.step = 'flip'; S.q = S.undoEnd.q; S.turnNo = S.undoEnd.n; S.undoEnd = null;
      break;
    case 'guess':
      if (!play || S.turn !== r || S.step !== 'ask' || !ch(S.uni, p.id)) return;
      S.step = 'guess'; S.guess = { by: r, id: p.id, k: rnd(6) }; S.undoEnd = null;
      break;
    case 'verdict': {
      if (!play || S.step !== 'guess' || !S.guess || S.guess.by !== o || p.k !== S.guess.k) return;
      const g = S.guess;
      S.log.push({ k: 'g', id: rnd(6), by: o, n: S.turnNo, c: g.id, ok: !!p.ok });
      S.guess = null;
      if (p.ok) finish(S, o, 'guess');
      else if (S.rules.wrong === 'lose') finish(S, r, 'wrong');
      else { S.turn = r; S.step = 'ask'; S.turnNo++; }
      break;
    }
    case 'giveup':
      if (!play && S.phase !== 'start') return;
      S.log.push({ k: 'sys', id: rnd(6), text: `${S.players[r].name} сдаётся.` });
      finish(S, o, 'giveup');
      break;
    case 'reveal':
      if (S.phase !== 'over' || !p.id) return;
      S.reveal[r] = { id: String(p.id), salt: String(p.salt || '') };
      break;
    case 'rematch':
      if (S.phase !== 'over') return;
      S.rematch[r] = !p.cancel;
      if (S.rematch.host && S.rematch.guest) newRound(S, S.uni);
      break;
    case 'count':
      S.open[r] = Math.max(0, Math.min(24, p.n | 0));
      break;
  }
}

function emptyLocal() { return { role: null, round: 0, secret: null, down: [], undo: [], seq: 0, autoDown: [] }; }
const saveLocal = () => R && store.set(K('r.') + R.code, R.L);

function openRoom(code) {
  closeRoom();
  const L = Object.assign(emptyLocal(), store.get(K('r.') + code, {}));
  R = {
    code, L, role: L.role, S: L.role === 'host' ? L.state : null,
    lastSeen: { host: 0, guest: 0 }, pending: [], notFound: false,
    ui: { sel: null, guess: false, draft: '', editAns: false, hide: false, startLocal: 0 },
    boardKey: null, shownOver: 0, prevNeed: false, lastCount: null,
  };
  if (R.role === 'host' && !R.S) { R.role = null; R.L.role = null; }
  R.net = connectNet(code, onMsg, onNetStatus);
  if (R.role === 'host') publishState();
  R.hb = setInterval(heartbeat, 4000);
  R.tick = setInterval(() => { updatePresence(); }, 3000);
  R.resend = setInterval(resendPending, 2500);
  R.waitT = setTimeout(() => { if (R && !R.S) { R.notFound = true; renderRoom(); } }, 9000);
  setTimeout(heartbeat, 600);
  renderRoom();
  effects();
}
function closeRoom() {
  if (!R) return;
  R.net.end();
  [R.hb, R.tick, R.resend, R.cdTimer].forEach(clearInterval);
  [R.waitT, R.goTimer, R.countT, R.netT, R.pubT].forEach(clearTimeout);
  R = null;
  setAccent(null);
}
function heartbeat() {
  if (!R) return;
  R.net.pub('hb/' + (R.role || 'visitor'), { cid: ME.cid, v: R.S ? R.S.v : 0, t: Date.now() });
}
function onNetStatus() {
  if (!R) return;
  clearTimeout(R.netT);
  R.netT = setTimeout(() => { const w = $('.netwarn'); if (w) w.classList.toggle('show', !R.net.connected()); }, R.net.connected() ? 0 : 3500);
  if (R.net.connected()) { if (R.role === 'host') publishState(); heartbeat(); }
}
function onMsg(sub, m, retained) {
  if (!R) return;
  if (sub === 'state') {
    if (R.role === 'host') return;
    if (!retained) R.lastSeen.host = Date.now();
    if (!m || m.code !== R.code) return;
    if (!R.S || m.v > R.S.v) { R.S = m; onGuestState(); }
  } else if (sub === 'act') {
    if (R.role !== 'host' || !R.S || retained) return;
    R.lastSeen.guest = Date.now();
    hostHandleAct(m);
  } else if (sub.startsWith('hb/')) {
    const who = sub.slice(3);
    if (retained || who === R.role || !m || m.cid === ME.cid) return;
    if (R.role === 'host' && R.S && (m.v || 0) < R.S.v) publishStateSoon();
    if (who === 'visitor') return;
    R.lastSeen[who] = Date.now();
    updatePresence();
  }
}
function onGuestState() {
  const S = R.S;
  clearTimeout(R.waitT); R.notFound = false;
  const g = S.players.guest;
  if (g && g.cid === ME.cid && R.role !== 'guest') { R.role = 'guest'; R.L.role = 'guest'; addRecent(); }
  if (R.role === 'guest') {
    // неподтверждённые действия идут подряд сразу за последним подтверждённым
    R.pending = R.pending.filter(a => a.seq > (S.ack.guest || 0));
    R.L.seq = (S.ack.guest || 0) + R.pending.length;
  }
  syncRound(); saveLocal(); renderRoom(); effects();
}
function hostHandleAct(a) {
  const S = R.S;
  if (!a || typeof a.seq !== 'number' || a.seq !== (S.ack.guest || 0) + 1) return;
  const g = S.players.guest;
  if (a.type === 'join') { if (g && g.cid !== a.cid) return; }
  else if (!g || g.cid !== a.cid) return;
  commit(S2 => { apply(S2, a.type, a.p || {}, 'guest', a.cid); S2.ack.guest = a.seq; });
}
function publishState() { if (R && R.S) { R.lastPub = Date.now(); R.net.pub('state', R.S, true); } }
function publishStateSoon() {
  if (!R || R.pubT) return;
  R.pubT = setTimeout(() => { if (R) { R.pubT = null; publishState(); } }, Math.max(0, 700 - (Date.now() - (R.lastPub || 0))));
}
function commit(fn) {
  const S2 = clone(R.S); fn(S2); S2.v = R.S.v + 1; S2.t = Date.now();
  R.S = S2; R.L.state = S2;
  publishState(); syncRound(); saveLocal(); renderRoom(); effects();
}
function act(type, p = {}) {
  if (!R || !R.S) return;
  if (R.role === 'host') { commit(S2 => apply(S2, type, p, 'host', ME.cid)); return; }
  const a = { type, p, cid: ME.cid, seq: ++R.L.seq };
  R.pending.push(a); saveLocal();
  R.net.pub('act', a);
}
function resendPending() { if (R && R.role !== 'host') R.pending.forEach(a => R.net.pub('act', a)); }

function syncRound() {
  if (!R.S || R.L.round === R.S.round) return;
  Object.assign(R.L, { round: R.S.round, secret: null, down: [], undo: [], autoDown: [], verdictK: null, revealedRound: 0 });
  R.ui.sel = null; R.ui.guess = false; R.ui.editAns = false; R.boardKey = null;
  R.honest = undefined; R.honestFor = null;
}
function normalizeUi() {
  const S = R.S, me = R.role, o = OTHER(me);
  if (!(S.phase === 'play' && S.turn === me && S.step === 'ask')) R.ui.guess = false;
  if (!(S.phase === 'play' && S.turn === o && S.step === 'flip')) R.ui.editAns = false;
}

/* Автоматика: проверка догадок, раскрытие, счётчик карточек, таймер старта, уведомления. */
function effects() {
  if (!R || !R.S || !R.role) return;
  const S = R.S, me = R.role, o = OTHER(me);

  if (me === 'host' && S.phase === 'start') {
    clearTimeout(R.goTimer);
    R.goTimer = setTimeout(() => { if (R && R.S.phase === 'start') act('go'); }, Math.max(0, S.startAt - Date.now()));
  }
  if (S.phase === 'start') {
    if (!R.ui.startLocal) R.ui.startLocal = Date.now() + 3200;
    if (!R.cdTimer) R.cdTimer = setInterval(() => {
      if (!R) return;
      if (R.S.phase !== 'start') { clearInterval(R.cdTimer); R.cdTimer = null; return; }
      const el = $('.cd'); if (el) el.textContent = Math.max(1, Math.ceil((R.ui.startLocal - Date.now()) / 1000));
    }, 200);
  } else R.ui.startLocal = 0;

  if (S.phase === 'play' && S.step === 'guess' && S.guess && S.guess.by === o && R.L.secret && R.L.verdictK !== S.guess.k) {
    R.L.verdictK = S.guess.k; saveLocal();
    const k = S.guess.k, ok = S.guess.id === R.L.secret.id;
    defer(() => act('verdict', { k, ok }));
  }
  if (S.phase === 'over' && !S.reveal[me] && R.L.secret && R.L.revealedRound !== S.round) {
    R.L.revealedRound = S.round; saveLocal();
    const s = R.L.secret;
    defer(() => act('reveal', { id: s.id, salt: s.salt }));
  }
  for (const e of S.log) {
    if (e.k === 'g' && e.by === me && !e.ok && !R.L.autoDown.includes(e.id)) {
      R.L.autoDown.push(e.id);
      if (!R.L.down.includes(e.c)) { R.L.down.push(e.c); R.L.undo.push(e.c); }
      saveLocal(); updateBoard(); renderBar();
    }
  }
  scheduleCount();

  const need = needsMe();
  if (need && !R.prevNeed) {
    ping(need);
    if (S.phase === 'play' && S.turn === o && S.step === 'answer') {
      const p = $('#panel'); if (p && p.getBoundingClientRect().top > innerHeight - 120) p.scrollIntoView({ behavior: 'smooth', block: 'start' });
    }
  }
  R.prevNeed = !!need;
}
function needsMe() {
  const S = R.S, me = R.role, o = OTHER(me);
  if (S.phase === 'pick' && !S.ready[me] && S.players.guest) return 'Загадай персонажа';
  if (S.phase !== 'play') return null;
  if (S.turn === me && S.step === 'ask') return 'Твой ход';
  if (S.turn === o && S.step === 'answer') return 'Тебе задали вопрос';
  return null;
}
function scheduleCount() {
  if (!R || !R.S || R.S.phase !== 'play') return;
  clearTimeout(R.countT);
  R.countT = setTimeout(() => {
    if (!R || !R.S || R.S.phase !== 'play') return;
    const n = 24 - R.L.down.length;
    if (R.S.open[R.role] !== n && R.lastCount !== n) { R.lastCount = n; act('count', { n }); }
    else if (R.S.open[R.role] === n) R.lastCount = n;
  }, 450);
}

/* ---------- последние игры ---------- */
function addRecent() {
  if (!R || !R.S) return;
  const list = store.get(K('recent'), []).filter(x => x.code !== R.code);
  list.unshift({ code: R.code, t: Date.now() });
  store.set(K('recent'), list.slice(0, 6));
}

/* ---------- отрисовка ---------- */
function setAccent(uni) {
  const u = uni && U(uni), st = document.documentElement.style;
  st.setProperty('--acc', u ? u.acc : '#e0483e');
  st.setProperty('--acc2', u ? u.acc2 : '#f2c14e');
}
function captureFocus() {
  const a = document.activeElement;
  if (!a || !a.id || !(a.tagName === 'INPUT')) return null;
  return { id: a.id, s: a.selectionStart, e: a.selectionEnd };
}
function restoreFocus(f) {
  if (!f) return;
  const el = document.getElementById(f.id);
  if (el && document.activeElement !== el) { el.focus({ preventScroll: true }); try { el.setSelectionRange(f.s, f.e); } catch {} }
}
const mosaic = uni => `<div class="mosaic">${COVER[uni].map(c => `<img src="${imgSrc(uni, c)}" alt="" loading="lazy">`).join('')}</div>`;
const uniTile = (id, on, a = 'pickUni') => {
  const u = U(id);
  return `<button class="uni ${on ? 'on' : ''}" data-a="${a}" data-uni="${id}" style="--acc:${u.acc};--acc2:${u.acc2}">
    ${mosaic(id)}<div class="uni-t"><b>${esc(u.title)}</b><span>${esc(u.sub)}</span></div><i class="check">✓</i></button>`;
};
const wall = () => `<div class="wall">${[200, 190, 180, 170, 160, 150, 140, 130].map((n, i) => `<i style="top:${i * 28 + 20}px">${n}</i>`).join('')}</div>`;
const LOGO = 'ОПОЗНА<span>НИЕ</span>';

function render() { if (R) renderRoom(); else renderHome(); }

function renderHome() {
  setAccent(home.step === 'create' && home.uni ? home.uni : null);
  const f = captureFocus();
  let body;
  if (home.step === 'create') {
    body = `
      <button class="back" data-a="homeBack">← Назад</button>
      <h2 class="h2">Выбери вселенную</h2>
      <div class="unis">${D.order.map(id => uniTile(id, home.uni === id)).join('')}</div>
      <div class="panelx" style="margin-top:14px">
        <span class="lbl">Если назвал не того</span>
        <div class="seg">
          <button class="${home.wrong === 'lose' ? 'on' : ''}" data-a="wrong" data-v="lose">Сразу проигрыш<small>как в классике</small></button>
          <button class="${home.wrong === 'skip' ? 'on' : ''}" data-a="wrong" data-v="skip">Пропуск хода<small>помягче</small></button>
        </div>
      </div>
      <div style="margin-top:14px"><button class="btn primary big" data-a="create" ${home.uni ? '' : 'disabled'}>${home.uni ? 'Создать комнату' : 'Сначала выбери вселенную'}</button></div>`;
  } else {
    const recent = store.get(K('recent'), []).map(x => ({ ...x, L: store.get(K('r.') + x.code, null) })).filter(x => x.L && x.L.role);
    body = `
      <div class="panelx stack">
        <div><label class="lbl" for="nm">Как тебя зовут</label>
        <input class="inp" id="nm" maxlength="18" autocomplete="nickname" placeholder="Имя" value="${esc(ME.name)}"></div>
        <button class="btn primary big" data-a="toCreate">Создать игру</button>
        <button class="btn ghost" data-a="rules">Как играть</button>
      </div>
      ${recent.length ? `<div class="recent"><span class="lbl">Вернуться в игру</span>${recent.slice(0, 4).map(x => {
        const S = x.L.state, uni = (S && S.uni) || x.L.uni;
        const u = uni && U(uni);
        return `<button class="recent-item" data-a="open" data-code="${x.code}">
          ${u ? `<img src="${imgSrc(uni, COVER[uni][0])}" alt="">` : ''}
          <span><b>${u ? esc(u.title) : 'Комната'}</b><small>${x.L.role === 'host' ? 'Ты ведущий' : 'Ты гость'} · код ${x.code}${x.L.opp ? ' · с ' + esc(x.L.opp) : ''}</small></span>
          <span class="go">→</span></button>`;
      }).join('')}</div>` : ''}`;
  }
  $('#app').innerHTML = `<div class="home">
    <div class="hero">${wall()}<h1 class="logo">${LOGO}</h1>
    <p class="tag">Дуэль на двоих: загадай героя сериала — и вычисли, кого загадал друг.</p></div>
    ${body}
    <div class="foot">Сопрано · Карточный домик · Властелин колец · Во все тяжкие + Лучше звоните Солу<br>
    Фанатская игра. Фото актёров — <button data-a="credits">Wikimedia Commons</button></div></div>`;
  restoreFocus(f);
}

function screenWrap(inner) { return `<div class="center"><div class="row" style="justify-content:space-between"><button class="back" data-a="home">← В меню</button><span class="mini-logo">${LOGO}</span></div>${inner}</div>`; }
function renderRoom() {
  if (!R) return;
  const S = R.S, app = $('#app');
  const f = captureFocus();
  if (!S) {
    app.innerHTML = screenWrap(R.notFound
      ? `<h2 class="h2" style="margin-top:30px">Комната не отвечает</h2><p class="ptext">Проверь ссылку. Если она верная — значит, создатель комнаты сейчас не в игре: попроси его открыть страницу. Как только он появится, всё подхватится само.</p><div class="waiting"><span class="dots"><i></i><i></i><i></i></span> Жду комнату ${esc(R.code)}</div>`
      : `<div class="waiting" style="margin-top:60px"><span class="dots"><i></i><i></i><i></i></span> Подключаемся к комнате ${esc(R.code)}…</div>`);
    return;
  }
  setAccent(S.uni);
  if (!R.role) {
    const g = S.players.guest;
    if (g && g.cid !== ME.cid) {
      app.innerHTML = screenWrap(`<h2 class="h2" style="margin-top:30px">В комнате уже двое</h2><p class="ptext">${esc(S.players.host.name)} и ${esc(g.name)} уже играют. Создай свою комнату и позови друга.</p><button class="btn primary big" data-a="home">Создать свою игру</button>`);
    } else if (S.players.host.cid === ME.cid) {
      app.innerHTML = screenWrap(`<h2 class="h2" style="margin-top:30px">Это твоя комната</h2><p class="ptext">Но данные игры на этом устройстве не сохранились. Создай новую комнату.</p><button class="btn primary big" data-a="home">В меню</button>`);
    } else {
      const u = U(S.uni);
      app.innerHTML = screenWrap(`
        <p class="eyebrow" style="margin-top:22px">Тебя зовут на опознание</p>
        <h2 class="h2">${esc(S.players.host.name)} приглашает сыграть</h2>
        <div class="banner">${mosaic(S.uni)}<div class="uni-t"><b>${esc(u.title)}</b><span>${esc(u.sub)}</span></div></div>
        <div class="panelx stack">
          <div><label class="lbl" for="nm">Твоё имя</label><input class="inp" id="nm" maxlength="18" autocomplete="nickname" placeholder="Имя" value="${esc(ME.name)}"></div>
          <button class="btn primary big" data-a="join" ${R.joining ? 'disabled' : ''}>${R.joining ? 'Входим…' : 'Войти в игру'}</button>
          <button class="btn ghost" data-a="rules">Как играть</button>
        </div>
        <p class="hint">Ошибка в догадке: ${S.rules.wrong === 'lose' ? 'сразу проигрыш' : 'пропуск хода'}.</p>`);
    }
    restoreFocus(f);
    return;
  }
  if (S.phase === 'lobby') {
    const u = U(S.uni), url = roomUrl(R.code);
    app.innerHTML = screenWrap(`
      <h2 class="h2" style="margin-top:18px">Комната готова</h2>
      <p class="ptext">Отправь ссылку другу. Как только он зайдёт, начнёте выбирать персонажей.</p>
      <div class="linkbox"><input class="inp" id="link" readonly value="${esc(url)}"><button class="btn primary" data-a="copy">Копировать</button></div>
      ${navigator.share ? '<button class="btn wide" style="margin-top:8px" data-a="share">Отправить через…</button>' : ''}
      <div class="waiting"><span class="dots"><i></i><i></i><i></i></span> Ждём второго игрока</div>
      <div class="banner">${mosaic(S.uni)}<div class="uni-t"><b>${esc(u.title)}</b><span>${esc(u.sub)} · ошибка в догадке: ${S.rules.wrong === 'lose' ? 'проигрыш' : 'пропуск хода'}</span></div></div>
      <button class="btn wide" data-a="changeUni">← Сменить вселенную</button>`);
    return;
  }
  if (!$('#room')) {
    app.innerHTML = `<div class="room" id="room">
      <header class="top"><button class="mini-logo" data-a="home" title="В меню">${LOGO}</button><div class="uni-name" id="uniName"></div><button class="icon-btn" data-a="menu" aria-label="Меню">⋯</button></header>
      <div class="netwarn">Нет связи с сервером — переподключаемся…</div>
      <div class="vs" id="vs"></div>
      <div class="main"><section><div class="bar" id="bar"></div><div class="board" id="board"></div></section>
      <aside class="side"><div class="panel" id="panel"></div><div class="panel log" id="log"></div></aside></div></div>`;
    R.boardKey = null;
    onNetStatus();
    if (window.ResizeObserver) new ResizeObserver(([e]) => document.documentElement.style.setProperty('--sheet', Math.ceil(e.target.offsetHeight) + 'px')).observe($('#panel'));
  }
  normalizeUi();
  if (R.boardKey !== S.uni + ':' + S.round) buildBoard();
  R.L.opp = S.players[OTHER(R.role)] ? S.players[OTHER(R.role)].name : R.L.opp;
  renderTop(); updateBoard(); renderBar(); renderPanel(); renderLog();
  restoreFocus(f);
  if (MODAL && MODAL.type === 'over') drawModal();
  if (S.phase === 'over' && R.shownOver !== S.round) { R.shownOver = S.round; openModal('over', overModal); }
  if (S.phase !== 'over' && MODAL && MODAL.type === 'over') closeModal();
}

function renderTop() {
  const S = R.S, me = R.role, o = OTHER(me), u = U(S.uni);
  $('#uniName').innerHTML = `<i></i>${esc(u.title)}`;
  const pl = (r, cls) => {
    const p = S.players[r];
    const turn = S.phase === 'play' && S.turn === r;
    const open = S.phase === 'play' || S.phase === 'over' ? `открыто ${r === me ? 24 - R.L.down.length : S.open[r]} из 24` : (S.ready[r] ? 'загадал(а) ✓' : 'выбирает…');
    return `<div class="pl ${cls} ${turn ? 'turn' : ''}"><b>${r === o ? `<i class="dot" id="odot"></i>` : ''}${esc(p ? p.name : '—')}${r === me ? ' <span class="muted" style="font-weight:600">(ты)</span>' : ''}</b><small>${open}</small></div>`;
  };
  $('#vs').innerHTML = `${pl(me, 'me')}<div class="score">${S.score[me]}<em>:</em>${S.score[o]}</div>${pl(o, 'op')}`;
  updatePresence();
}
function updatePresence() {
  if (!R || !R.role) return;
  const o = OTHER(R.role), on = Date.now() - R.lastSeen[o] < 12000;
  const d = $('#odot'); if (d) { d.classList.toggle('on', on); d.title = on ? 'в сети' : 'не в сети'; }
}

function buildBoard() {
  const S = R.S, u = U(S.uni);
  R.boardKey = S.uni + ':' + S.round;
  $('#board').innerHTML = u.chars.map((c, i) => `
    <div class="card" role="button" tabindex="0" data-a="card" data-id="${c.id}" aria-label="${esc(c.name)}">
      <div class="ph"><img src="${imgSrc(S.uni, c.id)}" alt="" draggable="false" loading="${i < 12 ? 'eager' : 'lazy'}"><span class="stamp">МИМО</span><span class="tagm">ТВОЙ</span></div>
      <div class="pl2"><span class="no">${String(i + 1).padStart(2, '0')}</span><span class="nm">${esc(c.short)}</span></div>
      <span class="info" data-a="info" data-id="${c.id}" aria-label="Кто это">i</span>
    </div>`).join('');
}
function updateBoard() {
  if (!R || !R.S || !$('#board')) return;
  const S = R.S, me = R.role, o = OTHER(me), b = $('#board');
  const picking = S.phase === 'pick' && !S.ready[me];
  const sel = picking ? R.ui.sel : (R.L.secret ? R.L.secret.id : null);
  const target = S.phase === 'over' && S.reveal[o] ? S.reveal[o].id : null;
  b.classList.toggle('guessing', !!R.ui.guess && S.phase === 'play');
  b.classList.toggle('mode-view', !(picking || S.phase === 'play'));
  $$('.card', b).forEach(el => {
    const id = el.dataset.id;
    el.classList.toggle('down', S.phase !== 'pick' && S.phase !== 'start' && R.L.down.includes(id));
    el.classList.toggle('sel', (S.phase === 'pick' || S.phase === 'start') && sel === id);
    el.classList.toggle('mine', S.phase !== 'pick' && S.phase !== 'start' && sel === id);
    el.classList.toggle('target', target === id);
  });
}
function renderBar() {
  if (!R || !$('#bar')) return;
  const S = R.S, me = R.role;
  let h = '';
  if (S.phase === 'pick' || S.phase === 'start') {
    h = `<span class="count">${S.ready[me] ? 'Персонаж загадан' : 'Нажми на карточку, чтобы загадать'}</span>`;
  } else {
    const open = 24 - R.L.down.length;
    h = `<span class="count">Под подозрением: <b>${open}</b> из 24</span>`;
    if (S.phase === 'play') {
      h += `<button class="btn small" data-a="undoFlip" ${R.L.undo.length ? '' : 'disabled'} title="Ctrl/Cmd+Z">← Отменить</button>`;
      if (S.turn === me && S.step === 'ask') h += `<button class="btn small ${R.ui.guess ? 'primary' : ''}" data-a="guessMode">${R.ui.guess ? '✕ Не называть' : '🎯 Назвать'}</button>`;
    }
  }
  $('#bar').innerHTML = h;
}

function secretBox() {
  const S = R.S, s = R.L.secret && ch(S.uni, R.L.secret.id);
  if (!s) return `<div class="secret"><div><div class="s-lbl">Твой персонаж</div><div class="s-bio">Загадка на этом устройстве потерялась — отвечай по памяти.</div></div></div>`;
  return `<div class="secret ${R.ui.hide ? 'hide' : ''}"><img src="${imgSrc(S.uni, s.id)}" alt="">
    <div><div class="s-lbl">Твой персонаж</div><div class="s-name">${esc(s.name)}</div><div class="s-bio">${esc(s.bio)}</div></div>
    <button class="eye" data-a="hideSecret">${R.ui.hide ? 'показать' : 'скрыть'}</button></div>`;
}
function renderPanel() {
  if (!R || !$('#panel')) return;
  const S = R.S, me = R.role, o = OTHER(me), u = U(S.uni);
  const op = S.players[o] ? S.players[o].name : 'Соперник';
  let h = '';
  if (S.phase === 'pick') {
    if (!S.ready[me]) {
      const c = R.ui.sel && ch(S.uni, R.ui.sel);
      h = `<div class="turnflag me">Выбор</div><h3 class="ptitle">Загадай персонажа</h3>
        <p class="ptext">Его будет вычислять ${esc(op)}. Нажми на карточку на поле.</p>
        ${c ? `<div class="pick-prev"><img src="${imgSrc(S.uni, c.id)}" alt=""><div><b>${esc(c.name)}</b><span>${esc(c.bio)}</span></div></div>
          <button class="btn primary big" data-a="lock">Загадать: ${esc(c.short)}</button>`
        : `<button class="btn primary big" disabled>Сначала выбери карточку</button>`}
        ${me === 'host' ? '<button class="btn ghost wide" style="margin-top:8px" data-a="changeUni">← Сменить вселенную</button>' : ''}
        ${S.ready[o] ? `<p class="hint">${esc(op)} уже загадал(а) и ждёт тебя.</p>` : ''}`;
    } else {
      h = `<div class="turnflag">Ожидание</div><h3 class="ptitle">Ждём, пока ${esc(op)} загадает</h3>
        ${secretBox()}
        <button class="btn wide" style="margin-top:12px" data-a="unlock">← Передумать</button>`;
    }
  } else if (S.phase === 'start') {
    const left = Math.max(1, Math.ceil(((R.ui.startLocal || Date.now() + 3000) - Date.now()) / 1000));
    h = `<div class="turnflag me">Старт</div><h3 class="ptitle">Оба загадали! Начинаем через</h3><div class="cd">${left}</div>
      <p class="ptext">Первым ходит ${S.first === me ? '<b>ты</b>' : esc(S.players[S.first].name)}.</p>
      ${secretBox()}<button class="btn wide" style="margin-top:12px" data-a="unlock">← Передумать</button>`;
  } else if (S.phase === 'play') {
    const mine = S.turn === me;
    const flag = `<div class="turnflag ${mine && S.step !== 'answer' && S.step !== 'guess' ? 'me' : (!mine && S.step === 'answer' ? 'me' : '')}">Ход ${S.turnNo} · ${mine ? 'твой' : esc(op)}</div>`;
    if (mine) {
      if (S.step === 'ask' && R.ui.guess) {
        h = `${flag}<h3 class="ptitle">Кого загадал(а) ${esc(op)}?</h3><p class="ptext">Нажми на карточку. ${S.rules.wrong === 'lose' ? 'Ошибёшься — проиграешь.' : 'Ошибёшься — ход перейдёт сопернику.'}</p>
          <button class="btn wide" data-a="guessMode">✕ Передумал, задам вопрос</button>`;
      } else if (S.step === 'ask') {
        h = `${flag}<h3 class="ptitle">Задай вопрос</h3><p class="ptext">Такой, чтобы ответить «да» или «нет». Спрашивай про персонажа, а не про фото актёра.</p>
          <div class="qbox"><input class="inp" id="qin" maxlength="140" placeholder="Например: это женщина?" value="${esc(R.ui.draft)}" autocomplete="off" enterkeyhint="send"><button class="btn primary" data-a="ask">Спросить</button></div>
          <div class="chips">${u.qs.map(q => `<button class="chip" data-a="chip" data-q="${esc(q)}">${esc(q)}</button>`).join('')}</div>
          <button class="btn wide desk" style="margin-top:10px" data-a="guessMode">🎯 Назвать персонажа</button>`;
      } else if (S.step === 'answer') {
        h = `${flag}<h3 class="ptitle">Ждём ответа</h3><div class="quote">${esc(S.q.text)}</div>
          <div class="waiting" style="padding:6px"><span class="dots"><i></i><i></i><i></i></span> ${esc(op)} думает</div>
          <button class="btn wide" data-a="unask">← Забрать вопрос</button>`;
      } else if (S.step === 'flip') {
        h = `${flag}<div class="quote">${esc(S.q.text)}</div><div class="ans-big ${S.q.ans}">${ANS[S.q.ans]}</div>
          <p class="ptext">Нажимай на тех, кто не подходит, — их пометит «мимо». Ошибся — «← Отменить» над полем.</p>
          <button class="btn primary big" data-a="end">Завершить ход →</button>`;
      } else if (S.step === 'guess') {
        const c = ch(S.uni, S.guess.id);
        h = `${flag}<h3 class="ptitle">Называешь: ${esc(c.name)}</h3><div class="waiting"><span class="dots"><i></i><i></i><i></i></span> Сверяем с загадкой соперника</div>`;
      }
    } else {
      if (S.step === 'ask') {
        h = `${flag}<h3 class="ptitle">${esc(op)} придумывает вопрос…</h3><p class="ptext">А ты пока присмотрись к полю.</p>
          ${S.undoEnd && S.undoEnd.by === me ? `<div class="undo-note"><span>Случайно завершил ход?</span><button class="btn small" data-a="unend">← Вернуть ход</button></div>` : ''}`;
      } else if (S.step === 'answer' || (S.step === 'flip' && R.ui.editAns)) {
        h = `${flag}<h3 class="ptitle">${esc(op)} спрашивает</h3><div class="quote">${esc(S.q.text)}</div>
          <div class="ans-row"><button class="btn yes big" data-a="answer" data-v="y">Да</button><button class="btn no big" data-a="answer" data-v="n">Нет</button>
          <button class="btn unk" data-a="answer" data-v="u">Не знаю / сложно сказать</button></div>
          ${R.ui.editAns ? '<button class="btn ghost wide" style="margin-top:6px" data-a="editAns">Оставить как было</button>' : ''}`;
      } else if (S.step === 'flip') {
        h = `${flag}<div class="quote">${esc(S.q.text)}</div><p class="ptext">Ты ответил(а): <span class="tag-a ${S.q.ans}">${ANS[S.q.ans]}</span><br>${esc(op)} отсеивает подозреваемых…</p>
          <button class="btn wide" data-a="editAns">← Изменить ответ</button>`;
      } else if (S.step === 'guess') {
        const c = ch(S.uni, S.guess.id);
        h = `${flag}<h3 class="ptitle">${esc(op)} называет: ${esc(c.name)}!</h3><div class="waiting"><span class="dots"><i></i><i></i><i></i></span> Проверяем</div>`;
      }
    }
    h += secretBox();
  } else if (S.phase === 'over') {
    const win = S.winner === me;
    h = `<div class="turnflag ${win ? 'me' : ''}">Раунд ${S.round} окончен</div><h3 class="ptitle">${win ? 'Победа!' : 'Поражение'}</h3>
      <p class="ptext">${resultText()}</p>
      <button class="btn primary wide" data-a="showOver">Итоги раунда</button>`;
  }
  $('#panel').innerHTML = h;
}
function resultText() {
  const S = R.S, me = R.role, o = OTHER(me), op = S.players[o].name;
  const g = [...S.log].reverse().find(e => e.k === 'g');
  const gc = g && ch(S.uni, g.c);
  if (S.reason === 'guess') return S.winner === me ? `Точно! Это ${esc(gc.name)}.` : `${esc(op)} вычислил(а) твоего персонажа.`;
  if (S.reason === 'wrong') return S.winner === me ? `${esc(op)} назвал(а) ${esc(gc.name)} — мимо.` : `Это не ${esc(gc.name)}. Ошибка в догадке — проигрыш.`;
  if (S.reason === 'giveup') return S.winner === me ? `${esc(op)} сдаётся.` : 'Ты сдался(лась).';
  return '';
}
function renderLog() {
  if (!R || !$('#log')) return;
  const S = R.S, me = R.role;
  const items = S.log.map(e => {
    if (e.k === 'sys') return `<li class="sys">${esc(e.text)}</li>`;
    const who = `<span class="who ${e.by === me ? 'me' : ''}">${e.by === me ? 'Ты' : esc(S.players[e.by].name)}</span>`;
    if (e.k === 'q') return `<li><span class="n">${e.n}</span>${who}: ${esc(e.text)} ${e.ans ? `<span class="tag-a ${e.ans}">${ANS[e.ans]}</span>` : '<span class="tag-a w">ждём</span>'}</li>`;
    if (e.k === 'g') { const c = ch(S.uni, e.c); return `<li><span class="n">${e.n}</span>${who} называет: <b>${esc(c ? c.name : '?')}</b> <span class="tag-a ${e.ok ? 'y' : 'n'}">${e.ok ? 'в точку' : 'мимо'}</span></li>`; }
    return '';
  }).reverse();
  $('#log').innerHTML = `<h3>История</h3>${items.length ? `<ol>${items.join('')}</ol>` : '<div class="empty">Тут появятся вопросы и ответы.</div>'}`;
}

/* ---------- модалки ---------- */
function openModal(type, renderFn) { MODAL = { type, render: renderFn }; drawModal(); }
function closeModal() { MODAL = null; drawModal(); }
function drawModal() {
  const root = $('#modal-root');
  if (!MODAL) { root.innerHTML = ''; return; }
  const wide = MODAL.type === 'credits' ? 'wide' : '';
  root.innerHTML = `<div class="modal-bg" data-a="closeModal"><div class="modal ${MODAL.type} ${wide}" role="dialog" aria-modal="true">${MODAL.render()}</div></div>`;
}
const rulesModal = () => `<div class="rules"><h2>Как играть</h2><ol>
  <li><b>Создай игру</b>, выбери вселенную и отправь ссылку другу.</li>
  <li><b>Каждый тайно загадывает персонажа</b> — соперник будет его вычислять.</li>
  <li><b>Ходите по очереди.</b> За ход — один вопрос, на который можно ответить «да» или «нет». Вопросы про персонажа из сериала или фильма, а не про фото актёра.</li>
  <li><b>Получил ответ — отсей лишних:</b> нажми на карточку, и её пометит «мимо». Промахнулся — «← Отменить» или нажми ещё раз.</li>
  <li><b>Вместо вопроса можно назвать персонажа.</b> Угадал — победа. Ошибся — проигрыш или пропуск хода, как договорились при создании.</li>
  <li><b>Ничего не сломается:</b> вопрос можно забрать, ответ — изменить, случайно завершённый ход — вернуть.</li>
  </ol><div class="acts"><button class="btn primary" data-a="closeModal">Понятно</button></div></div>`;
const creditsModal = () => `<div class="credits"><h2>Фото и лицензии</h2>
  <p>Фанатская игра, не связана с правообладателями сериалов и фильмов. На карточках — фотографии актёров с Wikimedia Commons под свободными лицензиями.</p>
  ${D.order.map(id => `<h3>${esc(U(id).title)}</h3><ul>${U(id).chars.map(c => `<li><b>${esc(c.name)}</b> — ${esc(c.actor)}. Фото: ${esc(c.credit.author)}, <a href="${esc(c.credit.url)}" target="_blank" rel="noopener">${esc(c.credit.license || 'лицензия')}</a></li>`).join('')}</ul>`).join('')}
  <div class="acts"><button class="btn primary" data-a="closeModal">Закрыть</button></div></div>`;
function infoModal(id) {
  const uni = R && R.S ? R.S.uni : null, c = uni && ch(uni, id);
  if (!c) return;
  openModal('info', () => `<div class="char-big"><img src="${imgSrc(uni, c.id)}" alt=""><div><h2>${esc(c.name)}</h2><p>${esc(c.bio)}</p>
    <div class="actor">В роли: ${esc(c.actor)}<br>Фото: ${esc(c.credit.author)}, ${esc(c.credit.license)}</div></div></div>
    <div class="acts"><button class="btn" data-a="closeModal">Закрыть</button></div>`);
}
function overModal() {
  const S = R.S, me = R.role, o = OTHER(me), win = S.winner === me;
  const fig = (r, label) => {
    const rv = S.reveal[r] || (r === me && R.L.secret);
    const c = rv && ch(S.uni, rv.id);
    return `<figure>${c ? `<img src="${imgSrc(S.uni, c.id)}" alt="">` : '<div class="ph-wait">Ждём, пока соперник раскроет…</div>'}
      <figcaption>${label}${c ? `<b>${esc(c.name)}</b>` : ''}</figcaption></figure>`;
  };
  const myRe = S.rematch[me], opRe = S.rematch[o];
  return `<div class="result"><h2 class="rtitle ${win ? 'win' : 'lose'}">${win ? 'Победа!' : 'Поражение'}</h2>
    <p>${resultText()}</p>
    <div class="reveal2">${fig(me, 'Ты загадал(а)')}${fig(o, esc(S.players[o].name) + ' загадал(а)')}</div>
    <div class="honest ${R.honest === false ? 'bad' : ''}" id="honest">${R.honest === true ? '✓ Обе загадки сходятся с тем, что было загадано в начале' : R.honest === false ? '⚠ Загадка соперника не совпала с той, что была в начале раунда' : ''}</div>
    <p style="margin:10px 0 0">Счёт: <b style="color:var(--text)">${S.score[me]} : ${S.score[o]}</b></p>
    <div class="acts">
      <button class="btn primary big" data-a="rematch">${myRe ? (opRe ? 'Начинаем…' : `Ждём, когда ${esc(S.players[o].name)} согласится · отменить`) : (opRe ? `${esc(S.players[o].name)} хочет реванш — играем!` : 'Реванш')}</button>
      ${me === 'host' ? '<button class="btn" data-a="changeUni">Другая вселенная</button>' : ''}
      <button class="btn ghost" data-a="closeModal">Посмотреть поле</button>
    </div></div>`;
}
async function checkHonesty() {
  if (!R || !R.S || R.S.phase !== 'over') return;
  const S = R.S, o = OTHER(R.role), rv = S.reveal[o];
  if (!rv || !S.commit[o] || R.honestFor === S.round + ':' + rv.id) return;
  R.honestFor = S.round + ':' + rv.id;
  R.honest = (await sha(rv.id + ':' + rv.salt)) === S.commit[o];
  if (MODAL && MODAL.type === 'over') drawModal();
}
function menuModal() {
  const S = R.S, me = R.role;
  return `<h2>Меню</h2><div class="menu">
    <button class="btn" data-a="rules">Как играть</button>
    ${me === 'host' && S.phase !== 'play' && S.phase !== 'start' ? '<button class="btn" data-a="changeUni">Сменить вселенную</button>' : ''}
    <button class="btn" data-a="copy">Скопировать ссылку на комнату</button>
    <button class="btn" data-a="credits">Фото и лицензии</button>
    ${S.phase === 'play' ? '<button class="btn danger" data-a="giveupAsk">Сдаться</button>' : ''}
    <button class="btn" data-a="home">Выйти в меню</button>
    <button class="btn ghost" data-a="closeModal">Закрыть</button></div>`;
}
const uniModal = () => `<h2>Сменить вселенную</h2><p>${R.S.phase === 'pick' ? 'Загаданные персонажи сбросятся.' : 'Начнётся новый раунд, счёт сохранится.'}</p>
  <div class="unis" style="grid-template-columns:1fr">${D.order.map(id => uniTile(id, id === R.S.uni, 'setUni')).join('')}</div>
  <div class="acts"><button class="btn ghost" data-a="closeModal">← Назад</button></div>`;

/* ---------- действия ---------- */
const A = {
  closeModal: () => closeModal(),
  rules: () => openModal('rules', rulesModal),
  credits: () => openModal('credits', creditsModal),
  toCreate: () => { home.step = 'create'; renderHome(); scrollTo(0, 0); },
  homeBack: () => { home.step = 'main'; renderHome(); },
  pickUni: el => { home.uni = el.dataset.uni; renderHome(); },
  wrong: el => { home.wrong = el.dataset.v; renderHome(); },
  create: () => {
    if (!home.uni) return;
    const code = genCode();
    const S = newState(code, home.uni, home.wrong);
    store.set(K('r.') + code, { ...emptyLocal(), role: 'host', round: 1, state: S });
    const list = store.get(K('recent'), []); list.unshift({ code, t: Date.now() }); store.set(K('recent'), list.slice(0, 6));
    home = { step: 'main', uni: null, wrong: 'lose' };
    location.hash = code;
  },
  open: el => { location.hash = el.dataset.code; },
  home: () => { closeModal(); if (location.hash) history.pushState('', '', location.pathname + location.search); closeRoom(); home.step = 'main'; renderHome(); scrollTo(0, 0); },
  join: () => {
    if (!R || !R.S || R.joining) return;
    ME.name = clip(($('#nm') || {}).value || ME.name); saveMe();
    R.L.seq = Math.max(R.L.seq, R.S.ack.guest || 0);
    R.joining = true; renderRoom();
    act('join', { name: ME.name || 'Игрок 2' });
    setTimeout(() => { if (R && !R.role) { R.joining = false; renderRoom(); toast('Ведущий пока не ответил — попробуй ещё раз'); } }, 9000);
  },
  copy: () => {
    const url = roomUrl(R.code);
    const done = () => toast('Ссылка скопирована');
    if (navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(url).then(done, () => fallbackCopy(url, done));
    else fallbackCopy(url, done);
  },
  share: () => { navigator.share({ title: 'Опознание', text: `Сыграем в «Опознание»? ${U(R.S.uni).title}`, url: roomUrl(R.code) }).catch(() => {}); },
  changeUni: () => openModal('uni', uniModal),
  setUni: el => {
    const uni = el.dataset.uni; closeModal();
    if (uni === R.S.uni && R.S.phase !== 'over') return;
    R.shownOver = R.S.round + 1;
    act('uni', { uni });
  },
  menu: () => openModal('menu', menuModal),
  card: (el) => {
    if (R && R.suppress) { R.suppress = false; return; }
    if (!R || !R.S || !R.role) return;
    const S = R.S, me = R.role, id = el.dataset.id;
    if (S.phase === 'pick' && !S.ready[me]) { R.ui.sel = id; updateBoard(); renderPanel(); return; }
    if (S.phase === 'play') {
      if (R.ui.guess) {
        if (R.L.down.includes(id)) { toast('Он уже отсеян — сначала верни карточку'); return; }
        const c = ch(S.uni, id);
        openModal('guess', () => `<div class="char-big"><img src="${imgSrc(S.uni, id)}" alt=""><div><h2>Это ${esc(c.name)}?</h2>
          <p>${S.rules.wrong === 'lose' ? 'Если ошибёшься — сразу проиграешь раунд.' : 'Если ошибёшься — ход перейдёт сопернику.'}</p></div></div>
          <div class="acts two"><button class="btn" data-a="closeModal">← Назад</button><button class="btn primary" data-a="guessGo" data-id="${id}">Да, называю</button></div>`);
        return;
      }
      toggleDown(id);
      return;
    }
    if (S.phase === 'over') infoModal(id);
  },
  info: el => infoModal(el.dataset.id),
  lock: async () => {
    const id = R.ui.sel; if (!id) return;
    const salt = rnd(16);
    R.L.secret = { id, salt }; saveLocal();
    act('ready', { commit: await sha(id + ':' + salt) });
  },
  unlock: () => { if (R.L.secret) R.ui.sel = R.L.secret.id; act('unready'); },
  hideSecret: () => { R.ui.hide = !R.ui.hide; renderPanel(); },
  chip: el => { R.ui.draft = el.dataset.q; renderPanel(); const i = $('#qin'); if (i) { i.focus(); i.setSelectionRange(i.value.length, i.value.length); } },
  ask: () => {
    const i = $('#qin'); const text = (i ? i.value : R.ui.draft).trim();
    if (!text) { toast('Сначала напиши вопрос'); i && i.focus(); return; }
    R.ui.draft = ''; act('ask', { text });
  },
  unask: () => { if (R.S.q) R.ui.draft = R.S.q.text; act('unask'); },
  answer: el => { R.ui.editAns = false; act('answer', { ans: el.dataset.v }); },
  editAns: () => { R.ui.editAns = !R.ui.editAns; renderPanel(); },
  end: () => { R.ui.guess = false; act('end'); },
  unend: () => act('unend'),
  guessMode: () => { R.ui.guess = !R.ui.guess; updateBoard(); renderBar(); renderPanel(); },
  guessGo: el => { closeModal(); R.ui.guess = false; act('guess', { id: el.dataset.id }); },
  undoFlip: () => undoFlip(),
  giveupAsk: () => openModal('confirm', () => `<h2>Сдаться?</h2><p>Раунд засчитают сопернику.</p><div class="acts two"><button class="btn" data-a="closeModal">← Назад</button><button class="btn primary" data-a="giveup">Сдаюсь</button></div>`),
  giveup: () => { closeModal(); act('giveup'); },
  showOver: () => openModal('over', overModal),
  rematch: () => { const mine = R.S.rematch[R.role]; act('rematch', { cancel: mine }); },
};
function fallbackCopy(text, done) {
  const t = document.createElement('textarea'); t.value = text; t.style.position = 'fixed'; t.style.opacity = '0';
  document.body.appendChild(t); t.select();
  try { document.execCommand('copy'); done(); } catch { toast(text); }
  t.remove();
}
function toggleDown(id) {
  const d = R.L.down, i = d.indexOf(id);
  if (i >= 0) d.splice(i, 1); else d.push(id);
  R.L.undo.push(id); if (R.L.undo.length > 300) R.L.undo.shift();
  saveLocal(); updateBoard(); renderBar(); renderTop(); scheduleCount();
}
function undoFlip() {
  if (!R || !R.S || R.S.phase !== 'play') return;
  const id = R.L.undo.pop(); if (!id) return;
  const d = R.L.down, i = d.indexOf(id);
  if (i >= 0) d.splice(i, 1); else d.push(id);
  saveLocal(); updateBoard(); renderBar(); renderTop(); scheduleCount();
}

/* ---------- события ---------- */
document.addEventListener('click', ev => {
  const el = ev.target.closest('[data-a]');
  if (!el) return;
  if (el.dataset.a === 'closeModal' && el.classList.contains('modal-bg') && ev.target !== el) return;
  if (el.dataset.a === 'card' && ev.target.closest('[data-a="info"]')) return;
  const fn = A[el.dataset.a];
  if (fn) { ev.preventDefault(); fn(el, ev); }
});
document.addEventListener('input', ev => {
  if (ev.target.id === 'nm') { ME.name = clip(ev.target.value); saveMe(); if (R && R.S && R.role) act('name', { name: ME.name }); }
  if (ev.target.id === 'qin' && R) R.ui.draft = ev.target.value;
});
document.addEventListener('keydown', ev => {
  if (ev.key === 'Escape' && MODAL) { closeModal(); return; }
  if (ev.key === 'Enter' && ev.target.id === 'qin') { ev.preventDefault(); A.ask(); return; }
  if (ev.key === 'Enter' && ev.target.id === 'nm') { ev.preventDefault(); if (R) A.join(); else A.toCreate(); return; }
  if ((ev.key === 'Enter' || ev.key === ' ') && ev.target.classList && ev.target.classList.contains('card')) { ev.preventDefault(); A.card(ev.target); return; }
  if ((ev.metaKey || ev.ctrlKey) && ev.key.toLowerCase() === 'z' && !(ev.target.tagName === 'INPUT')) { ev.preventDefault(); undoFlip(); }
});
// долгое нажатие на карточку — карточка персонажа
let lpT = null;
document.addEventListener('pointerdown', ev => {
  const card = ev.target.closest('.card'); if (!card || ev.target.closest('.info')) return;
  clearTimeout(lpT);
  lpT = setTimeout(() => { if (R) { R.suppress = true; infoModal(card.dataset.id); setTimeout(() => { if (R) R.suppress = false; }, 600); } }, 520);
});
['pointerup', 'pointercancel', 'pointerleave'].forEach(t => document.addEventListener(t, () => clearTimeout(lpT)));
document.addEventListener('contextmenu', ev => { const card = ev.target.closest('.card'); if (card) { ev.preventDefault(); clearTimeout(lpT); infoModal(card.dataset.id); } });

// проверка честности после раскрытия
setInterval(() => { if (R && R.S && R.S.phase === 'over') checkHonesty(); }, 700);

function route() {
  const m = location.hash.replace('#', '').toUpperCase().match(/^[A-Z0-9]{6}$/);
  const code = m && m[0];
  if (code) { if (!R || R.code !== code) { closeModal(); openRoom(code); } }
  else { if (R) closeRoom(); closeModal(); renderHome(); }
}
window.addEventListener('hashchange', route);
window.__opz = () => R;
route();
})();
