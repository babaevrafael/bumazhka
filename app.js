'use strict';
/*
 * Бумажка — «Кто я?» с бумажкой на лбу.
 *
 * Бэкенда нет: браузеры общаются через публичные MQTT-брокеры (WebSocket).
 * Всё, что уходит в брокер, зашифровано AES-GCM ключом из пароля лобби,
 * поэтому без пароля сообщения не прочитать. Состояние лобби хранится
 * в retained-сообщениях (по одному на ключ), конфликты — last-write-wins по ts.
 *
 * Ключи:
 *   p/<pid>   игрок {id, name, joinedAt, left?, kicked?}
 *   state     игра  {phase, mode, round, assign{setter:target}, order[], hostId}
 *   w/<pid>   слово для игрока {round, word, by}
 *   s/<pid>   итог игрока в раунде {round, result: 'guessed'|'gaveup'|null, at}
 *   turn      чей ход {round, pid}
 */
(() => {
  const BROKERS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
  const NS = 'bmzk1';
  const HEARTBEAT_MS = 15000;
  const ONLINE_MS = 45000;          // зелёный — в сети
  const ACTIVE_MS = 10 * 60000;     // жёлтый — телефон уснул, но игрок в игре
  const HOST_GRACE_MS = 2 * 60000;  // столько ждём уснувшего хоста, прежде чем передать корону
  const KEEPALIVE_S = 10;           // мёртвый сокет mqtt.js заметит за ~15 с
  const STALE_MS = 20000;           // от брокера ни пакета дольше — соединение считаем мёртвым
  const ASK_MS = 5000;              // сколько висит «Точно?» на кнопке
  const EXPIRY_S = 3 * 24 * 3600;   // брокер забудет лобби через 3 дня
  const CODE_ABC = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  const MODES = [
    ['next', '⬇️ Тому, кто ниже'],
    ['prev', '⬆️ Тому, кто выше'],
    ['random', '🎲 Случайно'],
  ];

  const enc = new TextEncoder();
  const dec = new TextDecoder();
  const $app = document.getElementById('app');
  const $toast = document.getElementById('toast');

  const ls = {
    get(k, d = null) { try { const v = localStorage.getItem(k); return v == null ? d : JSON.parse(v); } catch { return d; } },
    set(k, v) { try { localStorage.setItem(k, JSON.stringify(v)); } catch {} },
    del(k) { try { localStorage.removeItem(k); } catch {} },
  };

  // Помидорный щит: включается секретной ссылкой ?shield=on (выключается ?shield=off),
  // запоминается на устройстве. Помидоры, брошенные в его хозяина, отскакивают в кидавшего.
  // Так же ?gojo=on открывает на устройстве кнопку «∞ Бесконечность» (аватарка Годжо,
  // помидоры зависают в воздухе, не долетая); ?gojo=off убирает кнопку.
  (() => {
    const q = new URLSearchParams(location.search);
    if (!q.has('shield') && !q.has('gojo')) return;
    if (q.has('shield')) ls.set('bmzk:shield', q.get('shield') !== 'off');
    if (q.has('gojo')) { const on = q.get('gojo') !== 'off'; ls.set('bmzk:gojokey', on); ls.set('bmzk:gojo', on); }
    q.delete('shield'); q.delete('gojo');
    const rest = q.toString();
    history.replaceState(null, '', location.pathname + (rest ? '?' + rest : '') + location.hash);
  })();

  let session = ls.get('bmzk:session');   // {code, pass, pid, name, joinedAt}
  let conn = null;
  let store = {};
  const drafts = {};
  const ui = { screen: 'start', tab: 'create', error: '', busy: false, editingWord: false, filling: null, wordError: '', ask: null, claim: null, spyGuessing: false, assocEdit: null };
  let timers = [];
  let lastTurn = null;
  // Когда мы последний раз слышали игрока — по НАШИМ часам. Метке ts из сообщения
  // верить нельзя: часы на телефонах расходятся на десятки секунд, и игрок с
  // отстающими часами мигал бы «отошёл» у всех.
  let seen = {};

  // ---------- utils ----------
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  // Периодический таймер из worker'а. В фоновой вкладке Chrome через 5 минут тормозит
  // обычные setInterval до раза в минуту — пульс не успевал, и игрок у всех «отходил».
  // Сообщения от worker'а так не тормозятся (mqtt.js делает так же для keepalive).
  function every(ms, fn) {
    try {
      const url = URL.createObjectURL(new Blob([`setInterval(() => postMessage(0), ${ms})`], { type: 'text/javascript' }));
      const w = new Worker(url);
      w.onmessage = fn;
      return () => { w.terminate(); URL.revokeObjectURL(url); };
    } catch {
      const id = setInterval(fn, ms);
      return () => clearInterval(id);
    }
  }
  function rnd(n) { return crypto.getRandomValues(new Uint8Array(n)); }
  function uid(n = 10) { return Array.from(rnd(n), (b) => 'abcdefghijklmnopqrstuvwxyz0123456789'[b % 36]).join(''); }
  function genCode() { return Array.from(rnd(5), (b) => CODE_ABC[b % CODE_ABC.length]).join(''); }
  function normCode(s) { return String(s || '').toUpperCase().replace(/[^A-Z0-9]/g, ''); }
  function esc(s) { return String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c])); }
  function shuffle(a) { for (let i = a.length - 1; i > 0; i--) { const j = crypto.getRandomValues(new Uint32Array(1))[0] % (i + 1); [a[i], a[j]] = [a[j], a[i]]; } return a; }
  function b64(u8) { let s = ''; for (let i = 0; i < u8.length; i++) s += String.fromCharCode(u8[i]); return btoa(s); }
  function unb64(s) { const bin = atob(s); const u = new Uint8Array(bin.length); for (let i = 0; i < bin.length; i++) u[i] = bin.charCodeAt(i); return u; }
  async function sha256hex(s) { const h = await crypto.subtle.digest('SHA-256', enc.encode(s)); return Array.from(new Uint8Array(h), (b) => b.toString(16).padStart(2, '0')).join(''); }
  function hashCode() { return normCode(decodeURIComponent(location.hash.slice(1)).split('~')[0]).slice(0, 5); }

  // Личная ссылка «продолжить на другом устройстве»: …/#КОД~токен, токен — base64url
  // от {p: пароль, i: id игрока, n: имя, j: joinedAt}. Всё после # браузер на сервер
  // не отправляет; после входа токен из адресной строки убираем.
  function b64url(u8) { return b64(u8).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, ''); }
  function transferLink() {
    const t = b64url(enc.encode(JSON.stringify({ p: session.pass, i: session.pid, n: session.name, j: session.joinedAt })));
    return location.origin + location.pathname + '#' + session.code + '~' + t;
  }
  function readTransfer() {
    const h = decodeURIComponent(location.hash.slice(1));
    const i = h.indexOf('~');
    if (i < 0) return null;
    try {
      let t = h.slice(i + 1).replace(/-/g, '+').replace(/_/g, '/');
      t = t.padEnd(t.length + ((4 - (t.length % 4)) % 4), '=');
      const o = JSON.parse(dec.decode(unb64(t)));
      const code = normCode(h.slice(0, i)).slice(0, 5);
      if (code.length !== 5 || !o.p || !o.i) return null;
      return { code, pass: String(o.p), pid: String(o.i), name: String(o.n || '').slice(0, 20), joinedAt: +o.j || Date.now() };
    } catch { return null; }
  }
  // Вход по личной ссылке: становимся этим игроком на этом устройстве.
  function applyTransfer() {
    const t = readTransfer();
    if (!t) return false;
    session = t;
    ls.set('bmzk:session', session);
    if (t.name) ls.set('bmzk:name', t.name);
    history.replaceState(null, '', '#' + t.code);
    return true;
  }

  function toast(msg) {
    $toast.textContent = msg;
    $toast.classList.add('show');
    clearTimeout(toast.t);
    toast.t = setTimeout(() => {
      $toast.classList.remove('show');
      setTimeout(() => { if (!$toast.classList.contains('show')) $toast.textContent = ''; }, 300);
    }, 2600);
  }

  // Пока идёт игра, не даём экрану погаснуть: уснувший телефон теряет связь,
  // пропускает ход и у остальных выглядит «отошёл».
  let wakeLock = null;
  async function keepAwake() {
    if (!('wakeLock' in navigator) || document.visibilityState !== 'visible' || !conn || !conn.joined) return;
    if (wakeLock && !wakeLock.released) return;
    try { wakeLock = await navigator.wakeLock.request('screen'); } catch {}
  }
  function releaseWake() {
    try { if (wakeLock) wakeLock.release(); } catch {}
    wakeLock = null;
  }

  // ---------- crypto ----------
  async function deriveKey(code, pass) {
    const base = await crypto.subtle.importKey('raw', enc.encode(pass), 'PBKDF2', false, ['deriveKey']);
    return crypto.subtle.deriveKey(
      { name: 'PBKDF2', salt: enc.encode(NS + ':' + code), iterations: 150000, hash: 'SHA-256' },
      base, { name: 'AES-GCM', length: 256 }, false, ['encrypt', 'decrypt']);
  }
  async function seal(key, obj) {
    const iv = rnd(12);
    const ct = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, enc.encode(JSON.stringify(obj))));
    const out = new Uint8Array(12 + ct.length); out.set(iv); out.set(ct, 12);
    return b64(out);
  }
  async function unseal(key, s) {
    const u = unb64(s);
    const pt = await crypto.subtle.decrypt({ name: 'AES-GCM', iv: u.slice(0, 12) }, key, u.slice(12));
    return JSON.parse(dec.decode(pt));
  }

  // ---------- network ----------
  function connect(code, key, base) {
    const c = { code, key, base, clients: [], rx: [], good: 0, bad: 0, subs: 0, live: new Set(), joined: false, waiters: [] };
    BROKERS.forEach((url, i) => {
      let cl;
      try {
        // resubscribe: false — подписываемся сами в 'connect', иначе после переподключения
        // подписка уходит дважды и все retained-сообщения приходят по два раза.
        cl = mqtt.connect(url, { protocolVersion: 5, clean: true, resubscribe: false, reconnectPeriod: 1000, connectTimeout: 8000, keepalive: KEEPALIVE_S, clientId: 'bmzk_' + uid(14) });
      } catch { return; }
      c.rx[i] = Date.now();
      cl.on('packetreceive', () => { c.rx[i] = Date.now(); });
      cl.on('connect', () => {
        c.rx[i] = Date.now();
        c.live.add(i);
        cl.subscribe(base + '/#', { qos: 1 }, (err) => {
          if (err) return;
          c.subs++;
          c.waiters.splice(0).forEach((f) => f());
        });
        if (c.joined) publishPresence();
        scheduleRender();
      });
      const down = () => { c.live.delete(i); scheduleRender(); };
      cl.on('close', down);
      cl.on('offline', down);
      cl.on('error', () => {});
      cl.on('message', (topic, payload, packet) => onMessage(c, topic, payload, packet));
      c.clients[i] = cl;
    });
    return c;
  }
  // Телефон уснул / сменилась сеть: сокет «открыт», но мёртв — mqtt.js узнает об этом
  // только по таймауту keepalive, а таймеры спящей вкладки не тикают. Поэтому при
  // возврате на вкладку и раз в 5 с сами проверяем, когда брокер последний раз отвечал,
  // и рвём молчащее соединение сразу (очередь неотправленных сообщений сохраняется).
  function checkLinks(resumed = false) {
    const c = conn;
    if (!c) return;
    const now = Date.now();
    c.clients.forEach((cl, i) => {
      if (!cl) return;
      const silent = now - (c.rx[i] || 0);
      if (cl.connected && silent > (resumed ? KEEPALIVE_S * 1000 * 1.2 : STALE_MS)) {
        c.live.delete(i);
        try { cl.onKeepaliveTimeout(); } catch { try { cl.stream && cl.stream.destroy(); } catch {} }
        scheduleRender();
      }
    });
  }
  function waitSub(c, ms) {
    return new Promise((res) => {
      if (c.subs) return res(true);
      const t = setTimeout(() => res(false), ms);
      c.waiters.push(() => { clearTimeout(t); res(true); });
    });
  }
  // Ждём retained-сообщения лобби: пока идут — ждём, как стихли на 0,5 с — готово.
  // Медленный брокер может отдать их через несколько секунд, фиксированной паузы мало.
  async function waitLobby(c, ms) {
    const t0 = Date.now();
    let last = -1, quietSince = t0;
    while (Date.now() - t0 < ms && c === conn) {
      const n = c.good + c.bad;
      if (n !== last) { last = n; quietSince = Date.now(); }
      if (n > 0 && Date.now() - quietSince > 500) return;
      await sleep(100);
    }
  }
  function closeConn() {
    if (conn) conn.clients.forEach((cl) => { try { cl.end(true); } catch {} });
    conn = null;
    store = {};
    seen = {};
    releaseWake();
    timers.forEach((stop) => stop());
    timers = [];
    lastTurn = null;
  }
  function newer(a, b) { // a новее b?
    if (!b) return true;
    if (a.ts !== b.ts) return a.ts > b.ts;
    return JSON.stringify(a) > JSON.stringify(b);
  }
  async function onMessage(c, topic, payload, packet) {
    if (c !== conn) return;
    const s = payload.toString();
    if (!s) return;
    let data;
    try { data = await unseal(c.key, s); } catch { c.bad++; return; }
    if (c !== conn || !data || typeof data.ts !== 'number') return;
    c.good++;
    const k = topic.slice(c.base.length + 1);
    if (k.startsWith('p/')) {
      // Живое сообщение — игрок на связи прямо сейчас. Retained (старое, пришло при
      // подписке) — берём его метку, но не из будущего.
      const at = packet && packet.retain ? Math.min(Date.now(), data.ts) : Date.now();
      const pid = k.slice(2);
      if (!(seen[pid] >= at)) seen[pid] = at;
    }
    if (!newer(data, store[k])) {
      // Пришла копия, не новее нашей. Та же самая — кто-то уже (пере)отправил её, лечить
      // не надо. Старее — значит, брокер сейчас хранит устаревшее (запоздалое сообщение
      // с мёртвого соединения, гонка двух нажатий): тот, кто обновит страницу, увидит
      // старый ход. Перевыкладываем свою, более новую копию.
      if (JSON.stringify(data) === JSON.stringify(store[k])) cancelHeal(k);
      else scheduleHeal(c, k);
      return;
    }
    cancelHeal(k);
    store[k] = data;
    onStoreChange(k, data, !(packet && packet.retain));
    scheduleRender();
  }
  async function publish(k, data) {
    const c = conn;
    if (!c) return;
    const msg = { ...data, ts: Math.max(Date.now(), ((store[k] && store[k].ts) || 0) + 1) };
    store[k] = msg;
    if (k === 'p/' + me()) seen[me()] = Date.now();
    onStoreChange(k, msg, true);
    scheduleRender();
    await send(c, k, msg);
  }
  async function send(c, k, msg) {
    const payload = await seal(c.key, msg);
    await Promise.all(c.clients.map((cl) => new Promise((res) => {
      setTimeout(res, 4000);
      try {
        cl.publish(c.base + '/' + k, payload, { qos: 1, retain: true, properties: { messageExpiryInterval: EXPIRY_S } }, () => res());
      } catch { res(); }
    })));
  }
  // Лечение retained: ждём случайные 0,3–1,5 с — если за это время кто-то другой уже
  // перевыложил ту же копию, мы её получим и отменим своё (чтобы не слать все разом).
  const heals = {};
  function scheduleHeal(c, k) {
    if (heals[k] || !store[k]) return;
    heals[k] = setTimeout(() => {
      delete heals[k];
      if (c === conn && store[k]) send(c, k, store[k]);
    }, 300 + Math.random() * 1200);
  }
  function cancelHeal(k) { if (heals[k]) { clearTimeout(heals[k]); delete heals[k]; } }

  function publishPresence(force = false) {
    if (!conn || !conn.joined || !session) return;
    const cur = store['p/' + session.pid];
    if (cur && cur.left && !force) return;
    return publish('p/' + session.pid, { id: session.pid, name: session.name, joinedAt: session.joinedAt, v: APP_V });
  }

  // live — сообщение пришло только что, а не retained-копия при подписке.
  function onStoreChange(k, data, live) {
    if (!session || !conn || !conn.joined) return;
    if (k === 'p/' + session.pid && data.left && data.kicked) {
      closeConn();
      clearSession();
      ui.screen = 'start';
      ui.tab = 'join';
      ui.error = 'Хост удалил тебя из лобби.';
      return;
    }
    if (k === 'turn' || k === 'state' || k === 'spy') {
      const ph = gstate().phase;
      const sp = ph === 'spy' ? spyRound() : null;
      const t = ph === 'game' || (sp && sp.phase === 'talk') ? turnPid() : null;
      if (t && t === session.pid && lastTurn !== t) {
        toast(ph === 'spy' ? '🎤 Твой ход — назови ассоциацию!' : '🎤 Твой ход — задавай вопрос!');
        try { navigator.vibrate && navigator.vibrate([120, 60, 120]); } catch {}
      }
      lastTurn = t;
    }
    if (k === 'turn') turnSince = live ? Date.now() : Math.min(Date.now(), data.ts);
    if (k.startsWith('t/')) onTomato(k.slice(2), data, live);
  }

  // ---------- помидоры ----------
  // Думаешь над вопросом дольше 10 с — в тебя можно кинуть помидор. Каждый пишет
  // только свой ключ t/<кто кидал> = {counts: {в кого: сколько}, last: {to, id}},
  // поэтому одновременные броски от разных людей не теряются.
  const THINK_MS = 10000;
  // Версия сайта: у кого старее — помечаем в списке, у кого новее — предлагаем обновиться.
  const APP_V = 15;
  const staleV = (p) => p.id !== me() && (p.v || 0) < APP_V;
  const newerV = () => ordered().some((p) => (p.v || 0) > APP_V);
  const staleTag = (p) => (staleV(p) ? ' <span class="stale" title="У этого игрока старая версия сайта — пусть обновит страницу">⚠️</span>' : '');
  let turnSince = 0;   // когда (по нашим часам) начался текущий ход
  let myThrowAt = 0;   // когда Я последний раз кидал — у каждого своя перезарядка,
                       // чужие броски мою кнопку не блокируют, кидать можно хоть всем разом
  const throwReadySince = () => Math.max(turnSince, myThrowAt);
  function tomatoes(pid) {
    let n = 0;
    for (const k in store) if (k.startsWith('t/')) n += (store[k].counts && store[k].counts[pid]) || 0;
    return n;
  }
  const shielded = (pid) => { const x = store['sh/' + pid]; return !!(x && x.on); };
  function syncShield() {
    if (!conn || !conn.joined || !session) return;
    const want = !!ls.get('bmzk:shield', false);
    const cur = store['sh/' + me()];
    if (!!(cur && cur.on) !== want && (want || cur)) publish('sh/' + me(), { on: want });
  }
  const infinite = (pid) => { const x = store['g/' + pid]; return !!(x && x.on); };
  const gojoKey = () => !!ls.get('bmzk:gojokey', false);
  function syncGojo() {
    if (!conn || !conn.joined || !session) return;
    const want = gojoKey() && !!ls.get('bmzk:gojo', false);
    const cur = store['g/' + me()];
    if (!!(cur && cur.on) !== want && (want || cur)) publish('g/' + me(), { on: want });
  }
  function toggleGojo() {
    if (!gojoKey()) return;
    const on = !ls.get('bmzk:gojo', false);
    ls.set('bmzk:gojo', on);
    syncGojo();
    toast(on ? '∞ Бесконечность включена' : 'Бесконечность выключена');
    render();
  }
  const ava = (pid) => infinite(pid) ? '<img class="ava" src="gojo.jpg" alt="" title="∞ Бесконечность" draggable="false">' : '';
  function throwTomato(pid) {
    if (!pid || pid === me() || pid !== turnPid() || gstate().phase !== 'game') return;
    if (Date.now() - throwReadySince() < THINK_MS) return;
    myThrowAt = Date.now();
    const bounce = shielded(pid); // отскочит — засчитываем самому кидавшему
    const inf = infinite(pid);    // Бесконечность: не долетает — не засчитываем никому (если нет щита)
    const cur = store['t/' + me()] || {};
    const counts = { ...(cur.counts || {}) };
    const hit = bounce ? me() : inf ? null : pid;
    if (hit) counts[hit] = (counts[hit] || 0) + 1;
    publish('t/' + me(), { counts, last: { to: pid, id: uid(6), bounce, inf } });
  }
  function onTomato(from, data, live) {
    const to = data.last && data.last.to;
    if (!live || !to) return; // старые броски (retained) не анимируем
    // Бесконечность смотрим и у себя: у кидавшего могла быть старая версия сайта без неё.
    setTimeout(() => (data.last.inf || infinite(to) ? infinity(from, to, !!data.last.bounce) : splat(from, to, !!data.last.bounce)), 0); // после перерисовки, чтобы карточки были на месте
  }
  function splatScreen(text) {
    const o = document.createElement('div');
    o.className = 'splat-screen';
    o.innerHTML = `<div class="big">🍅</div><p>${text}</p>`;
    document.body.appendChild(o);
    setTimeout(() => o.remove(), 1900);
    try { navigator.vibrate && navigator.vibrate([60, 40, 180]); } catch {}
  }
  const cardOf = (pid) => document.querySelector(`.pcard[data-pid="${pid}"]`);
  // Точка на карточке (или внизу по центру, если карточки нет — например, кидал зритель).
  function cardPoint(pid, fy = 0.4) {
    const c = cardOf(pid);
    if (!c) return { x: innerWidth / 2, y: innerHeight - 40, c: null };
    const r = c.getBoundingClientRect();
    return { x: r.left + r.width / 2, y: r.top + r.height * fy, c };
  }
  function popAt(pid, cls, html, ms) {
    const p = cardPoint(pid);
    if (!p.c) return;
    const el = document.createElement('div');
    el.className = cls;
    el.innerHTML = html;
    el.style.left = (p.x + scrollX) + 'px';
    el.style.top = (p.y + scrollY) + 'px';
    document.body.appendChild(el);
    setTimeout(() => el.remove(), ms);
  }
  function jiggle(pid, cls) {
    const c = cardOf(pid);
    if (!c) return;
    c.classList.remove(cls); void c.offsetWidth; c.classList.add(cls);
    setTimeout(() => c.classList.remove(cls), 700);
  }
  const reduced = () => matchMedia('(prefers-reduced-motion: reduce)').matches || !document.body.animate;
  // Полёт помидора по дуге. Конечную точку берём в момент старта: карточки могли перерисовать.
  function fly(a, b, { ms = 650, lift = 140, spin = 420, grow = 1.5 } = {}) {
    return new Promise((done) => {
      if (reduced() || document.hidden) return done(); // в скрытой вкладке кадры не рисуются
      const t = document.createElement('div');
      t.className = 'tomato-fly';
      t.textContent = '🍅';
      document.body.appendChild(t);
      // Страховка: если кадры встали (вкладку свернули на лету), всё равно доигрываем дальше.
      const safety = setTimeout(() => { t.remove(); done(); }, ms + 400);
      const an = t.animate([
        { transform: `translate(${a.x}px, ${a.y}px) scale(.6) rotate(0deg)` },
        { transform: `translate(${(a.x + b.x) / 2}px, ${Math.min(a.y, b.y) - lift}px) scale(${grow}) rotate(${spin / 2}deg)`, offset: 0.5 },
        { transform: `translate(${b.x}px, ${b.y}px) scale(1) rotate(${spin}deg)` },
      ], { duration: ms, easing: 'ease-in' });
      an.onfinish = () => { clearTimeout(safety); t.remove(); done(); };
      an.oncancel = () => { clearTimeout(safety); t.remove(); done(); };
    });
  }
  async function splat(from, to, bounce) {
    if (!bounce) {
      if (to === me()) splatScreen(`${esc(nameOf(from))} кинул(а) в тебя помидор!`);
      if (!cardOf(to)) return;
      await fly(cardPoint(from, 0.5), cardPoint(to));
      popAt(to, 'splat', '💥', 1400);
      return;
    }
    // Щит: долетел — «БОЙНЬ!» — и обратно в того, кто кидал, быстрее и с подкруткой.
    if (cardOf(to)) await fly(cardPoint(from, 0.5), cardPoint(to), { ms: 600 });
    popAt(to, 'shield-pop', '<div class="s">🛡️</div><div class="b">БОЙНЬ!</div>', 1100);
    jiggle(to, 'boing');
    if (to === me()) toast(`🛡️ Помидор от ${nameOf(from)} отскочил обратно!`);
    await fly(cardPoint(to), cardPoint(from, 0.5), { ms: 520, lift: 220, spin: -900, grow: 1.9 });
    popAt(from, 'splat', '💥', 1400);
    jiggle(from, 'shake');
    if (from === me()) splatScreen(`Помидор отскочил от ${esc(nameOf(to))} — прямо в тебя! 🤡`);
  }
  // Бесконечность: помидор тормозит, не долетев, дрожит в воздухе у самой карточки
  // и падает. Если у хозяина ещё и щит — после зависания летит обратно в кидавшего.
  function anim(el, frames, opts) {
    return new Promise((done) => {
      const safety = setTimeout(done, opts.duration + 400);
      const an = el.animate(frames, { fill: 'forwards', ...opts });
      an.onfinish = an.oncancel = () => { clearTimeout(safety); done(); };
    });
  }
  async function infinity(from, to, bounce) {
    const toName = esc(nameOf(to));
    if (to === me()) toast(bounce ? `∞ Помидор от ${nameOf(from)} завис — и полетел обратно!` : `∞ Помидор от ${nameOf(from)} не долетел. Бесконечность!`);
    jiggle(to, 'inf-pulse');
    const a = cardPoint(from, 0.5), b = cardPoint(to);
    if (!reduced() && !document.hidden && b.c) {
      const dx = b.x - a.x, dy = b.y - a.y, d = Math.hypot(dx, dy) || 1;
      const gap = Math.min(90, d * 0.45);
      const s = { x: b.x - dx / d * gap, y: b.y - dy / d * gap };
      const t = document.createElement('div');
      t.className = 'tomato-fly';
      t.textContent = '🍅';
      document.body.appendChild(t);
      const at = (p, sc, r) => `translate(${p.x}px, ${p.y}px) scale(${sc}) rotate(${r}deg)`;
      // Подлетает всё медленнее и медленнее — бесконечно делим расстояние пополам.
      await anim(t, [
        { transform: at(a, 0.6, 0) },
        { transform: at({ x: (a.x + s.x) / 2, y: Math.min(a.y, s.y) - 60 }, 1.3, 240), offset: 0.35 },
        { transform: at(s, 1.2, 330) },
      ], { duration: 1000, easing: 'cubic-bezier(.15,.9,.1,1)' });
      popAt(to, 'inf-pop', '∞', 1500);
      const j = (x, y) => ({ transform: at({ x: s.x + x, y: s.y + y }, 1.2, 330) });
      await anim(t, [j(0, 0), j(2, -1), j(-2, 1), j(1, 2), j(-1, -2), j(2, 1), j(0, 0)], { duration: 900, easing: 'linear' });
      t.remove();
      if (bounce) {
        popAt(to, 'shield-pop', '<div class="s inf-s">∞</div>', 1100);
        await fly(s, cardPoint(from, 0.5), { ms: 520, lift: 200, spin: -900, grow: 1.9 });
      } else {
        const f = document.createElement('div');
        f.className = 'tomato-fly';
        f.textContent = '🍅';
        document.body.appendChild(f);
        await anim(f, [
          { transform: at(s, 1.2, 330), opacity: 1 },
          { transform: at({ x: s.x + 10, y: s.y + 140 }, 0.8, 420), opacity: 0 },
        ], { duration: 650, easing: 'ease-in' });
        f.remove();
      }
    }
    if (bounce) {
      popAt(from, 'splat', '💥', 1400);
      jiggle(from, 'shake');
      if (from === me()) splatScreen(`Помидор завис перед ${toName} и полетел обратно — прямо в тебя! 🤡`);
    } else if (from === me()) toast(`∞ Помидор не долетел до ${nameOf(to)} — Бесконечность`);
  }
  // Секунды хода тикают прямо в DOM, без перерисовки блока — иначе кнопки под
  // пальцем пересоздавались бы каждую секунду и клики терялись.
  function tickThink() {
    const now = Date.now();
    document.querySelectorAll('[data-since]').forEach((el) => {
      const ms = Math.max(0, now - +el.dataset.since);
      if (el.classList.contains('think')) {
        const txt = `⏱ ${Math.floor(ms / 1000)} с`;
        if (el.textContent !== txt) el.textContent = txt;
        el.classList.toggle('hot', ms >= THINK_MS);
      } else if (el.hidden !== ms < THINK_MS) el.hidden = ms < THINK_MS;
    });
  }
  setInterval(tickThink, 250);

  // ---------- derived state ----------
  const me = () => session && session.pid;
  function players() {
    const out = [];
    for (const k in store) {
      if (!k.startsWith('p/')) continue;
      const p = store[k];
      if (p.left) continue;
      out.push({ ...p, id: k.slice(2) });
    }
    return out;
  }
  function pById(id) { const p = store['p/' + id]; return p && !p.left ? { ...p, id } : null; }
  const age = (p) => Date.now() - (seen[p.id] ?? Math.min(Date.now(), p.ts));
  const isOnline = (p) => age(p) < ONLINE_MS;
  const isActive = (p) => age(p) < ACTIVE_MS;
  const dotClass = (p) => (isOnline(p) ? 'on' : isActive(p) ? 'away' : 'off');
  const dotTitle = (p) => (isOnline(p) ? 'в сети' : isActive(p) ? 'отошёл' : 'не в сети');
  function gstate() { return store.state || { phase: 'lobby', mode: 'next', round: 0, order: [], hostId: null, assign: {} }; }
  function ordered() {
    const byId = {};
    for (const p of players()) byId[p.id] = p;
    const out = [];
    for (const id of gstate().order || []) if (byId[id]) { out.push(byId[id]); delete byId[id]; }
    out.push(...Object.values(byId).sort((a, b) => (a.joinedAt - b.joinedAt) || a.id.localeCompare(b.id)));
    return out;
  }
  function hostId() {
    const st = gstate();
    const ord = ordered();
    const h = ord.find((p) => p.id === st.hostId);
    // Хост на минутку заблокировал телефон — корону не отбираем, иначе она скачет туда-сюда.
    if (h && age(h) < HOST_GRACE_MS) return h.id;
    const first = ord.find(isOnline);
    return first ? first.id : h ? h.id : null;
  }
  const amHost = () => hostId() === me();
  // Режим зрителя: wt/<pid> = {on}. Зрителей не берём в новые раунды; кто уже играет
  // в текущем раунде — доигрывает его.
  function isWatcher(pid) { const w = store['wt/' + pid]; return !!(w && w.on); }
  const isPlayer = (p) => isActive(p) && !isWatcher(p.id);
  // Участвует ли в текущем раунде «Кто я?» (загадывает/угадывает или ему уже вписали слово).
  function inPaperRound(pid) { return (gstate().assign || {})[pid] !== undefined || !!wordFor(pid); }
  const paperShown = (p) => !isWatcher(p.id) || inPaperRound(p.id);
  function wordFor(pid) { const w = store['w/' + pid]; return w && w.round === gstate().round && w.word ? w : null; }
  function statusOf(pid) { const s = store['s/' + pid]; return s && s.round === gstate().round && s.result ? s : null; }
  function turnPid() { const t = store.turn; return t && t.round === gstate().round ? t.pid : null; }
  function setterOf(pid) { const a = gstate().assign || {}; return Object.keys(a).find((s) => a[s] === pid) || null; }
  function nameOf(pid) { const p = store['p/' + pid]; return p ? p.name : '???'; }
  function rankOf(pid) {
    const guessed = players().map((p) => p.id).filter((id) => statusOf(id) && statusOf(id).result === 'guessed')
      .sort((a, b) => statusOf(a).at - statusOf(b).at);
    return guessed.indexOf(pid) + 1;
  }
  function inPlay(pid) { return !!wordFor(pid) && !statusOf(pid); }

  // ---------- дубликаты ----------
  // Сравниваем без регистра, ё/е, пробелов и знаков: «Гарри Поттер» = «гарри-поттер».
  function normWord(w) { return String(w || '').toLowerCase().replace(/ё/g, 'е').replace(/[^\p{L}\p{N}]+/gu, ''); }

  // У кого из ВИДИМЫХ мне игроков уже есть такое слово. Со своим (скрытым) словом
  // не сравниваем: иначе «занято» подсказало бы игроку, кто он.
  function visibleDup(word, exceptPid) {
    const n = normWord(word);
    if (!n) return null;
    for (const p of players()) {
      if (p.id === me() || p.id === exceptPid) continue;
      const w = wordFor(p.id);
      if (w && normWord(w.word) === n) return p.id;
    }
    return null;
  }

  // Совпадения, которые проскочили (одновременная отправка или совпало со скрытым
  // словом загадывающего). Показываем только тем, кто видит оба слова, — то есть
  // не самим «близнецам». fix — чьё слово предлагаем поменять: последнее загаданное,
  // причём таким человеком, который сам видит оба слова.
  function dupGroups() {
    const groups = {};
    for (const p of players()) {
      const w = wordFor(p.id);
      if (w) (groups[normWord(w.word)] = groups[normWord(w.word)] || []).push(p.id);
    }
    const out = [];
    for (const ids of Object.values(groups)) {
      if (ids.length < 2) continue;
      const seen = ids.filter((id) => id !== me());
      if (seen.length < 2) continue; // одно из слов — моё: молчим, чтобы не выдать
      const cands = ids.filter((id) => !statusOf(id)).sort((a, b) => wordFor(b).ts - wordFor(a).ts);
      const fix = cands.find((id) => !ids.includes(wordFor(id).by)) || cands[0] || null;
      out.push({ ids: seen, fix });
    }
    return out;
  }
  function dupInfo(pid, groups) {
    const g = groups.find((x) => x.ids.includes(pid));
    return g ? { others: g.ids.filter((id) => id !== pid), fix: g.fix === pid } : null;
  }

  // ---------- actions ----------
  function fail(msg) { ui.error = msg; ui.busy = false; render(); }
  function clearSession() { session = null; ls.del('bmzk:session'); }

  async function submitStart() {
    if (ui.busy) return;
    const name = String(drafts.name ?? ls.get('bmzk:name', '')).trim().slice(0, 20);
    const pass = String(drafts.pass ?? '').trim();
    if (!name) return fail('Введи своё имя');
    if (!pass) return fail(ui.tab === 'create' ? 'Придумай пароль для лобби' : 'Введи пароль лобби');
    ls.set('bmzk:name', name);
    if (ui.tab === 'create') return enterRoom('create', genCode(), pass, name);
    const code = normCode(drafts.code ?? hashCode());
    if (code.length !== 5) return fail('Код лобби — 5 символов');
    return enterRoom('join', code, pass, name);
  }

  async function enterRoom(mode, code, pass, name, attempt = 0) {
    ui.busy = true; ui.error = ''; render();
    closeConn();
    let c;
    try {
      const [key, h] = await Promise.all([deriveKey(code, pass), sha256hex(NS + ':' + code)]);
      c = conn = connect(code, key, NS + '/' + h.slice(0, 24));
    } catch {
      return fail('Браузер не поддерживает нужное шифрование. Открой сайт по https в свежем браузере.');
    }
    const ok = await waitSub(c, 12000);
    if (c !== conn) return;
    if (!ok) { closeConn(); return fail('Нет связи с сервером. Проверь интернет и попробуй ещё раз.'); }
    await waitLobby(c, mode === 'create' ? 1500 : 7000);
    if (c !== conn) return;

    if (mode === 'create' && (c.good || c.bad) && attempt < 3) return enterRoom('create', genCode(), pass, name, attempt + 1);
    if (mode !== 'create' && !c.good) {
      closeConn();
      if (mode === 'rejoin' && !c.bad && attempt < 1) return enterRoom('rejoin', code, pass, name, attempt + 1);
      if (mode === 'rejoin') {
        // Не стираем сессию: связь могла просто подвести. Форма уже заполнена —
        // «Войти» вернёт игрока под тем же id, со своим словом.
        ui.tab = 'join'; drafts.code = code; drafts.pass = pass; drafts.name = session.name;
        if (c.bad) clearSession(); else { session.stale = true; ls.set('bmzk:session', session); }
      }
      return fail(c.bad ? 'Неверный пароль' : 'Лобби не найдено — проверь код');
    }

    const reuse = session && session.code === code && session.pid;
    // Вход с другого устройства: в лобби уже есть игрок с таким именем — спросим,
    // не он ли это. Если да — продолжит под его id: то же слово, ход, место, корона.
    if (mode === 'join' && !reuse) {
      const twin = players().find((p) => normName(p.name) === normName(name));
      if (twin) {
        ui.claim = { c, code, pass, name, pid: twin.id };
        ui.busy = false;
        render();
        return;
      }
    }
    finishJoin(c, mode, code, pass, name, null);
  }

  function finishJoin(c, mode, code, pass, name, claimPid) {
    const reuse = session && session.code === code && session.pid;
    let pid = claimPid || (reuse ? session.pid : uid(10));
    const claimed = claimPid && store['p/' + claimPid];
    let joinedAt = (claimed && claimed.joinedAt) || (reuse && session.joinedAt) || Date.now();
    if (claimed) name = claimed.name;
    const prev = store['p/' + pid];
    if (prev && prev.kicked) {
      if (mode === 'rejoin') { closeConn(); clearSession(); ui.tab = 'join'; return fail('Хост удалил тебя из лобби.'); }
      pid = uid(10); joinedAt = Date.now();
    }
    session = { code, pass, pid, name: mode === 'rejoin' ? session.name : name, joinedAt }; // stale сбрасывается
    ls.set('bmzk:session', session);
    c.joined = true;
    ui.screen = 'room'; ui.busy = false; ui.editingWord = false; ui.filling = null;
    history.replaceState(null, '', '#' + code);
    lastTurn = gstate().phase === 'game' ? turnPid() : null;
    turnSince = Math.min(Date.now(), (store.turn && store.turn.ts) || Date.now());
    publishPresence(true);
    if (mode === 'create') publish('state', { phase: 'lobby', mode: 'next', round: 0, order: [pid], hostId: pid, assign: {} });
    timers.push(every(HEARTBEAT_MS, () => publishPresence()));
    timers.push(every(5000, () => { checkLinks(); scheduleRender(); }));
    keepAwake();
    render();
  }

  function normName(s) { return String(s || '').trim().toLowerCase().replace(/ё/g, 'е').replace(/\s+/g, ' '); }

  function claimAnswer(yes) {
    const k = ui.claim;
    ui.claim = null;
    if (!k || k.c !== conn) { render(); return; }
    if (yes) return finishJoin(k.c, 'join', k.code, k.pass, k.name, k.pid);
    // Два одинаковых имени в одном лобби только путают — просим другое.
    closeConn();
    fail(`Имя «${k.name}» в этом лобби уже занято — добавь, например, первую букву фамилии`);
    focusSoon('name');
  }

  async function leaveRoom() {
    if (!confirm('Выйти из лобби?')) return;
    const s = session;
    if (conn && s) await publish('p/' + s.pid, { id: s.pid, name: s.name, joinedAt: s.joinedAt, left: true });
    closeConn();
    clearSession();
    ui.screen = 'start'; ui.tab = 'join'; ui.error = '';
    render();
  }

  async function shareDevice() {
    const url = transferLink();
    const warn = 'Это ссылка-вход за тебя — не отправляй её другим игрокам.';
    if (navigator.share && matchMedia('(pointer: coarse)').matches) {
      try { await navigator.share({ title: 'Бумажка — продолжить игру', url }); toast(warn); return; } catch (e) { if (e && e.name === 'AbortError') return; }
    }
    try { await navigator.clipboard.writeText(url); toast('Ссылка скопирована. Открой её на другом устройстве. ' + warn); }
    catch { prompt('Открой эту ссылку на другом устройстве. ' + warn, url); }
  }

  async function shareInvite() {
    const url = location.origin + location.pathname + '#' + session.code;
    const text = `Го играть в «Бумажку»! Лобби ${session.code}, пароль: ${session.pass}`;
    if (navigator.share && matchMedia('(pointer: coarse)').matches) {
      try { await navigator.share({ title: 'Бумажка', text, url }); return; } catch (e) { if (e && e.name === 'AbortError') return; }
    }
    try { await navigator.clipboard.writeText(text + '\n' + url); toast('Приглашение скопировано'); }
    catch { prompt('Скопируй приглашение:', text + ' ' + url); }
  }

  function toggleWatch(pid) {
    if (pid !== me() && !amHost()) return;
    const p = pById(pid);
    if (!p) return;
    const on = !isWatcher(pid);
    publish('wt/' + pid, { on });
    const st = gstate();
    const inRound = st.phase === 'game' ? (st.assign || {})[pid] !== undefined : st.phase === 'spy' && inSpyRound(pid);
    const who = pid === me() ? 'Ты' : p.name;
    toast(on
      ? (inRound ? `👀 ${who} доиграет этот раунд, а со следующего — зритель` : `👀 ${who} теперь зритель`)
      : (st.phase === 'spy' && !inRound ? `🎮 ${who} сыграет со следующего раунда` : `🎮 ${who} снова в игре`));
  }

  function setMode(mode) { if (amHost()) publish('state', { ...gstate(), mode }); }

  function movePlayer(pid, dir) {
    if (!amHost()) return;
    const ids = ordered().map((p) => p.id);
    const i = ids.indexOf(pid), j = i + dir;
    if (i < 0 || j < 0 || j >= ids.length) return;
    [ids[i], ids[j]] = [ids[j], ids[i]];
    publish('state', { ...gstate(), order: ids });
  }

  // confirmed — уже подтвердили на карточке в игре (там своё «Да / Нет», без confirm()).
  function kick(pid, confirmed = false) {
    const p = pById(pid);
    if (!p || !amHost() || pid === me()) return;
    if (!confirmed && !confirm(`Удалить «${p.name}» из лобби?`)) return;
    // Удаляем того, чей сейчас ход, — ход сразу уходит следующему, а не повисает.
    const next = gstate().phase === 'game' && turnPid() === pid ? nextTurnPid() : undefined;
    publish('p/' + pid, { id: pid, name: p.name, joinedAt: p.joinedAt, left: true, kicked: true });
    if (next !== undefined) publish('turn', { round: gstate().round, pid: next === pid ? null : next });
    toast(`«${p.name}» удалён(а) из игры`);
  }

  function startRound() {
    if (!amHost()) return;
    const parts = ordered().filter(isPlayer);
    if (parts.length < 2) return toast('Нужно хотя бы 2 игрока в сети (не считая зрителей)');
    const st = gstate();
    const ids = parts.map((p) => p.id);
    const cyc = st.mode === 'random' ? shuffle(ids.slice()) : ids.slice();
    const n = cyc.length;
    const assign = {};
    cyc.forEach((id, i) => { assign[id] = st.mode === 'prev' ? cyc[(i - 1 + n) % n] : cyc[(i + 1) % n]; });
    const round = (st.round || 0) + 1;
    ui.editingWord = false; ui.filling = null; ui.wordError = ''; drafts.word = '';
    publish('state', { ...st, phase: 'game', round, assign, order: ordered().map((p) => p.id), hostId: st.hostId || me() });
    publish('turn', { round, pid: ids[0] });
  }

  function toLobby() {
    if (!amHost()) return;
    const st = gstate();
    if (st.phase === 'spy') {
      const sp = spyRound();
      if (sp && sp.phase !== 'over' && !confirm('Раунд ещё идёт. Закончить без результата?')) return;
    } else {
      const unfinished = Object.keys(st.assign || {}).some((id) => pById(id) && inPlay(id));
      if (unfinished && !confirm('Не все ещё угадали. Закончить раунд?')) return;
    }
    publish('state', { ...st, phase: 'lobby' });
  }

  function submitWord() {
    const target = (gstate().assign || {})[me()];
    const word = String(drafts.word || '').trim().slice(0, 60);
    if (!target) return;
    if (!word) return toast('Напиши слово');
    const dup = visibleDup(word, target);
    if (dup) { ui.wordError = `«${word}» уже загадано для ${nameOf(dup)} — придумай другое`; render(); return; }
    ui.wordError = '';
    publish('w/' + target, { round: gstate().round, word, by: me() });
    ui.editingWord = false; drafts.word = '';
  }

  function saveFill(pid) {
    const word = String(drafts['fill-' + pid] || '').trim().slice(0, 60);
    if (!word) return toast('Напиши слово');
    if (pid === me()) return;
    const dup = visibleDup(word, pid);
    if (dup) return toast(`«${word}» уже загадано для ${nameOf(dup)} — придумай другое`);
    publish('w/' + pid, { round: gstate().round, word, by: me() });
    ui.filling = null; drafts['fill-' + pid] = '';
  }

  function setResult(pid, result) {
    const p = pById(pid);
    if (!p || statusOf(pid)) return;
    const wasTurn = turnPid() === pid;
    // Часы у всех разные: если я уже вижу чужую отметку, моя — точно позже неё.
    const at = Math.max(Date.now(), ...players().map((x) => (statusOf(x.id) ? statusOf(x.id).at + 1 : 0)));
    publish('s/' + pid, { round: gstate().round, result, at, by: me() });
    if (result === 'guessed' && pid === me()) toast('🎉 Угадал(а)!');
    if (wasTurn) passTurn();
  }

  function undoResult(pid) {
    if (!confirm('Отменить отметку? Игрок снова будет угадывать.')) return;
    publish('s/' + pid, { round: gstate().round, result: null, at: 0, by: me() });
  }

  function nextTurnPid() {
    const ord = ordered();
    const n = ord.length;
    const cur = turnPid();
    const start = ord.findIndex((p) => p.id === cur); // -1 → начинаем с первого
    for (let step = 1; step <= n; step++) {
      const p = ord[(((start + step) % n) + n) % n];
      if (inPlay(p.id) && isActive(p) && (p.id !== cur || step === n)) return p.id;
    }
    return null;
  }
  // expected — чей ход был на экране, когда нажали. Если ход уже ушёл (кто-то
  // передал раньше), второй раз не передаём — иначе ход перепрыгивает через игрока.
  let lastPassAt = 0;
  function passTurn(expected) {
    if (expected !== undefined) {
      // Кнопка без подтверждения: после передачи на её месте сразу появляется кнопка
      // для следующего игрока — двойной тап не должен передать ход дважды.
      if (Date.now() - lastPassAt < 1000) return;
      if ((turnPid() || '') !== expected) { toast('Ход уже перешёл'); render(); return; }
      lastPassAt = Date.now();
    }
    publish('turn', { round: gstate().round, pid: nextTurnPid() });
  }

  // ---------- шпион ----------
  // Всем, кроме шпиона(ов), показываем одно слово; по кругу говорят ассоциации,
  // потом голосуют. Выбывает набравший больше голосов. Пойманный последний шпион
  // может угадать слово. Шпионы побеждают, когда их столько же, сколько остальных.
  //
  // Ключи раунда:
  //   spy       {round, word, theme, hint, spies[], order[], first, phase: talk|vote|guess|over,
  //              out[], vr (номер голосования), last, caught, winner, reason, guess, guesser}
  //   v/<pid>   голос {round, vr, to}
  //   sg/<pid>  догадка шпиона {round, guess}
  //   a/<pid>   мои ассоциации {round, list: [{c: круг, t: текст}]}
  //   score     {hist: {раунд: {winner, spies, players}}, recent: [последние слова]}
  //   turn      {round, pid, c: круг}
  // Решения (подсчёт голосов, итог) принимает клиент хоста — spyTick().
  // Как и в «Бумажке», секретность на честном слове: слово лежит у всех в памяти.
  const SPY = window.SPY_WORDS || {};
  const SPY_THEMES = Object.keys(SPY);
  const gameOf = () => gstate().game || 'paper';
  const spyCfg = () => ({ theme: 'any', spies: 1, hint: true, hide: false, chaos: true, ...(gstate().spyCfg || {}) });
  const randInt = (n) => crypto.getRandomValues(new Uint32Array(1))[0] % n;
  function spyRound() { const s = store.spy; return gstate().phase === 'spy' && s && s.round === gstate().round ? s : null; }
  function spyAlive(sp = spyRound()) { return sp ? sp.order.filter((id) => pById(id) && !sp.out.includes(id)) : []; }
  const isSpy = (pid, sp = spyRound()) => !!sp && sp.spies.includes(pid);
  const inSpyRound = (pid, sp = spyRound()) => !!sp && sp.order.includes(pid);
  function spyVote(pid, sp = spyRound()) { const v = store['v/' + pid]; return sp && v && v.round === sp.round && v.vr === sp.vr ? v.to : null; }
  function spyGuess(pid, sp = spyRound()) { const g = store['sg/' + pid]; return sp && g && g.round === sp.round && g.guess ? g : null; }
  function assocs(pid) { const a = store['a/' + pid]; return a && a.round === gstate().round ? a.list || [] : []; }
  function spyTurn() { const t = store.turn; return t && t.round === gstate().round ? t : null; }
  function themeLine(sp) { const th = sp.theme && SPY[sp.theme]; return th ? `${th.emoji} ${th.label}` : '✍️ своё слово'; }

  // Слово угадано, если совпало без регистра/знаков или с одной опечаткой (для слов от 5 букв).
  function lev(a, b) {
    const d = Array.from({ length: b.length + 1 }, (_, j) => j);
    for (let i = 1; i <= a.length; i++) {
      let prev = d[0]; d[0] = i;
      for (let j = 1; j <= b.length; j++) { const t = d[j]; d[j] = Math.min(d[j] + 1, d[j - 1] + 1, prev + (a[i - 1] === b[j - 1] ? 0 : 1)); prev = t; }
    }
    return d[b.length];
  }
  function wordMatch(guess, word) {
    const a = normWord(guess), b = normWord(word);
    return !!a && (a === b || (b.length >= 5 && lev(a, b) <= 1));
  }

  function setGame(g) { if (amHost() && (g === 'paper' || g === 'spy')) publish('state', { ...gstate(), game: g }); }
  function setSpyCfg(patch) { if (amHost()) publish('state', { ...gstate(), spyCfg: { ...spyCfg(), ...patch } }); }

  function startSpy() {
    if (!amHost()) return;
    const cfg = spyCfg();
    const parts = ordered().filter(isPlayer).map((p) => p.id);
    if (parts.length < 3) return toast('Для «Шпиона» нужно хотя бы 3 игрока (не считая зрителей)');
    const score = store.score || { hist: {}, recent: [] };
    let word, theme = null;
    if (cfg.theme === 'custom') {
      word = String(drafts.spyword || '').trim().slice(0, 60);
      if (!word) { toast('Впиши слово для раунда'); focusSoon('spyword'); return; }
    } else {
      const pool = cfg.theme === 'any' || !SPY[cfg.theme] ? SPY_THEMES : [cfg.theme];
      theme = pool[randInt(pool.length)];
      const fresh = SPY[theme].words.filter((w) => !(score.recent || []).includes(w));
      const list = fresh.length ? fresh : SPY[theme].words;
      word = list[randInt(list.length)];
    }
    // Своё слово хост знает — шпионом ему быть нельзя.
    const cands = cfg.theme === 'custom' ? parts.filter((id) => id !== me()) : parts;
    const n = Math.max(1, Math.min(cfg.spies, Math.floor((parts.length - 1) / 2)));
    const spyLog = score.spyLog || Object.keys(score.hist || {}).map(Number).sort((x, y) => x - y).map((r) => score.hist[r].spies || []);
    // Хаос-раунд (5%): шпионы все, кроме одного. Своё слово знает хост — он и будет этим одним.
    const chaos = !!cfg.chaos && randInt(100) < CHAOS_PCT;
    const lone = chaos ? (cfg.theme === 'custom' ? me() : parts[randInt(parts.length)]) : null;
    const spies = chaos ? parts.filter((id) => id !== lone)
      : pickSpies(cands, n, spyLog, (id) => !!(store['x/' + id] && store['x/' + id].more));
    const st = gstate();
    const round = (st.round || 0) + 1;
    const first = parts[randInt(parts.length)];
    drafts.spyword = ''; drafts.assoc = ''; drafts.spyguess = ''; ui.spyGuessing = false;
    publish('state', { ...st, phase: 'spy', round, order: ordered().map((p) => p.id), hostId: st.hostId || me() });
    publish('spy', { round, word, theme, hint: !!cfg.hint, hide: !!cfg.hide, spies, order: parts, first, phase: 'talk', out: [], vr: 1, last: null, winner: null, chaos, lone });
    publish('turn', { round, pid: first, c: 1 });
    publish('score', { ...score, recent: [...(score.recent || []), word].slice(-60), spyLog: [...spyLog, chaos ? [] : spies].slice(-20) });
  }

  const CHAOS_PCT = 5;

  // Шпион случайный, но с памятью: кто был шпионом в прошлом раунде — шанс в 4 раза
  // меньше, позапрошлом — в 2 раза, и т.д. В ноль не опускаем, чтобы по истории
  // нельзя было вычислить шпиона. Чистый рандом втроём повторяет шпиона в 1/3 раундов.
  // log — шпионы прошлых раундов (включая прерванные), последний раунд в конце.
  // more(id) — игрок сам попросил «чаще быть шпионом»: вес ×3 (с учётом памяти выходит ~×1,5–2).
  function pickSpies(cands, n, log, more = () => false) {
    const recent = log.slice().reverse();
    const ago = (id) => { const i = recent.findIndex((s) => s.includes(id)); return i < 0 ? 4 : Math.min(i + 1, 4); };
    const pool = cands.map((id) => ({ id, w: ago(id) * (more(id) ? 3 : 1) }));
    const out = [];
    while (out.length < n && pool.length) {
      const total = pool.reduce((t, x) => t + x.w, 0);
      let r = (crypto.getRandomValues(new Uint32Array(1))[0] / 2 ** 32) * total;
      let k = 0;
      while (k < pool.length - 1 && (r -= pool[k].w) >= 0) k++;
      out.push(pool.splice(k, 1)[0].id);
    }
    return out;
  }

  // С кого начинается круг: first, а если он выбыл — следующий живой после него.
  function spyStarter(sp) {
    const al = spyAlive(sp);
    const i = Math.max(0, sp.order.indexOf(sp.first));
    for (let k = 0; k < sp.order.length; k++) { const id = sp.order[(i + k) % sp.order.length]; if (al.includes(id)) return id; }
    return null;
  }
  function spyNextTurn(sp, cur) {
    const al = spyAlive(sp);
    const t = spyTurn();
    const c = (t && t.c) || 1;
    const i = sp.order.indexOf(cur);
    for (let k = 1; k <= sp.order.length; k++) {
      const id = sp.order[(((i + k) % sp.order.length) + sp.order.length) % sp.order.length];
      if (al.includes(id)) return { pid: id, c: id === spyStarter(sp) && i >= 0 ? c + 1 : c };
    }
    return { pid: null, c };
  }
  function spyPass(expected) {
    const sp = spyRound();
    if (!sp || sp.phase !== 'talk') return;
    const t = spyTurn();
    if (Date.now() - lastPassAt < 1000) return;
    if (((t && t.pid) || '') !== expected) { toast('Ход уже перешёл'); render(); return; }
    lastPassAt = Date.now();
    if (expected && expected === me()) {
      const text = String(drafts.assoc || '').trim().slice(0, 40);
      if (text) publish('a/' + me(), { round: sp.round, list: [...assocs(me()), { c: (t && t.c) || 1, t: text, at: Date.now() }] });
      drafts.assoc = '';
    }
    publish('turn', { round: sp.round, ...spyNextTurn(sp, expected) });
  }

  // Исправить свою последнюю ассоциацию (опечатка, передумал) — пока раунд идёт.
  function spyCanEdit(sp = spyRound()) { return !!sp && sp.phase !== 'over' && inSpyRound(me(), sp) && !sp.out.includes(me()) && assocs(me()).length > 0; }
  function spyEditAssoc() {
    const sp = spyRound();
    if (!spyCanEdit(sp)) { ui.assocEdit = null; render(); return; }
    const list = assocs(me());
    const last = list[list.length - 1];
    const text = String(drafts.assocedit || '').trim().slice(0, 40);
    ui.assocEdit = null;
    if (text && text !== last.t) publish('a/' + me(), { round: sp.round, list: [...list.slice(0, -1), { ...last, t: text, ed: Date.now() }] });
    else render();
  }

  // «Хочу чаще быть шпионом»: настройка устройства (localStorage), в лобби — x/<pid>.
  // В интерфейсе её видит только сам игрок.
  function syncSpyPref() {
    if (!conn || !conn.joined || !session) return;
    const want = !!ls.get('bmzk:spymore', false);
    const cur = store['x/' + me()];
    if (!!(cur && cur.more) !== want && (want || cur)) publish('x/' + me(), { more: want });
  }

  function spyStartVote() { const sp = spyRound(); if (amHost() && sp && sp.phase === 'talk') publish('spy', { ...sp, phase: 'vote' }); }

  // «Готов голосовать»: r/<pid> = {round, vr, ready}. Набралось большинство живых —
  // голосование начинается само, без хоста. Переход делает тот, чей клик стал
  // решающим, а spyTick у хоста подстрахует. Сброс — вместе с vr (после каждого
  // голосования или его отмены).
  function spyReady(pid, sp = spyRound()) { const r = store['r/' + pid]; return !!sp && !!r && r.round === sp.round && r.vr === sp.vr && !!r.ready; }
  function spyReadyInfo(sp = spyRound()) {
    const al = spyAlive(sp);
    return { ready: al.filter((id) => spyReady(id, sp)), need: Math.floor(al.length / 2) + 1, alive: al };
  }
  function spyMaybeAutoVote(sp) {
    if (!sp || sp.phase !== 'talk') return false;
    const { ready, need } = spyReadyInfo(sp);
    if (ready.length < need) return false;
    publish('spy', { ...sp, phase: 'vote' });
    toast('🗳️ Большинство готово — голосуем!');
    return true;
  }
  function spyToggleReady() {
    const sp = spyRound();
    if (!sp || sp.phase !== 'talk' || !spyAlive(sp).includes(me())) return;
    publish('r/' + me(), { round: sp.round, vr: sp.vr, ready: !spyReady(me(), sp) });
    spyMaybeAutoVote(spyRound());
  }
  function spyCancelVote() { const sp = spyRound(); if (amHost() && sp && sp.phase === 'vote') publish('spy', { ...sp, phase: 'talk', vr: sp.vr + 1 }); }
  function spyCastVote(to) {
    const sp = spyRound();
    if (!sp || sp.phase !== 'vote' || to === me() || !spyAlive(sp).includes(me())) return;
    publish('v/' + me(), { round: sp.round, vr: sp.vr, to });
  }
  function spySendGuess() {
    const sp = spyRound();
    const guess = String(drafts.spyguess || '').trim().slice(0, 60);
    if (!sp || !isSpy(me(), sp)) return;
    if (!guess) { toast('Напиши слово'); return; }
    ui.spyGuessing = false; drafts.spyguess = '';
    publish('sg/' + me(), { round: sp.round, guess });
  }

  function spyFinish(sp, winner, reason, guess = null, guesser = null) {
    publish('spy', { ...sp, phase: 'over', winner, reason, guess, guesser });
    const score = store.score || { hist: {}, recent: [] };
    const h = { winner, spies: sp.spies, players: sp.order };
    if (sp.chaos) Object.assign(h, { chaos: true, lone: sp.lone, guesser: winner === 'spies' && guesser ? guesser : null });
    publish('score', { ...score, hist: { ...(score.hist || {}), [sp.round]: h } });
  }

  function spyTally(sp) {
    const al = spyAlive(sp);
    const votes = {};
    for (const id of al) { const to = spyVote(id, sp); if (to && al.includes(to)) (votes[to] = votes[to] || []).push(id); }
    const max = Math.max(0, ...Object.values(votes).map((v) => v.length));
    if (!max) return;
    const top = Object.keys(votes).filter((id) => votes[id].length === max);
    const t = spyTurn();
    const c = ((t && t.c) || 1) + 1;
    if (top.length > 1) {
      publish('spy', { ...sp, phase: 'talk', vr: sp.vr + 1, last: { tie: true, votes } });
      publish('turn', { round: sp.round, pid: spyStarter(sp), c });
      return;
    }
    const x = top[0];
    const sp2 = { ...sp, out: [...sp.out, x], last: { pid: x, spy: sp.spies.includes(x), votes } };
    // Хаос: первое решающее голосование заканчивает раунд.
    if (sp.chaos) { spyFinish(sp2, x === sp.lone ? 'spies' : 'civ', x === sp.lone ? 'chaos-caught' : 'chaos-survived'); return; }
    const al2 = al.filter((id) => id !== x);
    const spiesLeft = sp.spies.filter((id) => al2.includes(id));
    if (sp.spies.includes(x) && !spiesLeft.length) { publish('spy', { ...sp2, phase: 'guess', caught: x }); return; }
    if (spiesLeft.length >= al2.length - spiesLeft.length) { spyFinish(sp2, 'spies', 'outnumber'); return; }
    publish('spy', { ...sp2, phase: 'talk', vr: sp.vr + 1 });
    publish('turn', { round: sp.round, pid: spyStarter(sp2), c });
  }

  // Ход партии двигает только клиент хоста. Вызывается перед каждой перерисовкой;
  // всё идемпотентно — публикация сразу меняет store, и условие больше не выполняется.
  function spyTick() {
    if (!conn || !conn.joined || !amHost()) return;
    const sp = spyRound();
    if (!sp || sp.phase === 'over') return;
    const al = spyAlive(sp);
    if (sp.phase === 'guess') {
      const g = spyGuess(sp.caught, sp);
      if (g) { const ok = wordMatch(g.guess, sp.word); spyFinish(sp, ok ? 'spies' : 'civ', ok ? 'lastguess' : 'caught', g.guess, sp.caught); }
      else if (!pById(sp.caught)) spyFinish(sp, 'civ', 'caught');
      return;
    }
    if (sp.chaos && !al.includes(sp.lone)) { spyFinish(sp, 'spies', 'chaos-loneleft'); return; }
    const spiesAlive = sp.spies.filter((id) => al.includes(id));
    if (!spiesAlive.length) { spyFinish(sp, 'civ', 'spyleft'); return; }
    for (const id of spiesAlive) {
      const g = spyGuess(id, sp);
      if (g) { const ok = wordMatch(g.guess, sp.word); spyFinish(sp, ok ? 'spies' : 'civ', ok ? 'early' : 'wrongguess', g.guess, id); return; }
    }
    if (sp.phase === 'vote' && al.every((id) => spyVote(id, sp))) { spyTally(sp); return; }
    if (spyMaybeAutoVote(sp)) return;
    const t = spyTurn();
    if (sp.phase === 'talk' && t && t.pid && !al.includes(t.pid)) publish('turn', { round: sp.round, ...spyNextTurn(sp, t.pid) });
  }

  // Хост засчитывает догадку, которую автоматика не узнала («Человек паук» vs «Спайдермен»).
  function spyGrant() {
    const sp = store.spy;
    if (!amHost() || !sp || sp.phase !== 'over' || !sp.guess) return;
    spyFinish(sp, 'spies', sp.reason === 'wrongguess' ? 'early' : 'lastguess', sp.guess, sp.guesser);
  }

  function spyScores() {
    const pts = {};
    for (const h of Object.values((store.score && store.score.hist) || {})) {
      // Хаос: знавший слово +3, если его не выгнали; выгнали — шпионам по +1; угадавший слово шпион +3.
      if (h.chaos) {
        const add = (id, n) => { pts[id] = (pts[id] || 0) + n; };
        (h.players || []).forEach((id) => add(id, 0));
        if (h.winner === 'civ') add(h.lone, 3);
        else if (h.guesser) add(h.guesser, 3);
        else (h.spies || []).forEach((id) => add(id, 1));
        continue;
      }
      for (const id of h.players || []) {
        const spy = (h.spies || []).includes(id);
        pts[id] = (pts[id] || 0) + (h.winner === 'spies' && spy ? 3 : h.winner === 'civ' && !spy ? 1 : 0);
      }
    }
    return pts;
  }

  // ---------- theme ----------
  const THEMES = { auto: ['🌗', 'Тема: как в системе'], dark: ['🌙', 'Тема: тёмная'], light: ['☀️', 'Тема: светлая'] };
  const getTheme = () => { const t = ls.get('bmzk:theme', 'auto'); return THEMES[t] ? t : 'auto'; };
  function applyTheme() {
    const t = getTheme();
    if (t === 'auto') delete document.documentElement.dataset.theme;
    else document.documentElement.dataset.theme = t;
    const dark = t === 'dark' || (t === 'auto' && matchMedia('(prefers-color-scheme: dark)').matches);
    const meta = document.querySelector('meta[name="theme-color"]');
    if (meta) meta.content = dark ? '#141312' : '#ffd84d';
  }
  function cycleTheme() {
    const order = ['auto', 'dark', 'light'];
    const next = order[(order.indexOf(getTheme()) + 1) % order.length];
    ls.set('bmzk:theme', next);
    applyTheme();
    toast(THEMES[next][1]);
    render();
  }
  const themeBtn = () => `<button class="ghost theme-btn" data-act="theme" title="${THEMES[getTheme()][1]}" aria-label="${THEMES[getTheme()][1]}">${THEMES[getTheme()][0]}</button>`;
  applyTheme();
  try { matchMedia('(prefers-color-scheme: dark)').addEventListener('change', applyTheme); } catch {}

  const actions = {
    theme: cycleTheme,
    tab:(el) => { ui.tab = el.dataset.tab; ui.error = ''; render(); },
    go: submitStart,
    claimYes: () => claimAnswer(true),
    claimNo: () => claimAnswer(false),
    share: shareInvite,
    device: shareDevice,
    watch: () => toggleWatch(me()),
    watchp: (el) => toggleWatch(el.dataset.pid),
    gojo: toggleGojo,
    reload: () => location.reload(),
    leave: leaveRoom,
    mode: (el) => setMode(el.dataset.mode),
    up: (el) => movePlayer(el.dataset.pid, -1),
    down: (el) => movePlayer(el.dataset.pid, 1),
    kick: (el) => kick(el.dataset.pid, !!el.dataset.sure),
    start: () => (gameOf() === 'spy' ? startSpy() : startRound()),
    game: (el) => setGame(el.dataset.game),
    spytheme: (el) => setSpyCfg({ theme: el.dataset.theme }),
    spyn: (el) => setSpyCfg({ spies: +el.dataset.n }),
    spyhint: (el) => setSpyCfg({ hint: !!el.checked }),
    spyhide: (el) => setSpyCfg({ hide: !!el.checked }),
    spychaos: (el) => setSpyCfg({ chaos: !!el.checked }),
    spymore: (el) => { ls.set('bmzk:spymore', !!el.checked); syncSpyPref(); render(); },
    spass: (el) => spyPass(el.dataset.pid || ''),
    svote: spyStartVote,
    sready: spyToggleReady,
    sunvote: spyCancelVote,
    stally: () => { const sp = spyRound(); if (amHost() && sp && sp.phase === 'vote') spyTally(sp); },
    vote: (el) => spyCastVote(el.dataset.pid),
    sguess: () => { ui.spyGuessing = true; drafts.spyguess = ''; render(); focusSoon('spyguess'); },
    sguessCancel: () => { ui.spyGuessing = false; render(); },
    aedit: () => { const l = assocs(me()); if (!l.length) return; ui.assocEdit = gstate().round; drafts.assocedit = l[l.length - 1].t; render(); focusSoon('assocedit'); },
    aeditSave: () => spyEditAssoc(),
    aeditCancel: () => { ui.assocEdit = null; render(); },
    sguessSend: spySendGuess,
    sgrant: spyGrant,
    sagain: startSpy,
    sreset: () => { if (amHost()) publish('score', { ...(store.score || {}), hist: {} }); },
    lobby: toLobby,
    word: submitWord,
    editWord: () => { const t = (gstate().assign || {})[me()]; const w = t && wordFor(t); drafts.word = w ? w.word : ''; ui.editingWord = true; ui.wordError = ''; render(); focusSoon('word'); },
    cancelEdit: () => { ui.editingWord = false; ui.wordError = ''; render(); },
    fill: (el) => { ui.filling = el.dataset.pid; drafts['fill-' + el.dataset.pid] = ''; render(); focusSoon('fill-' + el.dataset.pid); },
    fillSave: (el) => saveFill(el.dataset.pid),
    fillCancel: () => { ui.filling = null; render(); },
    guessed: (el) => setResult(el.dataset.pid, 'guessed'),
    giveup: (el) => setResult(el.dataset.pid, 'gaveup'),
    undo: (el) => undoResult(el.dataset.pid),
    pass: (el) => passTurn(el.dataset.pid || ''),
    tomato: (el) => throwTomato(el.dataset.pid),
    unask: () => { ui.ask = null; render(); },
    clearNotes: () => { if (!confirm('Стереть заметки?')) return; ls.del(notesKey()); const n = document.getElementById('notes'); if (n) n.value = ''; },
  };
  function focusSoon(id) { setTimeout(() => { const el = document.getElementById(id); if (el) el.focus(); }, 30); }
  const notesKey = () => `bmzk:notes:${session && session.code}:${gstate().round}`;

  // ---------- views ----------
  // Кнопка с подтверждением: первый тап превращает её в «вопрос + Да / Нет».
  const askKey = (act, pid) => act + ':' + (pid || '');
  const asking = (act, pid) => !!ui.ask && ui.ask.key === askKey(act, pid) && Date.now() < ui.ask.until;
  function askBtn({ act, pid = '', label, cls = '', q, yes = 'Да' }) {
    if (asking(act, pid)) {
      return `<div class="ask"><span class="ask-q">${q}</span><div class="ask-btns">
        <button class="${cls} yes" data-act="${act}" data-pid="${pid}" data-sure="1">${yes}</button>
        <button class="ghost no ${cls.includes('small') ? 'small' : ''}" data-act="unask">Нет</button></div></div>`;
    }
    return `<button class="${cls}" data-act="${act}" data-pid="${pid}" data-ask="1">${label}</button>`;
  }

  function viewClaim() {
    const k = ui.claim;
    const p = pById(k.pid);
    return [['claim', `
      <div class="card start-card">
        <h2>Это ты?</h2>
        <p>В лобби <b>${esc(k.code)}</b> уже есть игрок <b>«${esc(p ? p.name : k.name)}»</b>${p && isOnline(p) ? ' — он сейчас в сети' : ''}.</p>
        <p class="muted small">Если это ты с другого устройства — продолжишь с того же места: то же слово, очередь, результаты. Заметки остаются на старом устройстве.</p>
        <button class="primary wide" data-act="claimYes">Да, это я — продолжить</button>
        <button class="wide" data-act="claimNo">Нет, я другой игрок</button>
      </div>`]];
  }

  function viewStart() {
    if (ui.claim) return viewClaim();
    const join = ui.tab === 'join';
    return [['start', `
      <div class="start-tools">${themeBtn()}</div>
      <div class="hero" style="padding-top:4px">
        <div class="logo-note">Кто я?</div>
        <h1>Бумажка</h1>
        <p class="muted">Две игры для компании в одном лобби: <b>«Кто я?»</b> — угадай слово у себя на лбу, и <b>«Шпион»</b> — вычисли того, кто не знает слово.</p>
      </div>
      <div class="card start-card">
        <label>Твоё имя
          <input id="name" maxlength="20" autocomplete="nickname" placeholder="Например, Рафаэль" data-default="${esc(ls.get('bmzk:name', ''))}" data-enter="go">
        </label>
        <div class="tabs">
          <button data-act="tab" data-tab="create" class="${join ? '' : 'on'}">Создать лобби</button>
          <button data-act="tab" data-tab="join" class="${join ? 'on' : ''}">Войти по коду</button>
        </div>
        ${join ? `<label>Код лобби
          <input id="code" class="code-input" maxlength="5" autocomplete="off" autocapitalize="characters" spellcheck="false" placeholder="ABCDE" data-default="${esc(hashCode())}" data-enter="go">
        </label>` : ''}
        <label>${join ? 'Пароль лобби' : 'Придумай пароль'}
          <input id="pass" maxlength="40" autocomplete="off" spellcheck="false" placeholder="${join ? 'Скажет хост' : 'Например, банан'}" data-enter="go">
        </label>
        ${ui.error ? `<p class="err">${esc(ui.error)}</p>` : ''}
        <button class="primary wide" data-act="go" ${ui.busy ? 'disabled' : ''}>${ui.busy ? 'Подключаемся…' : join ? 'Войти' : 'Создать'}</button>
      </div>`]];
  }

  function viewHeader() {
    const live = conn && conn.live.size > 0;
    return ['header', `
      <div class="top">
        <button class="code-btn" data-act="share" title="Пригласить">Лобби <b>${esc(session.code)}</b> <span>🔗</span></button>
        <span class="grow"></span>
        <span class="net" title="${live ? 'онлайн' : 'нет связи…'}"><span class="dot ${live ? 'on' : 'off'}"></span><span class="lbl">${live ? 'онлайн' : 'нет связи…'}</span></span>
        ${themeBtn()}
        <button class="ghost small" data-act="leave">Выйти</button>
      </div>${newerV() ? `
      <div class="update-bar">Вышла новая версия сайта <button class="small primary" data-act="reload">🔄 Обновить</button></div>` : ''}`];
  }

  function viewPlayers() {
    const ord = ordered();
    const host = hostId();
    const canEdit = amHost();
    const nw = ord.filter((p) => isWatcher(p.id)).length;
    const items = ord.map((p, i) => `
      <li class="${p.id === me() ? 'me' : ''} ${isWatcher(p.id) ? 'watcher' : ''}">
        <span class="num">${i + 1}</span>
        <span class="dot ${dotClass(p)}" title="${dotTitle(p)}"></span>
        <span class="pname">${ava(p.id)}${esc(p.name)}${staleTag(p)}${p.id === me() ? ' <span class="muted">(ты)</span>' : ''}${p.id === host ? ' 👑' : ''}${isWatcher(p.id) ? ' <span title="зритель">👀</span>' : ''}</span>${tomBadge(p.id)}
        ${canEdit ? `
          <button class="icon ${isWatcher(p.id) ? 'on' : ''}" data-act="watchp" data-pid="${p.id}" aria-label="Зритель" title="${isWatcher(p.id) ? 'Вернуть в игру' : 'Сделать зрителем'}">👀</button>
          <button class="icon" data-act="up" data-pid="${p.id}" ${i === 0 ? 'disabled' : ''} aria-label="Выше">↑</button>
          <button class="icon" data-act="down" data-pid="${p.id}" ${i === ord.length - 1 ? 'disabled' : ''} aria-label="Ниже">↓</button>
          ${p.id !== me() ? `<button class="icon danger" data-act="kick" data-pid="${p.id}" aria-label="Удалить">✕</button>` : '<span style="width:34px"></span>'}` : ''}
      </li>`).join('');
    return ['players', `
      <section class="card">
        <div class="row between"><h2>Игроки · ${ord.length - nw}${nw ? ` <span class="muted small">+ 👀 ${nw}</span>` : ''}</h2><span class="muted small">пароль: <b>${esc(session.pass)}</b></span></div>
        <ol class="plist">${items}</ol>
        <p class="muted small">${canEdit ? 'Расставь игроков так, как вы сидите по кругу (или как угодно) — стрелками.' : 'Порядок расставляет хост 👑.'} Кто отошёл (жёлтый) — всё равно играет, серых и зрителей 👀 в раунд не берём.</p>
        <button class="small" data-act="share">🔗 Пригласить друзей</button>
      </section>`];
  }

  function viewMode() {
    const st = gstate();
    const host = amHost();
    const act = ordered().filter(isPlayer);
    const i = act.findIndex((p) => p.id === me());
    let preview = '';
    if (isWatcher(me())) preview = 'Ты зритель 👀 — в раунде не участвуешь.';
    else if (st.mode === 'random') preview = 'Кому загадываешь — узнаешь после старта.';
    else if (act.length >= 2 && i >= 0) {
      const n = act.length;
      const t = act[st.mode === 'prev' ? (i - 1 + n) % n : (i + 1) % n];
      preview = `Ты будешь загадывать для <b>${esc(t.name)}</b>.`;
    }
    const hp = pById(hostId());
    return ['mode', `
      <section class="card">
        <h2>Кому загадываем слово</h2>
        <div class="seg">${MODES.map(([m, label]) => `<button data-act="mode" data-mode="${m}" class="${st.mode === m ? 'on' : ''}" ${host ? '' : 'disabled'}>${label}</button>`).join('')}</div>
        <p class="muted small">${st.mode === 'random' ? 'Перемешаем по кругу: каждый загадывает ровно одному и получает ровно одно слово.' : 'По списку игроков, по кругу: последний загадывает первому.'} ${preview}</p>
        ${host
          ? `<button class="primary wide" data-act="start" ${act.length < 2 ? 'disabled' : ''}>${st.round ? 'Начать новый раунд' : 'Начать игру'}</button>${act.length < 2 ? '<p class="muted small">Нужно хотя бы 2 игрока — позови друзей.</p>' : ''}`
          : `<p class="muted">Ждём, пока ${hp ? esc(hp.name) : 'хост'} 👑 начнёт игру…</p>`}
      </section>`];
  }

  function viewRules() {
    return ['rules', `
      <section class="card">
        <details>
          <summary>Как играть</summary>
          <ol>
            <li>Каждый загадывает слово (персонажа, предмет, животное…) другому игроку.</li>
            <li>Ты видишь слова всех, кроме своего, — у тебя на карточке «❓».</li>
            <li>По очереди задавайте вопросы, на которые можно ответить «да» или «нет»: «Я человек?», «Я реальный?»…</li>
            <li>Ответили «да» — можно спросить ещё. «Нет» — ход переходит дальше (кнопка «Передать ход»).</li>
            <li>Угадал — жми «Я угадал!», слово откроется. Кто раньше угадал, тот выше в таблице.</li>
            <li>Свои догадки записывай в «Мои заметки» — их видишь только ты.</li>
          </ol>
        </details>
      </section>`];
  }

  function viewTask() {
    const st = gstate();
    const assign = st.assign || {};
    const target = assign[me()];
    let body;
    if (!target && isWatcher(me()) && !wordFor(me())) {
      body = `<p>👀 Ты зритель: видишь все слова, но сам(а) не играешь. Не подсказывай 🤫</p>`;
    } else if (!target) {
      body = `<p>Ты зашёл(ла) посреди раунда. Слово тебе впишут прямо на карточке, а загадывать сам(а) будешь со следующего раунда.</p>`;
    } else if (!pById(target)) {
      body = `<p>Игрок, которому ты загадывал(а), вышел из лобби. Отдыхай 🙂</p>`;
    } else {
      const w = wordFor(target);
      const tn = esc(nameOf(target));
      const dup = w && dupInfo(target, dupGroups());
      if (w && !ui.editingWord && dup && dup.fix) {
        body = `<p class="dupwarn">⚠️ Твоё слово для <b>${tn}</b> — <span class="chip">${esc(w.word)}</span> — совпало со словом у ${dup.others.map((id) => `<b>${esc(nameOf(id))}</b>`).join(', ')}. Поменяй, пожалуйста.</p>
          <button class="primary" data-act="editWord">Поменять слово</button>`;
      } else if (w && !ui.editingWord) {
        const locked = !!statusOf(target);
        body = `<div class="row between">
          <p>Ты загадал(а) для <b>${tn}</b>: <span class="chip">${esc(w.word)}</span>${w.by !== me() ? ` <span class="muted small">(вписал(а) ${esc(nameOf(w.by))})</span>` : ''}</p>
          ${locked ? '' : '<button class="small" data-act="editWord">Изменить</button>'}
        </div>`;
      } else {
        body = `<h2>Загадай слово для ${tn}</h2>
          <div class="row">
            <input id="word" class="grow" maxlength="60" autocomplete="off" placeholder="Например, Гарри Поттер" data-enter="word" style="flex:1 1 180px">
            <button class="primary" data-act="word">${w ? 'Сохранить' : 'Загадать'}</button>
            ${w ? '<button class="ghost" data-act="cancelEdit">Отмена</button>' : ''}
          </div>
          ${ui.wordError ? `<p class="err">${esc(ui.wordError)}</p>` : ''}
          <p class="muted small">${tn} не увидит слово, остальные — увидят.</p>`;
      }
    }
    // Ключ блока зависит только от того, что в нём; счётчик живёт отдельно,
    // чтобы поле ввода не пересоздавалось, когда загадывают другие.
    return ['task', `<section class="card ${target && !wordFor(target) && pById(target) ? 'task' : ''}">${body}</section>`];
  }

  function viewProgress() {
    const assign = gstate().assign || {};
    const all = players().filter(paperShown).map((p) => p.id);
    const done = all.filter((id) => wordFor(id)).length;
    const waiting = Object.keys(assign).filter((s) => pById(s) && pById(assign[s]) && !wordFor(assign[s])).map(nameOf);
    return ['progress', `<p class="muted small" style="margin:-6px 4px 0">Загадано ${done} из ${all.length}${waiting.length ? ` · ждём: ${waiting.map(esc).join(', ')}` : ''}</p>`];
  }

  function viewTurn() {
    const st = gstate();
    const parts = Object.keys(st.assign || {});
    const all = players().map((p) => p.id);
    const withWord = all.filter((id) => wordFor(id));
    const allDone = withWord.length > 0 && withWord.every((id) => statusOf(id)) && parts.every((id) => !pById(id) || wordFor(id));
    if (allDone) {
      const res = withWord.slice().sort((a, b) => {
        const sa = statusOf(a), sb = statusOf(b);
        const ra = sa.result === 'guessed' ? 0 : 1, rb = sb.result === 'guessed' ? 0 : 1;
        return ra - rb || sa.at - sb.at;
      });
      return ['turn', `
        <section class="card banner">
          <h2>🎉 Раунд ${st.round} окончен!</h2>
          <ol>${res.map((id) => `<li><b>${esc(nameOf(id))}</b> — ${esc(wordFor(id).word)} ${statusOf(id).result === 'guessed' ? '🏆' : '🏳️ сдался(ась)'}</li>`).join('')}</ol>
          ${amHost() ? '<button class="primary" data-act="lobby">К новому раунду</button>' : '<p class="small">Хост скоро начнёт новый раунд.</p>'}
        </section>`];
    }
    const t = turnPid();
    const tp = t && pById(t);
    if (tp && t === me()) {
      return ['turn', `
        <section class="card turncard mine">
          <div class="who">🎤 Твой ход! <span class="think" data-since="${turnSince}"></span></div>
          <p class="hint">Задавай вопросы. Ответили «нет» — передавай ход. Думаешь дольше 10 с — полетят помидоры 🍅</p>
          <button class="pass" data-act="pass" data-pid="${t}">Передать ход${nextName() || ' →'}</button>
        </section>`];
    }
    return ['turn', `
      <section class="card turncard">
        <div class="who">${tp ? `🎤 Спрашивает: <b>${esc(tp.name)}</b> <span class="think" data-since="${turnSince}"></span>` : '🎤 Очередь ещё не назначена'}</div>
        ${amHost() ? `<button class="pass-host" data-act="pass" data-pid="${tp ? t : ''}">${tp ? `Передать ход за ${esc(tp.name)} →` : 'Назначить ход'}</button>` : ''}
      </section>`];
  }

  function tomBadge(pid) { const n = tomatoes(pid); return n ? `<span class="tom" title="Помидоров: ${n}">🍅${n}</span>` : ''; }

  function nextName() { const n = nextTurnPid(); return n ? ` → ${esc(nameOf(n))}` : ''; }

  function viewCard(p, groups) {
    const isMe = p.id === me();
    const w = wordFor(p.id);
    const s = statusOf(p.id);
    const t = turnPid();
    const setter = setterOf(p.id);
    const filling = ui.filling === p.id && !isMe;
    const dup = !isMe && w ? dupInfo(p.id, groups) : null;
    let sticky, meta = '', acts = '';

    if (isMe && !s) {
      sticky = `<div class="sticky hidden"><span class="q">❓</span>${w ? 'Это ты. Угадывай!' : 'Тебе загадывают…'}</div>`;
    } else if (filling) {
      sticky = `<div class="sticky hidden" style="gap:8px">
        <input id="fill-${p.id}" maxlength="60" autocomplete="off" placeholder="${w ? 'Новое слово' : 'Слово'} для ${esc(p.name)}" data-enter="fillSave" data-pid="${p.id}">
        <div class="row" style="width:100%"><button class="small primary grow" data-act="fillSave" data-pid="${p.id}">Ок</button><button class="small ghost" data-act="fillCancel">✕</button></div>
      </div>`;
    } else if (w) {
      sticky = `<div class="sticky ${isMe ? 'mine-revealed' : ''}">${esc(w.word)}</div>`;
    } else {
      const who = setter && pById(setter) ? (setter === me() ? 'тебя ↑' : esc(nameOf(setter))) : null;
      sticky = `<div class="sticky hidden">${who ? `Ждём слово от ${who}…` : 'Слова пока нет'}</div>`;
    }

    if (w && !(isMe && !s)) meta = `загадал(а): ${esc(w.by === me() ? 'ты' : nameOf(w.by))}`;
    else if (w && isMe) meta = `загадал(а): ${esc(nameOf(w.by))}`;
    if (dup) meta += `<div class="dupwarn">⚠️ Такое же слово у ${dup.others.map((id) => esc(nameOf(id))).join(', ')}${dup.fix && !s ? ' — это стоит поменять' : ''}</div>`;

    if (filling) {
      acts = '';
    } else if (dup && dup.fix && !s) {
      acts = `<button class="small" data-act="fill" data-pid="${p.id}">✍️ Поменять слово</button>`;
    } else if (s) {
      const badge = s.result === 'guessed' ? `<span class="badge win">🏆 ${rankOf(p.id)} место</span>` : '<span class="badge">🏳️ сдался(ась)</span>';
      acts = `${badge}${isMe || amHost() ? `<button class="small ghost" data-act="undo" data-pid="${p.id}" title="Отменить">↺</button>` : ''}`;
    } else if (w) {
      if (isMe && asking('giveup', p.id)) acts = askBtn({ act: 'giveup', pid: p.id, cls: 'small', q: 'Сдаёшься? Слово откроется.', yes: 'Сдаюсь' });
      else if (isMe) acts = askBtn({ act: 'guessed', pid: p.id, cls: 'small ok', label: 'Я угадал!', q: 'Точно угадал(а)? Слово откроется.', yes: 'Да, угадал(а)' })
        + (asking('guessed', p.id) ? '' : askBtn({ act: 'giveup', pid: p.id, cls: 'small ghost', label: 'Сдаюсь' }));
      else acts = askBtn({ act: 'guessed', pid: p.id, cls: 'small', label: '✓ Угадал(а)', q: `${esc(p.name)} угадал(а) слово?`, yes: 'Да' });
    } else if (!isMe && setter !== me() && ui.filling !== p.id) {
      acts = `<button class="small" data-act="fill" data-pid="${p.id}">✍️ Загадать</button>`;
    }

    // Думает дольше 10 с — у остальных на его карточке появляется 🍅 (показывает tickThink).
    if (!isMe && amHost() && asking('kick', p.id)) {
      acts = askBtn({ act: 'kick', pid: p.id, cls: 'small danger', q: `Удалить «${esc(p.name)}» из игры?`, yes: 'Удалить' });
    } else if (!isMe && t === p.id && !s && !filling) {
      acts = `<button class="small tomato-btn" data-act="tomato" data-pid="${p.id}" data-since="${throwReadySince()}" title="Бросить помидор" hidden>🍅 Бросить</button>` + acts;
    }
    return `
      <div class="pcard ${isMe ? 'me' : ''} ${t === p.id ? 'turn' : ''} ${s ? 'done' : ''} ${infinite(p.id) ? 'inf' : ''}" data-pid="${p.id}">
        <div class="head"><span class="dot ${dotClass(p)}" title="${dotTitle(p)}"></span>${ava(p.id)}<span class="nm">${esc(p.name)}</span>${staleTag(p)}${isMe ? '<span class="muted small">(ты)</span>' : ''}${t === p.id ? ' 🎤' : ''}${tomBadge(p.id)}${!isMe && amHost() ? `<button class="icon kick-x" data-act="kick" data-pid="${p.id}" data-ask="1" title="Удалить из игры" aria-label="Удалить из игры">✕</button>` : ''}</div>
        ${sticky}
        ${meta ? `<div class="meta">${meta}</div>` : ''}
        ${acts ? `<div class="acts">${acts}</div>` : ''}
      </div>`;
  }

  function viewBoard() {
    const groups = dupGroups();
    const watchers = ordered().filter((p) => !paperShown(p));
    return ['board', `<div class="board">${ordered().filter(paperShown).map((p) => viewCard(p, groups)).join('')}</div>
      ${watchers.length ? `<p class="muted small" style="margin:8px 4px 0">👀 Зрители: ${watchers.map((p) => esc(p.name)).join(', ')}</p>` : ''}`];
  }

  function viewNotes() {
    if (!inPaperRound(me()) && isWatcher(me())) return null;
    return ['notes-' + gstate().round, `
      <section class="card">
        <div class="row between"><h2>📝 Мои заметки</h2><button class="small ghost" data-act="clearNotes">Стереть</button></div>
        <textarea id="notes" placeholder="Что уже выяснил(а): «я человек», «не реальный», «из мультика»… Видишь только ты."></textarea>
      </section>`];
  }

  function viewHostControls() {
    if (!amHost()) return null;
    return ['hostctl', `
      <section class="card">
        <div class="row between">
          <span class="muted small">Ты хост 👑 · раунд ${gstate().round}</span>
          <button class="small" data-act="lobby">Закончить раунд → лобби</button>
        </div>
      </section>`];
  }

  // ---------- views: шпион ----------
  function viewGamePick() {
    const g = gameOf();
    const host = amHost();
    return ['gamepick', `
      <section class="card">
        <h2>Во что играем</h2>
        <div class="seg two">
          <button data-act="game" data-game="paper" class="${g === 'paper' ? 'on' : ''}" ${host ? '' : 'disabled'}>🏷️ Кто я?<span class="sub">бумажка на лбу</span></button>
          <button data-act="game" data-game="spy" class="${g === 'spy' ? 'on' : ''}" ${host ? '' : 'disabled'}>🕵️ Шпион<span class="sub">найди, кто не знает слово</span></button>
        </div>
        ${host ? '' : '<p class="muted small">Игру выбирает хост 👑.</p>'}
      </section>`];
  }

  function viewSpySetup() {
    const cfg = spyCfg();
    const host = amHost();
    const dis = host ? '' : 'disabled';
    const act = ordered().filter(isPlayer);
    const chip = (id, label) => `<button class="chipbtn ${cfg.theme === id ? 'on' : ''}" data-act="spytheme" data-theme="${id}" ${dis}>${label}</button>`;
    const hp = pById(hostId());
    return ['spysetup', `
      <section class="card">
        <h2>Тема слова</h2>
        <div class="chips">
          ${chip('any', '🎲 Любая')}
          ${SPY_THEMES.map((t) => chip(t, `${SPY[t].emoji} ${SPY[t].label}`)).join('')}
          ${chip('custom', '✍️ Своё слово')}
        </div>
        ${cfg.theme === 'custom' ? (host
          ? `<input id="spyword" maxlength="60" autocomplete="off" placeholder="Слово для раунда (никому не показывай)" data-enter="start">
             <p class="muted small">Ты знаешь слово, поэтому в этом раунде точно не будешь шпионом.</p>`
          : '<p class="muted small">Слово придумывает хост — он в этом раунде не шпион.</p>') : ''}
        <h2>Шпионов</h2>
        <div class="seg two">
          <button data-act="spyn" data-n="1" class="${cfg.spies === 1 ? 'on' : ''}" ${dis}>🕵️ Один</button>
          <button data-act="spyn" data-n="2" class="${cfg.spies === 2 ? 'on' : ''}" ${dis}>🕵️🕵️ Два<span class="sub">от 5 игроков</span></button>
        </div>
        <label class="check"><input type="checkbox" data-act="spyhint" ${cfg.hint ? 'checked' : ''} ${dis}> Шпион знает тему (так ему проще не спалиться)</label>
        <label class="check"><input type="checkbox" data-act="spychaos" ${cfg.chaos ? 'checked' : ''} ${dis}> 🤯 Хаос-раунды: изредка (5%) шпионы все, кроме одного — и никто об этом не знает</label>
        <label class="check"><input type="checkbox" data-act="spyhide" ${cfg.hide ? 'checked' : ''} ${dis}> Прятать карточку — открывать, только пока держишь (если сидите рядом и видите экраны друг друга)</label>
        <div class="mypref">
          <label class="check"><input type="checkbox" data-act="spymore" ${ls.get('bmzk:spymore', false) ? 'checked' : ''}> 🕵️ Хочу чаще быть шпионом</label>
          <p class="muted small">Шанс примерно в 1,5–2 раза выше. Эту галочку видишь только ты — остальным ничего не показывается.</p>
        </div>
        ${host
          ? `<button class="primary wide" data-act="start" ${act.length < 3 ? 'disabled' : ''}>🕵️ Начать раунд</button>${act.length < 3 ? '<p class="muted small">Нужно хотя бы 3 игрока.</p>' : ''}`
          : `<p class="muted">Ждём, пока ${hp ? esc(hp.name) : 'хост'} 👑 начнёт раунд…</p>`}
      </section>`];
  }

  // Та же личная галочка, но во время раунда — компактной строкой. Действует со следующего раунда.
  function viewSpyPref() {
    if (isWatcher(me())) return null;
    const on = !!ls.get('bmzk:spymore', false);
    return ['spypref', `
      <div class="mypref-row">
        <label class="check"><input type="checkbox" data-act="spymore" ${on ? 'checked' : ''}> 🕵️ Хочу чаще быть шпионом</label>
        <span class="muted small">видишь только ты · со следующего раунда</span>
      </div>`];
  }

  function viewSpyRules() {
    return ['spyrules', `
      <section class="card">
        <details>
          <summary>Как играть в «Шпиона»</summary>
          <ol>
            <li>Всем, кроме шпиона, показывается одно и то же слово. Шпион видит только «🕵️ Ты шпион». Если сидите рядом, хост может включить «Прятать карточку».</li>
            <li>По кругу каждый называет одну ассоциацию к слову — так, чтобы свои поняли, что ты в теме, а шпион не догадался, что за слово.</li>
            <li>Шпион слова не знает: слушает ассоциации и старается не выдать себя.</li>
            <li>Догадался, кто шпион? Жми «✋ Готов голосовать». Когда готовых станет большинство, голосование начнётся само (хост может запустить и раньше). Выбывает тот, за кого больше голосов; при ничьей — ещё круг.</li>
            <li>Выбили не того — играем дальше. Шпионы побеждают, если их останется столько же, сколько остальных.</li>
            <li>Поймали последнего шпиона — у него последний шанс назвать слово. Угадал — победа за ним. Ещё шпион может в любой момент нажать «Я знаю слово!», но если ошибётся — проиграет.</li>
            <li>Очки: шпиону за победу +3, остальным за победу +1.</li>
            <li>🤯 Изредка (5%) бывает хаос-раунд: шпионы все, кроме одного, и никто не знает, что их много. Раунд решает первое голосование: выгнали того, кто знал слово, — шпионам по +1; выгнали шпиона — знавшему +3.</li>
          </ol>
        </details>
      </section>`];
  }

  function viewScores() {
    const hist = (store.score && store.score.hist) || {};
    if (!Object.keys(hist).length) return null;
    const pts = spyScores();
    const rows = Object.keys(pts).filter(pById).sort((a, b) => pts[b] - pts[a]);
    if (!rows.length) return null;
    return ['scores', `
      <section class="card">
        <div class="row between"><h2>🏅 Счёт</h2><span class="muted small">раундов: ${Object.keys(hist).length}</span></div>
        <div class="scores">${rows.map((id) => `<span class="score ${id === me() ? 'me' : ''}">${esc(nameOf(id))} <b>${pts[id]}</b></span>`).join('')}</div>
        ${amHost() && gstate().phase !== 'spy' ? askBtn({ act: 'sreset', cls: 'small ghost', label: 'Сбросить счёт', q: 'Обнулить счёт?', yes: 'Обнулить' }) : ''}
      </section>`];
  }

  // Карточка «нажми и держи». Обложка одинаковая у всех, чтобы по экрану соседа
  // нельзя было понять, шпион он или нет.
  function viewSpyCard() {
    const sp = spyRound();
    if (!inSpyRound(me(), sp)) {
      if (!isWatcher(me())) return ['spycard', '<section class="card"><p>Раунд уже идёт — ты в нём зритель. Сыграешь со следующего 🙂</p></section>'];
      const spiesTxt = sp.spies.map((id) => esc(nameOf(id))).join(' и ');
      return ['spycard-w' + sp.round, `
        <section class="card">
          <div class="opencard">
            <div class="sticky">${esc(sp.word)}</div>
            <div class="small">Тема: ${themeLine(sp)}</div>
            <div class="role-watch">🕵️ ${sp.spies.length > 1 ? 'Шпионы' : 'Шпион'}: <b>${spiesTxt}</b></div>
          </div>
          <p class="muted small">👀 Ты зритель — видишь всё. Не подсказывай 🤫</p>
        </section>`];
    }
    const spy = isSpy(me(), sp);
    const secret = spy
      ? `<div class="role-spy">🕵️ Ты шпион!</div><div class="small">${sp.hint && sp.theme ? `Тема: ${themeLine(sp)}` : 'Слова не знаешь — слушай ассоциации'}</div>`
      : `<div class="sticky">${esc(sp.word)}</div><div class="small">Тема: ${themeLine(sp)}</div>`;
    if (!sp.hide) return ['spycard-' + sp.round, `<section class="card"><div class="opencard">${secret}</div></section>`];
    return ['spycard-' + sp.round, `
      <section class="card reveal-card">
        <div class="reveal" data-hold>
          <div class="cover">👆 Нажми и держи,<br>чтобы посмотреть свою карточку</div>
          <div class="secret">${secret}</div>
        </div>
        <p class="muted small">Отпустишь — карточка закроется. Не показывай экран соседям.</p>
      </section>`];
  }

  // Под карточкой: кнопка досрочной догадки для шпиона / пометка «ты выбыл».
  function viewSpyMe() {
    const sp = spyRound();
    if (!inSpyRound(me(), sp) || sp.phase === 'over') return null;
    if (sp.out.includes(me())) {
      if (sp.phase === 'guess' && sp.caught === me()) return null;
      return ['spyme', '<p class="muted small" style="margin:-6px 4px 0">❌ Ты выбыл(а). Смотри дальше, но не подсказывай 🤫</p>'];
    }
    if (!isSpy(me(), sp) || sp.phase === 'guess') return null;
    if (ui.spyGuessing) {
      return ['spyme', `
        <section class="card">
          <h2>🎯 Какое слово?</h2>
          <div class="row">
            <input id="spyguess" class="grow" maxlength="60" autocomplete="off" placeholder="Твоя догадка" data-enter="sguessSend" style="flex:1 1 180px">
            <button class="primary" data-act="sguessSend">Это оно!</button>
            <button class="ghost" data-act="sguessCancel">Отмена</button>
          </div>
          <p class="muted small">Угадаешь — победа твоя. Ошибёшься — проиграешь. Обратно не отменить.</p>
        </section>`];
    }
    return ['spyme', `<div class="device-row">${askBtn({ act: 'sguess', cls: 'small', label: '🎯 Я знаю слово!', q: 'Назвать слово сейчас? Ошибёшься — проиграешь.', yes: 'Назвать' })}</div>`];
  }

  function voteSummary(votes) {
    return Object.keys(votes || {}).sort((a, b) => votes[b].length - votes[a].length)
      .map((id) => `${esc(nameOf(id))} ← ${votes[id].map((v) => esc(nameOf(v))).join(', ')}`).join(' · ');
  }

  function viewSpyStatus() {
    const sp = spyRound();
    const al = spyAlive(sp);
    const alive = al.includes(me());
    const host = amHost();

    if (sp.phase === 'over') {
      const spiesTxt = sp.spies.map((id) => `<b>${esc(nameOf(id))}</b>`).join(' и ');
      const many = sp.spies.length > 1;
      const g = sp.guess ? `«${esc(sp.guess)}»` : '';
      const who = sp.guesser ? esc(nameOf(sp.guesser)) : 'Шпион';
      let reason = {
        early: `${who} назвал(а) слово ${g} — в точку!`,
        wrongguess: `${who} рискнул(а) назвать слово ${g} — мимо.`,
        lastguess: `Шпиона вычислили, но он(а) угадал(а) слово: ${g}.`,
        caught: `Шпиона вычислили, а слово он(а) не угадал(а)${g ? `: ${g}` : ''}.`,
        outnumber: 'Шпионов осталось столько же, сколько остальных.',
        spyleft: 'Шпион вышел из игры.',
        'chaos-caught': `Выгнали единственного, кто знал слово, — это <b>${esc(nameOf(sp.lone))}</b>. Шпионам по +1!`,
        'chaos-survived': `Выгнали шпиона, а <b>${esc(nameOf(sp.lone))}</b> выстоял(а) и получает +3!`,
        'chaos-loneleft': `${esc(nameOf(sp.lone))} вышел(ла) из игры.`,
      }[sp.reason] || '';
      if (sp.chaos && sp.reason === 'early') reason += ' Только он(а) получает +3.';
      if (sp.chaos && sp.reason === 'wrongguess') reason += ` Победа: <b>${esc(nameOf(sp.lone))}</b> +3.`;
      const canGrant = host && sp.guess && (sp.reason === 'caught' || sp.reason === 'wrongguess');
      const guessed = sp.reason === 'early' || sp.reason === 'lastguess';
      const guessRes = sp.guess
        ? `<div class="guessres ${guessed ? 'ok' : 'bad'}">${guessed ? '✅' : '❌'} ${who} ${guessed ? 'угадал(а)' : 'не угадал(а)'}: «${esc(sp.guess)}»</div>`
        : '';
      return ['spystatus', `
        <section class="card banner ${sp.winner === 'spies' ? 'spywin' : 'civwin'}">
          ${sp.chaos
            ? `<h2>🤯 Это был хаос-раунд!</h2>
               <p class="chaos-reveal">Шпионами были все, кроме одного: <b>${esc(nameOf(sp.lone))}</b> — только он(а) знал(а) слово.</p>`
            : `<h2>${sp.winner === 'spies' ? `🕵️ ${many ? 'Победили шпионы' : 'Победил шпион'}!` : `🎉 ${many ? 'Шпионов поймали' : 'Шпиона поймали'}!`}</h2>`}
          ${guessRes}
          <p>Слово: <b>${esc(sp.word)}</b> <span class="small">(${themeLine(sp)})</span></p>
          ${sp.chaos ? '' : `<p>${many ? 'Шпионы' : 'Шпион'}: ${spiesTxt}</p>`}
          <p class="small">${reason}</p>
          ${sp.last && sp.last.votes ? `<p class="small">Голоса: ${voteSummary(sp.last.votes)}</p>` : ''}
          ${canGrant ? askBtn({ act: 'sgrant', cls: 'small', label: `Засчитать ${g} — это и есть слово`, q: 'Засчитать шпиону угаданное слово?', yes: 'Засчитать' }) : ''}
          ${host
            ? `<div class="row">${spyCfg().theme === 'custom' ? '' : '<button class="primary" data-act="sagain">🕵️ Ещё раунд</button>'}<button data-act="lobby">В лобби</button></div>`
            : '<p class="small">Хост скоро начнёт новый раунд.</p>'}
        </section>`];
    }

    if (sp.phase === 'guess') {
      const cn = esc(nameOf(sp.caught));
      if (sp.caught === me()) {
        return ['spystatus', `
          <section class="card turncard mine">
            <div class="who">🎯 Тебя вычислили!</div>
            <p class="hint">Последний шанс: назови слово. Угадаешь — победа твоя.</p>
            <input id="spyguess" maxlength="60" autocomplete="off" placeholder="Какое слово?" data-enter="sguessSend">
            <button class="pass" data-act="sguessSend">Ответить</button>
          </section>`];
      }
      return ['spystatus', `
        <section class="card turncard">
          <div class="who">🎯 <b>${cn}</b> — шпион!</div>
          <p class="small">У шпиона последний шанс угадать слово… Ждём ответа.</p>
          ${sp.last && sp.last.votes ? `<p class="muted small">Голоса: ${voteSummary(sp.last.votes)}</p>` : ''}
        </section>`];
    }

    let last = '';
    if (sp.last) {
      const L = sp.last;
      const msg = L.tie ? '🤝 Ничья в голосовании — ещё круг ассоциаций и голосуем снова.'
        : L.spy ? `🎯 <b>${esc(nameOf(L.pid))}</b> — шпион! Но шпионов было двое — ищем второго.`
          : `😬 Выбыл(а) <b>${esc(nameOf(L.pid))}</b> — и это был не шпион. Играем дальше!`;
      last = `<section class="card lastres"><p>${msg}</p><p class="muted small">Голоса: ${voteSummary(L.votes)}</p></section>`;
    }

    if (sp.phase === 'vote') {
      const mine = spyVote(me(), sp);
      const voted = al.filter((id) => spyVote(id, sp));
      return ['spystatus', `${last}
        <section class="card turncard ${alive && !mine ? 'mine' : ''}">
          <div class="who">🗳️ Голосование: кто шпион?</div>
          ${alive
            ? `<p class="hint">${mine ? `Твой голос: <b>${esc(nameOf(mine))}</b>. Можно передумать, пока голосуют остальные.` : 'Выбери, кого выгоняем.'}</p>
               <div class="votes">${al.filter((id) => id !== me()).map((id) => `<button class="vote ${mine === id ? 'on' : ''}" data-act="vote" data-pid="${id}">${esc(nameOf(id))}</button>`).join('')}</div>`
            : '<p class="hint">Ты в этом голосовании не участвуешь.</p>'}
          <p class="small">Проголосовали ${voted.length} из ${al.length}${voted.length ? `: ${voted.map((id) => esc(nameOf(id))).join(', ')}` : ''}</p>
          ${host ? `<div class="row">
            <button class="small" data-act="stally" ${voted.length ? '' : 'disabled'}>Подсчитать сейчас</button>
            <button class="small ghost" data-act="sunvote">Отменить голосование</button></div>` : ''}
        </section>`];
    }

    // talk
    const t = spyTurn();
    const tp = t && t.pid && pById(t.pid);
    const c = (t && t.c) || 1;
    let turn;
    if (tp && t.pid === me()) {
      const nx = spyNextTurn(sp, t.pid).pid;
      turn = `
        <section class="card turncard mine">
          <div class="who">🎤 Твой ход! <span class="hint">· круг ${c}</span></div>
          <p class="hint">Скажи одну ассоциацию к слову — вслух или впиши сюда.</p>
          <input id="assoc" maxlength="40" autocomplete="off" placeholder="Ассоциация (можно не писать)" data-enter="spass" data-pid="${t.pid}">
          <button class="pass" data-act="spass" data-pid="${t.pid}">Готово${nx && nx !== me() ? ` → ${esc(nameOf(nx))}` : ''}</button>
        </section>`;
    } else {
      turn = `
        <section class="card turncard">
          <div class="who">${tp ? `🎤 Говорит: <b>${esc(tp.name)}</b>` : '🎤 Очередь не назначена'} <span class="muted small">· круг ${c}</span></div>
          ${host ? `<button class="pass-host" data-act="spass" data-pid="${tp ? t.pid : ''}">${tp ? `Передать ход за ${esc(tp.name)} →` : 'Назначить ход'}</button>` : ''}
        </section>`;
    }
    const { ready, need } = spyReadyInfo(sp);
    const iReady = ready.includes(me());
    const readyCard = `
      <section class="card readycard">
        <div class="row between">
          <span>✋ Готовы голосовать: <b>${ready.length}</b> из ${al.length} <span class="muted small">(нужно ${need})</span></span>
          ${alive ? `<button class="${iReady ? 'ready-on' : 'primary'}" data-act="sready">${iReady ? '✓ Я готов(а) · отменить' : '✋ Готов(а) голосовать'}</button>` : ''}
        </div>
        ${ready.length ? `<p class="muted small">${ready.map((id) => esc(nameOf(id))).join(', ')}</p>` : '<p class="muted small">Догадался, кто шпион? Жми — когда готовых станет большинство, голосование начнётся само.</p>'}
        ${host ? askBtn({ act: 'svote', cls: 'small ghost', label: '🗳️ Начать голосование сейчас (хост)', q: 'Начать голосование, не дожидаясь большинства?', yes: 'Голосуем' }) : ''}
      </section>`;
    return ['spystatus', `${last}${turn}${readyCard}`];
  }

  function viewSpyBoard() {
    const sp = spyRound();
    const t = spyTurn();
    const over = sp.phase === 'over';
    const cards = sp.order.filter(pById).map((id) => {
      const p = pById(id);
      const out = sp.out.includes(id);
      const isMe = id === me();
      const talking = sp.phase === 'talk' && t && t.pid === id;
      let badges = '';
      if (out || over) badges += sp.spies.includes(id) ? '<span class="badge spy">🕵️ шпион</span>' : (out ? '<span class="badge">❌ не шпион</span>' : '');
      if (sp.phase === 'vote' && !out && spyVote(id, sp)) badges += '<span class="badge">✓ голос</span>';
      if (sp.phase === 'talk' && !out && spyReady(id, sp)) badges += '<span class="badge">✋ готов(а)</span>';
      const list = assocs(id);
      let as = list.length ? list.map((a) => `<span class="assoc" title="круг ${a.c}${a.ed ? ' · исправлено' : ''}">${esc(a.t)}</span>`).join('') : '<span class="muted small">—</span>';
      const editing = isMe && ui.assocEdit === sp.round && spyCanEdit(sp);
      if (isMe && !editing && spyCanEdit(sp)) as += '<button class="small ghost aedit" data-act="aedit" title="Исправить последнюю ассоциацию">✏️</button>';
      const editRow = editing ? `
          <div class="row aedit-row">
            <input id="assocedit" maxlength="40" autocomplete="off" placeholder="Исправленная ассоциация" data-enter="aeditSave">
            <button class="small primary" data-act="aeditSave">Сохранить</button>
            <button class="small ghost" data-act="aeditCancel" title="Отмена">✕</button>
          </div>` : '';
      return `
        <div class="pcard spycard ${isMe ? 'me' : ''} ${talking ? 'turn' : ''} ${out ? 'out' : ''} ${infinite(id) ? 'inf' : ''}" data-pid="${id}">
          <div class="head"><span class="dot ${dotClass(p)}" title="${dotTitle(p)}"></span>${ava(id)}<span class="nm">${esc(p.name)}</span>${isMe ? '<span class="muted small">(ты)</span>' : ''}${talking ? ' 🎤' : ''}</div>
          <div class="assocs">${as}</div>${editRow}
          ${badges ? `<div class="acts">${badges}</div>` : ''}
        </div>`;
    }).join('');
    const watchers = players().filter((p) => !sp.order.includes(p.id));
    return ['spyboard', `
      <div class="board">${cards}</div>
      ${watchers.length ? `<p class="muted small" style="margin:8px 4px 0">👀 Зрители: ${watchers.map((p) => esc(p.name)).join(', ')}</p>` : ''}`];
  }

  function viewSpyHost() {
    if (!amHost() || spyRound().phase === 'over') return null;
    return ['hostctl', `
      <section class="card">
        <div class="row between">
          <span class="muted small">Ты хост 👑 · раунд ${gstate().round}</span>
          <button class="small" data-act="lobby">Закончить раунд → лобби</button>
        </div>
      </section>`];
  }

  function regions() {
    if (ui.screen !== 'room' || !conn || !conn.joined || !session) return viewStart();
    const st = gstate();
    const out = [viewHeader()];
    if (st.phase === 'game') out.push(viewTask(), viewProgress(), viewTurn(), viewBoard(), viewNotes(), viewHostControls());
    else if (st.phase === 'spy' && spyRound()) out.push(viewSpyCard(), viewSpyMe(), viewSpyStatus(), viewSpyBoard(), viewScores(), viewSpyPref(), viewSpyHost());
    else if (gameOf() === 'spy') out.push(viewPlayers(), viewGamePick(), viewSpySetup(), viewScores(), viewSpyRules());
    else out.push(viewPlayers(), viewGamePick(), viewMode(), viewRules());
    out.push(['device', `<div class="device-row">
      ${gojoKey() ? `<button class="small ghost ${infinite(me()) ? 'gojo-on' : ''}" data-act="gojo">${infinite(me()) ? '∞ Бесконечность: вкл' : '∞ Бесконечность: выкл'}</button>` : ''}
      <button class="small ghost ${isWatcher(me()) ? 'watch-on' : ''}" data-act="watch">${isWatcher(me()) ? '🎮 Вернуться в игру' : '👀 Стать зрителем'}</button>
      <button class="small ghost" data-act="device">📱 Продолжить на другом устройстве</button></div>`]);
    return out.filter(Boolean);
  }

  // Новая ассоциация — крупно на пару секунд у всех, чтобы не искать её глазами.
  // Старые (пришли при входе/переподключении) не показываем: смотрим на время записи.
  const flashSeen = new Set();
  const flashQueue = [];
  let flashTimer = 0;
  const $flash = document.createElement('div');
  $flash.id = 'flash';
  $flash.setAttribute('aria-live', 'polite');
  document.body.append($flash);
  $flash.addEventListener('click', () => flashNext());
  function spyFlashCheck() {
    const sp = gstate().phase === 'spy' && spyRound();
    if (!sp) return;
    for (const id of sp.order) {
      const list = assocs(id);
      const a = list[list.length - 1];
      const key = sp.round + ':' + id + ':' + list.length + ':' + ((a && a.ed) || 0);
      if (!list.length || flashSeen.has(key)) continue;
      flashSeen.add(key);
      const at = a.ed || a.at;
      if (at && Math.abs(Date.now() - at) < 15000) flashQueue.push({ name: nameOf(id), text: a.t, mine: id === me(), ed: !!a.ed });
    }
    if (flashQueue.length && !flashTimer) flashNext();
  }
  function flashNext() {
    clearTimeout(flashTimer); flashTimer = 0;
    const f = flashQueue.shift();
    if (!f) { $flash.classList.remove('show'); return; }
    $flash.innerHTML = `<div class="who">${f.ed ? '✏️' : '💬'} ${esc(f.mine ? 'Ты' : f.name)}${f.ed ? ' исправил(а)' : ''}</div><div class="what">${esc(f.text)}</div>`;
    $flash.classList.add('show');
    flashTimer = setTimeout(flashNext, flashQueue.length ? 2000 : 3500);
  }

  // Перерисовываем только изменившиеся блоки, чтобы не сбивать ввод.
  let renderQueued = false;
  function scheduleRender() {
    if (renderQueued) return;
    renderQueued = true;
    // microtask, а не rAF/setTimeout: те спят или тормозятся в фоновых вкладках.
    queueMicrotask(() => {
      renderQueued = false;
      try { spyTick(); } catch (e) { console.error(e); }
      try { spyFlashCheck(); } catch (e) { console.error(e); }
      try { syncSpyPref(); } catch (e) { console.error(e); }
      try { syncShield(); } catch (e) { console.error(e); }
      try { syncGojo(); } catch (e) { console.error(e); }
      render();
    });
  }
  function render() {
    const active = document.activeElement;
    const aid = active && active.id && $app.contains(active) ? active.id : null;
    let selS = null, selE = null;
    try { selS = active.selectionStart; selE = active.selectionEnd; } catch {}

    const existing = new Map([...$app.children].map((el) => [el.dataset.key, el]));
    const keep = new Set();
    let prev = null;
    for (const [key, html] of regions()) {
      keep.add(key);
      let el = existing.get(key);
      if (!el) { el = document.createElement('div'); el.dataset.key = key; }
      if (el._html !== html) { el.innerHTML = html; el._html = html; }
      const ref = prev ? prev.nextSibling : $app.firstChild;
      if (el !== ref) $app.insertBefore(el, ref);
      prev = el;
    }
    for (const [key, el] of existing) if (!keep.has(key)) el.remove();

    // Значения полей держим в drafts, а не в HTML.
    $app.querySelectorAll('input[id], textarea[id]').forEach((el) => {
      if (el._init) return;
      el._init = true;
      if (el.id === 'notes') el.value = ls.get(notesKey(), '');
      else el.value = drafts[el.id] ?? el.dataset.default ?? '';
    });
    tickThink();
    if (aid) {
      const n = document.getElementById(aid);
      if (n && n !== active) {
        n.focus({ preventScroll: true });
        try { if (selS != null) n.setSelectionRange(selS, selE); } catch {}
      }
    }
  }

  // ---------- events ----------
  $app.addEventListener('click', (e) => {
    const el = e.target.closest('[data-act]');
    if (!el || el.disabled || !$app.contains(el)) return;
    keepAwake();
    const fn = actions[el.dataset.act];
    if (!fn) return;
    if (el.dataset.ask) {
      const now = Date.now();
      ui.ask = { key: askKey(el.dataset.act, el.dataset.pid), at: now, until: now + ASK_MS };
      render();
      setTimeout(() => { if (ui.ask && Date.now() >= ui.ask.until) { ui.ask = null; render(); } }, ASK_MS + 50);
      return;
    }
    if (el.dataset.sure) {
      // «Да» появляется на месте кнопки — случайный двойной тап не должен его нажать.
      if (!ui.ask || Date.now() - ui.ask.at < 400) return;
      ui.ask = null;
    }
    fn(el);
  });
  // «Нажми и держи»: карточка шпиона открыта, только пока палец на ней.
  $app.addEventListener('pointerdown', (e) => {
    const h = e.target.closest('[data-hold]');
    if (!h) return;
    e.preventDefault();
    h.classList.add('show');
    try { h.setPointerCapture(e.pointerId); } catch {}
  });
  const holdOff = () => document.querySelectorAll('[data-hold].show').forEach((h) => h.classList.remove('show'));
  ['pointerup', 'pointercancel', 'blur'].forEach((ev) => window.addEventListener(ev, holdOff));
  document.addEventListener('visibilitychange', holdOff);
  $app.addEventListener('contextmenu', (e) => { if (e.target.closest('[data-hold]')) e.preventDefault(); });

  $app.addEventListener('input', (e) => {
    const el = e.target;
    if (!el.id) return;
    if (el.id === 'notes') ls.set(notesKey(), el.value);
    else drafts[el.id] = el.value;
  });
  $app.addEventListener('keydown', (e) => {
    if (e.key !== 'Enter' || e.isComposing) return;
    const el = e.target;
    if (el.tagName !== 'INPUT' || !el.dataset.enter) return;
    e.preventDefault();
    const fn = actions[el.dataset.enter];
    if (fn) fn(el);
  });
  function onResume() {
    if (document.visibilityState !== 'visible') return;
    checkLinks(true);
    publishPresence();
    keepAwake();
    scheduleRender();
  }
  document.addEventListener('visibilitychange', onResume);
  window.addEventListener('pageshow', onResume);
  window.addEventListener('focus', onResume);
  window.addEventListener('online', onResume);
  document.addEventListener('resume', onResume); // Chrome Android: вкладку разморозили
  window.addEventListener('hashchange', () => {
    if (readTransfer()) {
      closeConn(); ui.claim = null; ui.screen = 'start';
      applyTransfer();
      enterRoom('rejoin', session.code, session.pass, session.name);
      return;
    }
    if (ui.screen === 'start') { const c = hashCode(); if (c) { ui.tab = 'join'; drafts.code = c; const el = document.getElementById('code'); if (el) el.value = c; render(); } }
  });

  // ---------- boot ----------
  if (typeof mqtt === 'undefined') {
    $app.innerHTML = '<div class="card"><p class="err">Не загрузилась библиотека связи. Обнови страницу.</p></div>';
    return;
  }
  applyTransfer();
  const hc = hashCode();
  if (session && session.code && session.pass && !session.stale && (!hc || hc === session.code)) {
    enterRoom('rejoin', session.code, session.pass, session.name);
  } else {
    if (hc) ui.tab = 'join';
    if (session && session.stale) { ui.tab = 'join'; drafts.code = hc || session.code; drafts.pass = session.pass; drafts.name = session.name; }
    render();
  }
})();
