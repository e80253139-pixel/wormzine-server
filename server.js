// Servidor Wormzine.io - BR / EUA / FR  (v2)
// 1 servidor = 1 região = 1 partida = 1 mapa. Pra ter 3 regiões, sobe esse mesmo
// código 3 vezes mudando só a variável REGION (BR, US ou FR) no Render/Fly.io.
//
// PROTOCOLO (igual ao que o index.html usa):
//   cliente -> servidor
//     { type:'join',  name, skin:{seq,block,frame,size,space,glow,shadow,anim,glowColor} }
//     { type:'state', x, y, angle, score, boost, alive, segs:[x0,y0,x1,y1,...], gp }
//     { type:'kill_claim', killerId, victimId }
//     { type:'dead' }                      (morri / saí da partida)
//     { type:'eat', f:[ids], m:[ids], p:[ids] }   (comi doces / massa / poções)
//     { type:'massa', list:[[x,y,ki,sz,ph,v,glow],...] }  (morri: essa é a massa que soltei)
//   servidor -> cliente
//     { type:'welcome', id, region }
//     { type:'snapshot', t, n, lb?, players:[{id,x,y,a,sc,b,sg?,gp?,m?}] }
//     { type:'death', id, killer }         (alguém morreu)
//     { type:'killed_by', id, name }       (VOCÊ morreu)
//     { type:'init', seed, eaten, moved, pot, massa }  (comida atual, ao entrar na partida)
//     { type:'ev', fe, fr, pe, pr, me }    (comida comida / voltou, poções, massa comida)
//     { type:'ma', list }                  (massa nova de uma cobra que morreu)
//     { type:'fs', ids }                   (esses doces NÃO foram comidos: desfaz)
//
// O servidor guarda o estado de cada jogador, valida tudo que vem do cliente
// (nada de NaN, teleporte absurdo, mensagem gigante) e só manda pra cada jogador
// quem está perto dele (senão 30 jogadores x 200 gomos x 20/s derruba a banda).

const http = require('http');
const WebSocket = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const REGION = process.env.REGION || 'BR'; // BR, US ou FR
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map((s) => s.trim()).filter(Boolean);

const MAP = 31200;                 // mapa 31200 x 31200
const TICK_HZ = 20;                // snapshots por segundo
const LB_EVERY_MS = 500;           // ranking Top 10 a cada 500ms
const VIEW_RANGE = 9000;           // distância (em px do mapa) que cada jogador enxerga
const MAX_PLAYERS = 80;            // jogadores jogando ao mesmo tempo
const MAX_CONN_PER_IP = 8;         // conexões por IP
const MAX_PAYLOAD = 64 * 1024;     // 64KB por mensagem (o padrão do ws é 100MB!). A maior mensagem legítima é a massa de uma cobra morta (~35KB).
const MAX_MSGS_PER_SEC = 120;      // acima disso = flood, derruba
const MAX_SEG_NUMS = 900;          // até 450 pontos (x,y) do corpo
const HEARTBEAT_MS = 15000;        // ping/pong pra achar conexão morta
const SILENCE_KILL_MS = 30000;     // jogador que não manda nada por 30s é removido
const KILL_MAX_DIST = 900;         // distância máxima cabeça-do-matador -> corpo-da-vítima
const SPAWN_GRACE_MS = 1000;       // ninguém morre por kill_claim no 1º segundo

/** id -> player */
const players = new Map();
const ipCount = new Map();
let nextId = 1;
let lastLb = null;
let lastLbAt = 0;

// ---------- helpers de validação ----------
function num(v, min, max, fallback) {
  v = Number(v);
  if (!Number.isFinite(v)) return fallback;
  return v < min ? min : v > max ? max : v;
}

function cleanName(v) {
  // tira caractere de controle, corta em 14, nunca devolve vazio
  const s = String(v == null ? '' : v).replace(/[\u0000-\u001f\u007f<>]/g, '').trim().slice(0, 14);
  return s || 'Jogador';
}

function cleanSkin(o) {
  const out = { seq: [0], block: 3, frame: 1, size: 85, space: 20, glow: 60, shadow: 20, anim: false, glowColor: null };
  if (!o || typeof o !== 'object') return out;
  if (Array.isArray(o.seq)) {
    const q = o.seq.filter((i) => Number.isInteger(i) && i >= 0 && i < 1000).slice(0, 40);
    if (q.length) out.seq = q;
  }
  out.block = num(o.block, 1, 20, out.block);
  out.frame = num(o.frame, 1, 10, out.frame);
  out.size = num(o.size, 60, 160, out.size);
  out.space = num(o.space, 8, 80, out.space);
  out.glow = num(o.glow, 0, 100, out.glow);
  out.shadow = num(o.shadow, 0, 80, out.shadow);
  out.anim = o.anim === true;
  if (typeof o.glowColor === 'string' && /^#[0-9a-f]{6}$/i.test(o.glowColor)) out.glowColor = o.glowColor;
  return out;
}

function cleanSegs(arr) {
  if (!Array.isArray(arr) || arr.length < 2) return null;
  const n = Math.min(arr.length - (arr.length % 2), MAX_SEG_NUMS);
  const out = new Array(n);
  let x0 = Infinity, x1 = -Infinity, y0 = Infinity, y1 = -Infinity;
  for (let i = 0; i < n; i += 2) {
    const x = num(arr[i], -2000, MAP + 2000, NaN);
    const y = num(arr[i + 1], -2000, MAP + 2000, NaN);
    if (Number.isNaN(x) || Number.isNaN(y)) return null; // lixo: ignora o corpo todo
    out[i] = Math.round(x);
    out[i + 1] = Math.round(y);
    if (x < x0) x0 = x; if (x > x1) x1 = x;
    if (y < y0) y0 = y; if (y > y1) y1 = y;
  }
  return { segs: out, bb: { x0, x1, y0, y1 } };
}

function send(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) {
    try { ws.send(typeof obj === 'string' ? obj : JSON.stringify(obj)); } catch (e) { /* socket morrendo */ }
  }
}

function broadcast(obj, exceptId) {
  const str = JSON.stringify(obj);
  for (const p of players.values()) if (p.joined && p.id !== exceptId) send(p.ws, str);
}


// ---------- COMIDA (autoridade do servidor: todo mundo vê a MESMA comida) ----------
// Comida do mapa: o servidor sorteia uma SEMENTE e o cliente gera exatamente o mesmo mapa com ela
// (mesma função genFoods nos dois lados). Só o que muda depois viaja pela rede: quem foi comido, quem voltou
// em outro lugar, poções e a massa que as cobras mortas soltam.
const FK_N = 28;            // quantidade de desenhos de doce na folha (24 + 4)
const FOOD_SINGLES = 5400, FOOD_GROUPS = 200, FOOD_PER_GROUP = 18;
const FOOD_WR = 15500, FOOD_CX = MAP / 2;
const FOOD_RESPAWN_MS = 15000, POTION_RESPAWN_MS = 17000;
const POTION_COUNT = 88;
const MASSA_CAP = 8000;     // massa no chão ao mesmo tempo (a mais velha some)
const EAT_SLACK = 450;      // folga de distância (lag + poção ímã que puxa o doce)

function mulberry32(a) {
  return function () {
    a |= 0; a = (a + 0x6D2B79F5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
// >>> ESTA FUNÇÃO TEM QUE SER IGUAL À genFoodsOnline DO index.html <<<
function genFoods(seed) {
  const r = mulberry32(seed), out = [];
  const q1 = (v) => Math.round(v * 10) / 10;
  function rp() { const a = r() * 6.2832, rr = Math.sqrt(r()) * (FOOD_WR - 300); return [FOOD_CX + Math.cos(a) * rr, FOOD_CX + Math.sin(a) * rr]; }
  for (let i = 0; i < FOOD_SINGLES; i++) {
    const q = rp();
    out.push([q1(q[0]), q1(q[1]), Math.floor(r() * FK_N), Math.round((38 + r() * 12) * 10) / 10, Math.round(r() * 628) / 100]);
  }
  for (let g = 0; g < FOOD_GROUPS; g++) {
    const c = rp();
    for (let j = 0; j < FOOD_PER_GROUP; j++) {
      const pa = r() * 6.2832, pr = Math.sqrt(r()) * 260;
      out.push([q1(c[0] + Math.cos(pa) * pr), q1(c[1] + Math.sin(pa) * pr), Math.floor(r() * FK_N), Math.round((38 + r() * 12) * 10) / 10, Math.round(r() * 628) / 100]);
    }
  }
  return out;
}
function randPos() { const a = Math.random() * 6.2832, rr = Math.sqrt(Math.random()) * (FOOD_WR - 300); return [FOOD_CX + Math.cos(a) * rr, FOOD_CX + Math.sin(a) * rr]; }
function newFoodAt() { const q = randPos(); return { x: Math.round(q[0] * 10) / 10, y: Math.round(q[1] * 10) / 10, ki: Math.floor(Math.random() * FK_N), sz: Math.round((38 + Math.random() * 12) * 10) / 10, ph: Math.round(Math.random() * 628) / 100 }; }

const FOOD_SEED = (Math.random() * 2147483647) | 0;
const foodState = genFoods(FOOD_SEED).map((f) => ({ x: f[0], y: f[1], ki: f[2], sz: f[3], ph: f[4], alive: true, moved: false }));
const foodQ = []; let foodQHead = 0;      // fila de respawn (FIFO, tempo constante)

function pickPotionType() {
  let r = Math.random() * 410;
  if (r < 80) return 'speed'; r -= 80;
  if (r < 80) return 'x2'; r -= 80;
  if (r < 60) return 'curve'; r -= 60;
  if (r < 52) return 'points'; r -= 52;
  if (r < 48) return 'magnet'; r -= 48;
  if (r < 50) return 'x5';
  return 'x10';
}
function newPotion() {
  const q = randPos(), type = pickPotionType();
  const vis = type === 'magnet' ? (Math.random() < 0.5 ? 'magnetPurple' : 'magnetTube') : type;
  return { x: Math.round(q[0]), y: Math.round(q[1]), type, vis, ph: Math.round(Math.random() * 628) / 100, alive: true };
}
const potionState = [];
for (let i = 0; i < POTION_COUNT; i++) potionState.push(newPotion());
const potionQ = [];

const massa = new Map();  // mid -> { x, y, ki, sz, ph, v, g }
let nextMid = 1;

// eventos acumulados no tick e mandados em lote pra todo mundo
let ev = { fe: [], fr: [], pe: [], pr: [], me: [] };
function evEmpty() { return !(ev.fe.length || ev.fr.length || ev.pe.length || ev.pr.length || ev.me.length); }

function playerRadius(p) {
  const grow = Math.min(1, Math.pow((p.score || 0) / 1000000, 0.6));
  return (15.6 + (170 - 15.6) * grow) * (p.skin.size || 85) / 85 * 0.85;
}

function buildInit() {
  const eaten = [], moved = [];
  for (let i = 0; i < foodState.length; i++) {
    const f = foodState[i];
    if (!f.alive) eaten.push(i);
    else if (f.moved) moved.push([i, f.x, f.y, f.ki, f.sz, f.ph]);
  }
  const pot = potionState.map((q) => [q.x, q.y, q.type, q.vis, q.ph, q.alive ? 1 : 0]);
  const ms = [];
  for (const [mid, m] of massa) ms.push([mid, m.x, m.y, m.ki, m.sz, m.ph, m.v, m.g]);
  return { type: 'init', seed: FOOD_SEED, n: foodState.length, eaten, moved, pot, massa: ms };
}

function onEat(p, msg) {
  if (!p.joined || !p.alive) return;
  const R = playerRadius(p) + EAT_SLACK;
  const near = (x, y, extra) => Math.abs(p.x - x) <= R + extra && Math.abs(p.y - y) <= R + extra && Math.hypot(p.x - x, p.y - y) <= R + extra;
  const now = Date.now();
  const restore = [];
  if (Array.isArray(msg.f)) {
    for (const raw of msg.f.slice(0, 300)) {
      const id = raw | 0, f = foodState[id];
      if (!f || !f.alive) continue;                       // já comida por outro: ele recebe o evento
      if (!near(f.x, f.y, 30)) { restore.push(id); continue; } // longe demais: desfaz no cliente dele
      f.alive = false; foodQ.push({ id, at: now + FOOD_RESPAWN_MS }); ev.fe.push(id);
    }
  }
  if (Array.isArray(msg.m)) {
    for (const raw of msg.m.slice(0, 300)) {
      const id = raw | 0, m = massa.get(id);
      if (!m) continue;
      if (!near(m.x, m.y, 30)) continue;
      massa.delete(id); ev.me.push(id);
    }
  }
  if (Array.isArray(msg.p)) {
    for (const raw of msg.p.slice(0, 20)) {
      const id = raw | 0, q = potionState[id];
      if (!q || !q.alive) continue;
      if (!near(q.x, q.y, 40)) continue;
      q.alive = false; potionQ.push({ id, at: now + POTION_RESPAWN_MS }); ev.pe.push(id);
    }
  }
  if (restore.length) send(p.ws, { type: 'fs', ids: restore });
}

// cobra morta -> o cliente dela manda a massa; o servidor valida, dá id e manda pra TODOS (inclusive ela)
function onMassa(p, msg) {
  if (!p.joined || !p.massaOK || !Array.isArray(msg.list)) return;
  p.massaOK = false; // uma vez por morte
  if (p.alive) killPlayer(p, null);
  const list = msg.list.slice(0, 1200);
  const maxSum = (p.score || 0) * 1.1 + 1000;
  const bb = p.bb ? { x0: p.bb.x0 - 1500, x1: p.bb.x1 + 1500, y0: p.bb.y0 - 1500, y1: p.bb.y1 + 1500 } : { x0: p.x - 5000, x1: p.x + 5000, y0: p.y - 5000, y1: p.y + 5000 };
  let sum = 0;
  const out = [];
  for (const a of list) {
    if (!Array.isArray(a) || a.length < 7) continue;
    const x = num(a[0], -2000, MAP + 2000, NaN), y = num(a[1], -2000, MAP + 2000, NaN);
    if (Number.isNaN(x) || Number.isNaN(y)) continue;
    if (x < bb.x0 || x > bb.x1 || y < bb.y0 || y > bb.y1) continue;
    const v = num(a[5], 0, 1e18, 0);
    if (sum + v > maxSum) continue;
    sum += v;
    const m = { x: Math.round(x * 10) / 10, y: Math.round(y * 10) / 10, ki: Math.floor(num(a[2], 0, FK_N - 1, 0)), sz: Math.round(num(a[3], 20, 80, 44)), ph: Math.round(num(a[4], 0, 7, 0) * 100) / 100, v: Math.floor(v), g: a[6] ? 1 : 0 };
    const mid = nextMid++;
    massa.set(mid, m);
    out.push([mid, m.x, m.y, m.ki, m.sz, m.ph, m.v, m.g]);
  }
  while (massa.size > MASSA_CAP) { const first = massa.keys().next().value; massa.delete(first); ev.me.push(first); }
  if (out.length) broadcast({ type: 'ma', list: out });
}

function tickFood(now) {
  while (foodQHead < foodQ.length && foodQ[foodQHead].at <= now) {
    const id = foodQ[foodQHead++].id, f = foodState[id], n = newFoodAt();
    f.x = n.x; f.y = n.y; f.ki = n.ki; f.sz = n.sz; f.ph = n.ph; f.alive = true; f.moved = true;
    ev.fr.push([id, f.x, f.y, f.ki, f.sz, f.ph]);
  }
  if (foodQHead > 2000) { foodQ.splice(0, foodQHead); foodQHead = 0; }
  while (potionQ.length && potionQ[0].at <= now) {
    const id = potionQ.shift().id, q = newPotion();
    potionState[id] = q;
    ev.pr.push([id, q.x, q.y, q.type, q.vis, q.ph]);
  }
}
function flushEvents() {
  if (evEmpty()) return;
  const m = { type: 'ev' };
  if (ev.fe.length) m.fe = ev.fe; if (ev.fr.length) m.fr = ev.fr;
  if (ev.pe.length) m.pe = ev.pe; if (ev.pr.length) m.pr = ev.pr;
  if (ev.me.length) m.me = ev.me;
  ev = { fe: [], fr: [], pe: [], pr: [], me: [] };
  broadcast(m);
}

// ---------- HTTP (ping / health) ----------
const server = http.createServer((req, res) => {
  const url = (req.url || '').split('?')[0];
  const cors = { 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' };
  if (url === '/ping') {
    res.writeHead(200, Object.assign({ 'Content-Type': 'text/plain' }, cors));
    res.end('ok');
    return;
  }
  if (url === '/health') {
    let playing = 0;
    for (const p of players.values()) if (p.joined && p.alive) playing++;
    res.writeHead(200, Object.assign({ 'Content-Type': 'application/json' }, cors));
    res.end(JSON.stringify({ region: REGION, connected: players.size, playing }));
    return;
  }
  res.writeHead(200, Object.assign({ 'Content-Type': 'text/plain' }, cors));
  res.end('Wormzine server ' + REGION + ' online');
});

const wss = new WebSocket.Server({
  server,
  maxPayload: MAX_PAYLOAD,
  perMessageDeflate: false, // deflate come CPU no plano grátis
  verifyClient: (info, done) => {
    if (ALLOWED_ORIGINS.length && info.origin && !ALLOWED_ORIGINS.includes(info.origin)) return done(false, 403, 'origin');
    const ip = clientIp(info.req);
    if ((ipCount.get(ip) || 0) >= MAX_CONN_PER_IP) return done(false, 429, 'too many');
    done(true);
  },
});

function clientIp(req) {
  const xf = req.headers['x-forwarded-for'];
  if (xf) return String(xf).split(',')[0].trim();
  return (req.socket && req.socket.remoteAddress) || 'unknown';
}

wss.on('error', (e) => console.error('wss error:', e && e.message));

// ---------- conexões ----------
wss.on('connection', (ws, req) => {
  const ip = clientIp(req);
  ipCount.set(ip, (ipCount.get(ip) || 0) + 1);

  const id = 'p' + nextId++;
  const now = Date.now();
  const p = {
    id, ws, ip,
    joined: false,   // só vira jogador depois do 'join' (o teste de ping não cria jogador fantasma)
    alive: false,
    name: 'Jogador',
    skin: cleanSkin(null),
    metaVer: 0,
    x: MAP / 2, y: MAP / 2, angle: 0, score: 0, boost: false,
    segs: [], gp: 0, segVer: 0, bb: null,
    kills: 0,
    spawnAt: 0, lastJoinAt: 0, lastMsgAt: now,
    isAlive: true,   // heartbeat
    bucket: MAX_MSGS_PER_SEC, bucketAt: now,
    known: new Map(),   // id -> metaVer que esse jogador já recebeu
    segSent: new Map(), // id -> segVer que esse jogador já recebeu
  };
  players.set(id, p);

  send(ws, { type: 'welcome', id, region: REGION });

  ws.on('pong', () => { p.isAlive = true; });
  ws.on('error', (e) => { console.error('ws error', id, e && e.message); try { ws.terminate(); } catch (_) {} });

  ws.on('message', (data, isBinary) => {
    if (isBinary) return;
    const t = Date.now();
    // limite de mensagens por segundo (token bucket)
    p.bucket = Math.min(MAX_MSGS_PER_SEC, p.bucket + ((t - p.bucketAt) / 1000) * MAX_MSGS_PER_SEC);
    p.bucketAt = t;
    if (--p.bucket < 0) { try { ws.close(1008, 'flood'); } catch (_) {} return; }
    p.lastMsgAt = t;

    let msg;
    try { msg = JSON.parse(data.toString()); } catch (e) { return; }
    if (!msg || typeof msg !== 'object') return;

    switch (msg.type) {
      case 'join': return onJoin(p, msg);
      case 'state': return onState(p, msg);
      case 'kill_claim': return onKillClaim(p, msg);
      case 'eat': return onEat(p, msg);
      case 'massa': return onMassa(p, msg);
      case 'dead': return killPlayer(p, null);
      default: return;
    }
  });

  ws.on('close', () => {
    const c = (ipCount.get(ip) || 1) - 1;
    if (c <= 0) ipCount.delete(ip); else ipCount.set(ip, c);
    const wasAlive = p.joined && p.alive;
    players.delete(id);
    for (const o of players.values()) { o.known.delete(id); o.segSent.delete(id); }
    if (wasAlive) broadcast({ type: 'death', id, killer: null });
  });
});

function onJoin(p, msg) {
  const now = Date.now();
  if (now - p.lastJoinAt < 300) return;
  p.lastJoinAt = now;
  if (!p.joined) {
    let playing = 0;
    for (const o of players.values()) if (o.joined) playing++;
    if (playing >= MAX_PLAYERS) { send(p.ws, { type: 'full' }); return; }
  }
  p.joined = true;
  p.alive = true;
  p.name = cleanName(msg.name);
  p.skin = cleanSkin(msg.skin);
  p.metaVer++;
  p.score = 0;
  p.kills = 0;
  p.segs = [];
  p.bb = null;
  p.segVer++;
  p.spawnAt = now;
  p.massaOK = true;
  send(p.ws, buildInit()); // comida/poções/massa atuais pra esse jogador ver a MESMA comida que os outros
}

function onState(p, msg) {
  if (!p.joined || !p.alive) return; // morto ignora estado velho que ainda estava a caminho
  if (msg.alive === false) { killPlayer(p, null); return; }
  p.x = num(msg.x, -2000, MAP + 2000, p.x);
  p.y = num(msg.y, -2000, MAP + 2000, p.y);
  p.angle = num(msg.angle, -10, 10, p.angle);
  p.score = num(msg.score, 0, 1e18, p.score);
  p.boost = msg.boost === true;
  if (msg.segs !== undefined) {
    const c = cleanSegs(msg.segs);
    if (c) {
      p.segs = c.segs;
      p.bb = c.bb;
      p.gp = num(msg.gp, 1, 400, p.gp || 20);
      p.segVer++;
    }
  }
}

function onKillClaim(sender, msg) {
  const killer = players.get(String(msg.killerId));
  const victim = players.get(String(msg.victimId));
  if (!killer || !victim || killer === victim) return;
  if (sender !== killer && sender !== victim) return;      // só os dois envolvidos podem reclamar
  if (!killer.joined || !killer.alive || !victim.joined || !victim.alive) return; // idempotente
  const now = Date.now();
  if (now - victim.spawnAt < SPAWN_GRACE_MS) return;
  // anti-cheat barato: a cabeça do matador tem que estar perto do corpo da vítima
  if (minDistToBody(killer.x, killer.y, victim) > KILL_MAX_DIST) return;
  killer.kills++;
  killPlayer(victim, killer);
}

function minDistToBody(x, y, victim) {
  let best = Math.hypot(x - victim.x, y - victim.y);
  const s = victim.segs;
  for (let i = 0; i + 1 < s.length; i += 2) {
    const d = Math.hypot(x - s[i], y - s[i + 1]);
    if (d < best) best = d;
  }
  return best;
}

function killPlayer(victim, killer) {
  if (!victim.joined || !victim.alive) return;
  victim.alive = false;
  if (killer) send(victim.ws, { type: 'killed_by', id: killer.id, name: killer.name });
  broadcast({ type: 'death', id: victim.id, killer: killer ? killer.id : null });
}

// ---------- ranking ----------
function buildLeaderboard(now) {
  if (lastLb && now - lastLbAt < LB_EVERY_MS) return null; // ainda vale o último
  const arr = [];
  for (const p of players.values()) if (p.joined && p.alive) arr.push(p);
  arr.sort((a, b) => b.score - a.score);
  lastLb = {
    n: arr.length,
    lb: arr.slice(0, 10).map((p) => ({
      id: p.id, name: p.name, score: Math.floor(p.score),
      sk: p.skin.seq[0], gc: p.skin.glowColor,
    })),
  };
  lastLbAt = now;
  return lastLb;
}

// ---------- loop do jogo ----------
function overlaps(vx, vy, o) {
  if (!o.bb) return Math.abs(o.x - vx) < VIEW_RANGE && Math.abs(o.y - vy) < VIEW_RANGE;
  return !(o.bb.x1 < vx - VIEW_RANGE || o.bb.x0 > vx + VIEW_RANGE || o.bb.y1 < vy - VIEW_RANGE || o.bb.y0 > vy + VIEW_RANGE);
}

setInterval(() => {
  const now = Date.now();
  tickFood(now);
  if (!players.size) { ev = { fe: [], fr: [], pe: [], pr: [], me: [] }; return; }
  flushEvents();

  // remove quem sumiu (aba em segundo plano / celular sem sinal)
  for (const p of players.values()) {
    if (p.joined && now - p.lastMsgAt > SILENCE_KILL_MS) { try { p.ws.terminate(); } catch (_) {} }
  }

  const fresh = buildLeaderboard(now); // null se ainda não é hora de mandar de novo
  const alive = [];
  for (const p of players.values()) if (p.joined && p.alive) alive.push(p);

  for (const v of players.values()) {
    if (!v.joined || v.ws.readyState !== WebSocket.OPEN) continue;
    const list = [];
    for (const o of alive) {
      if (o === v) continue;
      if (!overlaps(v.x, v.y, o)) { v.segSent.delete(o.id); continue; }
      const item = { id: o.id, x: Math.round(o.x * 10) / 10, y: Math.round(o.y * 10) / 10, a: Math.round(o.angle * 1000) / 1000, sc: Math.floor(o.score), b: o.boost ? 1 : 0 };
      if (v.known.get(o.id) !== o.metaVer) { item.m = { name: o.name, sk: o.skin }; v.known.set(o.id, o.metaVer); }
      if (v.segSent.get(o.id) !== o.segVer) { item.sg = o.segs; item.gp = o.gp; v.segSent.set(o.id, o.segVer); }
      list.push(item);
    }
    const snap = { type: 'snapshot', t: now, players: list };
    if (fresh) { snap.n = fresh.n; snap.lb = fresh.lb; }
    send(v.ws, snap);
  }
}, 1000 / TICK_HZ);

// ---------- heartbeat ----------
setInterval(() => {
  for (const p of players.values()) {
    if (!p.isAlive) { try { p.ws.terminate(); } catch (_) {} continue; }
    p.isAlive = false;
    try { p.ws.ping(); } catch (_) {}
  }
}, HEARTBEAT_MS);

// ---------- não deixa um erro bobo derrubar a partida inteira ----------
process.on('uncaughtException', (e) => console.error('uncaughtException:', e && e.stack || e));
process.on('unhandledRejection', (e) => console.error('unhandledRejection:', e));
process.on('SIGTERM', () => {
  console.log('SIGTERM: fechando...');
  try { wss.close(); server.close(() => process.exit(0)); } catch (_) { process.exit(0); }
  setTimeout(() => process.exit(0), 3000).unref();
});

server.listen(PORT, () => {
  console.log('Wormzine server ' + REGION + ' rodando na porta ' + PORT);
});
