// Wormzine.io - Servidor LISO v3 - com SKIN sincronizada + regras iguais
// BR / EUA / FR usam EXATAMENTE esse mesmo arquivo.
// - Skin: jogador manda a skin que escolheu, servidor guarda e manda pra todo mundo.
//   Ninguem inventa skin, ninguem fica com skin padrao. Todo mundo ve a skin real do outro.
// - Autoritativo: jogador so manda angulo + correr + nome + skin. Nunca manda x,y.

const http = require('http');
const WebSocket = require('ws');

const PORT = process.env.PORT || 3000;
const REGION = process.env.REGION || 'BR';

const WORLD = 31200;
const TICK_HZ = 60;
const SNAP_HZ = 20;
const MAX_TURN = 4.6;
const BASE_SPEED = 300;
const BOOST_SPEED = 485;
const BOOST_DRAIN = 120;
const MIN_SCORE_TO_BOOST = 1200000;
const RADIUS_BASE = 18;

function speedFor(score, boost) {
  const lenFactor = Math.min(0.32, score / 300000);
  const base = BASE_SPEED * (1 - lenFactor);
  if (boost) return BOOST_SPEED * (1 - lenFactor);
  return base;
}
function radiusFor(score) { return RADIUS_BASE + Math.min(22, score / 25000); }

const server = http.createServer((req, res) => {
  if (req.url === '/ping') {
    res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
    res.end('ok'); return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Wormzine server ' + REGION + ' online - liso v3 skin sync');
});
const wss = new WebSocket.Server({ server });

let players = {};
let nextId = 1;
let tickSeq = 0;

function spawn() {
  return { x: 15600 + (Math.random()-0.5)*5000, y: 15600 + (Math.random()-0.5)*5000, a: Math.random()*Math.PI*2 };
}
function angleDiff(a,b){ let d=a-b; while(d>Math.PI) d-=Math.PI*2; while(d<-Math.PI) d+=Math.PI*2; return d; }

// Valida skin: tem que ser um id valido, 0 ate 200, ou string curta. Evita skin bugada.
function cleanSkin(skin) {
  if (typeof skin === 'number' && Number.isInteger(skin) && skin >= 0 && skin <= 500) return skin;
  if (typeof skin === 'string') {
    // skin pode vir como "34" ou como JSON pequeno. Limita tamanho pra nao travar.
    const t = skin.slice(0, 200);
    // Se for numero em string, vira numero
    if (/^\d+$/.test(t)) return parseInt(t, 10);
    return t;
  }
  if (skin && typeof skin === 'object' && Number.isInteger(skin.seq)) {
    // Se vier objeto {seq: 34}, guarda so o seq
    return skin.seq;
  }
  return 0; // padrao so se nao mandou nada
}

wss.on('connection', (ws) => {
  const id = 'p' + (nextId++);
  const s = spawn();
  players[id] = {
    id, x: s.x, y: s.y, a: s.a, targetA: s.a,
    boost: false, name: 'Jogador', sc: 1000000, alive: true,
    skin: 0, // skin inicial, vai ser atualizada quando o jogador mandar
    lastSeen: Date.now(),
  };
  ws._id = id;
  ws.send(JSON.stringify({ type: 'welcome', id, region: REGION, tick: TICK_HZ, snap: SNAP_HZ }));

  ws.on('message', (data) => {
    try {
      const msg = JSON.parse(data.toString());
      const p = players[id];
      if (!p) return;
      if (msg.type === 'join') {
        // Primeira mensagem: manda nome + skin que escolheu no menu
        if (msg.name) p.name = String(msg.name).slice(0,14);
        if (msg.skin !== undefined) p.skin = cleanSkin(msg.skin);
        if (typeof msg.a === 'number') { p.targetA = msg.a; p.a = msg.a; }
        p.lastSeen = Date.now();
      }
      if (msg.type === 'input') {
        if (typeof msg.a === 'number' && isFinite(msg.a)) p.targetA = msg.a;
        p.boost = !!msg.boost;
        if (msg.name) p.name = String(msg.name).slice(0,14);
        // Skin pode mudar no meio do jogo se trocar no menu, atualiza tambem
        if (msg.skin !== undefined) p.skin = cleanSkin(msg.skin);
        p.lastSeen = Date.now();
      }
      if (msg.type === 'dead') p.alive = false;
    } catch(e) {}
  });
  ws.on('close', () => { delete players[id]; });
});

setInterval(() => {
  const dt = 1 / TICK_HZ;
  tickSeq++;
  for (const id in players) {
    const p = players[id];
    if (!p.alive) continue;
    const diff = angleDiff(p.targetA, p.a);
    const maxTurn = MAX_TURN * dt;
    if (Math.abs(diff) <= maxTurn) p.a = p.targetA;
    else p.a += Math.sign(diff) * maxTurn;
    let canBoost = p.boost && p.sc > MIN_SCORE_TO_BOOST;
    if (p.boost && !canBoost) p.boost = false;
    if (canBoost) p.sc = Math.max(MIN_SCORE_TO_BOOST, p.sc - BOOST_DRAIN * dt);
    const sp = speedFor(p.sc, canBoost);
    p.x += Math.cos(p.a) * sp * dt;
    p.y += Math.sin(p.a) * sp * dt;
    const r = radiusFor(p.sc);
    if (p.x < r) p.x = r; if (p.x > WORLD - r) p.x = WORLD - r;
    if (p.y < r) p.y = r; if (p.y > WORLD - r) p.y = WORLD - r;
  }
  const now = Date.now();
  for (const id in players) if (now - players[id].lastSeen > 5000) delete players[id];
}, 1000 / TICK_HZ);

setInterval(() => {
  const arr = Object.values(players).map(p => ({
    id: p.id, x: Math.round(p.x*10)/10, y: Math.round(p.y*10)/10,
    a: Math.round(p.a*1000)/1000, boost: p.boost, name: p.name,
    sc: Math.round(p.sc), alive: p.alive, skin: p.skin, // <-- SKIN VAI JUNTO EM TODO SNAPSHOT
  }));
  const snap = JSON.stringify({ type: 'snapshot', seq: tickSeq, t: Date.now(), region: REGION, players: arr });
  wss.clients.forEach(c => { if (c.readyState === WebSocket.OPEN) c.send(snap); });
}, 1000 / SNAP_HZ);

server.listen(PORT, () => console.log('Wormzine ' + REGION + ' LISO v3 SKIN SYNC rodando na porta ' + PORT));
