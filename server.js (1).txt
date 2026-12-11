const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number(process.env.PORT || 3000);
const REGION = process.env.REGION || "br";
const TICK_MS = 50;
const WORLD_LIMIT = 20000;
const SEGMENT_SPACING = 10;
const MAX_SEGS = 220;
const MAX_DETACH_DIST = 40000;

const MAX_SKIN = 500; // Wormzine tem mais de 31 skins, deixa até 500
const MAX_HEAD = 12;
const MAX_EYE = 12;
const MAX_MOUTH = 9;
const MAX_BODY = 16;

const players = new Map();
const DEATH_FOOD_TTL = 60;
const WORLD_R = 15600;
const TARGET_FOOD = 5500;
const worldFood = new Map();
let nextFoodId = 1;

function makeNaturalFood() {
  const a = Math.random() * Math.PI * 2;
  const r = Math.sqrt(Math.random()) * (WORLD_R - 70);
  const q = Math.random();
  return {
    id: `food-${nextFoodId++}`,
    x: Number((Math.cos(a) * r).toFixed(1)),
    y: Number((Math.sin(a) * r).toFixed(1)),
    v: q < 0.75 ? 0.5 : q < 0.95 ? 0.8 : 2.2,
    ci: Math.floor(Math.random() * 14),
    expiresAt: 0
  };
}

function publicFood(f) {
  return {
    id: f.id,
    x: f.x,
    y: f.y,
    v: f.v,
    ci: f.ci,
    ttl: f.expiresAt ? Math.max(0.1, (f.expiresAt - Date.now()) / 1000) : 0
  };
}

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function broadcast(data, exceptId = null) {
  for (const p of players.values()) {
    if (p.id !== exceptId) send(p.ws, data);
  }
}

function clampCoord(v, fallback = 0) {
  const n = Number(v);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(-WORLD_LIMIT, Math.min(WORLD_LIMIT, n));
}

function clampInt(v, min, max, fallback) {
  const n = Number(v);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, Math.round(n)));
}

function addFoodItems(items, ttlDefault = 30) {
  const added = [];
  if (!Array.isArray(items)) return added;
  for (const item of items.slice(0, 220)) {
    if (!item || !Number.isFinite(Number(item.x)) || !Number.isFinite(Number(item.y))) continue;
    const f = {
      id: `food-${nextFoodId++}`,
      x: clampCoord(item.x),
      y: clampCoord(item.y),
      v: Math.max(0.01, Math.min(100000, Number(item.v) || 0.1)),
      ci: clampInt(item.ci, 0, 13, Math.floor(Math.random() * 14)),
      expiresAt: Number(item.ttl) > 0 ? Date.now() + Math.min(120, Number(item.ttl)) * 1000 : (ttlDefault > 0 ? Date.now() + ttlDefault * 1000 : 0)
    };
    worldFood.set(f.id, f);
    added.push(publicFood(f));
  }
  return added;
}

function buildDeathFood(segs, score) {
  const list = Array.isArray(segs) ? segs : [];
  const n = list.length;
  if (!n) return [];
  const step = Math.max(1, Math.floor(n / 70));
  const pieces = Math.max(1, Math.ceil(n / step));
  const s = Math.max(0, Math.min(50000, Number(score) || 0));
  const v = (5 + s * 1.5) / pieces;
  const out = [];
  for (let i = 0; i < n; i += step) {
    const pt = list[i];
    if (!Array.isArray(pt)) continue;
    out.push({
      x: Number((Number(pt[0]) + (Math.random() * 12 - 6)).toFixed(1)),
      y: Number((Number(pt[1]) + (Math.random() * 12 - 6)).toFixed(1)),
      v,
      ci: Math.floor(Math.random() * 14)
    });
  }
  return out;
}

function dropPlayerMass(p, segs, score, clientFood) {
  let items = buildDeathFood(segs, score);
  if (!items.length && Array.isArray(clientFood)) items = clientFood;
  const dropped = addFoodItems(items, DEATH_FOOD_TTL);
  broadcast({ type: "death", id: p.id, player: { id: p.id }, food: dropped });
}

function removePlayer(id) {
  const p = players.get(id);
  if (!p) return;
  players.delete(id);
  if (p.alive && p.hasState) {
    p.alive = false;
    dropPlayerMass(p, p.segs, p.score, null);
  }
}

for (let i = 0; i < TARGET_FOOD; i++) {
  const f = makeNaturalFood();
  worldFood.set(f.id, f);
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
  res.end(JSON.stringify({ ok: true, game: "Wormzine", region: REGION, players: players.size }));
});

const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 });

function cleanName(value) {
  const raw = String(value || "Minhoca").replace(/[<>]/g, "");
  if (raw.length >= 7 && raw.charCodeAt(0) >= 0xfe00 && raw.charCodeAt(0) <= 0xfe0f) {
    return raw.slice(0, 21) || "Minhoca";
  }
  return raw.slice(0, 14) || "Minhoca";
}

function desiredSegCount(score) {
  const s = Math.max(0, Math.min(50000, Number(score) || 0));
  const r = 18 + Math.sqrt(s) * 2.0;
  const sp = Math.max(4, Math.min(72, r * 0.44));
  const t = s / 50000;
  const len = 320 + (157808 - 320) * (0.72 * t + 0.28 * Math.pow(t, 1.65));
  return Math.max(28, Math.min(MAX_SEGS, Math.ceil(len / sp)));
}

function buildFallbackSegments(x, y, angle, count) {
  const out = [[clampCoord(x), clampCoord(y), 0]];
  const backX = -Math.cos(angle) * SEGMENT_SPACING;
  const backY = -Math.sin(angle) * SEGMENT_SPACING;
  for (let i = 1; i < count; i++) {
    out.push([clampCoord(x + backX * i), clampCoord(y + backY * i), i]);
  }
  return out;
}

function normalizeSegments(x, y, angle, score, rawSegs, segStepHint) {
  const targetCount = desiredSegCount(score);
  if (!Array.isArray(rawSegs) || rawSegs.length === 0) {
    return buildFallbackSegments(x, y, angle, targetCount);
  }
  const cleaned = [];
  const step = Math.max(1, Number(segStepHint) || 1);
  for (let i = 0; i < rawSegs.length && cleaned.length < MAX_SEGS; i++) {
    const pt = rawSegs[i];
    let px, py, origIdx;
    if (Array.isArray(pt) && pt.length >= 2) {
      px = Number(pt[0]); py = Number(pt[1]);
      origIdx = pt.length > 2 && Number.isFinite(Number(pt[2])) ? Math.round(Number(pt[2])) : i * step;
    } else if (pt && typeof pt === "object") {
      px = Number(pt.x); py = Number(pt.y);
      origIdx = Number.isFinite(Number(pt.origIdx)) ? Math.round(Number(pt.origIdx)) : i * step;
    } else continue;
    if (!Number.isFinite(px) || !Number.isFinite(py)) continue;
    cleaned.push([clampCoord(px), clampCoord(py), origIdx]);
  }
  if (cleaned.length === 0) return buildFallbackSegments(x, y, angle, targetCount);
  const head = [clampCoord(x), clampCoord(y), 0];
  const firstDist = Math.hypot(cleaned[0][0] - head[0], cleaned[0][1] - head[1]);
  if (firstDist > MAX_DETACH_DIST) return buildFallbackSegments(x, y, angle, targetCount);
  const out = [head];
  for (let i = 0; i < cleaned.length && out.length < MAX_SEGS; i++) {
    const curr = cleaned[i];
    const prev = out[out.length - 1];
    const dist = Math.hypot(curr[0] - prev[0], curr[1] - prev[1]);
    if (i === 0 && dist < 1) continue;
    if (dist > MAX_DETACH_DIST * 2) break;
    out.push(curr);
  }
  return out;
}

function extractCustomFields(msg, prev) {
  const base = prev || { skin: 0, head: 0, eye: 9, mouth: 0, body: 0, skinName: "", headId: "none", eyeId: "classic_eyes", mouthId: "none", bodyId: "none", custom: null };
  const nested = msg && typeof msg.custom === "object" && msg.custom !== null ? msg.custom : {};
  return {
    skin: clampInt(msg.skin !== undefined ? msg.skin : nested.skin, 0, MAX_SKIN, base.skin),
    head: clampInt(msg.head !== undefined ? msg.head : nested.head, 0, MAX_HEAD, base.head),
    eye: clampInt(msg.eye !== undefined ? msg.eye : nested.eye, 0, MAX_EYE, base.eye),
    mouth: clampInt(msg.mouth !== undefined ? msg.mouth : nested.mouth, 0, MAX_MOUTH, base.mouth),
    body: clampInt(msg.body !== undefined ? msg.body : nested.body, 0, MAX_BODY, base.body),
    skinName: String(msg.skinName || nested.skinName || base.skinName || ""),
    headId: String(msg.headId || nested.headId || base.headId || "none"),
    eyeId: String(msg.eyeId || nested.eyeId || base.eyeId || "classic_eyes"),
    mouthId: String(msg.mouthId || nested.mouthId || base.mouthId || "none"),
    bodyId: String(msg.bodyId || nested.bodyId || base.bodyId || "none"),
    custom: msg.custom && typeof msg.custom === "object" ? msg.custom : base.custom
  };
}

function publicPlayer(p) {
  return {
    id: p.id, name: p.name,
    skin: p.skin, head: p.head, eye: p.eye, mouth: p.mouth, body: p.body,
    skinName: p.skinName, headId: p.headId, eyeId: p.eyeId, mouthId: p.mouthId, bodyId: p.bodyId, custom: p.custom,
    x: p.x, y: p.y, angle: p.angle,
    score: p.score, r: p.r, len: p.len, sp: p.sp,
    segCount: p.segCount, segStep: p.segStep,
    boost: p.boost, alive: p.alive,
    hs: p.hs || 0, kills: p.kills || 0,
    segs: p.segs
  };
}

wss.on("connection", (ws) => {
  const id = Math.random().toString(36).slice(2, 11);
  let joined = false;
  ws.isAlive = true;
  ws.on("pong", () => { ws.isAlive = true; });
  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || typeof msg !== "object") return;
    if (msg.type === "join" && !joined) {
      joined = true;
      const cust = extractCustomFields(msg, null);
      const score = 10;
      const r = 18 + Math.sqrt(score) * 2.0;
      const sp = Math.max(4, Math.min(72, r * 0.44));
      const len = 320;
      const segCount = Math.max(28, Math.ceil(len / sp));
      players.set(id, {
        id, ws, name: cleanName(msg.name), ...cust,
        x: 0, y: 0, angle: 0,
        score, r, len, sp, segCount, segStep: 1,
        boost: false, alive: true, hs: 0, kills: 0,
        segs: buildFallbackSegments(0, 0, 0, segCount)
      });
      send(ws, { type: "welcome", id });
      send(ws, { type: "server_info", version: 3 });
      send(ws, { type: "food_sync", food: [...worldFood.values()].map(publicFood) });
      return;
    }
    if (msg.type === "food_eat" && joined) {
      const ids = Array.isArray(msg.ids) ? [...new Set(msg.ids.map(String))].slice(0, 180) : [];
      const removed = ids.filter(foodId => worldFood.delete(foodId));
      if (removed.length) broadcast({ type: "food_remove", ids: removed });
      return;
    }
    if (msg.type === "food_spawn" && joined) {
      const added = addFoodItems(msg.food, 0);
      if (added.length) broadcast({ type: "food_add", food: added });
      return;
    }
    if ((msg.type === "kill_claim" || msg.type === "killed_report") && joined) {
      const killerId = String(msg.killerId || id);
      const victimId = String(msg.victimId || id);
      if ((id !== killerId && id !== victimId) || killerId === victimId) return;
      const killer = players.get(killerId);
      const victim = players.get(victimId);
      const isHS = !!msg.isHS;
      if (!victim) return;
      if (killer && killerId !== victimId) {
        const justDied = killer.diedAt && Date.now() - killer.diedAt < 2000;
        if (!killer.alive || justDied) return;
      }
      const nowMs = Date.now();
      if (!victim.lastCreditAt || nowMs - victim.lastCreditAt > 2500) {
        victim.lastCreditAt = nowMs;
        if (killer) {
          if (isHS) killer.hs = (killer.hs || 0) + 1;
          else killer.kills = (killer.kills || 0) + 1;
        }
        broadcast({ type: "kill_feed", killerId, killerName: killer ? killer.name : "Jogador", killerScore: killer ? killer.score : 0, killerSkin: killer ? killer.skin : 0, hs: killer ? killer.hs : 0, kills: killer ? killer.kills : 0, victimId, isHS });
      }
      if (victim.alive) {
        victim.alive = false;
        victim.diedAt = Date.now();
        dropPlayerMass(victim, victim.segs, victim.score, null);
        send(victim.ws, { type: "killed_by", killerId, killerName: killer ? killer.name : "Jogador", isHS });
      }
      return;
    }
    if (msg.type === "state" && joined) {
      const p = players.get(id);
      if (!p) return;
      const wasAlive = p.alive;
      const prevSegs = p.segs;
      const prevScore = p.score;
      p.hasState = true;
      const num = (v, fallback = 0) => Number.isFinite(Number(v)) ? Number(v) : fallback;
      const nextX = clampCoord(msg.x, p.x);
      const nextY = clampCoord(msg.y, p.y);
      const nextAngle = num(msg.angle, p.angle);
      const nextScore = Math.max(0, num(msg.score, p.score));
      const cust = extractCustomFields(msg, p);
      p.name = cleanName(msg.name || p.name);
      Object.assign(p, cust);
      p.x = nextX; p.y = nextY; p.angle = nextAngle; p.score = nextScore;
      p.r = Number.isFinite(Number(msg.r)) && Number(msg.r) > 0 ? Number(msg.r) : (18 + Math.sqrt(Math.min(nextScore, 50000)) * 2.0);
      p.len = Number.isFinite(Number(msg.len)) && Number(msg.len) > 0 ? Number(msg.len) : desiredSegCount(nextScore) * Math.max(4, Math.min(72, p.r * 0.44));
      p.sp = Number.isFinite(Number(msg.sp)) && Number(msg.sp) > 0 ? Number(msg.sp) : Math.max(4, Math.min(72, p.r * 0.44));
      p.segCount = Number.isFinite(Number(msg.segCount)) ? Math.max(28, Math.round(Number(msg.segCount))) : desiredSegCount(nextScore);
      p.segStep = Math.max(1, Number(msg.segStep) || 1);
      p.boost = !!msg.boost;
      p.alive = msg.alive !== false;
      p.hs = Math.max(p.hs || 0, Math.floor(num(msg.hs, p.hs || 0)));
      p.kills = Math.max(p.kills || 0, Math.floor(num(msg.kills, p.kills || 0)));
      p.segs = normalizeSegments(nextX, nextY, nextAngle, nextScore, msg.segs, p.segStep);
      if (wasAlive && !p.alive) {
        p.diedAt = Date.now();
        const hasOwnSegs = Array.isArray(msg.segs) && msg.segs.length > 0;
        dropPlayerMass(p, hasOwnSegs ? p.segs : prevSegs, msg.score != null ? nextScore : prevScore, msg.food);
      }
    }
  });
  ws.on("close", () => { removePlayer(id); });
  ws.on("error", () => { removePlayer(id); });
});

const heartbeat = setInterval(() => {
  for (const [id, p] of players.entries()) {
    if (!p.ws || p.ws.readyState !== WebSocket.OPEN || p.ws.isAlive === false) {
      try { p.ws && p.ws.terminate(); } catch {}
      removePlayer(id);
      continue;
    }
    p.ws.isAlive = false;
    try { p.ws.ping(); } catch {}
  }
}, 10000);

const broadcastSnapshot = () => {
  const now = Date.now();
  const expired = [];
  for (const [foodId, f] of worldFood) {
    if (f.expiresAt && f.expiresAt <= now) {
      worldFood.delete(foodId);
      expired.push(foodId);
    }
  }
  if (expired.length) broadcast({ type: "food_remove", ids: expired });
  while (worldFood.size < TARGET_FOOD) {
    const f = makeNaturalFood();
    worldFood.set(f.id, f);
    broadcast({ type: "food_add", food: [publicFood(f)] });
  }
  const snapshot = {
    type: "snapshot",
    t: now,
    players: [...players.values()].filter(p => p.alive).map(publicPlayer)
  };
  for (const p of players.values()) {
    send(p.ws, snapshot);
  }
};

const tickTimer = setInterval(broadcastSnapshot, TICK_MS);

process.on("SIGTERM", () => {
  clearInterval(heartbeat);
  clearInterval(tickTimer);
  server.close();
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Wormzine server (${REGION}) listening on ${PORT}`);
});
