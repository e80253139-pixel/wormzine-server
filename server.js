// Servidor Wormzine.io - BR / EUA / FR
// 1 servidor = 1 região. Pra ter 3 regiões, sobe esse mesmo código 3 vezes,
// mudando só a região no Render/Fly.io.
// O que ele faz: recebe o input de cada jogador (angulo + correr) e manda
// a posição de todo mundo pra todo mundo, 30x por segundo.

const http = require('http');
const WebSocket = require('ws');

const PORT = process.env.PORT || 3000;
const REGION = process.env.REGION || 'BR'; // BR, US ou FR

// Cria servidor HTTP só pra teste de ping: GET /ping responde "ok"
const server = http.createServer((req, res) => {
  if (req.url === '/ping') {
    res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
    res.end('ok');
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Wormzine server ' + REGION + ' online');
});

const wss = new WebSocket.Server({ server });

// Lista de jogadores: id -> { x, y, a, boost, name, skin, sc, ... }
let players = {};
let nextId = 1;

function randomSpawn() {
  // Mapa 31200x31200, centro 15600,15600 - nasce perto do centro com folga
  return {
    x: 15600 + (Math.random() - 0.5) * 4000,
    y: 15600 + (Math.random() - 0.5) * 4000,
    a: Math.random() * Math.PI * 2,
  };
}

wss.on('connection', (ws) => {
  const id = 'p' + (nextId++);
  const spawn = randomSpawn();
  players[id] = {
    id: id,
    x: spawn.x,
    y: spawn.y,
    a: spawn.a,
    boost: false,
    name: 'Jogador',
    sc: 1000000,
    alive: true,
  };

  // Manda pro jogador novo qual é o id dele
  ws.send(JSON.stringify({ type: 'welcome', id: id, region: REGION }));

  ws.on('message', (data) => {
    try {
      const msg = JSON.parse(data.toString());
      // O jogo manda: { type: 'input', a: angulo, boost: true/false, name: 'nome' }
      if (msg.type === 'input' && players[id]) {
        players[id].a = msg.a;
        players[id].boost = !!msg.boost;
        if (msg.name) players[id].name = String(msg.name).slice(0, 14);
        if (msg.x !== undefined) players[id].x = msg.x;
        if (msg.y !== undefined) players[id].y = msg.y;
        if (msg.sc !== undefined) players[id].sc = msg.sc;
      }
      // Quando morre: { type: 'dead' }
      if (msg.type === 'dead' && players[id]) {
        players[id].alive = false;
      }
    } catch (e) {}
  });

  ws.on('close', () => {
    delete players[id];
  });
});

// Loop do jogo: 30x por segundo, move todo mundo e manda pra todo mundo
setInterval(() => {
  // Aqui é onde depois entra a física real: velocidade, comer, colisão, morte
  // Por enquanto o servidor só repassa o que o jogador mandou (versão teste)
  // Isso já deixa 2 celulares se verem na mesma tela
  const snapshot = JSON.stringify({
    type: 'snapshot',
    region: REGION,
    players: Object.values(players),
    time: Date.now(),
  });

  wss.clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(snapshot);
    }
  });
}, 1000 / 30);

server.listen(PORT, () => {
  console.log('Wormzine server ' + REGION + ' rodando na porta ' + PORT);
});
