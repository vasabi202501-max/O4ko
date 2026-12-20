'use strict';
/* «21 — Очко» — серверная мультиплеерная версия.
   Сервер — единственный источник правды: колода и чужие карты клиентам не отправляются. */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const ALLOW_TEST_DECK = process.env.ALLOW_TEST_DECK === '1'; // только для локальных тестов

const SUITS = ['♠', '♥', '♦', '♣'];
const RANKS = [['7', 7], ['8', 8], ['9', 9], ['10', 10], ['В', 2], ['Д', 3], ['К', 4], ['Т', 11]];
const BANKER_EXIT = 500, START_BALANCE = 2000, MIN_BET = 50, STUK_BANK = 1500, MAX_OPPONENTS = 5;

function freshDeck() {
  const d = [];
  for (const [r, v] of RANKS) for (const s of SUITS) d.push({ r, s, v });
  return d;
}
function shuffled(deck) {
  const d = deck.slice();
  for (let i = d.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [d[i], d[j]] = [d[j], d[i]];
  }
  return d;
}
const total = hand => hand.reduce((a, c) => a + c.v, 0);
const cardStr = c => c.r + c.s;
const handStr = hand => hand.map(cardStr).join(' ');
const isGolden = hand => hand.length === 2 && hand[0].r === 'Т' && hand[1].r === 'Т';
const uid = () => crypto.randomBytes(8).toString('hex');
const money = n => n.toLocaleString('ru-RU') + ' ₽';

/* ---------- комнаты ---------- */
const rooms = new Map();

function makeCode() {
  const alphabet = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
  let code;
  do {
    code = Array.from({ length: 5 }, () => alphabet[Math.floor(Math.random() * alphabet.length)]).join('');
  } while (rooms.has(code));
  return code;
}

function newRoom(creatorNick, aiBanker, testDeck) {
  const room = {
    code: makeCode(),
    aiBanker: !!aiBanker,
    players: [],          // {id, token, nick, role:'banker'|'opponent', balance, connected, ws, hand:[]}
    creatorId: null,
    phase: 'lobby',       // lobby | bet | playerDraw | banker | pause
    bank: 0, round: 0, stuk: false, stukPending: false,
    deck: [], discard: [],
    turnSeat: 0,          // индекс в opponents()
    currentBet: 0,
    log: [],
    lastEvent: '',
    lastShowdown: null,   // публичное вскрытие последней дуэли
    testDeck: testDeck || null,
    aiTimer: null,
  };
  rooms.set(room.code, room);
  const creator = addPlayer(room, creatorNick, room.aiBanker ? 'opponent' : 'banker');
  room.creatorId = creator.id;
  if (room.aiBanker) {
    room.players.unshift({ id: 'ai-banker', token: null, nick: 'Банкир-ИИ', role: 'banker', balance: START_BALANCE, connected: true, ws: null, hand: [], ai: true });
  }
  return { room, player: creator };
}

function addPlayer(room, nick, role) {
  const p = {
    id: uid(), token: uid() + uid(),
    nick: String(nick || 'Игрок').slice(0, 20),
    role: role || 'opponent',
    balance: START_BALANCE, connected: true, ws: null, hand: [],
  };
  room.players.push(p);
  return p;
}
const bankerOf = room => room.players.find(p => p.role === 'banker');
const opponentsOf = room => room.players.filter(p => p.role === 'opponent');
const currentOpponent = room => opponentsOf(room)[room.turnSeat] || null;

function log(room, text, kind) {
  room.log.push({ text, kind: kind || '' });
  if (room.log.length > 200) room.log.splice(0, room.log.length - 200);
  room.lastEvent = text;
}

/* ---------- публичное состояние (персонально для каждого) ---------- */
function stateFor(room, me) {
  const cur = currentOpponent(room);
  const banker = bankerOf(room);
  return {
    type: 'state',
    code: room.code,
    phase: room.phase,
    aiBanker: room.aiBanker,
    bank: room.bank,
    round: room.round,
    stuk: room.stuk,
    currentBet: room.currentBet,
    deckLeft: room.deck.length,
    lastEvent: room.lastEvent,
    lastShowdown: room.lastShowdown,
    log: room.log.slice(-60),
    you: me ? {
      id: me.id, nick: me.nick, role: me.role, balance: me.balance,
      hand: me.hand, handTotal: total(me.hand),
      isCreator: me.id === room.creatorId,
      isTurn: !!(cur && me.id === cur.id && (room.phase === 'bet' || room.phase === 'playerDraw')),
      isBankerTurn: !!(banker && me.id === banker.id && room.phase === 'banker'),
    } : null,
    players: room.players.map(p => ({
      id: p.id, nick: p.nick, role: p.role, balance: p.balance,
      connected: p.connected, ai: !!p.ai,
      cardCount: p.hand.length,
      // свои карты — только себе; чужие не отправляются никогда
      hand: me && p.id === me.id ? p.hand : null,
      isTurn: !!(cur && p.id === cur.id && (room.phase === 'bet' || room.phase === 'playerDraw')),
      isBankerTurn: !!(banker && p.id === banker.id && room.phase === 'banker'),
    })),
  };
}
function broadcast(room) {
  for (const p of room.players) {
    if (p.ws && p.ws.readyState === 1) p.ws.send(JSON.stringify(stateFor(room, p)));
  }
}
function sendError(ws, text) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify({ type: 'error', text }));
}

/* ---------- игровой поток ---------- */
function drawCard(room) {
  if (!room.deck.length) {
    if (!room.discard.length) return null;
    room.deck = shuffled(room.discard);
    room.discard = [];
    log(room, 'Колода закончилась — отбой перетасован заново.');
  }
  return room.deck.shift();
}

function startGame(room) {
  for (const p of room.players) p.balance = START_BALANCE;
  room.round = 0;
  newCycle(room, true);
}

function newCycle(room, first) {
  const banker = bankerOf(room);
  banker.balance -= BANKER_EXIT;
  room.bank = BANKER_EXIT;
  room.stuk = false; room.stukPending = false;
  log(room, (first ? 'Игра началась. ' : 'Новый цикл. ') + `Банкир ${banker.nick} вышел в банк на ${money(BANKER_EXIT)}. Банк: ${money(room.bank)}.`);
  newRound(room);
}

function newRound(room) {
  room.round += 1;
  room.deck = room.testDeck && room.round === 1
    ? room.testDeck.map(r => { const f = RANKS.find(x => x[0] === r); return { r, s: '♠', v: f[1] }; })
    : shuffled(freshDeck());
  room.discard = [];
  room.lastShowdown = null;
  for (const p of room.players) p.hand = [];
  // по одной закрытой карте: Банкир, затем соперники по часовой стрелке
  bankerOf(room).hand.push(drawCard(room));
  for (const p of opponentsOf(room)) p.hand.push(drawCard(room));
  room.turnSeat = 0;
  room.currentBet = 0;
  room.phase = 'bet';
  const cur = currentOpponent(room);
  log(room, (room.stuk ? '«Стук»! Решающий круг за весь банк. ' : `Круг ${room.round}. `) +
    `Банк: ${money(room.bank)}. Ход: ${cur.nick} (1-я рука) — смотрит свою карту и ставит.`);
}

function settleDuel(room, opp, result, reason) {
  // result: 'opp' | 'banker'
  const banker = bankerOf(room);
  const bet = room.currentBet;
  room.lastShowdown = {
    oppNick: opp.nick, oppHand: opp.hand, oppTotal: isGolden(opp.hand) ? 21 : total(opp.hand),
    bankerNick: banker.nick, bankerHand: banker.hand, bankerTotal: total(banker.hand),
    result, reason, bet,
  };
  if (result === 'opp') {
    room.bank -= bet;
    opp.balance += bet * 2; // ставка назад + выплата 1 к 1 из банка
    log(room, `${opp.nick} выигрывает ${money(bet)} из банка. ${reason} Банк: ${money(room.bank)}.`, 'win');
  } else {
    room.bank += bet;
    log(room, `${opp.nick} проигрывает ставку ${money(bet)} в банк. ${reason} Банк: ${money(room.bank)}.`, 'lose');
  }
  room.discard.push(...opp.hand, ...banker.hand);
  opp.hand = []; banker.hand = [];
  room.currentBet = 0;
  advance(room);
}

function advance(room) {
  if (room.bank <= 0) {
    log(room, 'Банк опустел — цикл закрыт.');
    return newCycle(room, false);
  }
  if (!room.stuk && room.bank >= STUK_BANK) room.stukPending = true;
  room.turnSeat += 1;
  if (room.turnSeat < opponentsOf(room).length) {
    // следующая рука по часовой стрелке; Банкир берёт новую первую карту
    bankerOf(room).hand.push(drawCard(room));
    room.phase = 'bet';
    const cur = currentOpponent(room);
    log(room, `Ход переходит по часовой стрелке: ${cur.nick} (${room.turnSeat + 1}-я рука).`);
    return;
  }
  // круг завершён
  if (room.stuk) {
    const banker = bankerOf(room);
    log(room, `Банкир устоял до последней руки и забирает весь банк ${money(room.bank)}. Цикл закрыт.`, 'stuk');
    banker.balance += room.bank;
    room.bank = 0;
    return newCycle(room, false);
  }
  if (room.stukPending) {
    room.stukPending = false;
    room.stuk = true;
    log(room, `Банк достиг ${money(room.bank)} — «Стук»!`, 'stuk');
  }
  newRound(room);
}

/* ---------- действия соперника ---------- */
function placeBet(room, opp, amount) {
  amount = Math.floor(Number(amount) || 0);
  if (amount < MIN_BET || amount % MIN_BET !== 0) return `Ставка — от ${MIN_BET} ₽ и кратна ${MIN_BET} ₽.`;
  if (amount > room.bank) return 'Ставка не может превышать банк.';
  if (amount > opp.balance) return 'Ставка не может превышать твой баланс.';
  opp.balance -= amount;
  room.currentBet = amount;
  log(room, `${opp.nick} ставит ${money(amount)} и берёт вторую карту.`);
  opp.hand.push(drawCard(room));
  if (isGolden(opp.hand)) {
    log(room, `«Золотое очко» у ${opp.nick}: ${handStr(opp.hand)} — мгновенная победа, Банкир не играет.`, 'win');
    settleDuel(room, opp, 'opp', '«Золотое очко» из двух тузов.');
    return null;
  }
  if (total(opp.hand) === 21) {
    log(room, `21 у ${opp.nick}: ${handStr(opp.hand)} — мгновенная победа, Банкир не играет.`, 'win');
    settleDuel(room, opp, 'opp', '21 у соперника — мгновенная победа.');
    return null;
  }
  room.phase = 'playerDraw';
  return null;
}

function playerHit(room, opp) {
  const c = drawCard(room);
  opp.hand.push(c);
  const t = total(opp.hand);
  if (t > 21) {
    log(room, `${opp.nick} перебрал: ${handStr(opp.hand)} = ${t}.`);
    settleDuel(room, opp, 'banker', `Перебор соперника (${t}).`);
  } else if (t === 21) {
    log(room, `21 у ${opp.nick}: ${handStr(opp.hand)} — мгновенная победа, Банкир не играет.`, 'win');
    settleDuel(room, opp, 'opp', '21 у соперника — мгновенная победа.');
  }
  return null;
}

function playerStand(room, opp) {
  log(room, `${opp.nick} говорит «Хватит» (${opp.hand.length} карт). Ход Банкира.`);
  return bankerTurn(room);
}

/* ---------- ход Банкира ---------- */
function bankerTurn(room) {
  room.phase = 'banker';
  const banker = bankerOf(room);
  if (!banker.hand.length) banker.hand.push(drawCard(room));
  if (banker.ai) scheduleAi(room);
  return null;
}

/* Проверка мгновенных исходов и «Казны» после каждой карты Банкира.
   Возвращает true, если дуэль завершена. */
function bankerCheck(room) {
  const banker = bankerOf(room);
  const opp = currentOpponent(room);
  const t = total(banker.hand);
  if (banker.hand.length >= 2 && t === 20) {
    log(room, `«Бетон»! У Банкира 20: ${handStr(banker.hand)} — банкирское очко, мгновенная победа.`, 'beton');
    settleDuel(room, opp, 'banker', '«Бетон» 20 — мгновенная победа Банкира.');
    return true;
  }
  if (banker.hand.length >= 2 && t === 21) {
    log(room, `21 у Банкира: ${handStr(banker.hand)} — мгновенная победа.`, 'beton');
    settleDuel(room, opp, 'banker', '21 у Банкира — мгновенная победа.');
    return true;
  }
  if (t > 21) {
    log(room, `Банкир перебрал: ${handStr(banker.hand)} = ${t}.`);
    settleDuel(room, opp, 'opp', `Перебор Банкира (${t}).`);
    return true;
  }
  if (banker.hand.length >= 2 && t === 17) {
    log(room, `«Казна»! У Банкира 17: ${handStr(banker.hand)}. «У меня казна, я больше не могу» — вскрытие.`, 'kazna');
    showdown(room);
    return true;
  }
  return false;
}

function showdown(room) {
  const banker = bankerOf(room);
  const opp = currentOpponent(room);
  const bt = total(banker.hand), ot = total(opp.hand);
  log(room, `Вскрытие: ${opp.nick} — ${handStr(opp.hand)} = ${ot}; Банкир — ${handStr(banker.hand)} = ${bt}.`);
  if (ot > bt) settleDuel(room, opp, 'opp', `${ot} против ${bt}.`);
  else if (ot === bt) settleDuel(room, opp, 'banker', `Ничья ${ot}:${bt} — победа Банкира.`);
  else settleDuel(room, opp, 'banker', `${bt} против ${ot}.`);
}

function bankerHit(room) {
  const banker = bankerOf(room);
  const t = total(banker.hand);
  if (banker.hand.length >= 2 && t === 17) return '«Казна»: на 17 добор заблокирован.';
  const c = drawCard(room);
  banker.hand.push(c);
  const nt = total(banker.hand);
  if (t === 15) log(room, `«Петля»: на 15 Банкир обязан брать — приходит ${cardStr(c)}, стало ${nt}.`, 'petlya');
  if (!bankerCheck(room) && banker.ai) scheduleAi(room);
  return null;
}

function bankerStand(room) {
  const banker = bankerOf(room);
  const t = total(banker.hand);
  if (banker.hand.length < 2) return 'Банкир сначала берёт вторую карту.';
  if (t === 15) return '«Петля»: на 15 встать нельзя, обязан брать.';
  if (t === 17) return '«Казна»: вскрытие уже идёт.';
  log(room, `Банкир встаёт на ${t}.`);
  showdown(room);
  return null;
}

/* ---------- ИИ-Банкир: считает отбой и вероятности ---------- */
function unseenCards(room) {
  // всё, чего ИИ не видел: колода + закрытые карты соперников
  const seen = [...room.discard, ...bankerOf(room).hand];
  const pool = freshDeck();
  for (const c of seen) {
    const i = pool.findIndex(x => x.r === c.r && x.s === c.s);
    if (i >= 0) pool.splice(i, 1);
  }
  return pool;
}
function aiDecide(room) {
  const banker = bankerOf(room);
  const opp = currentOpponent(room);
  const t = total(banker.hand);
  if (banker.hand.length < 2 || t <= 14) return { hit: true, why: `на ${t} добирает` };
  if (t === 15) return { hit: true, why: '«Петля» — обязан брать' };
  const pool = unseenCards(room);
  const n = pool.length || 1;
  let bust = 0, instant = 0, safe = 0;
  for (const c of pool) {
    const nt = t + c.v;
    if (nt > 21) bust++;
    else if (nt === 20 || nt === 21) instant++;
    else safe++;
  }
  // оценка шанса победы при остановке: счёт + число карт соперника (2 — рука вероятнее сильна)
  const base = { 16: 0.30, 18: 0.52, 19: 0.68 }[t] ?? 0.4;
  const adj = opp.hand.length <= 2 ? -0.10 : opp.hand.length >= 4 ? 0.06 : 0;
  const standWin = Math.max(0.02, Math.min(0.95, base + adj));
  const hitWin = instant / n + (safe / n) * Math.min(0.95, standWin + 0.18);
  const hit = hitWin > standWin;
  const why = `на ${t}: невидимых карт ${n}, перебор ${bust}/${n}, «Бетон»+21 ${instant}/${n}; ` +
    `оценка встать ≈${Math.round(standWin * 100)}%, брать ≈${Math.round(hitWin * 100)}% — ` +
    (hit ? 'берёт' : 'встаёт');
  return { hit, why };
}
function scheduleAi(room) {
  clearTimeout(room.aiTimer);
  room.aiTimer = setTimeout(() => {
    if (room.phase !== 'banker' || !bankerOf(room).ai) return;
    const d = aiDecide(room);
    log(room, `Банкир-ИИ ${d.why}.`, 'ai');
    if (d.hit) bankerHit(room); else bankerStand(room);
    broadcast(room);
  }, 900);
}

/* ---------- WebSocket протокол ---------- */
const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  const file = url === '/' ? '/index.html' : url;
  const fp = path.join(__dirname, fs.existsSync(path.join(__dirname,'public')) ? 'public' : '.', path.normalize(file));
  if (!fp.startsWith(__dirname)) { res.writeHead(403); return res.end(); }
  fs.readFile(fp, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    const types = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css' };
    res.writeHead(200, { 'Content-Type': types[path.extname(fp)] || 'application/octet-stream' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server });

wss.on('connection', ws => {
  let room = null, me = null;

  function bind(r, p) {
    room = r; me = p;
    p.ws = ws; p.connected = true;
    ws.send(JSON.stringify({ type: 'joined', code: r.code, playerId: p.id, token: p.token }));
    broadcast(r);
  }

  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    try {
      switch (msg.type) {
        case 'create': {
          const testDeck = ALLOW_TEST_DECK && Array.isArray(msg.testDeck) ? msg.testDeck : null;
          const { room: r, player } = newRoom(msg.nick, msg.aiBanker, testDeck);
          log(r, `Комната создана. Код: ${r.code}. ${r.aiBanker ? 'Банкир — ИИ.' : 'Создатель — Банкир.'}`);
          bind(r, player);
          break;
        }
        case 'join': {
          const r = rooms.get(String(msg.code || '').toUpperCase().trim());
          if (!r) return sendError(ws, 'Комната с таким кодом не найдена.');
          if (r.phase !== 'lobby') return sendError(ws, 'Игра уже идёт, войти нельзя.');
          if (opponentsOf(r).length >= MAX_OPPONENTS) return sendError(ws, 'Стол полный (Банкир + 5 соперников).');
          const p = addPlayer(r, msg.nick, 'opponent');
          log(r, `${p.nick} сел за стол (${opponentsOf(r).length}-я рука).`);
          bind(r, p);
          break;
        }
        case 'reconnect': {
          const r = rooms.get(String(msg.code || '').toUpperCase().trim());
          if (!r) return sendError(ws, 'Комната не найдена.');
          const p = r.players.find(x => x.token && x.token === msg.token);
          if (!p) return sendError(ws, 'Не удалось вернуться в комнату.');
          bind(r, p);
          break;
        }
        case 'setAi': {
          if (!room || me.id !== room.creatorId || room.phase !== 'lobby') return;
          // переключатель ИИ доступен только при создании; здесь — только до старта и если создатель один
          return sendError(ws, 'Режим Банкира выбирается при создании комнаты.');
        }
        case 'start': {
          if (!room || me.id !== room.creatorId) return sendError(ws, 'Стартовать может только создатель комнаты.');
          if (room.phase !== 'lobby') return;
          const humans = room.players.filter(p => !p.ai).length;
          if (humans < (room.aiBanker ? 1 : 2)) {
            return sendError(ws, room.aiBanker ? 'Нужен хотя бы один игрок.' : 'Нужно минимум двое: Банкир и соперник. Поделись кодом комнаты.');
          }
          startGame(room);
          broadcast(room);
          break;
        }
        case 'bet': {
          if (!room || room.phase !== 'bet') return;
          const cur = currentOpponent(room);
          if (!cur || cur.id !== me.id) return sendError(ws, 'Сейчас не твой ход.');
          const err = placeBet(room, me, msg.amount);
          if (err) sendError(ws, err);
          broadcast(room);
          break;
        }
        case 'hit': {
          if (!room) return;
          if (room.phase === 'playerDraw' && currentOpponent(room)?.id === me.id) {
            playerHit(room, me);
          } else if (room.phase === 'banker' && bankerOf(room).id === me.id && !me.ai) {
            const err = bankerHit(room);
            if (err) sendError(ws, err);
          } else return sendError(ws, 'Сейчас нельзя брать карту.');
          broadcast(room);
          break;
        }
        case 'stand': {
          if (!room) return;
          if (room.phase === 'playerDraw' && currentOpponent(room)?.id === me.id) {
            playerStand(room, me);
          } else if (room.phase === 'banker' && bankerOf(room).id === me.id && !me.ai) {
            const err = bankerStand(room);
            if (err) sendError(ws, err);
          } else return sendError(ws, 'Сейчас нельзя встать.');
          broadcast(room);
          break;
        }
        default:
          break;
      }
    } catch (e) {
      console.error(e);
      sendError(ws, 'Ошибка сервера: ' + e.message);
    }
  });

  ws.on('close', () => {
    if (room && me) {
      me.connected = false;
      if (me.ws === ws) me.ws = null;
      broadcast(room);
    }
  });
});

server.listen(PORT, () => console.log(`«21 — Очко» сервер слушает порт ${PORT}`));
