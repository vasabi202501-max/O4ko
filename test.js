'use strict';

const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const vm = require('node:vm');
const { spawn, spawnSync } = require('node:child_process');
const { setTimeout: delay } = require('node:timers/promises');
const { test } = require('node:test');
const WebSocket = require('ws');
const profileStore = path.join(os.tmpdir(), `o4ko-test-profiles-${process.pid}.json`);
process.env.PROFILE_DB_PATH = profileStore;
process.env.DATABASE_URL = ''; // тесты никогда не ходят в боевую БД
const TEST_TG_TOKEN = 'o4ko-test-bot-token';
process.env.TELEGRAM_BOT_TOKEN = TEST_TG_TOKEN;
process.env.OWNER_TG_ID = 'peek-diamond-test,diamond-collection-test';
process.env.TELEGRAM_API_BASE = 'http://127.0.0.1:1'; // тесты без сети к Telegram
const { verifyTelegramInitData, _admin, _profileDb, _social, _test, _tasks, _shop } = require('./server');

function signedInitData(fields) {
  const params = new URLSearchParams(fields);
  const pairs = [...params.entries()].sort(([a], [b]) => a.localeCompare(b))
    .map(([key, value]) => key + '=' + value);
  const secret = crypto.createHmac('sha256', 'WebAppData').update(TEST_TG_TOKEN).digest();
  const hash = crypto.createHmac('sha256', secret).update(pairs.join('\n')).digest('hex');
  params.set('hash', hash);
  return params.toString();
}

async function unusedPort() {
  const socket = net.createServer();
  await new Promise((resolve, reject) => {
    socket.once('error', reject);
    socket.listen(0, '127.0.0.1', resolve);
  });
  const { port } = socket.address();
  await new Promise((resolve, reject) => socket.close(err => err ? reject(err) : resolve()));
  return port;
}

test('only explicit public files are served', async t => {
  const port = await unusedPort();
  const privateFile = path.join(__dirname, `.test-private-${process.pid}.json`);
  assert.equal(fs.existsSync(privateFile), false, 'test fixture path must not already exist');
  fs.writeFileSync(privateFile,
    '{"private":{"tgId":"private-id","nick":"Private","balance":100,"stats":{}}}');

  const child = spawn(process.execPath, [path.join(__dirname, 'server.js')], {
    cwd: __dirname,
    env: { ...process.env, PORT: String(port), PROFILE_DB_PATH: privateFile, DATABASE_URL: '' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout.on('data', data => { output += data; });
  child.stderr.on('data', data => { output += data; });

  t.after(async () => {
    if (child.exitCode === null) {
      child.kill('SIGTERM');
      await new Promise(resolve => child.once('exit', resolve));
    }
    fs.rmSync(privateFile, { force: true });
    fs.rmSync(privateFile + '.tmp', { force: true });
  });

  let home;
  for (let attempt = 0; attempt < 50; attempt++) {
    if (child.exitCode !== null) throw new Error(`server exited early:\n${output}`);
    try {
      home = await fetch(`http://127.0.0.1:${port}/`);
      break;
    } catch {
      await delay(100);
    }
  }
  assert.equal(home && home.status, 200, `server did not become ready:\n${output}`);
  assert.equal((await fetch(`http://127.0.0.1:${port}/voice.js`)).status, 200);

  for (const file of ['server.js', 'package.json', path.basename(privateFile)]) {
    assert.equal((await fetch(`http://127.0.0.1:${port}/${file}`)).status, 404, file);
  }
  assert.equal((await fetch(`http://127.0.0.1:${port}/`, { method: 'POST' })).status, 405);
});

test('auto-refill restores selected players to their target at the threshold', () => {
  const profile = {
    tgId: 'refill-test',
    nick: 'Тестер',
    balance: 1000,
    stats: { autoRefillTarget: 15000 },
  };
  const player = { profile, balance: 1000, tournament: false };

  assert.equal(_admin.maybeAutoRefill(player), true);
  assert.equal(player.balance, 15000);
  assert.equal(profile.balance, 15000);
});

test('auto-refill leaves higher balances, disabled players, and tournaments unchanged', () => {
  const aboveThreshold = {
    profile: { tgId: 'above', nick: 'Игрок', balance: 1001, stats: { autoRefillTarget: 15000 } },
    balance: 1001,
    tournament: false,
  };
  const disabled = {
    profile: { tgId: 'disabled', nick: 'Игрок', balance: 500, stats: { autoRefillTarget: 0 } },
    balance: 500,
    tournament: false,
  };
  const tournament = {
    profile: { tgId: 'tournament', nick: 'Игрок', balance: 500, stats: { autoRefillTarget: 15000 } },
    balance: 500,
    tournament: true,
  };

  assert.equal(_admin.maybeAutoRefill(aboveThreshold), false);
  assert.equal(aboveThreshold.balance, 1001);
  assert.equal(_admin.maybeAutoRefill(disabled), false);
  assert.equal(disabled.balance, 500);
  assert.equal(_admin.maybeAutoRefill(tournament), false);
  assert.equal(tournament.balance, 500);
});

test('admin enables auto-refill only for the selected profile', async t => {
  const profiles = _profileDb.getProfiles();
  const selected = {
    tgId: 'auto-refill-selected',
    nick: 'Выбранный',
    username: '',
    balance: 900,
    stats: _profileDb.emptyStats(),
    createdAt: Date.now(),
    updatedAt: Date.now(),
  };
  const untouched = {
    tgId: 'auto-refill-untouched',
    nick: 'Обычный',
    username: '',
    balance: 900,
    stats: _profileDb.emptyStats(),
    createdAt: Date.now(),
    updatedAt: Date.now(),
  };
  profiles[selected.tgId] = selected;
  profiles[untouched.tgId] = untouched;

  t.after(async () => {
    await _profileDb.flushProfiles();
    delete profiles[selected.tgId];
    delete profiles[untouched.tgId];
    fs.rmSync(profileStore, { force: true });
    fs.rmSync(profileStore + '.tmp', { force: true });
  });

  const result = _admin.adminPlayerAction({
    tgId: selected.tgId,
    action: 'setAutoRefill',
    value: 15000,
  });

  assert.equal(result.code, 200);
  assert.equal(selected.stats.autoRefillTarget, 15000);
  assert.equal(selected.balance, 15000);
  assert.equal(selected.stats.adminLog.at(-1).balanceBefore, 900);
  assert.equal(selected.stats.adminLog.at(-1).balanceAfter, 15000);
  const audit = _admin.adminAuditData();
  const auditEntry = audit.items.find(x => x.tgId === selected.tgId);
  assert.ok(auditEntry, 'owner audit feed must include the admin change');
  assert.equal(auditEntry.balanceBefore, 900);
  assert.equal(auditEntry.balanceAfter, 15000);
  const overview = _admin.adminOverviewData();
  assert.ok(overview.registered >= 2, 'overview counts registered profiles');
  assert.ok(Number.isInteger(overview.onlineNow), 'overview reports current online count');
  assert.ok(Number.isInteger(overview.rooms), 'overview reports rooms in memory');
  assert.ok(Number.isInteger(overview.uptimeSeconds) && overview.uptimeSeconds >= 0);
  assert.ok(Number.isFinite(overview.memoryMb) && overview.memoryMb > 0);
  assert.ok(['postgres', 'file'].includes(overview.database));
  assert.equal(untouched.stats.autoRefillTarget, 0);
  assert.equal(untouched.balance, 900);
});

test('banker sees each player’s signed total for the current banker cycle only', () => {
  const banker = { id: 'banker-1' };
  const opponent = { id: 'opponent-1' };
  const primaz = { id: 'primaz-1' };
  const room = { bankerCycleId: banker.id, bankerCycleNet: { [opponent.id]: 300 } };

  _test.recordBankerCycleNet(room, banker, [
    { p: opponent, amount: 500 },
    { p: primaz, amount: 200 },
  ], 'opp');
  _test.recordBankerCycleNet(room, banker, [
    { p: opponent, amount: 700 },
  ], 'banker');

  assert.deepEqual(room.bankerCycleNet, {
    [opponent.id]: 100,
    [primaz.id]: 200,
  });
  assert.deepEqual(_test.bankerCycleNetFor(room, banker, banker), room.bankerCycleNet);
  assert.equal(_test.bankerCycleNetFor(room, opponent, banker), null);

  const nextBanker = { id: 'banker-2' };
  _test.resetBankerCycleNet(room, nextBanker);
  assert.deepEqual(room.bankerCycleNet, {});
});

test('primaz offer starts with the player who lost the most net money to the bank', () => {
  const banker = { id: 'banker', role: 'banker' };
  const lastHand = { id: 'last' };
  const room = {
    settings: { exit: 500 },
    players: [lastHand, { id: 'clockwise-first', balance: 1000 },
      { id: 'biggest-loser', balance: 1000 }, banker,
      { id: 'smaller-loser', balance: 1000 }, { id: 'winner', balance: 1000 }],
    bankerCycleId: banker.id,
    bankerCycleNet: {
      'clockwise-first': -100,
      'biggest-loser': -500,
      'smaller-loser': -200,
      winner: 300,
    },
  };
  assert.deepEqual(_test.primazQueue(room, lastHand),
    ['biggest-loser', 'smaller-loser', 'clockwise-first', 'winner']);
});

test('primaz offer keeps clockwise order when net losses are tied or absent', () => {
  const banker = { id: 'banker' };
  const lastHand = { id: 'last' };
  const room = {
    settings: { exit: 500 },
    players: [lastHand, { id: 'first', balance: 1000 },
      { id: 'second', balance: 1000 }, banker],
    bankerCycleId: banker.id,
    bankerCycleNet: { first: -100, second: -100 },
  };
  assert.deepEqual(_test.primazQueue(room, lastHand), ['first', 'second']);
  room.bankerCycleNet = {};
  assert.deepEqual(_test.primazQueue(room, lastHand), ['first', 'second']);
});

test('new targeted reaction phrases are allow-listed', () => {
  assert.equal(_test.isAllowedPlayerEmote('Голубчик..'), true);
  assert.equal(_test.isAllowedPlayerEmote('Эээ Вася...'), true);
  assert.equal(_test.isAllowedPlayerEmote('неизвестная реплика'), false);
});

test('primaz exit settlement plans reverse-order refunds without mutating source', () => {
  const { planPrimazExit } = _test;
  const contributions = [
    { id: 'a', nick: 'A', amount: 300 },
    { id: 'b', nick: 'B', amount: 400 },
  ];
  const plan = planPrimazExit(1000, 200, 300, contributions, 700);
  assert.equal(plan.ok, true);
  assert.deepEqual(plan.refunds, [{ id: 'b', nick: 'B', amount: 200 }]);
  assert.deepEqual(plan.contributions, [
    { id: 'a', nick: 'A', amount: 300 },
    { id: 'b', nick: 'B', amount: 200 },
  ]);
  assert.equal(plan.total, 500);
  assert.deepEqual(contributions, [
    { id: 'a', nick: 'A', amount: 300 },
    { id: 'b', nick: 'B', amount: 400 },
  ]);
});

test('primaz exit settlement rejects insufficient bank and malformed money atomically', () => {
  const { planPrimazExit } = _test;
  const contributions = [{ id: 'a', nick: 'A', amount: 500 }];
  const insufficient = planPrimazExit(700, 300, 500, contributions, 500);
  assert.equal(insufficient.ok, false);
  assert.match(insufficient.error, /не хватает/);
  const malformed = planPrimazExit(1000.5, 200, 100, contributions, 500);
  assert.equal(malformed.ok, false);
  assert.match(malformed.error, /Некорректные суммы/);
  const missingContributor = planPrimazExit(1000, 200, 300, [
    { id: '', nick: 'Без ID', amount: 100 },
  ], 100);
  assert.equal(missingContributor.ok, false);
  assert.match(missingContributor.error, /список вкладов/);
  const malformedEntry = planPrimazExit(1000, 200, 300, [null], 0);
  assert.equal(malformedEntry.ok, false);
  assert.match(malformedEntry.error, /список вкладов/);

  const inconsistentTotal = planPrimazExit(1000, 200, 300, contributions, 400);
  assert.equal(inconsistentTotal.ok, false);
  assert.match(inconsistentTotal.error, /не совпадает/);
  const missingList = planPrimazExit(1000, 200, 300, null, 0);
  assert.equal(missingList.ok, false);
  assert.match(missingList.error, /список вкладов/);
});

test('players below the minimum stake are ineligible without rescue funds', () => {
  const { canAfford } = _test;
  assert.equal(canAfford({ balance: 99 }, 100), false);
  assert.equal(canAfford({ balance: 100 }, 100), true);
  assert.equal(canAfford({ balance: 500 }, 100), true);
  assert.equal(canAfford({ balance: 99.5 }, 100), false);
  assert.equal(canAfford(null, 100), false);
});

test('32-card deck contains only the approved ranks and values', () => {
  const deck = require('./server').freshDeck();
  assert.equal(deck.length, 32);
  assert.equal(new Set(deck.map(card => card.r + card.s)).size, 32);
  assert.equal(deck.some(card => card.r === '6'), false);
  const values = Object.fromEntries([...new Set(deck.map(card => card.r))]
    .map(rank => [rank, deck.find(card => card.r === rank).v]));
  assert.deepEqual(values, {
    '7': 7, '8': 8, '9': 9, '10': 10, 'В': 2, 'Д': 3, 'К': 4, 'Т': 11,
  });
});

test('two aces are golden 21, but a third card makes the hand total normally', () => {
  const { handTotal, isGolden } = _test;
  const twoAces = [{ r: 'Т', s: '♠', v: 11 }, { r: 'Т', s: '♥', v: 11 }];
  assert.equal(isGolden(twoAces), true);
  assert.equal(handTotal(twoAces), 21);
  const threeCards = [...twoAces, { r: '7', s: '♦', v: 7 }];
  assert.equal(isGolden(threeCards), false);
  assert.equal(handTotal(threeCards), 29);
});



test('Telegram authentication fails closed when the bot token is missing', () => {
  const script = `
    const { verifyTelegramInitData, verifyTelegramLogin } = require('./server');
    const init = verifyTelegramInitData('user=' + encodeURIComponent(JSON.stringify({id: 123})));
    const login = verifyTelegramLogin({id: 123, first_name: 'Тестер'});
    process.stdout.write(JSON.stringify({init, login}));
  `;
  const run = spawnSync(process.execPath, ['-e', script], {
    cwd: __dirname,
    encoding: 'utf8',
    env: { ...process.env, TELEGRAM_BOT_TOKEN: '', DATABASE_URL: '' },
  });
  assert.equal(run.status, 0, run.stderr || run.stdout);
  const result = JSON.parse(run.stdout.slice(run.stdout.indexOf('{')));
  assert.equal(result.init.ok, false);
  assert.equal(result.login.ok, false);
  assert.equal(result.login.code, 'tg_auth_unavailable');
});

test('Telegram Mini App initData requires a fresh, non-future auth_date', () => {
  const now = Math.floor(Date.now() / 1000);
  const user = JSON.stringify({ id: 123456, first_name: 'Тестер' });
  const valid = signedInitData({ user, auth_date: String(now), query_id: 'test-query' });
  assert.equal(verifyTelegramInitData(valid).ok, true);

  const missingDate = signedInitData({ user, query_id: 'test-query' });
  assert.equal(verifyTelegramInitData(missingDate).ok, false);

  const futureDate = signedInitData({
    user, auth_date: String(now + 600), query_id: 'test-query',
  });
  assert.equal(verifyTelegramInitData(futureDate).ok, false);

  const expiredDate = signedInitData({
    user, auth_date: String(now - 8 * 24 * 3600), query_id: 'test-query',
  });
  assert.equal(verifyTelegramInitData(expiredDate).ok, false);
});


test('Telegram Login verification honors an explicitly supplied bot token', () => {
  const script = `
    const crypto = require('node:crypto');
    const { verifyTelegramLogin } = require('./server');
    const token = 'explicit-test-bot-token';
    const data = {
      id: 123456,
      first_name: 'Тестер',
      auth_date: Math.floor(Date.now() / 1000),
    };
    const fields = Object.keys(data).sort().map(key => key + '=' + data[key]).join('\\n');
    const secret = crypto.createHash('sha256').update(token).digest();
    data.hash = crypto.createHmac('sha256', secret).update(fields).digest('hex');
    process.stdout.write(JSON.stringify(verifyTelegramLogin(data, token)));
  `;
  const run = spawnSync(process.execPath, ['-e', script], {
    cwd: __dirname,
    encoding: 'utf8',
    env: { ...process.env, TELEGRAM_BOT_TOKEN: '', DATABASE_URL: '' },
  });
  assert.equal(run.status, 0, run.stderr || run.stdout);
  const result = JSON.parse(run.stdout.slice(run.stdout.indexOf('{')));
  assert.equal(result.ok, true);
  assert.equal(result.verified, true);
});


test('minimum stake preserves 500→100 and scales larger exits by ten percent', () => {
  const { minBetOf } = _test;
  assert.equal(minBetOf({ settings: { exit: 500 } }), 100);
  assert.equal(minBetOf({ settings: { exit: 1000 } }), 100);
  assert.equal(minBetOf({ settings: { exit: 1500 } }), 150);
  assert.equal(minBetOf({ settings: { exit: 5000 } }), 500);
});


test('bank is returned to the banker when no opponent can afford the minimum', () => {
  const banker = { id: 'banker-empty-round', nick: 'Банкир', role: 'banker',
    balance: 1500, hand: [{ r: '7', s: '♠', v: 7 }], waiting: false };
  const brokeOpponent = { id: 'broke-opponent', nick: 'Игрок', role: 'opponent',
    balance: 0, hand: [{ r: '8', s: '♥', v: 8 }], waiting: true };
  const room = {
    players: [banker, brokeOpponent],
    settings: { exit: 500 },
    bank: 500, bankRescueOwn: 0, bankRescueOther: 0,
    currentBet: 0, phase: 'bet', round: 1, stuk: true, stukPending: true,
    bankerMode: 'me', creatorId: banker.id, bots: 0,
    tournament: { minutes: 0, testSec: 0, endsAt: null, timeUp: false, finished: false },
    log: [], discard: [], roundDuels: [], lastRoundBoard: null,
    aceDeal: [], aceWinner: null,
  };

  assert.equal(_test.endRoundWithoutEligibleOpponents(room), false);
  assert.equal(banker.balance, 2000, 'bank must be credited back to the banker');
  assert.equal(room.bank, 0, 'no money may remain locked in the abandoned bank');
  assert.equal(room.phase, 'lobby');
  assert.equal(room.currentBet, 0);
  assert.equal(room.stuk, false);
  assert.deepEqual(banker.hand, []);
  assert.deepEqual(brokeOpponent.hand, []);
  assert.equal(room.discard.length, 0, 'lobby cleanup clears dealt cards instead of keeping a discard pile');
  assert.ok(room.log.some(entry => entry.text.includes('Банк 500 ₽ возвращён Банкиру')));
});


test('browser JavaScript in the active HTML entry point and voice bundle parses', () => {
  const file = 'index.html';
  const html = fs.readFileSync(path.join(__dirname, file), 'utf8');
  const scripts = [...html.matchAll(/<script\b([^>]*)>([\s\S]*?)<\/script\s*>/gi)];
  assert.ok(scripts.length > 0, file + ' must contain an inline application script');
  scripts.forEach(([tag, attrs, body], index) => {
    if (/\\bsrc\\s*=/.test(attrs) || !body.trim()) return;
    assert.doesNotThrow(
      () => new vm.Script(body, { filename: file + '#inline-' + index }),
      file + ' inline script ' + index + ' must parse',
    );
  });
  const voice = fs.readFileSync(path.join(__dirname, 'voice.js'), 'utf8');
  assert.doesNotThrow(() => new vm.Script(voice, { filename: 'voice.js' }));
});


test('WebSocket rejects foreign origins and enforces payload and message limits', async t => {
  const port = await unusedPort();
  const child = spawn(process.execPath, [path.join(__dirname, 'server.js')], {
    cwd: __dirname,
    env: { ...process.env, PORT: String(port), PUBLIC_BASE_URL: 'https://allowed.example',
      WS_ALLOWED_ORIGINS: 'https://extra.example', DATABASE_URL: '',
      PROFILE_DB_PATH: profileStore },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout.on('data', data => { output += data; });
  child.stderr.on('data', data => { output += data; });
  t.after(async () => {
    if (child.exitCode === null) {
      child.kill('SIGTERM');
      await new Promise(resolve => child.once('exit', resolve));
    }
  });

  let ready = false;
  for (let attempt = 0; attempt < 50; attempt++) {
    if (child.exitCode !== null) throw new Error('server exited early: ' + output);
    try {
      const response = await fetch('http://127.0.0.1:' + port + '/');
      if (response.status === 200) { ready = true; break; }
    } catch {}
    await delay(100);
  }
  assert.equal(ready, true, 'server must start before WebSocket checks');

  const rejected = new WebSocket('ws://127.0.0.1:' + port, {
    headers: { Origin: 'https://evil.example' },
  });
  const rejectedError = await new Promise(resolve => {
    rejected.once('error', resolve);
    rejected.once('open', () => resolve(null));
  });
  assert.ok(rejectedError, 'foreign browser origin must not connect');
  assert.match(rejectedError.message, /403/);

  const noisy = new WebSocket('ws://127.0.0.1:' + port, {
    headers: { Origin: 'https://allowed.example' },
  });
  await new Promise((resolve, reject) => {
    noisy.once('open', resolve);
    noisy.once('error', reject);
  });
  const rateClose = new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('message-rate limit did not close the socket')), 3000);
    noisy.once('close', code => { clearTimeout(timer); resolve(code); });
  });
  for (let i = 0; i < 81; i++) noisy.send(JSON.stringify({ type: 'noop' }));
  assert.equal(await rateClose, 1008);

  const oversized = new WebSocket('ws://127.0.0.1:' + port);
  await new Promise((resolve, reject) => {
    oversized.once('open', resolve);
    oversized.once('error', reject);
  });
  const payloadClose = new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('payload limit did not close the socket')), 3000);
    oversized.once('close', code => { clearTimeout(timer); resolve(code); });
  });
  oversized.send('x'.repeat(65 * 1024));
  assert.equal(await payloadClose, 1009);
});


test('browser and server WebSocket message contracts stay in sync', () => {
  const client = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  const server = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  const outgoing = new Set([...client.matchAll(/\btype\s*:\s*['"]([A-Za-z][\w]*)['"]/g)]
    .map(match => match[1]));
  const serverCases = new Set([...server.matchAll(/case\s+['"]([A-Za-z][\w]*)['"]\s*:/g)]
    .map(match => match[1]));
  for (const type of outgoing)
    assert.ok(serverCases.has(type), 'client sends unsupported message: ' + type);

  const emitted = new Set([...server.matchAll(/type\s*:\s*['"]([A-Za-z][\w]*)['"]/g)]
    .map(match => match[1]).filter(type => type !== 'web_app')); // Telegram Bot API payload, не WebSocket-событие клиента
  const handled = new Set([...client.matchAll(/msg\.type\s*===?\s*['"]([A-Za-z][\w]*)['"]/g)]
    .map(match => match[1]));
  for (const type of emitted)
    assert.ok(handled.has(type), 'client does not handle server event: ' + type);
});


test('primaz offer queue advances immediately when its current target leaves', () => {
  const banker = { id: 'b1', nick: 'Банкир', role: 'banker', balance: 2000,
    hand: [], connected: true, ws: {} };
  const opp = { id: 'o1', nick: 'Рука', role: 'opponent', balance: 500,
    hand: [], connected: true, ws: {} };
  const leaving = { id: 'p1', nick: 'Первый', role: 'opponent', balance: 1000,
    hand: [], connected: true, ws: {} };
  const next = { id: 'p2', nick: 'Второй', role: 'opponent', balance: 1000,
    hand: [], connected: true, ws: {} };
  const room = {
    code: 'TEST-PRIMAZ-LEAVE', phase: 'primaz', bank: 1500, currentBet: 500,
    turnSeat: 0, settings: { exit: 500 }, players: [banker, opp, leaving, next],
    creatorId: banker.id, discard: [], log: [],
    stats: { biggestBank: 1500, stukCount: 1, cycles: 0, players: {} },
    primaz: { oppId: opp.id, contributions: [], total: 0, exitTaken: false,
      stage: 'offer', allowed: true, queue: [next.id], offerId: leaving.id,
      passed: [], deadline: Date.now() + 25000 },
    primazTimer: null, primazBotTimers: [], bankRescueOwn: 0, bankRescueOther: 0,
    tournament: { minutes: 0, testSec: 0, endsAt: null, timeUp: false, finished: false },
  };

  _test.leavePlayer(room, leaving);

  assert.equal(room.players.includes(leaving), false);
  assert.deepEqual(room.primaz.queue, []);
  assert.equal(room.primaz.offerId, next.id,
    'the next player must receive the offer immediately, without waiting for timeout');
  assert.equal(room.primaz.stage, 'offer');
  clearTimeout(room.primazTimer);
});

test('banker card peek quota follows rank and expires after 30 banker duels', () => {
  const { bankerPeekQuotaForRank, bankerPeekStatus, consumeBankerPeek } = require('./server')._test;
  assert.equal(bankerPeekQuotaForRank('Залётный'), 0);
  assert.equal(bankerPeekQuotaForRank('Завсегдатай'), 0);
  assert.equal(bankerPeekQuotaForRank('Бывалый'), 1);
  assert.equal(bankerPeekQuotaForRank('Хозяин катрана'), 1);
  assert.equal(bankerPeekQuotaForRank('Держатель банка'), 2);
  assert.equal(bankerPeekQuotaForRank('Легенда хаты'), 2);
  assert.equal(bankerPeekQuotaForRank('Бриллиант'), Infinity);

  const profile = { tgId: 'peek-rank-test', nick: 'Тестер',
    balance: 1000, stats: { leaguePoints: 100, leagueStukV2: 1, leagueRankV3: 1, bankerDuels: 0, bankerPeekUses: [] } };
  const player = { profile };
  const room = { roundDuels: [{}], round: 1 };
  assert.equal(bankerPeekStatus(player, room).remaining, 1);
  assert.equal(consumeBankerPeek(player, room).remaining, 0);
  assert.equal(consumeBankerPeek(player, room).error !== undefined, true);
  profile.stats.bankerDuels = 29;
  assert.equal(bankerPeekStatus(player, room).remaining, 0);
  profile.stats.bankerDuels = 30;
  assert.equal(bankerPeekStatus(player, room).remaining, 1);
});

test('banker peek cannot be used without a profile or before a hand is played', () => {
  const { bankerPeekStatus, consumeBankerPeek } = require('./server')._test;
  assert.equal(bankerPeekStatus({}).quota, 0);
  const profile = { tgId: 'peek-no-cards-test', nick: 'Тестер',
    balance: 1000, stats: { leaguePoints: 100, leagueStukV2: 1, leagueRankV3: 1, bankerDuels: 0, bankerPeekUses: [] } };
  const player = { profile };
  const room = { roundDuels: [], round: 1 };
  assert.equal(bankerPeekStatus(player, room).canPeek, false);
  assert.match(consumeBankerPeek(player, room).error, /нет отыгранных рук/);
});

test('Diamond banker has unlimited card peeks and does not consume quota', () => {
  const { bankerPeekQuotaForRank, bankerPeekStatus, consumeBankerPeek } = require('./server')._test;
  assert.equal(bankerPeekQuotaForRank('Бриллиант'), Infinity);
  const profile = { tgId: 'peek-diamond-test', nick: 'Серый',
    balance: 1000, stats: { leaguePoints: 999999999, leagueStukV2: 999999999,
      leagueRankV3: 999999999, bankerDuels: 0, bankerPeekUses: [] } };
  const player = { profile };
  const room = { roundDuels: [{}], round: 1 };
  const status = bankerPeekStatus(player, room);
  assert.equal(status.rank, 'Бриллиант');
  assert.equal(status.unlimited, true);
  assert.equal(status.canPeek, true);
  for (let i = 0; i < 7; i++) {
    const result = consumeBankerPeek(player, room);
    assert.equal(result.error, undefined);
    assert.equal(result.unlimited, true);
    assert.equal(result.canPeek, true);
  }
  assert.deepEqual(profile.stats.bankerPeekUses, []);
});

test('Diamond rank unlocks every collection item regardless of achievements', () => {
  const { collectionState } = require('./server')._test;
  // The actual owner predicate is exercised through the profile's isOwner rank.
  const profile = { tgId: 'diamond-collection-test', nick: 'Серый',
    balance: 10000, stats: { leaguePoints: 0, leagueStukV2: 1, leagueRankV3: 1,
      ratedDuels: 0, ratedWins: 0, ratedStukWins: 0, ratedGoldenWins: 0,
      collection: { back: 'carved', felt: 'green' } } };
  const state = collectionState(profile);
  assert.equal(state.backs.every(x => x.unlocked), true);
  assert.equal(state.felts.every(x => x.unlocked), true);
});


test('golden 21 beats banker beton 20', () => {
  const { handTotal, isGolden } = require('./server')._test;
  const golden = [{ r: 'Т', s: '♠', v: 11 }, { r: 'Т', s: '♦', v: 11 }];
  const beton = [{ r: '10', s: '♠', v: 10 }, { r: '10', s: '♥', v: 10 }];
  assert.equal(isGolden(golden), true);
  assert.equal(handTotal(golden), 21);
  assert.equal(isGolden(beton), false);
  assert.equal(handTotal(beton), 20);
  assert.ok(handTotal(golden) > handTotal(beton));
});

test('banker petlya (15) and kazna (17) hand totals are exact', () => {
  const { handTotal } = require('./server')._test;
  const petlya = [{ r: '8', s: '♦', v: 8 }, { r: '7', s: '♣', v: 7 }];
  const kazna = [{ r: 'К', s: '♠', v: 4 }, { r: 'Д', s: '♥', v: 3 }, { r: '10', s: '♦', v: 10 }];
  assert.equal(handTotal(petlya), 15);
  assert.equal(handTotal(kazna), 17);
});


test('bet panel: two equal rows, no fraction buttons, dark explains itself', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.equal(html.includes('id="betFrac"'), false);
  assert.equal(html.includes('id="betDoubleBtn"'), false);
  assert.equal(html.includes('data-frac='), false);
  assert.match(html, /id="betActions"[\s\S]*?id="betBtn"[\s\S]*?id="darkBtn"/);
  assert.match(html, /id="betSecondary"[\s\S]*?id="passCardBtn"[^>]*>Пас<\/button>/);
  assert.equal(html.includes('id="skipRoundBtn"'), false, 'дубль «Пропустить круг» убран, остался только «Пас»');
  assert.match(html, /#betActions button\.act\{height:58px!important;min-height:72px!important\}/);
  assert.match(html, /#panel\{min-height:0!important;height:auto!important/);
  assert.match(html, /В тёмную недоступна[\s\S]*?нужно/);
  assert.match(html, /Пас — карта уходит в биту/);
  assert.equal(html.includes('id="tournModes"'), false, 'tournament entry removed from UI');
  assert.match(html, /Осталось[\s\S]*?₽ банка\. Разрешить другим примазаться на остаток\?/);
  assert.match(html, /id="primazAllowBtn">Разрешить<\/button>/);
  assert.match(html, /id="primazDenyBtn">Не разрешать<\/button>/);
  // регрессия 23.12.2026: ряды «Ставка/В тёмную» и «Пас»
  // обязаны жить в РАЗНЫХ grid-строках, иначе ложатся друг на друга
  assert.match(html, /#betActions#betActions\.row\.betActions\{\s*grid-column:1\/3!important;grid-row:2!important\}/);
  assert.match(html, /#betSecondary#betSecondary\.row\.betSecondary\{\s*grid-column:1\/3!important;grid-row:3!important\}/);
  // стол и карты крупные, а не уменьшенные ради наложений
  assert.match(html, /#seats \.seat \.cards \.card\{width:36px!important;height:50px!important\}/);
  assert.match(html, /#myHand \.card\.big\{\s*width:60px!important;height:84px!important\}/);
});

test('rank at the table is a small badge, full rank in player card', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  // знак отличия по уровню ранга вместо текстовой плашки («ДЕРЖА…» у Ser)
  assert.match(html, /const RANK_BADGES = \{/);
  assert.match(html, /'Держатель банка': \['👑', 'r7'\]/);
  assert.match(html, /'Легенда хаты': \['👑', 'r8'\]/);
  assert.match(html, /'Бриллиант': \['💎', 'r9'\]/);
  assert.match(html, /function rankBadgeHTML\(p\)/);
  assert.equal(html.includes("esc(p.honoraryRank.toUpperCase())"), false,
    'no truncated rank text plate at the seat');
  // знак маленький и не перекрывает стол
  assert.match(html, /#seats \.seat \.rankBadge\{position:absolute!important;left:25px!important;top:-8px!important;\s*z-index:6!important;width:18px!important;height:18px!important;/);
  // тап по игроку открывает карточку профиля с полным рангом
  assert.match(html, /function openPlayerProfile\(playerId\)/);
  assert.match(html, /openPlayerProfile\(playerId\)/);
  assert.match(html, /'Ранг: ' \+ esc\(card\.leagueRank \|\| 'Залётный'\)/);
  // жесты: удержание аватарки — голос, клик после удержания подавлен,
  // эмоции — тап по своей аватарке и реакции из карточки игрока
  assert.match(html, /pressTimer: null/); // голос теперь одной кнопкой на весь стол
  assert.match(html, /setEmotePopup\(emotePopup\.classList\.contains\('hidden'\)\)/);
  assert.match(html, /sendEmote\(text, pcPlayerId\)/);
  // серьёзные портреты ботов спрайтом, живых не трогаем
  assert.match(html, /const BOT_PORTRAITS = \{/);
  assert.equal(html.includes('avBatya'), false, 'cartoon bot avatars removed');
  assert.match(html, /'Батя': SKIN_AV\[1\]/);
  assert.match(html, /'Крепкий': SKIN_AV\[6\]/);
  assert.match(html, /background-image:url\('\/bots\.svg'\)/);
  assert.equal(fs.existsSync(path.join(__dirname, 'bots.svg')), true);
});

test('voice TURN: public Open Relay fallback and owner env config', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /turn:openrelay\.metered\.ca:80/);
  assert.match(html, /turn:openrelay\.metered\.ca:443\?transport=tcp/);
  assert.match(html, /turns:openrelay\.metered\.ca:443\?transport=tcp/);
  assert.match(html, /iceTransportPolicy: 'all'/);
  assert.match(html, /state\.turnIceServers/);
  const { _test } = require('./server');
  assert.deepEqual(_test.turnIceServersFromEnv({}), []);
  assert.deepEqual(_test.turnIceServersFromEnv({
    TURN_URLS: 'turn:example.com:3478, turns:example.com:443?transport=tcp',
    TURN_USERNAME: 'u', TURN_CREDENTIAL: 'secret' }),
    [{ urls: ['turn:example.com:3478', 'turns:example.com:443?transport=tcp'],
       username: 'u', credential: 'secret' }]);
  assert.deepEqual(_test.turnIceServersFromEnv({ TURN_URLS: 'turn:x' }), []);
});

test('seating: oval slots keep top seat at edge and center free', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  // явные слоты на шестерых: верхнее место у кромки, боковые по краям
  assert.match(html, /\[18,66\],\[18,32\],\[50,13\],\[82,32\],\[82,66\]/);
  assert.match(html, /#seats \.seat\.posTop\{[^}]*top:2px!important/);
  assert.match(html, /#centerInfo:not\(\.result\)\{[^}]*top:48%!important/);
  // свободные места меньше и бледнее занятых, приглашение сохранено
  assert.match(html, /#seats \.seat\.freeSeat\{[^}]*width:68px!important/);
  assert.match(html, /позвать друга/);
  // реплики верхнего места сбоку, а не в центр и не на заголовок
  assert.match(html, /#seats \.seat\.posTop \.shoutBubble,[^}]*left:calc\(100% \+ 4px\)!important/);
  // верхняя строка короткая, без обрезки баланса
  assert.match(html, /Банк ' \+ fmt\(bank\) \+ ' ₽' \+\s*\(s\.stuk \? ' • СТУК ИДЁТ!' : s\.stukPending \? ' • СТУК СО СЛЕДУЮЩЕГО КРУГА' :\s*bank >= stukSum \? ' • ПОРОГ СТУКА ДОСТИГНУТ'/);
});


test('banker rounds are per banker: new banker starts again from round 1', () => {
  const { room, player } = _test.newRoom('Сергей', false, null, 3, 'ace', false,
    { exit: 500 }, null);
  const [molchun, batya] = room.players.filter(p => p.bot);
  for (const p of room.players) { p.balance = 50000; p.waiting = false; }
  molchun.role = 'banker';
  _test.newCycle(room, true);
  assert.equal(room.bankerRound, 1, 'Molchun first round');
  _test.newRound(room);
  assert.equal(room.bankerRound, 2);
  _test.newRound(room);
  assert.equal(room.bankerRound, 3);
  assert.equal(room.round, 3, 'internal table round keeps counting');
  // банк забрали/цикл закрыт: следующий Банкир по часовой — круги с первого
  _test.newCycle(room, false);
  const second = room.players.find(p => p.role === 'banker');
  assert.notEqual(second.id, molchun.id);
  assert.equal(room.bankerRound, 1, 'new banker starts from round 1');
  assert.equal(room.round, 4, 'internal round is not reset');
  assert.equal(_test.stateFor(room, player).bankerRound, 1,
    'client sees banker round, not table total');
  _test.newRound(room);
  assert.equal(room.bankerRound, 2);
  _test.newCycle(room, false);
  assert.equal(room.bankerRound, 1, 'third banker also from round 1');
  assert.ok(batya);
  _test.leavePlayer(room, player);
});

test('notify queue: one at a time, chat beats bots, error beats chat, chat resumes, stale dropped', async () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  const start = html.indexOf('const NOTIFY_PRIO');
  const end = html.indexOf('function toastPrio');
  assert.ok(start > 0 && end > start);
  const shown = [];
  const sandbox = { window: {}, console, setTimeout, clearTimeout,
    overlaySwitching: false, anyOverlayOpen: () => false,
    state: null, render: () => {}, $: () => ({ classList: { remove() {} } }) };
  vm.createContext(sandbox);
  vm.runInContext(html.slice(start, end), sandbox);
  const q = sandbox.window.__notifyQ;
  const item = (key, prio, ms, ttl) => ({ key, kind: 'test', prio, ms, ttl,
    show: () => shown.push(key), hide: () => {} });
  // реплика бота, затем чат живого игрока перекрывает её,
  // затем ошибка перекрывает чат; после ошибки чат показывается снова,
  // после чата — бот ещё на мгновение
  sandbox.enqueueNotify(item('bot', q.PRIO.bot, 900));
  await delay(10);
  sandbox.enqueueNotify(item('chat', q.PRIO.chat, 900));
  await delay(10);
  assert.equal(q.snapshot().current.key, 'chat', 'chat preempts bot replica');
  sandbox.enqueueNotify(item('error', q.PRIO.error, 200));
  await delay(10);
  assert.equal(q.snapshot().current.key, 'error', 'error preempts chat');
  await delay(2400); // возобновление после перекрытия — ещё на мгновение (~0,9 c)
  assert.deepEqual(shown, ['bot', 'chat', 'error', 'chat', 'bot'],
    'chat resumes after critical, bot resumes after chat');
  // устаревшее второстепенное не показывается
  shown.length = 0;
  sandbox.enqueueNotify(item('result', q.PRIO.result, 70));
  sandbox.enqueueNotify(item('newRound', q.PRIO.newRound, 40, 30));
  await delay(160);
  assert.deepEqual(shown, ['result'], 'stale new-round banner dropped');
  assert.equal(q.snapshot().current, null);
  // чат подряд — по очереди, каждое видно
  shown.length = 0;
  sandbox.enqueueNotify(item('chat1', q.PRIO.chat, 40));
  sandbox.enqueueNotify(item('chat2', q.PRIO.chat, 40));
  await delay(140);
  assert.deepEqual(shown, ['chat1', 'chat2']);
});

test('clean table: no stuk inscription, otboy and voice only in drawer menu', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  // центральная надпись Стука убрана: в центре только банк и круг,
  // Стук виден в верхней строке
  assert.doesNotMatch(html, /s\.stuk \? '<b>ИГРА ЗА ВЕСЬ БАНК<\/b>'/);
  assert.doesNotMatch(html, /s\.stuk \? 'СТУК!' : 'Банк '/);
  // плашки микрофона на столе нет (она ещё и не нажималась: pointer-events:none)
  assert.doesNotMatch(html, /id="voiceHint"/);
  assert.doesNotMatch(html, /Нажми сюда и разреши микрофон/);
  // отбой не на столе, а строкой в меню стола
  assert.doesNotMatch(html, /<div id="roundBoard" class="hidden"/);
  assert.match(html, /<div id="roundBoard" data-drawer-section="drawerMenu"/);
  assert.match(html, /Отбой: ' \+/);
  assert.match(html, /Отбой: 0 карт/);
  // голос включается кнопкой в меню, удержание без разрешения — тост в меню
  assert.match(html, /id="voiceEnableBtn"/);
  assert.match(html, /Включи голос в меню стола \(⋮\)/);
  // меню стола — один раздел за раз, без слоёв-дублей при прокрутке
  assert.match(html, /data-drawer-section="drawerProfile"/);
  assert.match(html, /querySelectorAll\('#drawer \[data-drawer-section\]'\)/);
});


test('guest profile persists and transfers balance, rank points, stats and history once', async t => {
  const { _guest, _profileDb } = require('./server');
  const profiles = _profileDb.getProfiles();
  const visitorId = 'guest-transfer-regression-' + process.pid;
  const tgId = 'tg-transfer-regression-' + process.pid;
  const guest = _guest.ensureGuestProfile(visitorId, 'Гость-тестер', 3000);
  assert.ok(guest);
  assert.equal(guest.balance, 50000, 'new guest starts with 50 000');
  guest.balance = 65000; // гость поднял 15 000 сверх старта
  guest.stats.wins = 3;
  guest.stats.duels = 5;
  guest.stats.leaguePoints = 40;
  guest.stats.history.push({ at: Date.now(), result: 'win', stuk: true, role: 'opponent' });
  _profileDb.saveProfiles(guest);
  assert.equal(_guest.ensureGuestProfile(visitorId, 'Другой ник', 9000).balance, 65000);

  const telegramAuth = require('./server').profileFromInitData(signedInitData({
    user: JSON.stringify({ id: tgId, first_name: 'Telegram-тестер' }),
    auth_date: String(Math.floor(Date.now() / 1000)),
  }));
  assert.ok(telegramAuth && telegramAuth.profile);
  const telegram = telegramAuth.profile;
  assert.equal(telegram.balance, 50000, 'new Telegram profile starts with 50 000');
  assert.equal(_guest.mergeGuestProfileIntoTelegram(visitorId, telegram), true);
  assert.equal(telegram.balance, 65000); // свой старт 50 000 + 15 000 гостевого выигрыша, без задвоения старта
  assert.equal(telegram.stats.wins, 3);
  assert.equal(telegram.stats.duels, 5);
  assert.equal(telegram.stats.leaguePoints, 40);
  assert.equal(telegram.stats.history.length, 1);
  assert.equal(_guest.mergeGuestProfileIntoTelegram(visitorId, telegram), false);
  assert.equal(telegram.balance, 65000, 'repeat auth must not duplicate guest funds or bonus');
  // новая cookie = новый гость, но бонус этому Telegram-аккаунту уже выдан
  const visitor2 = visitorId + '-second-cookie';
  const guest2 = _guest.ensureGuestProfile(visitor2, 'Гость-2', 20000);
  assert.ok(guest2);
  assert.equal(_guest.mergeGuestProfileIntoTelegram(visitor2, telegram), false);
  assert.equal(telegram.balance, 65000, 'second guest cookie must not print money');
  delete profiles['guest:' + visitor2];

  t.after(async () => {
    delete profiles['guest:' + visitorId];
    delete profiles[tgId];
    await _profileDb.flushProfiles();
    fs.rmSync(profileStore, { force: true });
    fs.rmSync(profileStore + '.tmp', { force: true });
  });
});

test('existing profile balance is not topped up to 50 000', async t => {
  const { _guest, _profileDb } = require('./server');
  const profiles = _profileDb.getProfiles();
  const tgId = 'tg-existing-' + process.pid;
  profiles[tgId] = { tgId, nick: 'Старый игрок', username: '', balance: 5000,
    stats: {}, createdAt: Date.parse('2026-12-20T00:00:00Z'), updatedAt: Date.now() };
  const auth = require('./server').profileFromInitData(signedInitData({
    user: JSON.stringify({ id: tgId, first_name: 'Старый игрок' }),
    auth_date: String(Math.floor(Date.now() / 1000)),
  }));
  assert.equal(auth.profile.balance, 5000, 'existing profile unchanged');
  // гость с нетронутым стартом существующему профилю ничего не печатает
  const visitorId = 'guest-existing-' + process.pid;
  const guest = _guest.ensureGuestProfile(visitorId, 'Гость', 2000);
  assert.equal(guest.balance, 50000);
  _guest.mergeGuestProfileIntoTelegram(visitorId, auth.profile);
  assert.equal(auth.profile.balance, 5000, 'guest start grant does not print into existing profile');
  t.after(async () => {
    delete profiles['guest:' + visitorId];
    delete profiles[tgId];
    await _profileDb.flushProfiles();
  });
});

test('guest who lost down to 30 000 still gets own 50 000 Telegram start', async t => {
  const { _guest, _profileDb } = require('./server');
  const profiles = _profileDb.getProfiles();
  const visitorId = 'guest-lost-' + process.pid;
  const tgId = 'tg-lost-' + process.pid;
  const guest = _guest.ensureGuestProfile(visitorId, 'Гость', 2000);
  guest.balance = 30000; // проиграл 20 000 из стартовых 50 000
  const auth = require('./server').profileFromInitData(signedInitData({
    user: JSON.stringify({ id: tgId, first_name: 'Новый игрок' }),
    auth_date: String(Math.floor(Date.now() / 1000)),
  }));
  assert.equal(auth.profile.balance, 50000);
  _guest.mergeGuestProfileIntoTelegram(visitorId, auth.profile);
  assert.equal(auth.profile.balance, 50000, 'guest loss does not eat the Telegram start');
  t.after(async () => {
    delete profiles['guest:' + visitorId];
    delete profiles[tgId];
    await _profileDb.flushProfiles();
  });
});

test('second-round pass sends the card to the discard and preserves the banker card', () => {
  const bankerCard = { r: 'К', s: '♠', v: 4 };
  const passedCard = { r: '8', s: '♥', v: 8 };
  const nextCard = { r: '9', s: '♦', v: 9 };
  const banker = { id: 'banker', role: 'banker', hand: [bankerCard] };
  const first = { id: 'first', role: 'opponent', hand: [passedCard] };
  const next = { id: 'next', role: 'opponent', hand: [{ r: '7', s: '♣', v: 7 }] };
  const room = {
    phase: 'bet', round: 2, stuk: false, turnSeat: 0,
    currentBet: 0, bank: 500, deck: [nextCard], discard: [], settings: { exit: 500 },
    flexId: null, tournament: { timeUp: false },
    players: [banker, first, next], log: [],
  };

  assert.equal(_test.playerPass(room, first), null);
  assert.deepEqual(room.deck, [nextCard]);
  assert.deepEqual(room.discard, [passedCard]);
  assert.deepEqual(first.hand, []);
  assert.equal(room.turnSeat, 1);
  assert.equal(room.phase, 'bet');
  assert.equal(room.currentBet, 0);
  assert.deepEqual(banker.hand, [bankerCard]);
  assert.equal(room.log.some(x => /8♥|8 of|8\s*♥/.test(x.text)), false);
});

test('three consecutive unanswered turns lift a player from the table; a manual turn resets the count', () => {
  const { markAfkAuto, markAfkManual } = require('./server')._test;
  const room = { round: 4 };
  const player = { id: 'afk-player', role: 'opponent' };
  assert.equal(markAfkAuto(room, player), false);
  assert.equal(player.afkMisses, 1);
  assert.equal(markAfkAuto(room, player), false);
  assert.equal(player.afkMisses, 2);
  assert.equal(markAfkAuto(room, player), true);
  assert.equal(player.afkMisses, 3);
  markAfkManual(room, player);
  assert.equal(player.afkMisses, 0);
  assert.equal(markAfkAuto(room, player), false);
});

test('pass is always available on own bet turn, including first round and stuk', () => {
  const card = { r: '8', s: '♥', v: 8 };
  const bankerCard = { r: 'К', s: '♠', v: 4 };
  const banker = { id: 'banker', role: 'banker', hand: [bankerCard] };
  const player = { id: 'player', role: 'opponent', hand: [card] };
  const next = { id: 'next', role: 'opponent', hand: [{ r: '7', s: '♣', v: 7 }] };
  const makeRoom = (round, stuk) => ({
    phase: 'bet', round, stuk, turnSeat: 0, currentBet: 0, bank: 500,
    deck: [], discard: [], flexId: null, tournament: { timeUp: false },
    settings: { exit: 500 }, stats: { players: {}, cycles: 0, stukCount: 0, biggestBank: 0 },
    players: [banker, player, next], log: [],
  });
  const firstRoom = makeRoom(1, false);
  player.hand = [card];
  assert.equal(_test.playerPass(firstRoom, player), null, 'pass in first round too');
  assert.deepEqual(firstRoom.discard, [card]);
  player.hand = [card];
  const stukRoom = makeRoom(2, true);
  assert.equal(_test.playerPass(stukRoom, player), null);
  assert.deepEqual(stukRoom.deck, []);
  assert.deepEqual(stukRoom.discard, [card]);
  assert.deepEqual(banker.hand, [bankerCard]);
  assert.equal(stukRoom.turnSeat, 1);
});


test('dark all-in does not deduct money when both deck and discard are empty', () => {
  const { playerDark } = require('./server')._test;
  const banker = { id: 'dark-empty-banker', nick: 'Банкир', role: 'banker',
    balance: 2000, hand: [{ r: '7', s: '♠', v: 7 }], waiting: false };
  const player = { id: 'dark-empty-player', nick: 'Игрок', role: 'opponent',
    balance: 1200, hand: [{ r: '8', s: '♥', v: 8 }], waiting: false };
  const room = {
    phase: 'bet', turnSeat: 0, players: [banker, player],
    bank: 1000, currentBet: 100, deck: [], discard: [],
    settings: { exit: 500 }, log: [], darkHand: null,
  };

  const error = playerDark(room, player);

  assert.match(error, /Колода и отбой пусты/);
  assert.equal(player.balance, 1200, 'the all-in amount must not be deducted');
  assert.equal(room.currentBet, 100, 'the existing bet must remain unchanged');
  assert.equal(room.darkHand, null, 'no hidden hand may be created without a card');
});

test('dark all-in deals exactly one hidden card and passes directly to the banker, including the last hand', () => {
  const { playerDark } = require('./server')._test;
  const hidden = { r: '9', s: '♦', v: 9 };
  const banker = { id: 'dark-banker', nick: 'Банкир', role: 'banker',
    balance: 2000, hand: [{ r: '7', s: '♠', v: 7 }], waiting: false };
  const player = { id: 'dark-player', nick: 'Игрок', role: 'opponent',
    balance: 1200, hand: [{ r: '8', s: '♥', v: 8 }], waiting: false };
  const room = {
    phase: 'bet', turnSeat: 0, players: [banker, player],
    bank: 1000, currentBet: 0, deck: [hidden], discard: [],
    settings: { exit: 500 }, log: [], darkHand: null,
    stats: { players: {} },
  };

  assert.equal(playerDark(room, player), null);
  assert.equal(room.phase, 'playerDraw', 'heads-up dark hand stays open for hidden draws');
  assert.equal(player.balance, 200, 'default dark bet is capped at the bank');
  assert.equal(room.currentBet, 1000);
  assert.equal(player.hand.length, 1, 'the visible first card must remain unchanged');
  assert.deepEqual(room.darkHand.cards, [hidden], 'exactly one card is held outside the visible hand');
  assert.equal(room.deck.length, 0);
  assert.equal(playerDark(room, player, true), null, 'the player can finish the dark draw');
  assert.equal(room.phase, 'banker');
  assert.equal(room.darkHand.cards.length, 1, 'a second hidden card is not added when the deck is empty');
});


test('dark is rejected when balance is below the whole bank', () => {
  const { playerDark } = require('./server')._test;
  const banker = { id: 'dark-poor-banker', nick: 'Банкир', role: 'banker',
    balance: 2000, hand: [{ r: '7', s: '♠', v: 7 }], waiting: false };
  const player = { id: 'dark-poor-player', nick: 'Игрок', role: 'opponent',
    balance: 18000, hand: [{ r: '8', s: '♥', v: 8 }], waiting: false };
  const next = { id: 'dark-poor-next', nick: 'Следующий', role: 'opponent',
    balance: 18000, hand: [{ r: '9', s: '♣', v: 9 }], waiting: false };
  const room = {
    phase: 'bet', turnSeat: 0, players: [banker, player, next],
    bank: 20000, currentBet: 0, deck: [{ r: '9', s: '♦', v: 9 }], discard: [],
    settings: { exit: 500 }, log: [], darkHand: null, stats: { players: {} },
  };
  const error = playerDark(room, player);
  assert.match(error, /нужно 20\s000 ₽, у тебя 18\s000 ₽/);
  assert.equal(player.balance, 18000);
  assert.equal(room.currentBet, 0);
  assert.equal(room.darkHand, null);
  assert.equal(room.deck.length, 1, 'card must not be dealt on rejected dark');
});

test('primaz contribution is not refunded when contributor leaves', () => {
  const banker = { id: 'pb', nick: 'Банкир', role: 'banker', balance: 2000,
    hand: [], connected: true, ws: {} };
  const opp = { id: 'po', nick: 'Рука', role: 'opponent', balance: 500,
    hand: [], connected: true, ws: {} };
  const contributor = { id: 'pc', nick: 'Вкладчик', role: 'opponent', balance: 800,
    hand: [], connected: true, ws: {} };
  const room = {
    code: 'TEST-PRIMAZ-NOREFUND', phase: 'primaz', bank: 20000, currentBet: 18000,
    turnSeat: 0, settings: { exit: 500 }, players: [banker, opp, contributor],
    creatorId: banker.id, discard: [], log: [],
    stats: { biggestBank: 20000, stukCount: 1, cycles: 0, players: {} },
    primaz: { oppId: opp.id, contributions: [{ id: contributor.id, nick: contributor.nick, amount: 2000, player: contributor }],
      total: 2000, exitTaken: false, stage: 'offer', allowed: true, queue: [], offerId: null,
      passed: [], deadline: Date.now() + 25000 },
    primazTimer: null, primazBotTimers: [], bankRescueOwn: 0, bankRescueOther: 0,
    tournament: { minutes: 0, testSec: 0, endsAt: null, timeUp: false, finished: false },
  };
  _test.leavePlayer(room, contributor);
  assert.equal(contributor.balance, 800, 'contribution must not come back on leave');
  assert.equal(room.primaz.total, 2000);
  assert.equal(room.primaz.contributions.length, 1);
  assert.equal(room.players.includes(contributor), false);
  clearTimeout(room.primazTimer);
});

test('tournaments are disabled server-side and tournament stack never syncs to profile', () => {
  const profile = { tgId: 'tourn-off-' + process.pid, nick: 'Тестер', balance: 7000, stats: {} };
  const { room, player } = _test.newRoom('Тестер', false, null, 0, 'me', false,
    { exit: 500, tournamentMinutes: 30, tournamentSec: 60 }, profile);
  assert.equal(room.tournament.minutes, 0);
  assert.equal(room.tournament.testSec, 0);
  assert.equal(room.settings.tournamentMinutes, 0);
  player.tournament = true;
  player.balance = 20000;
  _test.syncProfile(player);
  assert.equal(profile.balance, 7000, 'tournament balance must not overwrite profile');
  _test.leavePlayer(room, player);
});

test('owner balance floor privilege is restored', () => {
  const profile = { tgId: 'peek-diamond-test', nick: 'Владелец', balance: 3200,
    stats: { rescueDebt: 5000 } };
  const player = { profile, balance: 3200, tournament: false };
  _test.syncProfile(player);
  assert.equal(player.balance, 10000, 'owner balance is quietly raised to the 10000 floor');
  assert.equal(profile.balance, 10000);
  assert.equal(profile.stats.rescueDebt, 0, 'owner rescue debt is written off');
  assert.ok(!profile.stats.ownerFloorCredit,
    'floor top-up is not a credit: nothing is repaid from winnings');
});

test('owner floor: never below 10000, win adds in full (video 31.12.2026)', () => {
  // Слово владельца 31.12.2026: «деньги плюсовались выигрыш, но не
  // опускалось меньше десяти». Видео: баланс 12 300, ставка 3 500
  // проиграна → 10 000 (не 8 800); ва-банк 2 500 выигран, выплата
  // 5 000 плюсуется полностью → 15 000.
  const profile = { tgId: 'peek-diamond-test', nick: 'Сергей Сергеевич',
    balance: 12300, stats: { ownerFloorCredit: 3700 } };
  const player = { profile, balance: 12300, tournament: false };
  player.balance -= 3500; // ставка списана при постановке
  _test.syncProfile(player); // broadcast после ставки
  assert.equal(player.balance, 10000, 'floor quietly tops the balance up');
  // проигрыш: ставка ушла в банк, выплаты нет, баланс остаётся на пороге
  _test.syncProfile(player);
  assert.equal(player.balance, 10000);
  player.balance -= 2500; // ва-банк на остаток банка
  _test.syncProfile(player);
  assert.equal(player.balance, 10000, 'floor tops up again during the hand');
  player.balance += 5000; // вклад назад + выплата 1 к 1 из банка
  _test.syncProfile(player);
  assert.equal(player.balance, 15000,
    'win adds in full on top of the floor, no repayment');
  assert.equal(profile.balance, 15000);
  assert.ok(!profile.stats.ownerFloorCredit,
    'legacy floor credit is written off, never repaid');
  // обычному игроку порог не применяется: деньги из воздуха не создаются
  const guest = { tgId: 'regular-' + process.pid, nick: 'Игрок',
    balance: 8800, stats: {} };
  const guestPlayer = { profile: guest, balance: 8800, tournament: false };
  _test.syncProfile(guestPlayer);
  assert.equal(guestPlayer.balance, 8800, 'floor is owner-only by OWNER_TG_ID');
  assert.equal(guest.balance, 8800);
});

test('one profile is seated at only one table', () => {
  const profile = { tgId: 'one-table-' + process.pid, nick: 'Тестер', balance: 7000, stats: {} };
  assert.equal(_test.seatedRoomOf(profile), null);
  const { room, player } = _test.newRoom('Тестер', false, null, 0, 'me', false,
    { exit: 500 }, profile);
  assert.equal(_test.seatedRoomOf(profile), room);
  _test.leavePlayer(room, player);
  assert.equal(_test.seatedRoomOf(profile), null);
});

test('voice chat recipients: table-wide only, to live seated humans', () => {
  const mk = (id, extra) => ({ id, nick: id, connected: true,
    ws: { readyState: 1 }, ...extra });
  const me = mk('me'), friend = mk('friend'), third = mk('third');
  const bot = mk('bot', { bot: true }), ai = mk('ai', { ai: true });
  const watcher = mk('watcher', { waiting: true });
  const gone = mk('gone', { ws: { readyState: 3 } });
  const room = { players: [me, friend, third, bot, ai, watcher, gone] };
  assert.equal(_test.voiceRecipients(room, me, 'friend'), null, 'whisper removed: table-wide only');
  assert.deepEqual(_test.voiceRecipients(room, me, 'table').map(p => p.id),
    ['friend', 'third'], 'bots, ai, watchers and disconnected get no voice');
  assert.equal(_test.voiceRecipients(room, me, 'bot'), null);
  assert.equal(_test.voiceRecipients(room, me, 'watcher'), null);
  assert.equal(_test.voiceRecipients(room, me, 'me'), null);
  assert.equal(_test.voiceRecipients(room, bot, 'friend'), null, 'bots cannot speak');
  assert.equal(_test.voiceRecipients(room, watcher, 'table'), null, 'watchers cannot speak');
  assert.equal(_test.voiceRecipients(room, mk('outsider'), 'friend'), null,
    'player from another table cannot signal');
  assert.equal(_test.voiceRecipients(room, me, 'gone'), null);
});

test('voice signaling over WebSocket is table-wide only and reaches seated humans', async t => {
  const port = await unusedPort();
  const child = spawn(process.execPath, [path.join(__dirname, 'server.js')], {
    cwd: __dirname,
    env: { ...process.env, PORT: String(port), DATABASE_URL: '',
      PROFILE_DB_PATH: profileStore },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout.on('data', data => { output += data; });
  child.stderr.on('data', data => { output += data; });
  t.after(async () => {
    if (child.exitCode === null) {
      child.kill('SIGTERM');
      await new Promise(resolve => child.once('exit', resolve));
    }
  });
  let ready = false;
  for (let attempt = 0; attempt < 50; attempt++) {
    if (child.exitCode !== null) throw new Error('server exited early: ' + output);
    try {
      const response = await fetch('http://127.0.0.1:' + port + '/');
      if (response.status === 200) { ready = true; break; }
    } catch {}
    await delay(100);
  }
  assert.equal(ready, true, 'server must start');

  const client = async () => {
    // гостю нужен visitor-cookie, как у браузера после открытия страницы
    const home = await fetch('http://127.0.0.1:' + port + '/');
    const cookie = (home.headers.getSetCookie()[0] || '').split(';')[0];
    return new Promise((resolve, reject) => {
      const ws = new WebSocket('ws://127.0.0.1:' + port, { headers: { Cookie: cookie } });
      const inbox = [];
      ws.on('message', raw => { try { inbox.push(JSON.parse(raw)); } catch {} });
      ws.once('open', () => resolve({ ws, inbox }));
      ws.once('error', reject);
    });
  };
  const waitFor = async (inbox, pred, label) => {
    for (let i = 0; i < 50; i++) {
      const hit = inbox.find(pred);
      if (hit) return hit;
      await delay(100);
    }
    throw new Error('timeout waiting for ' + label);
  };

  const a = await client();
  a.ws.send(JSON.stringify({ type: 'create', nick: 'ГолосА', bots: 0,
    bankerMode: 'me', open: false, settings: { exit: 500 } }));
  const joinedA = await waitFor(a.inbox, m => m.type === 'joined', 'A joined');
  const stateA = await waitFor(a.inbox, m => m.type === 'state', 'A state');
  const b = await client();
  b.ws.send(JSON.stringify({ type: 'join', code: stateA.code, nick: 'ГолосБ' }));
  const joinedB = await waitFor(b.inbox, m => m.type === 'joined', 'B joined');
  const c = await client();
  c.ws.send(JSON.stringify({ type: 'join', code: stateA.code, nick: 'ГолосВ' }));
  const joinedC = await waitFor(c.inbox, m => m.type === 'joined', 'C joined');
  await delay(200);

  // личный шёпот убран: сигнал одному игроку не доставляется никому
  a.ws.send(JSON.stringify({ type: 'voiceSignal', to: joinedB.playerId,
    kind: 'talkStart' }));
  await delay(300);
  assert.equal(b.inbox.some(m => m.type === 'voiceSignal'), false,
    'whisper must be dropped, table-wide only');
  assert.equal(c.inbox.some(m => m.type === 'voiceSignal'), false);

  // голос столу: получают B и C
  a.ws.send(JSON.stringify({ type: 'voiceSignal', to: 'table', kind: 'offer',
    payload: { type: 'offer', sdp: 'v=0 test' } }));
  const offerB = await waitFor(b.inbox,
    m => m.type === 'voiceSignal' && m.kind === 'offer', 'table offer to B');
  const offerC = await waitFor(c.inbox,
    m => m.type === 'voiceSignal' && m.kind === 'offer', 'table offer to C');
  assert.equal(offerB.scope, 'table');
  assert.equal(offerC.payload.sdp, 'v=0 test');

  // чужой без стола сигналить не может
  const d = await client();
  d.ws.send(JSON.stringify({ type: 'voiceSignal', to: joinedB.playerId, kind: 'talkStart' }));
  await delay(300);
  assert.equal(b.inbox.filter(m => m.type === 'voiceSignal' && m.kind === 'talkStart').length, 0,
    'outsider signal must be dropped');
  for (const x of [a, b, c, d]) x.ws.close();
});


test('tasks: streak, daily claim once, guest blocked, cap, day reset', () => {
  const profiles = _profileDb.getProfiles();
  const mk = (id, guest) => profiles[id] = { tgId: id, nick: 'T' + id, username: '',
    balance: 1000, stats: _profileDb.emptyStats(), isGuest: !!guest,
    createdAt: Date.now(), updatedAt: Date.now() };
  const now = Date.parse('2026-12-23T12:00:00Z'); // 16:00 Europe/Samara
  const today = _tasks.taskDayKey(now);
  const yesterday = _tasks.taskDayKey(now - 86400e3);
  const prof = mk('task-user-1');
  // серия: первый день 1 500, повторный клейм не печатает
  let res = _tasks.claimTask(prof, 'streak', now);
  assert.equal(res.reward, 1500); assert.equal(prof.balance, 2500);
  res = _tasks.claimTask(prof, 'streak', now);
  assert.ok(res.error); assert.equal(prof.balance, 2500);
  // вчера забрал день 1 — сегодня день 2 на 3 000 (лестница +1 500)
  const prof2 = mk('task-user-2');
  prof2.stats.tasks.streakDay = 1; prof2.stats.tasks.streakLastClaim = yesterday;
  assert.equal(_tasks.tasksState(prof2, now).streak.todayDay, 2);
  assert.equal(_tasks.claimTask(prof2, 'streak', now).reward, 3000);
  // пропуск дня сбрасывает серию на день 1
  const prof3 = mk('task-user-3');
  prof3.stats.tasks.streakDay = 5;
  prof3.stats.tasks.streakLastClaim = _tasks.taskDayKey(now - 3 * 86400e3);
  assert.equal(_tasks.tasksState(prof3, now).streak.todayDay, 1);
  // после 7-го дня цикл заново
  const prof4 = mk('task-user-4');
  prof4.stats.tasks.streakDay = 7; prof4.stats.tasks.streakLastClaim = yesterday;
  assert.equal(_tasks.tasksState(prof4, now).streak.todayDay, 1);
  // дневное задание: прогресс сервером, клейм один раз
  for (let i = 0; i < 10; i++) _tasks.recordTaskProgress(prof, 'hands10', now);
  assert.equal(_tasks.claimTask(prof, 'hands10', now).reward, 3000);
  assert.equal(prof.balance, 5500);
  assert.ok(_tasks.claimTask(prof, 'hands10', now).error);
  assert.equal(prof.balance, 5500);
  // невыполненное не оплачивается
  assert.ok(_tasks.claimTask(prof, 'stukWin', now).error);
  // дневной сброс: вчерашний прогресс сегодня не виден
  prof.stats.tasks.daily.date = yesterday;
  const st = _tasks.tasksState(prof, now);
  assert.equal(st.daily.find(x => x.id === 'hands10').progress, 0);
  assert.equal(st.date, today);
  // гостю задания недоступны
  const guest = mk('guest:task-guest', true);
  assert.equal(_tasks.tasksState(guest, now).guest, true);
  assert.ok(_tasks.claimTask(guest, 'streak', now).error);
  assert.equal(guest.balance, 1000);
  // дневной потолок 25 000; день 7 (10 500) сам в потолок не упирается
  assert.deepEqual(_tasks.TASK_STREAK_REWARDS, [1500, 3000, 4500, 6000, 7500, 9000, 10500]);
  assert.equal(_tasks.TASK_DAILY_CAP, 25000);
  const prof5 = mk('task-user-5');
  _tasks.tasksState(prof5, now);
  prof5.stats.tasks.earned.total = 24000;
  assert.ok(_tasks.claimTask(prof5, 'streak', now).error);
  assert.equal(prof5.balance, 1000);
});

test('tasks: referral pays both after first hand, once, no self-invite', () => {
  const profiles = _profileDb.getProfiles();
  const mk = id => profiles[id] = { tgId: id, nick: 'R' + id, username: '',
    balance: 50000, stats: _profileDb.emptyStats(),
    createdAt: Date.now(), updatedAt: Date.now() };
  const referrer = mk('ref-host-1'), friend = mk('ref-friend-1');
  assert.equal(_tasks.attachReferral(friend, 'ref-host-1'), true);
  assert.equal(_tasks.attachReferral(friend, 'ref-host-1'), false); // уже привязан
  const solo = mk('ref-solo-1');
  assert.equal(_tasks.attachReferral(solo, 'ref-solo-1'), false); // сам себя нельзя
  assert.equal(_tasks.attachReferral(solo, 'no-such-user'), false);
  assert.equal(_tasks.payReferralIfFirstHand(friend), true);
  assert.equal(friend.balance, 65000);
  assert.equal(referrer.balance, 65000);
  assert.equal(referrer.stats.tasks.referrals, 1);
  assert.equal(_tasks.payReferralIfFirstHand(friend), false); // второй раз не платит
  assert.equal(friend.balance, 65000);
  assert.equal(referrer.balance, 65000);
});

test('i18n: dictionaries complete, autodetect, switcher, mic permission UX', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  const m = html.match(/window\.__I18N_DICT__=(\{.*?\});<\/script>/s);
  assert.ok(m, 'i18n dict embedded');
  const dict = JSON.parse(m[1]);
  const langs = ['en', 'es', 'de', 'fr', 'pt', 'tr'];
  assert.deepEqual(Object.keys(dict).sort(), [...langs].sort());
  const keySets = langs.map(l => new Set(Object.keys(dict[l])));
  for (let i = 1; i < langs.length; i++)
    assert.deepEqual([...keySets[i]].sort(), [...keySets[0]].sort(),
      langs[i] + ' keys match en');
  for (const l of langs) {
    assert.ok(Object.keys(dict[l]).length > 1200, l + ' dictionary size');
    assert.ok(Object.values(dict[l]).every(v => String(v).trim()), l + ' no empty');
    for (const term of ['Банк', 'Стук', 'Петля', 'В тёмную', 'Пас', 'Банкир',
                        'Держатель банка', 'Задания', 'Приведи друга', 'Язык'])
      assert.ok(dict[l][term], l + ' has ' + term);
  }
  assert.equal(dict.en['Банк'], 'Pot');
  // автоопределение: Telegram language_code -> navigator -> fallback,
  // ручной выбор в localStorage важнее авто
  assert.match(html, /language_code/);
  assert.match(html, /navigator\.language/);
  assert.match(html, /ochko-lang/);
  assert.match(html, /class="langSwitcher"/);
  assert.doesNotMatch(html, /'ar'/); // арабский владелец отменил
  // микрофон: разрешение заранее кнопкой, отпускание диалог не отменяет
  assert.match(html, /id="voiceEnableBtn"/);
  assert.match(html, /Микрофон разрешён — нажми, чтобы говорить всему столу/);
});

test('tidy menu, clean table, bank medallion (owner video 23.12.2026)', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  // связь с разработчиками: Telegram и почта кликабельной ссылкой (владелец 01.01.2027)
  assert.match(html, /Связь с разработчиками<\/span><a href="https:\/\/t\.me\/GENTLEMAN21IGRA"[^>]*>@GENTLEMAN21IGRA<\/a><a href="mailto:vasabi202501@gmail\.com">vasabi202501@gmail\.com<\/a>/);
  // порядок меню: профиль -> катраны сразу -> сесть -> быстрая игра ->
  // настройки у верха -> задания -> языки -> установка приложения в самом низу
  const order = ['id="profileBox"', 'class="tablesHead"', 'id="createBtn"',
                 'id="quickBar"', 'details class="settings"', 'id="tasksBtn"',
                 'id="pwaInstallCard"']
    .map(x => html.indexOf(x));
  assert.ok(order.every((v, i) => v > 0 && (i === 0 || v > order[i - 1])),
    'menu order tidy: ' + order.join(','));
  // одна карточка профиля, без дублей между кнопками
  assert.match(html, /class="profMain"/);
  assert.match(html, /class="profSub"/);
  // дубли на столе убраны: событие не повторяет статус/результат/пузырь,
  // «Ходит X» только в статусе сверху
  assert.match(html, /const evDup =/);
  assert.match(html, /classList\.toggle\('evEmpty', evDup\)/);
  assert.doesNotMatch(html, /waitLine'\)\.textContent = botTurnShown \? '' : activeStatus/);
  // своё добавление: большая звезда-роза ветров под игроками, медальона нет
  // (владелец 23.12.2026: «квадрат на круге» убрать, звезду ещё больше,
  //  под картами и балансами, пусть крутится под ними)
  assert.match(html, /Золотой медальон-компас как на фото владельца/);
  assert.match(html, /лепестки — тоже лучи/);
  assert.match(html, /@keyframes medSpinRev/);
  assert.match(html, /#roseMark \.medInner\{transform-origin:50px 50px;animation:medSpin 360s linear infinite!important\}/);
  assert.match(html, /#roseMark \.medOuter\{[^}]*animation:medSpinRev 110s/);
  assert.doesNotMatch(html, /от себя: медальон банка/);
  assert.match(html, /classList\.toggle\('stuk', !!s\.stuk && !isResult\)/);
  // звезда — отдельный слой в tableWrap ДО мест, а не внутри centerInfo
  assert.ok(html.indexOf('id="roseMark"') > 0 &&
    html.indexOf('id="roseMark"') < html.indexOf('id="seats"') &&
    html.indexOf('id="seats"') < html.indexOf('id="centerInfo"'),
    'roseMark must sit before seats and outside centerInfo');
  // звезда на весь стол, под местами (z-index ниже #seats), крутится transform-ом
  assert.match(html, /#roseMark\{width:min\(24vw,34dvh,230px\)!important/);
  assert.match(html, /#tableWrap>#roseMark\{[^}]*z-index:1!important/);
  assert.match(html, /#seats\{[^}]*z-index:14!important/);
  assert.match(html, /prefers-reduced-motion:reduce/);
  // центр без плашки: прозрачный, без рамки и тени-коробки, текст поверх звезды
  assert.match(html, /#tableWrap>#centerInfo,#tableWrap>#centerInfo\.result,#tableWrap>#centerInfo\.stuk\{\s*background:transparent!important;border:none!important/);
  // на Стуке звезда теплее светится, надписи в центре нет
  assert.match(html, /#tableWrap:has\(>#centerInfo\.stuk\)>#roseMark\{/);
  assert.match(html, /#seats \.seat\.active \.plate\{/);
  // оповещения над розой — только буквы без рамок/плашек (владелец 23.12.2026)
  assert.match(html, /оповещения над розой — только буквы, без рамок/);
  assert.match(html, /#toast,#voiceBar,#voiceHint,#statusLine,#eventLine,\s*#seats \.seat \.shoutBubble,#seats \.seat \.reactBubble,\s*#cutOverlay \.cutBox,#cutOverlay \.cutLabel\{\s*background:transparent!important/);
  assert.match(html, /#seats \.seat \.shoutBubble::before,#seats \.seat \.reactBubble::before\{\s*content:none!important/);
  // аватарка владельца — только по isOwner (сервер: OWNER_TG_ID), не по нику
  assert.match(html, /if \(p\.isOwner\)\s*return '<span class="ownerAvatar"/);
  assert.match(html, /avatarHTML\(\{ bot: card\.bot, nick: card\.nick, isOwner: card\.isOwner, avatar: card\.avatar \}\)/);
  assert.match(html, /avatarHTML\(\{ nick: me\.nick, isOwner: me\.isOwner, avatar: me\.avatar \}\)/);
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.match(srv, /\['\/owner\.svg', 'owner\.svg'\]/);
  assert.match(srv, /function isOwnerProfile\(prof\) \{\s*return !!\(prof && prof\.tgId && OWNER_TG_IDS\.has\(String\(prof\.tgId\)\)\);/);
  assert.ok(fs.existsSync(path.join(__dirname, 'owner.svg')), 'owner.svg in repo');
  // кнопки действий в тосте остаются кнопками
  assert.match(html, /#toast button\{[^}]*border-radius:999px/);
});

test('real table sounds and deck shuffle between rounds', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  // никакой синтезированной полифонии: осцилляторов в игре нет
  assert.equal(html.includes('createOscillator'), false);
  assert.match(html, /настоящие звуки стола \(живые записи, без синтеза\)/);
  assert.match(html, /jdminny, 655008, CC BY 4\.0/);
  const sfx = fs.readFileSync(path.join(__dirname, 'sfx.js'), 'utf8');
  for (const n of ['card','chip','win','coins','bills','mug','knock','thud','pack','bust','golden','shuffle','shuffleLong']) {
    assert.ok(sfx.includes(n + ":'data:audio/mpeg;base64,"), 'sfx.js has ' + n);
  }
  assert.match(sfx, /jdminny 655008 CC BY 4\.0/);
  assert.match(srv, /\['\/sfx\.js', 'sfx\.js'\]/);
  assert.match(html, /function playSfx\(name, vol\)/);
  assert.match(html, /sfxPreload\(\)/);
  // тасовка между кругами: обычный 2,6 c, Стук 4,4 c с резкой и звуком
  assert.match(html, /тасовка колоды между кругами/);
  assert.match(html, /Мешаем колоду…/);
  assert.match(html, /Стук! Мешаем как следует…/);
  assert.match(html, /ms: shuffleLong \? 3400 : 2000/);
  assert.match(html, /sndShuffle\(shuffleLong\)/);
  assert.match(html, /@keyframes riffleL/);
  assert.match(html, /@keyframes deckCut/);
});

test('oval table edge to edge, no black frames, golden stuk without red', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  // стол овалом, все круги медальона в разные стороны
  assert.match(html, /#tableWrap\{border-radius:20px!important\}/);
  assert.match(html, /#roseMark \.medTicks\{animation:medSpin 90s/);
  assert.match(html, /#roseMark \.medCenter\{animation:medSpinRev 55s/);
  // золотой Стук с пульсацией, красного акцента нет
  assert.match(html, /body\.scene-stuk #tableWrap\{animation:stukFire2 2\.6s/);
  const stukCss = html.slice(html.lastIndexOf('body.scene-stuk #tableWrap{'));
  assert.doesNotMatch(stukCss, /rgba\(255,(0|3[0-9]|4[0-9]),/);
});

test('menu without room code, club crest, faster bots', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  // код только на закрытом катране, на открытом заголовок без кода
  assert.match(html, /id="lobbyTitle">Катран</);
  assert.match(html, /УСТАНОВИТЬ ПРИЛОЖЕНИЕ/);
  assert.match(html, /👥 Пригласить друга/);
  // новый герб владельца сверху главной: щит, корона, лавры, веер карт и пика
  assert.match(html, /<img src="\/gerb\.svg\?v=19" alt="Герб клуба 21 Джентльмен"/);
  assert.match(html, /новый герб владельца сверху целиком/);
  assert.match(html, /#login \.heroEmblem\{width:min\(210px,66vw\)!important;height:auto!important;aspect-ratio:1064\/876!important/);
  assert.match(html, /#login \.heroEmblem img\{[^}]*object-fit:contain!important/);
  assert.doesNotMatch(html, /heroEmblemSVG|gentGold/);
  assert.ok(fs.existsSync(path.join(__dirname, 'gerb.svg')), 'gerb.svg in repo');
  assert.match(srv, /\['\/gerb\.svg', 'gerb\.svg'\]/);
  // боты примерно вдвое быстрее
  assert.match(srv, /room\.stuk \? 1600 \+ Math\.random\(\) \* 800 : 900 \+ Math\.random\(\) \* 500/);
  assert.match(srv, /pace\(room\.stuk \? 1400 : 900\)/);
  assert.match(srv, /pace\(primazStakes\.length \? 3500 : wasDarkBet \? 3400 : 3200\)/);
  // lite легче: вращения медленнее, пульсация Стука выключена
  assert.match(html, /body\.lite #roseMark \.medInner\{animation-duration:420s!important\}/);
  assert.match(html, /body\.lite\.scene-stuk #tableWrap\{animation:none/);
});

test('menu tables first, install bottom, nick only at registration, owner shield crest', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  // столы сразу под профилем, до кнопки старта; установка внизу меню
  assert.ok(html.indexOf('id="tablesList"') > html.indexOf('id="profileBox"'));
  assert.ok(html.indexOf('id="tablesList"') < html.indexOf('id="createBtn"'));
  assert.ok(html.indexOf('id="pwaInstallCard"') > html.indexOf('id="tablesList"'));
  assert.match(html, /#login\{display:flex!important;flex-direction:column!important;overflow-y:auto/);
  // ник только при регистрации, смена в профиле, личность по Telegram ID
  assert.match(html, /body:not\(\.nick-register\) #login #nick\{display:none!important\}/);
  assert.match(html, /profileNickSaveBtn/);
  assert.match(html, /type: 'setNick'/);
  assert.match(srv, /case 'setNick':/);
  assert.match(srv, /stats\.nickChosen = 0; \/\/ ник напишет сам при регистрации/);
  // одобренный владельцем герб-щит внедрён сверху главной, прежний SVG убран
  assert.doesNotMatch(html, /shFlourish|heroEmblemSVG/);
  assert.match(html, /src="\/gerb\.svg\?v=19" alt="Герб клуба 21 Джентльмен"/);
});

test('splash passport sketch 2, nav pinned bottom, screens truly hidden', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  // Старая заставка удалена из HTML и публичных файлов сервера.
  assert.doesNotMatch(html, /splash\.svg|splashPassport/);
  assert.match(html, /#splash\{display:none!important\}/);
  assert.doesNotMatch(srv, /splash\.svg/);
  // навигация закреплена строго снизу
  assert.match(html, /#mainNav\{position:fixed!important;left:0!important;right:0!important;bottom:0!important/);
  // экраны прячутся по-настоящему, меню и лобби не накладываются
  assert.match(html, /#login\.hidden,#lobby\.hidden,#socialScreen\.hidden,#game\.hidden\{display:none!important\}/);
});

test('final patch v4 by meaning: honest stuk outcome, no nick at own seat, frameless', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  // честный Стук: итог только после реального prev.stuk, объявление — при старте
  assert.match(html, /const prevStuk = !!prev\.stuk;/);
  assert.match(html, /Стук отбит! Банкир ' \+ prevBanker\.nick \+ ' забрал банк '/);
  assert.match(html, /Стук взят! Банк раздербанили — новый Банкир '/);
  assert.match(html, /Мешаем колоду… Новый Банкир ' \+ bankerP\.nick/);
  // отклонено по PDF владельца: ник в своё место внизу не возвращаем
  assert.doesNotMatch(html, /installClub21FinalPatchV4/);
  assert.doesNotMatch(html, /__club21FinalPatchV4/);
  // дубль имени над столом убран, строка событий фиксированной высоты
  assert.match(html, /#game #ownerStrip\{display:none!important\}/);
  assert.match(html, /#eventLine\.evEmpty\{display:flex!important;visibility:hidden!important\}/);
  // тасовка/результат выше центра и без рамок-плашек
  assert.match(html, /#cutOverlay\{align-items:flex-start!important/);
  assert.match(html, /#tableWrap>#centerInfo\.result\{top:38%!important\}/);
  assert.match(html, /финальный патч v4 по смыслу/);
  // лобби непрозрачно, навигация снизу, экраны изолированы
  assert.match(html, /#lobby:not\(\.hidden\)\{background:/);
});

test('watchdog anti-hang, heartbeat, one invite, turn countdown', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.match(srv, /сторожевой круг/);
  assert.match(srv, /room\.botTimerAt/);
  assert.match(srv, /case 'ping':/);
  assert.match(html, /lastPongAt/);
  assert.match(html, /token: saved\.token, \.\.\.authFields\(\)/);
  assert.doesNotMatch(html, /lobbyFriendsBtn/);
  assert.match(html, /id="lobbyShareBtn"/);
  assert.match(html, /id="turnCountdown"/);
});

test('clear hand outcome: winner gold, loser dim, amounts at seats, no drawer dupes', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /isLoser \? \['lose', '−' \+ fmt\(duelBet\)/);
  assert.match(html, /'🏆 \+' \+ fmt\(duelBet\)/);
  assert.match(html, /выиграл ' \+ fmt\(s\.lastShowdown\.bet/);
  assert.match(html, /\.seat\.winner \.plate\{box-shadow:0 0 0 2px #f3d882/);
  assert.match(html, /\.seat\.loser \.plate/);
  assert.doesNotMatch(html, /data-goto="drawerStats">📊 Статистика вечера/);
  assert.match(html, /details\.settings\[open\]\{bottom:78px!important/);
});

test('showdown privacy: third parties see no cards or totals, primaz sees both hands', () => {
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.match(srv, /Третьим НЕ отдаём ничьи карты и суммы рук/);
  assert.match(srv, /function showdownFor\(room, me\)/);
  assert.match(srv, /function redactShowdown\(sd, me\)/);
  // функционально: все роли после исхода
  const { showdownFor } = require('./server')._test;
  const oppHand = [{ r: 'В', s: '♠', v: 2 }, { r: '9', s: '♥', v: 9 }];
  const bankerHand = [{ r: 'К', s: '♣', v: 4 }, { r: '6', s: '♦', v: 6 }];
  const mk = result => ({ lastShowdown: { oppId: 'o', bankerId: 'b', result,
    oppNick: 'Игрок', bankerNick: 'Банкир', bet: 6000, tag: 'beton',
    oppHand, bankerHand, oppTotal: 11, bankerTotal: 10, headline: 'Бетон 20 · Банкир +6 000 ₽',
    reason: '11 против 10', primaz: [{ id: 'pr', nick: 'П', amount: 100 }] } });
  // третий при любом исходе: ничьих карт и сумм, только победитель и деньги
  for (const result of ['banker', 'opp']) {
    const third = showdownFor(mk(result), { id: 'third' });
    assert.deepEqual(third.oppHand, [null, null]);
    assert.deepEqual(third.bankerHand, [null, null]);
    assert.equal(third.oppTotal, null); assert.equal(third.bankerTotal, null);
    assert.equal(third.tag, null, 'tag would leak hand total (beton=20)');
    assert.doesNotMatch(third.headline, /Бетон|20|11|10/);
    assert.match(third.headline, /\+6\s000 ₽/);
    assert.doesNotMatch(third.reason, /11|10/);
  }
  // участники и примазавшийся видят обе руки
  for (const id of ['o', 'b', 'pr']) {
    const v = showdownFor(mk('opp'), { id });
    assert.deepEqual(v.oppHand, oppHand); assert.deepEqual(v.bankerHand, bankerHand);
  }
  assert.match(srv, /roundBoard: roundBoardFor\(room, me\)/);
  // До исхода Банкир карты и сумму соперника НЕ видит.
  assert.doesNotMatch(srv, /me\.id === banker\.id && cur && p\.id === cur\.id/);
  assert.match(srv, /Банкир до исхода карты соперника не видит/);
});

test('ace banker choice: clean table, avatars and names, one caption, no empty panel', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /ACE-CLEAN-TABLE/);
  assert.match(html, /<h2>Ищем туз буби \(Т♦\)…<\/h2>/);
  assert.doesNotMatch(html, /class="aceKicker"/);
  assert.match(html, /aceAv\.className = 'aceAvatar'/);
  assert.match(html, /body\.scene-ace #panel/);
  assert.match(html, /#aceDeal \.aceItem\{background:transparent!important;border:0!important/);
});

test('first round video: dark reveal never hangs, result always shown, no overlaps', () => {
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(srv, /darkRevealAt = Date\.now\(\)/);
  assert.match(srv, /раскрытие тёмной не висит/);
  assert.match(srv, /pace\(primazStakes\.length \? 3500 : wasDarkBet \? 3400 : 3200\)/);
  assert.match(html, /ниже результата руки: итог сначала, тасовка после/);
  assert.match(html, /#seats \.seat \.cards \.card\+\.card\{margin-left:-19px/);
  assert.match(html, /Твоя рука: /);
});

test('owner voice video: start above invite, own name, shuffle between rounds, calm dark reveal', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  // лобби: «Начать игру» выше «Пригласить друга» (голос владельца)
  assert.ok(html.indexOf('id="startBtn"') < html.indexOf('id="lobbyShareBtn"'));
  // имя на своём месте за столом (голос: «Имя где моё, Сергей Бриллиант»)
  assert.doesNotMatch(html, /\(isMe \? '' : '<span class="nickRow">'/);
  assert.match(html, /#seats \.seat\.me \.nick\{max-width:160px!important/);
  // настройки в потоке меню, без просвечивания; один переключатель языка в меню
  assert.match(html, /#login details\.settings\{position:static!important/);
  assert.equal((html.match(/<div class="langSwitcher" data-no-i18n><\/div>/g) || []).length, 1);
  // тасовка только между кругами, не посреди игры
  assert.match(html, /тасовка только между кругами/);
  assert.match(html, /state\.currentBet > 0 \|\| \(state\.turnSeat \|\| 0\) > 0/);
  assert.match(html, /shufflingNow/);
  // кнопки хода не зависают серыми: сторож actionLock
  assert.match(html, /actionLockAt/);
  assert.match(html, /Date\.now\(\) - actionLockAt > 2500/);
  // раскрытие тёмной спокойное, итог после тёмной долгий
  assert.match(srv, /pace\(2600\)/);
  assert.match(html, /darkBet \? 3400 : 3200/);
});

test('smooth video: only rose spins slowly, bank taken is clear, no sharp resets', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  // крутится только роза ветров и медленно, кольца неподвижны
  assert.match(html, /#roseMark \.medInner\{transform-origin:50px 50px;animation:medSpin 360s linear infinite!important\}/);
  assert.match(html, /#roseMark \.medOuter,#roseMark \.medTicks,#roseMark \.medCenter\{animation:none!important\}/);
  assert.match(html, /#tableWrap>#roseMark svg\{animation:none!important\}/);
  // понятно, сбит банк или нет, и кто забрал
  assert.match(html, /Банк сбит!/);
  assert.match(html, /банк у Банкира/);
  assert.match(html, /prev\.lastShowdown\.oppNick \+ ' забрал банк/);
  // плавные переходы, тасовка компактнее и не перекрывает банк
  assert.match(html, /#cutOverlay\{transition:opacity \.5s ease\}/);
  assert.match(html, /#tableWrap\.shufflingNow #centerInfo\{opacity:0!important;visibility:hidden!important/);
  // ставка удержанием ускоряется, шаг кратен минимуму, кнопок ×2/½ нет
  assert.match(html, /удержание — сумма плавно ускоряется/);
  assert.doesNotMatch(html, /id="betDouble"|id="betHalf"|id="betAll"/);
  // таймер Банкира-бота не теряется
  assert.match(srv, /room\.aiTimer = setTimeout\(\(\) => \{\s*room\.aiTimer = null;/);
});


test('primaz video: rose very slow only, table to frames, primaz outcome long and clear', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.match(html, /animation:medSpin 360s linear infinite!important/);
  assert.match(html, /#roseMark \.medOuter,#roseMark \.medTicks,#roseMark \.medCenter\{animation:none/); assert.doesNotMatch(html, /splashRose|splash21/);
  assert.match(html, /#tableWrap\{border-radius:20px!important\}/);
  assert.match(html, /На чём стали: /);
  assert.match(html, /Примаз ' \+ c\.nick/);
  assert.match(html, /primaz\.length\) \? 3500/);
  assert.match(srv, /primazStakes\.length \? 3500/);
  assert.match(srv, /aiTimerAt/);
  assert.match(html, /#primazInfo\{white-space:normal!important/);
  assert.match(html, /#login \.langSwitcher\{flex-wrap:nowrap!important/);
});

test('shuffle captions: new banker not new round, stuk shuffles well', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  // смена Банкира — «новый Банкир», «новый круг» в тасовке нет
  assert.match(html, /'Мешаем колоду… Новый Банкир ' \+ bankerP\.nick/);
  assert.doesNotMatch(html, /Мешаем колоду… Новый круг/);
  assert.doesNotMatch(html, /Пересдача всем новым кругом/);
  // Стук пришёл — мешаем как следует; обычный круг — просто мешаем
  assert.match(html, /Стук! Мешаем как следует… круг за весь банк/);
  assert.match(html, /: 'Мешаем колоду…';/);
  // смена Банкира определяется по id, не по нику
  assert.match(html, /prevBanker\.id !== bankerP\.id/);
  // красная плашка перебора убрана, голос и диалог не налезают
  assert.match(html, /badge\.className = 'outcomeBadge gold'/);
  assert.match(html, /#voiceBar\{top:auto!important;bottom:21%!important/);
  assert.match(html, /#leaveModal\{z-index:300!important/);
  assert.match(html, /#drawer \.langSwitcher\{flex-wrap:nowrap!important/);
});

test('vabank and browser mic: whole bank open, mic retry with lock hint', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /id="vabankBtn"/);
  assert.match(html, /Ва-банк<br>/);
  assert.match(html, /send\(\{ type: 'bet', amount: state\.bank \}\)/);
  assert.match(html, /Ва-банк недоступен/);
  assert.match(html, /#betActions\{ display:grid!important;grid-template-columns:1\.25fr 1fr!important/);
  // микрофон в браузере: повторная попытка, подсказка про замок, тост не поверх результата
  assert.match(html, /return md\.getUserMedia\(\{ audio: true \}\)/);
  assert.match(html, /замок в адресной строке → Микрофон → Разрешить/);
  assert.match(html, /if \(\/микрофон\|голос\/i\.test\(text\)\) return 12/);
  assert.match(html, /body\.lite \*\{box-shadow:none!important/);
});

test('mic corner button visible one tap', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /id="micCornerBtn"/);
  assert.match(html, /micCornerBtn.*onclick = \(\) => voiceEnable\(\)/s);
  assert.match(html, /#micCornerBtn\{right:8px!important/);
});

test('voice press target bigger than avatar', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /inset:-14px;border-radius:50%/);
  assert.match(html, /touch-action:none!important;-webkit-touch-callout:none/);
});

test('main page hero: emblem whole, captions visible, no cut header', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /главная страница: герб целиком/);
  assert.match(html, /#login \.hero\{max-height:none!important;overflow:visible!important/);
  assert.match(html, /новый герб владельца сверху целиком/);
  assert.match(html, /#login \.heroEmblem\{width:min\(210px,66vw\)!important;height:auto!important;aspect-ratio:1064\/876!important/);
  assert.ok(html.lastIndexOf('новый герб владельца') > html.lastIndexOf('главная страница: герб целиком'));
  assert.match(html, /#login #refreshTables\{flex:0 0 auto!important/);
  // финальный слой шапки идёт после режущего max-height:104px
  assert.ok(html.lastIndexOf('герб целиком') > html.lastIndexOf('max-height:104px'));
});

test('fix-club21 patch by meaning: afk thrice, drawer, mic hint, short labels, stuk last hand', () => {
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.equal((srv.match(/трижды не ответил вовремя/g) || []).length, 3);
  assert.doesNotMatch(srv, /дважды не ответил|событий не ответил/);
  assert.match(html, /#drawer\{position:fixed;inset:auto 0 0 0;padding:16px;\}/);
  assert.match(html, /Разреши микрофон для Telegram в настройках телефона/);
  assert.match(html, /замок в адресной строке → Микрофон → Разрешить\.',\n      null, 3600\)/);
  assert.match(html, /Ва-банк недоступен<br><span class="actSub">нужно ' \+ fmt\(s\.bank\) \+ ' ₽<\/span>'/);
  assert.match(html, /В тёмную недоступна<br><span class="actSub">нужно ' \+ fmt\(s\.bank\) \+ ' ₽<\/span>'/);
  assert.match(html, /Стук, последняя рука: ставь сколько есть — откроется примаз\./);
  assert.match(html, /#betActions button\.act\{font-size:16px!important/);
  assert.match(html, /mySeatNow\.isLastHand && s\.you\.balance < s\.bank/);
});

test('rectangular table by owner marker: corners wide, names whole', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /стол по маркеру владельца/);
  assert.match(html, /#tableWrap\{position:relative\}/);
  assert.match(html, /#tableWrap::before\{inset:10px 6px!important/);
  assert.match(html, /6: \[\{ x: 50, y: 13\.5 \}, \{ x: 81, y: 29 \}, \{ x: 81, y: 66 \}, \{ x: 50, y: 85 \}, \{ x: 19, y: 66 \}, \{ x: 19, y: 29 \}\]/);
  assert.match(html, /#toast\{left:50%!important;max-width:min\(88vw,330px\)!important/);
  assert.match(html, /#eventLine\{height:auto!important;min-height:20px!important;max-height:none!important;\n  white-space:normal!important/);
  // финальный слой прямоугольного стола после круглого border-radius:50%/44%
  assert.ok(html.lastIndexOf('TABLE-SAMPLE') > html.lastIndexOf('прямоугольный по углам'));
});

test('reliability patch: explicit return in playerHit, banker leave guard', () => {
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  const hit = srv.slice(srv.indexOf('function playerHit'), srv.indexOf('function playerSkipRound'));
  assert.match(hit, /settleDuel\(room, opp, 'banker', `Перебор соперника \(\$\{t\}\)\.`, 'bustOpp'\);\n    return null;/);
  assert.match(hit, /settleDuel\(room, opp, 'opp', '21 у соперника — мгновенная победа\.', '21'\);\n    return null;/);
  assert.match(srv, /const cur = currentOpponent\(room\);\n      if \(cur\) \{\n        const rescuePart = Math\.min\(rescueDebtOf\(cur\), room\.currentBet\);/);
  assert.doesNotMatch(srv, /rescueDebtOf\(currentOpponent\(room\)\)/);
  assert.equal(fs.existsSync(path.join(__dirname, '.github/workflows/node-tests.yml')), false);
  assert.equal(fs.existsSync(path.join(__dirname, '.github/workflows/test.yml')), false);
});

test('design-polish by meaning: club chrome, brass nav, no red/blur center', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /<meta name="theme-color" content="#04150d">/);
  assert.match(html, /tg\.setHeaderColor\('#0a100e'\)/);
  assert.match(html, /tg\.setBackgroundColor\('#0a100e'\)/);
  assert.match(html, /tg\.setBottomBarColor\('#0a100e'\)/);
  assert.match(html, /tg\.disableVerticalSwipes\(\)/);
  assert.match(html, /design-polish по смыслу 24\.12/);
  assert.match(html, /#mainNav\{background-color:#0d0906;/);
  assert.match(html, /button\.act\.primary,#hitBtn,#startBtn,#fastStartBtn\{/);
  assert.match(html, /#seats \.seat\.banker \.plate\{background:linear-gradient\(180deg,#e8c878,#b8903a\)!important;/);
  assert.match(html, /@media \(display-mode:standalone\)/);
  assert.match(html, /@media \(prefers-reduced-motion:reduce\)\{\n  #mainNav button,\.tableCard\{transition:none!important\}/);
  const polish = html.slice(html.lastIndexOf('design-polish по смыслу 24.12'));
  assert.doesNotMatch(polish, /#b33a44|rgba\(200, ?80, ?90\)|backdrop-filter:blur|#centerInfo\{[^}]*border/);
  // финальный слой после прямоугольного стола, стол не уменьшен
  assert.ok(html.lastIndexOf('design-polish по смыслу 24.12') > html.lastIndexOf('стол по маркеру владельца'));
});

test('admin finance feed combines duel history and recorded balance events', () => {
  const { _admin, _profileDb } = require('./server');
  const profiles = _profileDb.getProfiles();
  const id = 'admin-finance-test-' + process.pid;
  const prof = { tgId: id, nick: 'ФинансовыйТест', username: 'finance_test',
    balance: 52000, stats: _profileDb.emptyStats(), createdAt: Date.now(), updatedAt: Date.now() };
  prof.stats.history = [{ at: Date.now() - 1000, code: 'TEST21', role: 'opponent',
    foeNick: 'БанкирТест', result: 'win', bet: 2000, net: 2000, ratedNet: 2000, stuk: true, tag: '21' }];
  prof.stats.balanceLog = [{ id: 'evt-test', at: Date.now(), type: 'task_reward',
    before: 50000, after: 52000, delta: 2000, note: 'Награда за тест' }];
  profiles[id] = prof;
  try {
    const data = _admin.adminFinanceData('finance_test', 20);
    assert.equal(data.total, 2);
    assert.equal(data.items[0].kind, 'task_reward');
    assert.equal(data.items[0].delta, 2000);
    assert.ok(data.items.some(x => x.kind === 'duel' && x.delta === 2000 && /TEST21/.test(x.note)));
    assert.equal(data.positive, 4000);
    assert.equal(data.duelNet, 2000);
  } finally { delete profiles[id]; }
});

test('admin rejects guest profile modifications', () => {
  const { _guest, _admin, _profileDb } = require('./server');
  const profiles = _profileDb.getProfiles();
  const visitorId = 'admin-guest-block-' + process.pid;
  const guest = _guest.ensureGuestProfile(visitorId, 'Гость', 2000);
  const res = _admin.adminPlayerAction({
    tgId: guest.tgId,
    action: 'setBalance',
    value: 99000,
  });
  assert.equal(res.code, 404);
  assert.equal(guest.balance, 50000);
  delete profiles[guest.tgId];
});

test('service worker is a no-stale-shell killer, caches nothing', () => {
  const sw = fs.readFileSync(path.join(__dirname, 'sw.js'), 'utf8');
  assert.match(sw, /NO-STALE-SHELL/);
  assert.match(sw, /caches\.delete\(key\)/);
  assert.match(sw, /registration\.unregister\(\)/);
  assert.match(sw, /client\.navigate\(client\.url\)/);
  assert.doesNotMatch(sw, /addEventListener\('fetch'/);
  assert.doesNotMatch(sw, /caches\.open/);
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.doesNotMatch(html, /serviceWorker\.register/);
  assert.match(html, /noStaleShellV19/);
});

test('patch bundle: dark reveal timer stored and cleaned, chat reactions guarded, rules synced', () => {
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(srv, /darkRevealTimer: null/);
  assert.match(srv, /room\.darkRevealTimer = setTimeout/);
  assert.match(srv, /clearTimeout\(room\.darkRevealTimer\)/);
  assert.match(srv, /room\.darkHand = null; room\.darkRevealRequested = false/);
  assert.match(srv, /if \(!item\.reactions \|\| typeof item\.reactions !== 'object'\) item\.reactions = \{\}/);
  assert.match(html, /Стартовый баланс нового игрока и гостя/);
  assert.match(html, /карт хватает всем/);
  assert.doesNotMatch(html, /Если колода закончилась посреди круга/);
});


test('video bugs: shuffle hides bank center, outcome badges only in result phase', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  // финальный слой после всех opacity:.25 — центр при тасовке скрыт полностью
  const hide = '#tableWrap.shufflingNow #centerInfo{opacity:0!important;visibility:hidden!important}';
  assert.ok(html.includes(hide));
  // плашки исхода строго в фазе результата, дальше нейтральное «Отыграл»
  assert.match(html, /const showOutcome = s\.phase === 'result' && !!s\.lastShowdown;/);
  assert.match(html, /const isWinner = showOutcome &&/);
  assert.match(html, /const isLoser = showOutcome && !isWinner &&/);
  assert.match(html, /played \? \['played', 'Отыграл'\]/);
});

test('виброотклик за 15 секунд до конца своего хода, один раз', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.ok(html.includes('lastVibe15Deadline'), 'guard от повторов на одном ходе');
  assert.ok(html.includes('state.turnActorId === myId && leftMs15 <= 15000 && leftMs15 > 14000'), 'только свой ход и ровно окно 15 секунд');
  assert.ok(html.includes('navigator.vibrate([140, 70, 140])'), 'заметный паттерн вибрации');
});

test('видео вечер: строка событий не под микрофоном, итог в центре компактно', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.ok(html.includes('#eventLine{padding:2px 56px!important}'));
  assert.ok(html.includes('#tableWrap>#centerInfo.result{width:min(62%,232px)!important'));
});

test('rank up bot message: only telegram profile and only on increase', async t => {
  const profiles = _profileDb.getProfiles();
  const prof = { tgId: 'rank-up-test', nick: 'Рамиль', username: 'Ram_84',
    balance: 50000, stats: _profileDb.emptyStats(),
    createdAt: Date.now(), updatedAt: Date.now() };
  profiles[prof.tgId] = prof;
  t.after(async () => { await _profileDb.flushProfiles(); delete profiles[prof.tgId]; });
  const msg = _admin.rankUpMessage(prof, 'Залётный', 'Легенда хаты');
  assert.match(msg, /ранг в хате увеличен: теперь ты «Легенда хаты»/);
  assert.match(msg, /Рамиль/);
  assert.equal(_admin.rankUpMessage(prof, 'Легенда хаты', 'Гость'), null);
  assert.equal(_admin.rankUpMessage(prof, 'Гость', 'Гость'), null);
  assert.equal(_admin.rankUpMessage({ ...prof, isGuest: true }, 'Залётный', 'Гость'), null);
  assert.equal(_admin.rankUpMessage({ ...prof, tgId: 'guest:x' }, 'Залётный', 'Гость'), null);
  // админка поднимает титул — ранг вырос, действие проходит
  const res = _admin.adminPlayerAction({ tgId: prof.tgId, action: 'setTitle', value: 'Легенда хаты' });
  assert.equal(res.code, 200);
  assert.equal(prof.stats.titleOverride.rank, 'Легенда хаты');
});


test('telegram stars shop: packs, payload signature, idempotent credit, guests rejected', async t => {
  assert.deepEqual(_shop.CHIP_PACKS.map(p => [p.chips, p.stars]),
    [[10000, 25], [50000, 99], [150000, 249], [500000, 749]]);
  const profiles = _profileDb.getProfiles();
  const prof = { tgId: '777001', nick: 'Покупатель', username: '',
    balance: 50000, stats: _profileDb.emptyStats(),
    createdAt: Date.now(), updatedAt: Date.now() };
  profiles[prof.tgId] = prof;
  t.after(async () => { await _profileDb.flushProfiles(); delete profiles[prof.tgId]; });

  const pack = _shop.chipPackById('chips50k');
  const payload = _shop.starsPayload(prof, pack, 'nonce123');
  assert.ok(Buffer.byteLength(payload) <= 128);
  assert.equal(_shop.parseStarsPayload(payload).pack.id, 'chips50k');
  assert.equal(_shop.parseStarsPayload(payload.replace('chips50k', 'chips500k')), null,
    'подмена пакета ломает подпись');
  assert.equal(_shop.parseStarsPayload('garbage'), null);

  const payment = { currency: 'XTR', total_amount: 99,
    invoice_payload: payload, telegram_payment_charge_id: 'charge-test-1' };
  const first = _shop.creditStarsPurchase(777001, payment);
  assert.equal(first.ok, true);
  assert.equal(first.duplicate, false);
  assert.equal(prof.balance, 100000);
  assert.equal(prof.stats.purchases.length, 1);
  assert.equal(prof.stats.purchases[0].id, 'charge-test-1');
  assert.equal(prof.stats.starsSpent, 99);
  assert.equal(prof.stats.chipsBought, 50000);

  // повторная доставка того же платежа (webhook retry) не печатает фишки
  const again = _shop.creditStarsPurchase(777001, payment);
  assert.equal(again.ok, true);
  assert.equal(again.duplicate, true);
  assert.equal(prof.balance, 100000);
  assert.equal(prof.stats.purchases.length, 1);

  // чужая оплата, неверная сумма и валюта не начисляются
  assert.ok(_shop.creditStarsPurchase(777002,
    { ...payment, telegram_payment_charge_id: 'charge-x' }).error);
  assert.ok(_shop.creditStarsPurchase(777001,
    { ...payment, total_amount: 25, telegram_payment_charge_id: 'charge-y' }).error);
  assert.ok(_shop.creditStarsPurchase(777001,
    { ...payment, currency: 'RUB', telegram_payment_charge_id: 'charge-z' }).error);
  assert.equal(prof.balance, 100000);

  // гостям покупка недоступна
  const guestInv = await _shop.createStarsInvoice(
    { tgId: 'guest:abc', isGuest: true, nick: 'Гость' }, 'chips10k');
  assert.match(guestInv.error, /только для Telegram-профилей/);
  const badPack = await _shop.createStarsInvoice(prof, 'chips999');
  assert.match(badPack.error, /Такого пакета/);

  // pre_checkout: валидный счёт подтверждается, подменённый отклоняется
  // (tgApi в тестах без сети вернёт null, но логика валидации видна по ok)
  const pcqOk = await _shop.handleTelegramUpdate({ pre_checkout_query: {
    id: 'pcq1', from: { id: 777001 }, currency: 'XTR',
    total_amount: 99, invoice_payload: payload } });
  assert.equal(pcqOk.ok, true);
  const pcqBad = await _shop.handleTelegramUpdate({ pre_checkout_query: {
    id: 'pcq2', from: { id: 777001 }, currency: 'XTR',
    total_amount: 749, invoice_payload: payload } });
  assert.equal(pcqBad.ok, false);

  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /Купить фишки/);
  assert.match(html, /data-buy/);
  assert.match(html, /openInvoice/);
  assert.match(html, /вывода нет/);
  assert.match(html, /Звёзды должны уже быть на твоём балансе Telegram/);
  assert.match(html, /Внутри счёта покупка звёзд может не работать/);
  assert.match(html, /id="buyStarsBtn"/);
  assert.match(html, /⭐ Купить звёзды/);
  assert.match(html, /https:\/\/fragment\.com\/stars\/buy/);
  assert.match(html, /tg\.openLink\(url\)/);
  assert.match(html, /#socialContent\[data-tab="tasks"\]>\*\{flex:0 0 auto!important\}/);
  assert.match(html, /#socialScreen \.socSub\{flex:0 0 auto!important\}/);
  // видео владельца: одна прокрутка, экран заполнен до навигации, без пустой половины
  assert.match(html, /#socialScreen\{padding-bottom:128px!important;overflow-y:auto!important/);
  assert.match(html, /#socialScreen::after\{content:none!important/);
  assert.match(html, /#socialContent\{grid-auto-rows:max-content!important;align-content:start!important\}/);
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.match(srv, /createInvoiceLink/);
  assert.match(srv, /currency: 'XTR'/);
  assert.match(srv, /\/telegram\/webhook/);
  assert.match(srv, /answerPreCheckoutQuery/);
  assert.match(srv, /successful_payment/);
});

test('purchase owner notification and admin purchases totals', async t => {
  const profiles = _profileDb.getProfiles();
  const prof = { tgId: '777003', nick: 'Покупатель', username: 'buyer21',
    balance: 100000, stats: _profileDb.emptyStats(),
    createdAt: Date.now(), updatedAt: Date.now() };
  prof.stats.purchases = [{ id: 'charge-owner-1', pack: 'chips50k', chips: 50000, stars: 99, at: Date.now() }];
  prof.stats.starsSpent = 99;
  prof.stats.chipsBought = 50000;
  profiles[prof.tgId] = prof;
  t.after(async () => { await _profileDb.flushProfiles(); delete profiles[prof.tgId]; });

  const pack = _shop.chipPackById('chips50k');
  const msg = _shop.purchaseOwnerMessage(prof, pack);
  assert.match(msg, /Покупка фишек: Покупатель \(@buyer21\) купил пакет 50\s000 фишек за 99 ⭐/);
  assert.match(msg, /Всего у него куплено: 99 ⭐ · 50\s000 фишек/);
  assert.equal(_shop.purchaseOwnerMessage(null, pack), null);
  assert.equal(_shop.purchaseOwnerMessage(prof, null), null);

  const data = _admin.adminPlayersData('buyer21', 'date');
  const row = data.players.find(p => p.tgId === '777003');
  assert.ok(row, 'покупатель виден в админке');
  assert.equal(row.purchasesCount, 1);
  assert.equal(row.starsSpent, 99);
  assert.equal(row.chipsBought, 50000);
  assert.ok(data.totalStars >= 99);
  assert.ok(data.totalChipsBought >= 50000);

  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.match(srv, /notifyOwnerPurchase\(res\.prof, res\.pack\)/);
  assert.match(srv, /OWNER_TG_IDS/);
  assert.match(srv, /Покупки фишек:/);
  assert.match(srv, /звёзд за фишки/);
});

test('new player owner notification: telegram only, guests silent', () => {
  const prof = { tgId: '777005', nick: 'Новичок', username: 'newbie21',
    balance: 50000, stats: _profileDb.emptyStats(),
    createdAt: Date.now(), updatedAt: Date.now() };
  prof.stats.lastCountryCode = 'RU';
  prof.stats.lastCountryName = 'Россия';
  const msg = _shop.newPlayerOwnerMessage(prof);
  assert.match(msg, /Новый игрок зарегистрировался: Новичок \(@newbie21\)/);
  assert.match(msg, /Страна: Россия \(RU\)/);
  assert.match(msg, /Стартовый баланс: 50\s000 фишек/);
  const guest = { tgId: 'guest:abc', nick: 'Гость', username: '',
    balance: 50000, isGuest: true, stats: _profileDb.emptyStats() };
  assert.equal(_shop.newPlayerOwnerMessage(guest), null);
  assert.equal(_shop.notifyOwnerNewPlayer(guest, 0), 0);
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.match(srv, /if \(auth\.isNew\) notifyOwnerNewPlayer\(auth\.profile\)/);
});

test('app video fixes: shop outside Telegram leads to bot, splash contrast, no fake rank', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /В приложении и в браузере звёзды не тратятся/);
  assert.match(html, /https:\/\/t\.me\/o4ko21_game_bot/);
  assert.doesNotMatch(html, /splashPassport/); // заставка удалена владельцем
  assert.match(html, /загружаю профиль/);
  assert.match(html, /ochko-profile-cache/);
});

test('admin conveniences: country, last seen, online, search, sort, summary', async t => {
  const profiles = _profileDb.getProfiles();
  const now = Date.now();
  const prof = { tgId: '777004', nick: 'АдминТест', username: 'admintest21',
    balance: 123400, stats: _profileDb.emptyStats(), createdAt: now, updatedAt: now - 86400000 };
  prof.stats.lastSeenAt = now - 60000;
  prof.stats.lastCountryCode = 'RU';
  prof.stats.lastCountryName = 'Россия';
  prof.stats.purchases = [{ id: 'charge-admin-1', pack: 'chips10k', chips: 10000, stars: 25, at: now }];
  prof.stats.starsSpent = 25; prof.stats.chipsBought = 10000;
  profiles[prof.tgId] = prof;
  const guestId = 'admintestguest0001';
  _admin.trackVisitor(guestId, 'visit', 'ГостьАдмин', 'hash', { code: 'KZ', name: 'Казахстан' });
  _admin.activeVisitorSockets.set(guestId, new Set([{ readyState: 1 }]));
  _admin.onlineSockets.set(prof.tgId, new Set([{ readyState: 1 }]));
  t.after(async () => {
    _admin.activeVisitorSockets.delete(guestId);
    _admin.onlineSockets.delete(prof.tgId);
    _admin.visitors.delete(guestId);
    await _profileDb.flushProfiles(); delete profiles[prof.tgId];
  });

  assert.equal(_admin.countryFromHeaders({ headers: { 'cf-ipcountry': 'RU' } }).name, 'Россия');
  assert.equal(_admin.isPublicIp('8.8.8.8'), true);
  assert.equal(_admin.isPublicIp('192.168.1.2'), false);
  assert.equal(_admin.isPublicIp('127.0.0.1'), false);

  const byCountry = _admin.adminPlayersData('Россия', 'online');
  const row = byCountry.players.find(p => p.tgId === prof.tgId);
  assert.ok(row, 'игрок находится поиском по стране');
  assert.equal(row.countryCode, 'RU');
  assert.equal(row.online, true);
  assert.ok(row.lastSeenAt >= now - 120000);
  assert.ok(byCountry.onlineNow >= 2, 'онлайн считает игрока и гостя');
  assert.ok(byCountry.onlinePlayers >= 1 && byCountry.onlineGuests >= 1);
  assert.ok(byCountry.purchasesCount >= 1 && byCountry.totalStars >= 25);
  assert.ok(byCountry.newToday >= 1);
  assert.equal(byCountry.summary.onlineNow, byCountry.onlineNow);

  const guestSearch = _admin.adminPlayersData('Казахстан', 'country');
  const guest = guestSearch.visitors.find(g => g.nick === 'ГостьАдмин');
  assert.ok(guest, 'гость находится поиском по стране');
  assert.equal(guest.countryCode, 'KZ');
  assert.equal(guest.online, true);
  assert.ok(guest.lastSeenAt > 0);
  assert.equal(guest.visitorId, undefined, 'внутренний visitorId наружу не отдаём');

  const sorted = _admin.adminPlayersData('', 'balance');
  for (let i = 1; i < sorted.players.length; i++)
    assert.ok(sorted.players[i - 1].balance >= sorted.players[i].balance);

  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.match(srv, /онлайн сейчас/);
  assert.match(srv, /Последний заход/);
  assert.match(srv, /Поиск: ник, @username, страна, ID/);
  assert.match(srv, /покупок звёзд/);
  assert.match(srv, /новых игроков за день/);
  assert.match(srv, /api\.country\.is/);
});


test('friends: request, accept, private messages, online, mutual remove', async t => {
  const profiles = _profileDb.getProfiles();
  const mk = (tgId, nick, username) => {
    const prof = { tgId, nick, username, balance: 50000,
      stats: _profileDb.emptyStats(), createdAt: Date.now(), updatedAt: Date.now() };
    profiles[tgId] = prof; return prof;
  };
  const a = mk('881001', 'АлисаДруг', 'alicefriend21');
  const b = mk('881002', 'БорисДруг', 'borisfriend21');
  const c = mk('881003', 'ЧужойДруг', 'outsider21');
  const guest = { tgId: 'guest:friendtest', nick: 'Гость', username: '',
    balance: 50000, isGuest: true, stats: _profileDb.emptyStats() };
  profiles[guest.tgId] = guest;
  _admin.onlineSockets.set(b.tgId, new Set([{ readyState: 1 }]));
  t.after(async () => {
    _admin.onlineSockets.delete(b.tgId);
    await _profileDb.flushProfiles();
    for (const p of [a, b, c, guest]) delete profiles[p.tgId];
  });

  // гостям недоступно в обе стороны
  assert.match(_social.sendFriendRequest(guest, a).error, /только Telegram-профилям/);
  assert.match(_social.sendFriendRequest(a, guest).error, /зарегистрированного игрока/);
  assert.match(_social.sendDirectMessage(guest, a, 'привет').error, /только Telegram-профилям/);

  // запрос сам по себе дружбу не создаёт и писать ещё нельзя
  const sent = _social.sendFriendRequest(a, b);
  assert.equal(sent.ok, true); assert.equal(sent.kind, 'sent');
  assert.equal(_social.areFriends(a, b), false);
  assert.equal(_social.sendFriendRequest(a, b).kind, 'alreadySent');
  assert.match(_social.sendDirectMessage(a, b, 'рано').error, /только друзьям/);
  let socialB = _social.socialData(b);
  assert.equal(socialB.friendRequestsIn.length, 1);
  assert.equal(socialB.friendRequestsIn[0].tgId, a.tgId);
  assert.equal(_social.socialData(a).friendRequestsOut[0].tgId, b.tgId);
  assert.equal(_social.socialData(a).friendRequestsOut[0].online, true);

  // отклонение убирает запрос, повторный запрос можно принять
  assert.equal(_social.respondFriendRequest(b, a.tgId, false).kind, 'declined');
  assert.equal(_social.socialData(b).friendRequestsIn.length, 0);
  assert.equal(_social.sendFriendRequest(a, b).kind, 'sent');
  assert.equal(_social.respondFriendRequest(b, a.tgId, true).kind, 'accepted');
  assert.equal(_social.areFriends(a, b), true);
  assert.equal(_social.socialData(a).friends[0].online, true);

  // личные сообщения только друзьям, видны обоим, непрочитанные считаются
  assert.match(_social.sendDirectMessage(c, a, 'чужой').error, /только друзьям/);
  assert.match(_social.directThreadData(c, a).error, /только друзьям/);
  const dm = _social.sendDirectMessage(a, b, '  Садись   за катран  ');
  assert.equal(dm.ok, true);
  assert.equal(dm.message.text, 'Садись за катран');
  socialB = _social.socialData(b);
  assert.equal(socialB.friendUnreadTotal, 1);
  assert.equal(socialB.friends[0].unread, 1);
  assert.equal(socialB.friends[0].lastMessage.text, 'Садись за катран');
  // бот сразу оповещает получателя о личном сообщении, антиспам раз в минуту
  const botText = _social.directMessageBotText(a, dm.message);
  assert.match(botText, /АлисаДруг написал тебе в игре/);
  assert.match(botText, /Садись за катран/);
  assert.equal(_social.directMessageBotText(guest, dm.message), null);
  const t0 = Date.now();
  assert.equal(_social.notifyDirectMessage(a, b, dm.message, t0), true);
  assert.equal(_social.notifyDirectMessage(a, b, dm.message, t0 + 1000), false,
    'второе оповещение той же паре в течение минуты не шлём');
  assert.equal(_social.notifyDirectMessage(a, b, dm.message, t0 + 61e3), true);
  assert.equal(_social.notifyDirectMessage(a, guest, dm.message, t0 + 122e3), false,
    'гостю бот не пишет');
  const threadB = _social.directThreadData(b, a, true);
  assert.equal(threadB.readMarked, 1, 'открытие чата помечает прочитанным');
  assert.equal(_social.directThreadData(b, a, true).readMarked, 0,
    'повторное открытие уже ничего не помечает');
  assert.equal(threadB.messages.length, 1);
  assert.equal(threadB.messages[0].mine, false);
  assert.ok(threadB.messages[0].readAt > 0);
  assert.equal(_social.socialData(b).friendUnreadTotal, 0);
  const threadA = _social.directThreadData(a, b, false);
  assert.equal(threadA.messages[0].mine, true);
  assert.ok(threadA.messages[0].readAt > 0, 'отправитель видит прочитанность');

  // отмена исходящего и встречный запрос как принятие
  assert.equal(_social.sendFriendRequest(a, c).kind, 'sent');
  assert.equal(_social.cancelFriendRequest(a, c.tgId).kind, 'cancelled');
  assert.equal(_social.socialData(c).friendRequestsIn.length, 0);
  assert.equal(_social.sendFriendRequest(c, a).kind, 'sent');
  assert.equal(_social.sendFriendRequest(a, c).kind, 'accepted');
  assert.equal(_social.areFriends(a, c), true);

  // удаление взаимное: писать и звать как друга больше нельзя
  assert.equal(_social.removeFriend(a, b.tgId).kind, 'removed');
  assert.equal(_social.areFriends(a, b), false);
  assert.equal(_social.socialData(b).friends.some(f => f.tgId === a.tgId), false);
  assert.match(_social.sendDirectMessage(a, b, 'после удаления').error, /только друзьям/);

  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /Запросы в друзья/);
  assert.match(html, /data-friend-accept/);
  assert.match(html, /data-friend-chat/);
  assert.match(html, /id="friendChatModal"/);
  assert.match(html, /id="friendsBadge"/);
  assert.match(html, /friendRequest/);
  assert.match(html, /friendMessage/);
  assert.match(html, /dmTicks/, 'галочки прочитано в переписке');
  assert.match(html, /✓✓/);
  assert.match(html, /msg\.kind === 'read'/, 'галочки обновляются вживую');
  const srvDm = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.match(srvDm, /notifyDirectMessage\(auth\.profile, target, res\.message\)/,
    'бот оповещает получателя при отправке личного сообщения');
  assert.match(srvDm, /kind: 'read'/, 'отправителю уходит событие прочтения');
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.match(srv, /За стол можно позвать только друга/);
  assert.doesNotMatch(srv, /addMutualFriends\(auth\.profile, creatorP\.profile\)/);
});

test('launch video: no old star, passport only, main nav clear', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.doesNotMatch(html, /splashRose|splash21|splInner/);
  assert.doesNotMatch(html, /splashPassport" src=/); assert.match(html, /noStaleShellV19/);
  assert.doesNotMatch(html, /serviceWorker\.register/);
  assert.match(html, /getRegistrations/);
  assert.match(html, /heroEmblem\{width:min\(128px,44vw\)/);
  const sw = fs.readFileSync(path.join(__dirname, 'sw.js'), 'utf8');
  assert.match(sw, /NO-STALE-SHELL/); assert.match(sw, /registration\.unregister\(\)/);
  assert.match(sw, /caches\.delete\(key\)/);
  assert.doesNotMatch(sw, /addEventListener\('fetch'/);
  assert.match(html, /noStaleShellV19/);
  assert.match(html, /padding-bottom:calc\(112px/);
  assert.doesNotMatch(html, /<div id="splash"/);
  assert.match(html, /profNet/);
  
  assert.match(html, /TABLE-SAMPLE/); assert.match(html, /width:min\(34vw,17dvh,148px\)/);
  assert.match(html, /ГРАФИКА ОБРАЗЦА/); assert.match(html, /SKIN_AV/); assert.match(html, /data:image\/webp;base64/);
  assert.doesNotMatch(html, /window\.addEventListener\('load',\(\)=>\{let reloaded=false;navigator\.serviceWorker/);
  const srv2 = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.match(srv2, /no-store, no-cache, must-revalidate/);
  assert.match(srv2, /versionCode: 15, versionName: '4\.2'/);
  const man = fs.readFileSync(path.join(__dirname, 'manifest.webmanifest'), 'utf8');
  assert.match(man, /icon\.svg\?v=19/); assert.match(man, /"background_color": "#04150d"/);
  assert.match(html, /rel="icon" href="\/icon\.svg\?v=19"/);
});

test('demo controls: big buttons, instant screens, bet panel, no OCHKO on main', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /DEMO-CONTROLS/);
  assert.match(html, /<div class="heroEdition">ИГРА С ХАРАКТЕРОМ<\/div>/);
  assert.doesNotMatch(html, /<div class="heroEdition">ОЧКО/);
  assert.match(html, /grid-template-areas:"bet va" "bet dark" "bet pass"/);
  assert.match(html, /#betMinus,#betPlus,#primazMinus,#primazPlus\{ width:54px/);
  assert.match(html, /button:not\(:disabled\):active\{ transform:scale\(\.97\)/);
  assert.match(html, /navigator\.vibrate\(10\)/);
  const sw = fs.readFileSync(path.join(__dirname, 'sw.js'), 'utf8');
  assert.match(sw, /NO-STALE-SHELL/); assert.match(sw, /registration\.unregister\(\)/);
});

test('scroll fix: every screen scrolls to bottom, achievements clear of nav', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /SCROLL-FIX/);
  assert.match(html, /#socialContent\{[^}]*overflow-y:auto!important/);
  assert.match(html, /#socialContent::after/);
  assert.match(html, /#login,#lobby\{[^}]*overflow-y:auto!important/);
  assert.match(html, /#drawer\{ overflow-y:auto!important/);
});

test('table layout is clean: no center plates and avatar circles only', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /ЧИСТЫЙ СТОЛ БЕЗ КВАДРАТНЫХ ПЛАШЕК/);
  assert.match(html, /#tableWrap > #centerInfo[\s\S]*?background:\s*transparent\s*!important/);
  assert.match(html, /#seats \.seat \.plate[\s\S]*?background:\s*transparent\s*!important/);
  assert.match(html, /#tableWrap\.shufflingNow #centerInfo\s*\{[^}]*opacity:\s*0\s*!important/);
});

test('dark is whole-bank only even heads-up, custom smaller bet is rejected', () => {
  const { playerDark } = require('./server')._test;
  const c1 = { r: '9', s: '♦', v: 9 };
  const c2 = { r: '7', s: '♣', v: 7 };
  const banker = { id: 'hu-banker', nick: 'Банкир', role: 'banker', balance: 20000, hand: [{ r: '7', s: '♠', v: 7 }], waiting: false };
  const player = { id: 'hu-player', nick: 'Игрок', role: 'opponent', balance: 20000, hand: [{ r: '8', s: '♥', v: 8 }], waiting: false };
  const room = { duel: true, phase: 'bet', turnSeat: 0, players: [banker, player], bank: 15000, currentBet: 0, deck: [c1, c2], discard: [], settings: { exit: 500 }, log: [], darkHand: null, stats: { players: {} } };
  assert.match(playerDark(room, player, false, 2000), /только за весь банк/);
  assert.equal(player.balance, 20000, 'rejected dark does not deduct');
  assert.equal(room.darkHand, null);
  assert.equal(playerDark(room, player, false, 15000), null);
  assert.equal(room.currentBet, 15000);
  assert.equal(player.balance, 5000);
  assert.equal(room.phase, 'playerDraw');
  assert.deepEqual(room.darkHand.cards, [c1]);
  assert.equal(playerDark(room, player, false), null);
  assert.deepEqual(room.darkHand.cards, [c1, c2]);
  assert.equal(playerDark(room, player, true), null);
  assert.equal(room.phase, 'banker');
  // баланс меньше банка один на один — тоже отказ
  const poor = { ...player, id: 'hu-poor', balance: 10000, hand: [{ r: '8', s: '♥', v: 8 }] };
  const room2 = { ...room, phase: 'bet', players: [banker, poor], deck: [c1], darkHand: null, currentBet: 0 };
  assert.match(playerDark(room2, poor), /только за весь банк/);
});

test('adaptive menu from archive: landscape two columns, hidden screens stay hidden', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /ADAPTIVE-MENU/);
  assert.match(html, /АДАПТИВ 24\.12/);
  assert.match(html, /#login\.hidden[\s\S]*?display:none!important/);
  assert.match(html, /orientation:landscape\) and \(min-width:640px\)[\s\S]*?grid-template-columns:minmax\(0,1fr\) minmax\(0,1fr\)/);
  assert.match(html, /pwaInstallCard:not\(\.installed\)\{display:flex!important/);
  assert.doesNotMatch(html, /splashRose/);
});

test('v7 overlap from archive: frameless seats, side cards, shuffle dims seats', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /V7-OVERLAP/);
  assert.match(html, /#tableWrap\.shufflingNow #seats\{opacity:\.12!important\}/);
  assert.match(html, /\.seat\.posTop \.cards\{position:absolute!important;left:calc\(100% \+ 6px\)!important/);
  assert.match(html, /\.seat\.freeSeat\.posSideRight\.posBottomSide\{visibility:hidden!important\}/);
  assert.match(html, /#game > #statusLine,html body #game > #turnCountdown\{position:relative!important;z-index:20!important\}/);
  // итог в центре не прячем: детали примаза владелец требовал видеть
  assert.doesNotMatch(html, /#centerInfo\.result \.small\{display:none!important\}/);
  const sw = fs.readFileSync(path.join(__dirname, 'sw.js'), 'utf8');
  assert.match(sw, /NO-STALE-SHELL/); assert.match(sw, /registration\.unregister\(\)/);
});


test('final dark/pass rules and frameless avatar polish are present', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /darkDoneBtn'\)\.disabled = !!actionLock \|\| !\(s\.phase === 'playerDraw' && myDarkPending\)/);
  assert.match(html, /<b>«Пас»<\/b>/);
  assert.match(html, /<b>«В тёмную»<\/b>/);
  assert.match(html, /при игре <b>один на один<\/b>/);
  assert.match(html, /#seats \.seat\.me \.avatar\s*\{[\s\S]*?border-radius: 50% !important/);
  assert.match(html, /#seats \.seat\.banker \.nick\{color:#1a1206!important\}/);
  assert.doesNotMatch(html, /Обычные победы и подъёмные фишки очков не дают/);
  const sw = fs.readFileSync(path.join(__dirname, 'sw.js'), 'utf8');
  assert.match(sw, /NO-STALE-SHELL/); assert.match(sw, /registration\.unregister\(\)/);
});

test('O4ko 2.0 archive merged, DM notify and read ticks preserved', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.match(html, /V8 25\.12: богатая отделка/);
  assert.match(html, /content:"v 2\.0"/);
  assert.match(html, /apple-touch-icon" href="\/icon-180\.png"/);
  assert.match(html, /pagehide', \(\) => voiceStop\(\)/);
  assert.match(html, /кто подсел во время разговора, тоже слышит/);
  assert.match(srv, /ICON_PNG\[url\.slice\(1\)\]/);
  assert.match(srv, /if \(!msg \|\| typeof msg !== 'object'\) return;/);
  // наше обновление с сообщениями не потеряно при слиянии архива
  assert.match(html, /dmTicks/);
  assert.match(srv, /notifyDirectMessage\(auth\.profile, target, res\.message\)/);
  assert.match(srv, /readMarked/);
  const icons = require('./icons.js');
  for (const f of ['icon-180.png', 'icon-192.png', 'icon-512.png']) {
    const buf = Buffer.from(icons[f], 'base64');
    assert.ok(buf.length > 10000 && buf[0] === 0x89 && buf[1] === 0x50, f + ' настоящий PNG');
  }
});

test('engraved nav, calm cards and keyboard focus only from honor theme', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /ENGRAVED-NAV-CALM-CARDS/);
  for (const tab of ['katran', 'friends', 'profile', 'history', 'rating', 'collection']) {
    assert.match(html, new RegExp('#mainNav \\[data-tab=' + tab + '\\] \\.navIco\\{--nav-ico:url\\("data:image/svg\\+xml'));
  }
  assert.match(html, /#mainNav button \.navIco\{[^}]*font-size:0!important[^}]*mask:var\(--nav-ico\)/);
  assert.match(html, /:is\(#profileBox,\.quickBar,\.tableCard,details\.settings,\.pwaInstallCard,\.socCard[\s\S]*?\{box-shadow:none!important;filter:none!important\}/);
  assert.ok(html.includes(':is(button,input,select,textarea,a,summary,[tabindex]):focus-visible{outline:2px solid #f3d98b!important;outline-offset:3px!important}'));
  // остальную тему не взяли: синее сукно, красный, обесцвечивание, слоган и вырезание эмодзи
  assert.doesNotMatch(html, /honor-theme|Честь дороже выигрыша|var ORNAMENT|--navy:#141f36|--wine:#6b262c/);
  assert.doesNotMatch(html, /Живой Банкир · банк, «Стук» и честное вскрытие/, 'строка под гербом убрана по видео владельца');
  assert.match(html, /💎 Бриллиант/);
  assert.match(html, /⭐ Оплачено/);
  assert.match(html, /<div class="heroEdition">ИГРА С ХАРАКТЕРОМ<\/div>/);
});


test('banker does not see opponent cards or total before outcome (video 25.12 17:48)', () => {
  const { room, player } = _test.newRoom('Сергей', false, null, 3, 'ace', false,
    { exit: 500 }, null);
  const bots = room.players.filter(p => p.bot);
  for (const p of room.players) { p.balance = 50000; p.waiting = false; }
  player.role = 'banker'; room.bankerId = player.id;
  bots[0].role = 'opponent'; bots[1].role = 'opponent';
  player.hand = [{ r: '9', s: '♦' }];
  bots[0].hand = [{ r: '10', s: '♣' }, { r: '8', s: '♥' }];
  bots[1].hand = [{ r: '7', s: '♠' }, { r: '7', s: '♦' }];
  room.turnSeat = 0; room.currentBet = 6000;
  for (const phase of ['playerDraw', 'banker', 'darkReveal']) {
    room.phase = phase;
    const forBanker = _test.stateFor(room, player);
    const oppSeat = forBanker.players.find(p => p.id === bots[0].id);
    assert.equal(oppSeat.hand, null, phase + ': banker must not get opponent hand');
    assert.equal(oppSeat.handTotal, null, phase + ': banker must not get opponent total');
    assert.equal(oppSeat.cardCount, 2, phase + ': only card count is public');
    const forThird = _test.stateFor(room, bots[1]);
    assert.equal(forThird.players.find(p => p.id === bots[0].id).hand, null);
    assert.equal(forThird.players.find(p => p.id === player.id).hand, null,
      'third party does not see banker hand before outcome');
    const forOpp = _test.stateFor(room, bots[0]);
    assert.deepEqual(forOpp.players.find(p => p.id === bots[0].id).hand, bots[0].hand,
      'opponent still sees own cards');
  }
  // В обычной игре неотыгранная карта Банкира остаётся закрытой.
  room.stuk = false;
  room.phase = 'result';
  room.lastShowdown = { oppId: bots[0].id, bankerId: player.id, oppNick: bots[0].nick,
    oppHand: bots[0].hand, oppTotal: 22, bankerNick: player.nick,
    bankerHand: [null], bankerTotal: null, bankerCardKept: true,
    result: 'banker', reason: 'Перебор соперника (22).', bet: 6000,
    headline: 'Перебор (22) · Банкир +6 000 ₽', tag: 'bustOpp', primaz: [] };
  assert.deepEqual(_test.stateFor(room, bots[0]).lastShowdown.bankerHand, [null],
    'ordinary duel must not expose an unplayed banker card');
  // На «Стуке» текущий соперник видит только первую карту Банкира.
  room.stuk = true;
  player.hand = [{ r: '9', s: '♦' }, { r: '8', s: '♣' }, { r: '7', s: '♥' }];
  room.phase = 'banker';
  const stukOpponent = _test.stateFor(room, bots[0]);
  assert.deepEqual(stukOpponent.players.find(p => p.id === player.id).hand,
    [player.hand[0], null, null], 'Stuk opponent sees only the first banker card');
  const stukThird = _test.stateFor(room, bots[1]);
  assert.equal(stukThird.players.find(p => p.id === player.id).hand, null,
    'other players do not see any banker cards during Stuk');
  // Если первая карта Банкира осталась неотыгранной, участник уже видел её
  // с начала дуэли; на результате показываем только её, не следующие карты.
  room.phase = 'result';
  room.lastShowdown = { oppId: bots[0].id, bankerId: player.id, oppNick: bots[0].nick,
    oppHand: bots[0].hand, oppTotal: 22, bankerNick: player.nick,
    bankerHand: [player.hand[0]], bankerTotal: null, bankerCardKept: true,
    result: 'banker', reason: 'Перебор соперника (22).', bet: 6000,
    headline: 'Перебор (22) · Банкир +6 000 ₽', tag: 'bustOpp', primaz: [] };
  assert.deepEqual(_test.stateFor(room, bots[0]).lastShowdown.bankerHand, [player.hand[0]],
    'duel opponent retains visibility of the exposed first banker card');
  assert.deepEqual(_test.stateFor(room, bots[1]).lastShowdown.bankerHand, [null],
    'third party still cannot see the exposed banker card');
  // после исхода участники видят обе руки; третьим — ничьи карты и суммы
  room.phase = 'result';
  room.lastShowdown = { oppId: bots[0].id, bankerId: player.id, oppNick: bots[0].nick,
    oppHand: bots[0].hand, oppTotal: 18, bankerNick: player.nick,
    bankerHand: [{ r: '9', s: '♦' }, { r: '9', s: '♣' }], bankerTotal: 18,
    result: 'banker', reason: '18 против 18.', bet: 6000,
    headline: 'Банкир +6 000 ₽ (18:18)', tag: null, primaz: [] };
  const thirdSd = _test.stateFor(room, bots[1]).lastShowdown;
  assert.deepEqual(thirdSd.oppHand, [null, null], 'third party does not see loser cards');
  assert.deepEqual(thirdSd.bankerHand, [null, null], 'third party does not see winner cards');
  assert.equal(thirdSd.oppTotal, null);
  assert.equal(thirdSd.bankerTotal, null);
  const bankerSd = _test.stateFor(room, player).lastShowdown;
  assert.deepEqual(bankerSd.oppHand, bots[0].hand, 'duel participant sees opponent hand after outcome');
  assert.equal(bankerSd.bankerTotal, 18);
  _test.leavePlayer(room, player);
});


test('active player pulse and speech bubbles stay layered', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /CLUB21-ACTIVE-PULSE-20261225/);
  assert.match(html, /#seats \.seat\.active \.avatar/);
  assert.match(html, /#seats \.seat \.shoutBubble,[\s\S]*?z-index: 30 !important/);
  assert.match(html, /prefers-reduced-motion: reduce/);
});


test('all table modes require 10,000 balance to enter', () => {
  const { tableEntryBalanceError, TABLE_ENTRY_MIN_BALANCE } = _test;
  assert.equal(TABLE_ENTRY_MIN_BALANCE, 10000);
  assert.match(tableEntryBalanceError({ balance: 9999 }), /10.?000/);
  assert.equal(tableEntryBalanceError({ balance: 10000 }), null);
  assert.equal(tableEntryBalanceError({ balance: 50000 }), null);
});


test('watchdog recovers a final-hand transition with no active opponent', () => {
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.match(srv, /room\.phase === 'bet' && room\.turnSeat >= opponentsOf\(room\)\.length/);
  assert.match(srv, /Сторож завершает зависший переход после последней руки/);
  assert.match(srv, /Оставляем фазу result — сторож повторит переход/);
});


test('SVG card polish keeps vector rendering crisp and respects reduced motion', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /CLUB21-HIDPI-SVG-POLISH-20261228/);
  assert.match(html, /\.card svg\{[\s\S]*?shape-rendering:geometricPrecision/);
  assert.match(html, /\.card\.big\{[\s\S]*?box-shadow:/);
  assert.match(html, /prefers-reduced-motion:reduce\)[\s\S]*?\.card\.deal[\s\S]*?animation:none!important/);
  assert.match(html, /function cardSVG\(rank, suit, big\)/);
  assert.match(html, /function cardEl\(c, big, aceWin, animate, extraCls\)/);
});


test('disconnected stale seat is released after reconnect grace period', () => {
  const { newRoom, seatedRoomOf } = _test;
  const profileA = { tgId: 'stale-seat-a', nick: 'A', balance: 50000, stats: {} };
  const profileB = { tgId: 'stale-seat-b', nick: 'B', balance: 50000, stats: {} };
  const { room, player } = newRoom('A', false, null, 0, 'me', true,
    { exit: 500 }, profileA);
  player.connected = false;
  player.ws = null;
  player.disconnectedAt = 1000;
  room.players.push({ id: 'stale-seat-b', tgId: 'stale-seat-b', profile: profileB,
    nick: 'B', bot: false, ai: false, connected: true, role: 'opponent',
    balance: 50000, hand: [], waiting: false });
  assert.equal(seatedRoomOf(profileA, 1000 + 29_000), room,
    'short disconnect keeps the seat available for reconnect');
  assert.equal(seatedRoomOf(profileA, 1000 + 31_000), null,
    'expired disconnect releases the seat');
  assert.equal(room.players.some(p => p.tgId === profileA.tgId), false);
  assert.equal(seatedRoomOf(profileB, 1000 + 31_000), room,
    'another connected player keeps the table alive');
});

test('banker stands with two cards on any total, one card cannot, petlya 15 must hit', () => {
  const { bankerStand } = require('./server')._test;
  const mkRoom = hand => ({ phase: 'banker', turnSeat: 0, bank: 1000, currentBet: 100,
    settings: { exit: 500 }, log: [], deck: [], discard: [], darkHand: null,
    stats: { players: {} }, primaz: null,
    players: [
      { id: 'bs-b', nick: 'Банкир', role: 'banker', balance: 5000, hand, waiting: false },
      { id: 'bs-o', nick: 'Игрок', role: 'opponent', balance: 5000,
        hand: [{ r: '9', s: '♠', v: 9 }, { r: '9', s: '♥', v: 9 }], waiting: false },
    ] });
  // одна карта: встать нельзя
  assert.match(bankerStand(mkRoom([{ r: '7', s: '♠', v: 7 }])),
    /вторую карту/);
  // две карты 7 и 9: встать можно, сумма любая (правило владельца 01.01)
  assert.equal(bankerStand(mkRoom([{ r: 'В', s: '♠', v: 2 }, { r: 'Д', s: '♥', v: 3 },
    { r: 'В', s: '♦', v: 2 }])), null, '7 с трёх карт встаёт');
  assert.equal(bankerStand(mkRoom([{ r: '7', s: '♠', v: 7 },
    { r: 'В', s: '♥', v: 2 }])), null, '9 с двух карт встаёт');
  assert.equal(bankerStand(mkRoom([{ r: '7', s: '♠', v: 7 },
    { r: '6', s: '♥', v: 6 }])), null, '13 с двух карт встаёт');
  // Петля 15 обязан брать
  assert.match(bankerStand(mkRoom([{ r: '9', s: '♣', v: 9 }, { r: '6', s: '♦', v: 6 }])),
    /Петля/);
  // Казна 17 вскрывает сама
  assert.equal(bankerStand(mkRoom([{ r: '10', s: '♣', v: 10 },
    { r: '7', s: '♦', v: 7 }])), null, 'Казна 17');
});

test('club news broadcast skips players who already received this version', async () => {
  const profiles = _profileDb.getProfiles();
  profiles['990001'] = { tgId: '990001', nick: 'УжеВидел', balance: 1000,
    stats: { lastClubNewsId: '2026-12-29-avatar-vpn-v1' } };
  try {
    const r = await _test.broadcastClubNews(false);
    assert.ok(r.skipped >= 1, 'already-notified player is skipped on repeat broadcast');
  } finally { delete profiles['990001']; }
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  const newsPart = srv.slice(srv.indexOf('CLUB_NEWS_BROADCAST_TEXT'), srv.indexOf('async function handleTelegramUpdate'));
  assert.doesNotMatch(newsPart, /\\\\n/, 'no literal double-escaped newlines in news texts');
  assert.match(srv, /clubNewsShownNoProfile/);
  assert.match(srv, /error_code !== 429/);
});

test('privacy roles before/during/after + stuk first card + shuffle gate (30.12)', () => {
  const { room, player } = _test.newRoom('Сергей', false, null, 4, 'ace', false,
    { exit: 500 }, null);
  const bots = room.players.filter(p => p.bot);
  for (const p of room.players) { p.balance = 50000; p.waiting = false; }
  player.role = 'banker'; room.bankerId = player.id;
  bots.forEach(b => { b.role = 'opponent'; });
  const [opp, primazP, third] = bots;
  player.hand = [{ r: '9', s: '♦', v: 9 }];
  opp.hand = [{ r: '10', s: '♣', v: 10 }, { r: '8', s: '♥', v: 8 }];
  primazP.hand = []; third.hand = [{ r: '7', s: '♠', v: 7 }];
  room.turnSeat = 0; room.currentBet = 6000; room.bank = 20000;
  room.primaz = { oppId: opp.id, contributions: [{ id: primazP.id, nick: primazP.nick, amount: 1000 }],
    total: 1000, stage: 'offer', queue: [], passed: [], deadline: Date.now() + 10000 };
  const seatOf = (st, id) => st.players.find(p => p.id === id);
  for (const phase of ['bet', 'playerDraw', 'banker']) {
    room.phase = phase; room.stuk = false;
    // банкир и третий не видят руку соперника; примаз видит руку, к которой примазался
    assert.equal(seatOf(_test.stateFor(room, player), opp.id).hand, null, phase + ' banker backs');
    assert.equal(seatOf(_test.stateFor(room, third), opp.id).hand, null, phase + ' third backs');
    assert.equal(seatOf(_test.stateFor(room, third), player.id).hand, null, phase + ' third banker backs');
    const forPrimaz = _test.stateFor(room, primazP);
    assert.deepEqual(seatOf(forPrimaz, opp.id).hand, opp.hand, phase + ' primaz sees joined hand');
    assert.equal(seatOf(forPrimaz, opp.id).handTotal, 18, phase + ' primaz sees joined total');
    assert.equal(seatOf(forPrimaz, player.id).hand, null, phase + ' primaz no banker card off stuk');
  }
  // Стук: текущий соперник и примаз видят первую карту Банкира, третий — нет
  room.stuk = true; room.phase = 'bet';
  assert.deepEqual(seatOf(_test.stateFor(room, opp), player.id).hand, [player.hand[0]],
    'stuk current opponent sees banker first card face, not back');
  assert.deepEqual(seatOf(_test.stateFor(room, primazP), player.id).hand, [player.hand[0]],
    'stuk primaz sees banker first card');
  assert.equal(seatOf(_test.stateFor(room, third), player.id).hand, null,
    'stuk third sees no banker card');
  assert.equal(seatOf(_test.stateFor(room, opp), player.id).handTotal, null,
    'stuk first card does not leak banker total');
  // после исхода: участники+примаз обе руки, третий — только победитель и деньги
  room.phase = 'result';
  room.lastShowdown = { oppId: opp.id, bankerId: player.id, oppNick: opp.nick,
    oppHand: opp.hand, oppTotal: 18, bankerNick: player.nick,
    bankerHand: [{ r: '9', s: '♦', v: 9 }, { r: '9', s: '♣', v: 9 }], bankerTotal: 18,
    result: 'banker', reason: '18 против 18.', bet: 7000, tag: null,
    headline: 'Банкир +7 000 ₽ (18:18)',
    primaz: [{ id: primazP.id, nick: primazP.nick, amount: 1000 }] };
  for (const who of [opp, player, primazP]) {
    const sd = _test.stateFor(room, who).lastShowdown;
    assert.deepEqual(sd.oppHand, opp.hand); assert.equal(sd.bankerTotal, 18);
  }
  const sdThird = _test.stateFor(room, third).lastShowdown;
  assert.deepEqual(sdThird.oppHand, [null, null]);
  assert.deepEqual(sdThird.bankerHand, [null, null]);
  assert.equal(sdThird.oppTotal, null); assert.equal(sdThird.bankerTotal, null);
  assert.doesNotMatch(sdThird.headline, /18/); assert.match(sdThird.headline, /7\s000/);
  // отбой прошлого круга третьему не отдаёт карты чужих дуэлей
  room.lastRoundBoard = { round: 1, bankerRound: 1, stuk: false,
    entries: [{ ...room.lastShowdown }], discardCards: [...opp.hand,
      { r: '9', s: '♦', v: 9 }, { r: '9', s: '♣', v: 9 }, { r: '7', s: '♠', v: 7 }] };
  const boardThird = _test.stateFor(room, third).roundBoard;
  assert.deepEqual(boardThird.discardCards, [{ r: '7', s: '♠', v: 7 }],
    'discard board must not leak duel cards to thirds');
  // тасовка: панель/ход закрыты, таймера хода нет
  room.phase = 'bet'; room.shuffleUntil = Date.now() + 60000;
  const stShuffle = _test.stateFor(room, opp);
  assert.equal(stShuffle.shuffling, true);
  assert.equal(stShuffle.turnDeadline, null);
  assert.match(_test.playerPass(room, opp), /Мешаем колоду/);
  room.shuffleUntil = 0;
  _test.leavePlayer(room, player);
});

test('menu name from profile, honest net, contacts separate (30.12)', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  const srv = fs.readFileSync(path.join(__dirname, 'server.js'), 'utf8');
  assert.doesNotMatch(html, /u\.first_name \|\| u\.username/);
  assert.match(html, /const nick = \(prof && prof\.nick\)/);
  assert.doesNotMatch(srv + html, /Math\.max\(0, (?:src\.|st\.|fp\.stats\.)?net/);
  assert.doesNotMatch(html, /prof\.isOwner \? Math\.max\(0, prof\.stats\.net/);
  assert.match(html, /#login \.ownerContacts\{display:flex!important;flex-direction:column!important/);
  assert.match(html, /@GENTLEMAN21IGRA<\/a><a href="mailto:vasabi202501@gmail\.com">vasabi202501@gmail\.com<\/a>/);
  assert.match(html, /\$\('passCardBtn'\)\.classList\.toggle\('hidden', !myBet\)/);
  assert.match(html, /shufflingPanel/);
});

/* ---------- годные заплатки из архива O4ko-main-fixed (01.01.2027) ---------- */
async function bootAuditServer(t, extraEnv = {}) {
  const port = await unusedPort();
  const store = path.join(os.tmpdir(), `o4ko-audit-${process.pid}-${port}.json`);
  const child = spawn(process.execPath, [path.join(__dirname, 'server.js')], {
    cwd: __dirname,
    env: { ...process.env, PORT: String(port), PROFILE_DB_PATH: store, DATABASE_URL: '',
      ADMIN_PASSWORD: 'audit-test-password', ...extraEnv },
    stdio: 'ignore',
  });
  t.after(() => { child.kill('SIGKILL'); fs.rmSync(store, { force: true }); });
  const base = `http://127.0.0.1:${port}`;
  for (let i = 0; i < 100; i++) {
    try { await fetch(base + '/api/app-version'); break; } catch { await delay(50); }
  }
  return { base, port, child };
}

test('audit: broken cookie does not crash the server', async t => {
  const { base, child } = await bootAuditServer(t);
  for (const cookie of ['ochko_visitor=%', 'ochko_admin=%E0%A4%A']) {
    const res = await fetch(base + (cookie.startsWith('ochko_admin') ? '/admin/api/overview' : '/'),
      { headers: { cookie } });
    assert.ok(res.status < 500);
  }
  assert.equal(child.exitCode, null);
});

test('audit: admin password guessing is capped even with a forged X-Forwarded-For', async t => {
  const { base } = await bootAuditServer(t);
  let limited = false;
  for (let i = 0; i < 130 && !limited; i++) {
    const res = await fetch(base + '/admin/login', { method: 'POST',
      headers: { 'x-forwarded-for': `10.0.${i}.1` }, body: '{"password":"wrong"}' });
    limited = res.status === 429;
  }
  assert.ok(limited);
});

test('audit: control characters are stripped from nicknames', async t => {
  const { base, port } = await bootAuditServer(t);
  const home = await fetch(base + '/');
  const ws = new WebSocket(`ws://127.0.0.1:${port}`,
    { headers: { cookie: home.headers.get('set-cookie').split(';')[0] } });
  t.after(() => ws.close());
  await new Promise(resolve => ws.once('open', resolve));
  const state = new Promise(resolve => ws.on('message', d => {
    const m = JSON.parse(d);
    if (m.type === 'state' || m.type === 'error') resolve(m);
  }));
  const badNick = 'A' + String.fromCharCode(0) + 'B' + String.fromCharCode(0xD800);
  ws.send(JSON.stringify({ type: 'create', nick: badNick, bankerMode: 'me', settings: { exit: 5000 } }));
  const m = await state;
  assert.equal(m.type, 'state', m.text);
  assert.equal(m.you.nick, 'AB');
});

test('audit: payout follows a player who left the hand and sat down again', () => {
  const profile = { tgId: 'audit-rejoin', nick: 'R', balance: 50000, stats: {} };
  const { room } = _test.newRoom('R', false, null, 0, 'me', false, { exit: 500 }, profile);
  const old = room.players[0];
  room.players = []; // вышел, ставка ещё на столе
  const seat = _test.addPlayer(room, 'R', 'opponent', true, profile);
  _test.payTo(old, 4400);
  assert.equal(seat.balance, 54400);
  assert.equal(profile.balance, 54400);
  room.players = []; // встал окончательно
  profile.balance = 60000;
  _test.payTo(old, 100);
  assert.equal(profile.balance, 60100);
  _test.rooms.delete(room.code);
});

test('audit: while Postgres is unavailable no fresh profiles are handed out', async t => {
  const { port } = await bootAuditServer(t,
    { DATABASE_URL: 'postgres://u:p@127.0.0.1:1/db' });
  const ws = new WebSocket(`ws://127.0.0.1:${port}`);
  t.after(() => ws.close());
  await new Promise(resolve => ws.once('open', resolve));
  const reply = new Promise(resolve => ws.once('message', d => resolve(JSON.parse(d))));
  ws.send(JSON.stringify({ type: 'create', nick: 'X' }));
  assert.equal((await reply).code, 'db_loading');
});

test('audit: repeated Telegram update does not broadcast club news twice', async () => {
  const upd = { update_id: 987654321, message: {
    from: { id: 'peek-diamond-test' }, chat: { id: 1 }, text: '/newsbroadcast' } };
  const first = await _shop.handleTelegramUpdate(upd);
  assert.equal(first.command, 'newsbroadcast');
  assert.notEqual(first.duplicate, true);
  const again = await _shop.handleTelegramUpdate(upd);
  assert.equal(again.duplicate, true);
});

test('gifts: catalog, debit, showcase, guest/self/insufficient refusals, bot text', async t => {
  const profiles = _profileDb.getProfiles();
  const mk = (tgId, nick, balance) => {
    const prof = { tgId, nick, username: '', balance,
      stats: _profileDb.emptyStats(), createdAt: Date.now(), updatedAt: Date.now() };
    profiles[tgId] = prof; return prof;
  };
  const a = mk('882001', 'Даритель', 60000);
  const b = mk('882002', 'Получатель', 20000);
  const guest = { tgId: 'guest:gifttest', nick: 'Гость', username: '',
    balance: 60000, isGuest: true, stats: _profileDb.emptyStats() };
  profiles[guest.tgId] = guest;
  t.after(async () => {
    await _profileDb.flushProfiles();
    for (const p of [a, b, guest]) delete profiles[p.tgId];
  });
  assert.equal(_social.GIFT_CATALOG.length, 8);
  assert.equal(Math.min(..._social.GIFT_CATALOG.map(g => g.price)), 1000);
  assert.equal(Math.max(..._social.GIFT_CATALOG.map(g => g.price)), 50000);
  // гостям нельзя в обе стороны, себе нельзя, чужого подарка нет
  assert.match(_social.sendGift(guest, b, 'chip').error, /только Telegram-профилям/);
  assert.match(_social.sendGift(a, guest, 'chip').error, /Telegram-профилем/);
  assert.match(_social.sendGift(a, a, 'chip').error, /Самому себе/);
  assert.match(_social.sendGift(a, b, 'nope').error, /каталоге нет/);
  // бриллиант только у владельца: в каталоге нет, дарить нельзя даже напрямую
  assert.equal(_social.GIFT_CATALOG.some(g => g.id === 'diamond'), false);
  assert.match(_social.sendGift(a, b, 'diamond').error, /Бриллиант только у владельца/);
  assert.equal(a.balance, 60000, 'отказ без списания');
  assert.equal(b.stats.gifts.length, 0);
  // нехватка баланса: отказ без списания и без подарка
  const poor = mk('882003', 'Бедный', 500);
  profiles[poor.tgId] = poor;
  assert.match(_social.sendGift(poor, b, 'chip').error, /Не хватает фишек/);
  assert.equal(poor.balance, 500);
  assert.equal(b.stats.gifts.length, 0);
  delete profiles[poor.tgId];
  // дарение: цена сгорела у дарителя, получателю фишки не начислены
  const t0 = Date.now();
  const res = _social.sendGift(a, b, 'crown', t0);
  assert.equal(res.ok, true);
  assert.equal(a.balance, 50000, '10000 списано с дарителя');
  assert.equal(b.balance, 20000, 'подарок обратно в фишки не превращается');
  assert.equal(a.stats.giftsSent, 1);
  assert.equal(a.stats.giftsSpent, 10000);
  const showcase = _social.giftShowcase(b);
  assert.equal(showcase.length, 1);
  assert.equal(showcase[0].title, 'Корона');
  assert.equal(showcase[0].fromNick, 'Даритель');
  const socialB = _social.socialData(b);
  assert.equal(socialB.me.gifts.length, 1, 'витрина в профиле получателя');
  assert.equal(socialB.giftCatalog.length, 8);
  // оповещение ботом: каждый подарок уведомляется, дубль того же id не шлём
  assert.match(_social.giftBotText(a, res.gift), /Даритель подарил тебе «Корона»/);
  assert.equal(_social.notifyGift(a, b, res.gift, t0, res.item.id), true);
  assert.equal(_social.notifyGift(a, b, res.gift, t0 + 1000, res.item.id), false,
    'тот же подарок второй раз не уведомляем');
  assert.equal(_social.notifyGift(a, b, res.gift, t0 + 1000, res.item.id + '-2'), true,
    'второй подарок сразу следом тоже уведомляется, минутный антиспам не глушит');
  assert.equal(_social.notifyGift(a, guest, res.gift, t0 + 61e3), false);
  // непрочитанный подарок виден бейджем, пока не посмотрел витрину
  assert.equal(_social.giftUnreadCount(b), 1);
  assert.equal(socialB.me.giftUnread, 1);
  b.stats.giftsSeenAt = Date.now() + 1000;
  assert.equal(_social.giftUnreadCount(b), 0);
});

test('gifts: valuable gift glows at avatar for 24 hours, then only showcase', async t => {
  const profiles = _profileDb.getProfiles();
  const mk = (tgId, nick, balance) => {
    const prof = { tgId, nick, username: '', balance,
      stats: _profileDb.emptyStats(), createdAt: Date.now(), updatedAt: Date.now() };
    profiles[tgId] = prof; return prof;
  };
  const a = mk('883001', 'Щедрый', 200000);
  const b = mk('883002', 'Крутой', 20000);
  t.after(async () => {
    await _profileDb.flushProfiles();
    for (const p of [a, b]) delete profiles[p.tgId];
  });
  assert.equal(_social.GIFT_GLOW_MIN_PRICE, 25000);
  assert.equal(_social.GIFT_GLOW_MS, 24 * 3600e3);
  const t0 = Date.now() - 10000;
  // обычный подарок не светится
  _social.sendGift(a, b, 'crown', t0);
  assert.equal(_social.featuredGift(b, t0), null);
  // ценный светится, самый дорогой выигрывает у последнего
  _social.sendGift(a, b, 'ace', t0 + 1000);
  _social.sendGift(a, b, 'spade', t0 + 2000);
  const fg = _social.featuredGift(b, t0 + 3000);
  assert.equal(fg.title, 'Пика клуба');
  assert.equal(fg.until, t0 + 2000 + 24 * 3600e3);
  assert.equal(_social.socialData(b).me.featuredGift.title, 'Пика клуба');
  // через сутки свечение гаснет само, витрина остаётся
  assert.equal(_social.featuredGift(b, t0 + 2000 + 24 * 3600e3), null);
  assert.equal(_social.giftShowcase(b).length, 3);
});

test('owner floor waits for hand settlement: 10000 bet vs 10000 bank wins to 20000', () => {
  // Слово владельца 01.01.2027: было 10 000, в банке 10 000, бил за
  // 10 000, сбил банк — стало 30 000, а должно 20 000. Порог не должен
  // срабатывать на списании ставки внутри руки.
  const mkRoom = () => {
    const profile = { tgId: 'peek-diamond-test', nick: 'Сергей Сергеевич',
      balance: 10000, stats: {} };
    const { room, player } = _test.newRoom('Сергей Сергеевич', true, null, 0,
      'ai', false, { exit: 5000 }, profile);
    const banker = room.players.find(p => p.ai);
    banker.hand = [{ r: '10', s: '♠', v: 10 }, { r: '8', s: '♥', v: 8 }];
    player.hand = [{ r: '10', s: '♦', v: 10 }];
    room.deck = [{ r: '9', s: '♣', v: 9 }, { r: '7', s: '♠', v: 7 }];
    room.bank = 10000;
    room.phase = 'bet';
    room.turnSeat = 0;
    return { room, player, profile };
  };
  { // победа: 10 000 − 10 000 + 20 000 = 20 000
    const { room, player, profile } = mkRoom();
    assert.equal(_test.placeBet(room, player, 10000), null);
    assert.equal(player.balance, 0, 'ставка списана, порог внутри руки молчит');
    _test.broadcast(room); // broadcast после ставки раньше печатал 10 000
    assert.equal(player.balance, 0);
    _test.settleDuel(room, player, 'opp', '19 против 18.', null);
    assert.equal(player.balance, 20000, 'вклад назад + выигрыш, без подъёма порога');
    assert.equal(profile.balance, 20000);
    clearTimeout(room.resultTimer);
    _test.rooms.delete(room.code);
  }
  { // проигрыш: после расчёта баланс поднимается до 10 000
    const { room, player, profile } = mkRoom();
    assert.equal(_test.placeBet(room, player, 10000), null);
    _test.broadcast(room);
    assert.equal(player.balance, 0);
    _test.settleDuel(room, player, 'banker', '18 против 19.', null);
    _test.broadcast(room); // фаза result, ставка рассчитана — порог работает
    assert.equal(player.balance, 10000, 'ниже десяти итог не опускается');
    assert.equal(profile.balance, 10000);
    clearTimeout(room.resultTimer);
    _test.rooms.delete(room.code);
  }
});


test('public profile: showcase and achievements, no balance, no hand cards', async t => {
  const profiles = _profileDb.getProfiles();
  const mk = (tgId, nick, balance) => {
    const prof = { tgId, nick, username: 'user' + tgId, balance,
      stats: _profileDb.emptyStats(), createdAt: Date.now() - 86400e3,
      updatedAt: Date.now() };
    profiles[tgId] = prof; return prof;
  };
  const me = mk('884001', 'Смотрящий', 60000);
  const hero = mk('884002', 'Герой', 777777);
  t.after(async () => {
    await _profileDb.flushProfiles();
    for (const p of [me, hero]) delete profiles[p.tgId];
  });
  hero.stats.duels = 12; hero.stats.wins = 7; hero.stats.net = -1234;
  hero.stats.achievements = { first_duel: Date.now() };
  _social.sendGift(me, hero, 'ace', Date.now());
  const card = _social.publicPlayerProfile(me, hero);
  assert.equal(card.nick, 'Герой');
  assert.equal(card.gifts.length, 1);
  assert.equal(card.gifts[0].title, 'Золотой туз буби');
  assert.equal(card.gifts[0].fromNick, 'Смотрящий');
  assert.equal(card.featuredGift.title, 'Золотой туз буби');
  assert.equal(card.achievements.length >= 10, true);
  assert.equal(card.achievements.find(a => a.id === 'first_duel').unlockedAt > 0, true);
  assert.equal(card.net, -1234, 'итог честный, минус не зажимается');
  assert.equal('balance' in card, false, 'чужой баланс не отдаётся');
  assert.equal('hand' in card, false, 'карты руки не отдаются');
  assert.equal('directMessages' in card, false);
  assert.equal(card.canGift, true);
  assert.equal(_social.publicPlayerProfile(hero, hero).canGift, false);
  assert.equal(_social.publicPlayerProfile(me, null), null);
});

test('gift to friend is marked in direct messages', async t => {
  const profiles = _profileDb.getProfiles();
  const mk = (tgId, nick, balance) => {
    const prof = { tgId, nick, username: '', balance,
      stats: _profileDb.emptyStats(), createdAt: Date.now(), updatedAt: Date.now() };
    profiles[tgId] = prof; return prof;
  };
  const a = mk('885001', 'ДругА', 60000);
  const b = mk('885002', 'ДругБ', 20000);
  t.after(async () => {
    await _profileDb.flushProfiles();
    for (const p of [a, b]) delete profiles[p.tgId];
  });
  _social.sendFriendRequest(a, b);
  _social.respondFriendRequest(b, a.tgId, true);
  const res = _social.sendGift(a, b, 'crown', Date.now());
  assert.equal(res.ok, true);
  assert.equal(res.balance, 50000, 'подтверждению есть что показать: новый баланс');
  const thread = _social.directThreadData(a, b, false);
  const mark = thread.messages.find(x => x.giftId === 'crown');
  assert.ok(mark, 'отметка подарка в переписке');
  assert.match(mark.text, /Подарок: «Корона»/);
});

test('video package 01.01: folded requests, gift split, podium names, new club backs', () => {
  const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
  assert.match(html, /reqFold/, 'запросы свёрнуты под друзей');
  assert.match(html, /Полученные подарки/, 'получено и подарено раздельно');
  assert.match(html, /Подарено тобой/);
  assert.match(html, /rankFold/, 'стена текста про ранги сворачивается');
  assert.match(html, /\.pod b[^{]*\{white-space:normal!important/, 'имя на подиуме целиком');
  assert.match(html, /html:not\(\.site-web\) #login \.pwaInstallCard\{display:none!important\}/,
    'установка приложения скрыта в Telegram');
  for (const fn of ['clubBackSVG', 'spadeBackSVG', 'laurelBackSVG'])
    assert.match(html, new RegExp('function ' + fn), fn);
  const { collectionState } = require('./server')._test;
  const prof = { tgId: 'club-backs-test', nick: 'Тест', balance: 50000,
    stats: { ratedDuels: 25, ratedWins: 25, leaguePoints: 250, leagueStukV2: 1, leagueRankV3: 1,
      collection: { back: 'carved', felt: 'green' }, achievements: {} } };
  const backs = Object.fromEntries(collectionState(prof).backs.map(x => [x.id, x]));
  for (const id of ['club', 'laurel', 'spade'])
    assert.equal(backs[id].unlocked, true, id + ' открывается по условию');
  assert.ok(backs.carved && backs.rose && backs.golden, 'старые рубашки на месте');
});
