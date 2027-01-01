'use strict';
/* «21 — Очко» — серверная мультиплеерная версия.
   Сервер — единственный источник правды: колода и чужие карты клиентам не отправляются. */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const zlib = require('zlib');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const ALLOW_TEST_DECK = process.env.ALLOW_TEST_DECK === '1'; // только для локальных тестов

/* Собственный TURN владельца для голосового чата (если задан в env Render):
   TURN_URLS — список через запятую, TURN_USERNAME, TURN_CREDENTIAL.
   Секреты в репозиторий и логи не попадают; клиенту за столом учётки
   нужны для WebRTC, голос при этом шифрован и сервер его не видит. */
/* Стартовый баланс нового игрока (решение владельца 23.12.2026): 50 000 ₽
   только новым профилям, существующим не докидываем и не урезаем. Гость
   тоже стартует с 50 000, но при входе через Telegram второй раз старт
   не печатается: в постоянный профиль переносятся только деньги сверх
   гостевого старта (размер старта гостя хранится в startBalanceGrant). */
const NEW_PLAYER_BALANCE = 50000;
function turnIceServersFromEnv(env = process.env) {
  const urls = String(env.TURN_URLS || '').split(',').map(s => s.trim()).filter(Boolean);
  const username = String(env.TURN_USERNAME || '').trim();
  const credential = String(env.TURN_CREDENTIAL || '');
  if (!urls.length || !username || !credential) return [];
  return [{ urls, username, credential }];
}

/* ---------- регистрация через Telegram и профили ----------
   Внутри Telegram Mini App клиент присылает initData, в обычном браузере —
   данные Telegram Login Widget (tgLogin); сервер проверяет подпись по токену
   бота из TELEGRAM_BOT_TOKEN (алгоритмы разные, см. verify-функции ниже).
   Профиль один на оба входа. Без токена Telegram-вход закрыт fail-closed:
   неподписанные данные никогда не принимаются даже в тестовом окружении.
   Профили: если задан DATABASE_URL — внешняя база Postgres (Neon/Supabase,
   бесплатного тарифа хватает), профили и балансы переживают пересборку Render.
   Без DATABASE_URL — JSON-файл рядом с сервером (PROFILE_DB_PATH); на Render
   Free диск эфемерный, файл сгорит при пересборке. В памяти — кэш профилей,
   игровая логика синхронная; сохранения уходят в базу/файл с дебаунсом. */
const TG_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN || '';
const PROFILE_DB_PATH = process.env.PROFILE_DB_PATH || path.join(__dirname, 'profiles.json');
const DATABASE_URL = process.env.DATABASE_URL || '';
// Анонимные посетители: постоянный случайный ID в подписанной cookie.
const VISITOR_COOKIE = 'ochko_visitor';
const VISITOR_SECRET = process.env.VISITOR_SECRET || process.env.TELEGRAM_BOT_TOKEN || crypto.randomBytes(32).toString('hex');
const MAX_ACTIVE_ROOMS = 500;
const MAX_GZIP_CACHE_ENTRIES = 50;
const MAX_VISITORS_CACHE = 10000;
const IP_HASH_SECRET = process.env.VISITOR_IP_SECRET || VISITOR_SECRET;
const visitors = new Map();
const VISITOR_TABLE_SQL = `CREATE TABLE IF NOT EXISTS visitors (
  visitor_id TEXT PRIMARY KEY, first_seen BIGINT NOT NULL, last_seen BIGINT NOT NULL,
  visits INTEGER NOT NULL DEFAULT 0, nickname TEXT NOT NULL DEFAULT '',
  created_tables INTEGER NOT NULL DEFAULT 0, joined_tables INTEGER NOT NULL DEFAULT 0,
  last_action TEXT NOT NULL DEFAULT 'visit', ip_hash TEXT NOT NULL DEFAULT '', linked_tg_id TEXT NOT NULL DEFAULT '',
  country_code TEXT NOT NULL DEFAULT '', country_name TEXT NOT NULL DEFAULT ''
)`;
const AUTO_REFILL_THRESHOLD = 1000;
if (!TG_BOT_TOKEN) console.log('TELEGRAM_BOT_TOKEN не задан: вход через Telegram отключён до настройки секрета.');
/* NUL, управляющие символы и непарные суррогаты ломают сохранение в Postgres */
const BAD_CHARS = /[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F]|[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/g;
const cleanText = v => String(v).replace(BAD_CHARS, '');
const cleanReviver = (k, v) => typeof v === 'string' ? cleanText(v) : v;
/* обрезка без разрыва эмодзи пополам */
const clip = (v, n) => String(v).slice(0, n).replace(/[\uD800-\uDBFF]$/, '');
let profiles = {};
try { profiles = JSON.parse(fs.readFileSync(PROFILE_DB_PATH, 'utf8')) || {}; }
catch (e) { profiles = {}; }

/* ---------- задания и пополнение через задания (решение владельца 23.12.2026) ----------
   Проигравший не получает бесплатного докидывания: фишки зарабатываются
   заданиями. Награды в 3 раза больше макета, задания «подпишись на канал»
   нет — канала пока нет. Только Telegram-профили, гостям недоступно.
   Прогресс считает сервер по реальным событиям дуэлей, клейм идемпотентный,
   состояние — в stats.tasks (JSONB, без миграции). Календарный день —
   Europe/Samara (часовой пояс владельца). Дневной потолок начислений с
   заданий 25 000 ₽ (день 7 серии — 10 500, в потолок сам не упирается),
   рефералка в потолок не входит. */
const TASK_STREAK_REWARDS = [1500, 3000, 4500, 6000, 7500, 9000, 10500]; // ровная лестница +1 500 (владелец 23.12.2026)
const TASK_DAILY = {
  hands10: { target: 10, reward: 3000 },
  stukWin: { target: 1, reward: 3000 },
  got21: { target: 1, reward: 1500 },
  inviteTable: { target: 1, reward: 3000 },
};
const TASK_REFERRAL_REWARD = 15000;
const TASK_DAILY_CAP = 25000;
const emptyTasks = () => ({
  streakDay: 0, streakLastClaim: '',
  daily: { date: '', hands10: 0, stukWin: 0, got21: 0, inviteTable: 0, claimed: {} },
  earned: { date: '', total: 0 },
  referredBy: '', referralPaid: 0, referrals: 0,
});
const taskDayKey = (now = Date.now()) =>
  new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/Samara',
    year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date(now));
const taskPrevDayKey = key => {
  const d = new Date(key + 'T12:00:00Z'); d.setUTCDate(d.getUTCDate() - 1);
  return d.toISOString().slice(0, 10);
};
const isTelegramProfile = prof => !!(prof && !prof.isGuest &&
  prof.tgId && !String(prof.tgId).startsWith('guest:'));
function tasksOf(prof) {
  normalizeProfile(prof);
  const t = prof.stats.tasks;
  return t;
}
function ensureTasksDay(prof, now = Date.now()) {
  const t = tasksOf(prof), today = taskDayKey(now);
  if (t.daily.date !== today)
    t.daily = { date: today, hands10: 0, stukWin: 0, got21: 0, inviteTable: 0, claimed: {} };
  if (t.earned.date !== today) t.earned = { date: today, total: 0 };
  return { t, today };
}
function streakTodayDay(t, today) {
  if (t.streakLastClaim === today) return Math.max(1, Math.min(7, t.streakDay || 1));
  if (t.streakLastClaim === taskPrevDayKey(today))
    return (Math.max(0, Math.min(7, t.streakDay || 0)) % 7) + 1;
  return 1; // пропуск дня или первый раз — серия с первого дня
}
function tasksState(prof, now = Date.now()) {
  if (!isTelegramProfile(prof)) return { guest: true };
  const { t, today } = ensureTasksDay(prof, now);
  const todayDay = streakTodayDay(t, today);
  return {
    guest: false, balance: prof.balance, date: today,
    streak: { rewards: TASK_STREAK_REWARDS, todayDay,
      claimedToday: t.streakLastClaim === today,
      reward: TASK_STREAK_REWARDS[todayDay - 1] },
    daily: Object.entries(TASK_DAILY).map(([id, def]) => ({
      id, target: def.target, reward: def.reward,
      progress: Math.min(def.target, t.daily[id] || 0),
      done: (t.daily[id] || 0) >= def.target,
      claimed: !!t.daily.claimed[id],
    })),
    referral: { code: String(prof.tgId), reward: TASK_REFERRAL_REWARD,
      referrals: t.referrals || 0 },
    earnedToday: t.earned.total, cap: TASK_DAILY_CAP,
  };
}
function creditTaskReward(prof, amount) {
  const balanceBefore = Number(prof.balance) || 0;
  prof.balance += amount;
  recordBalanceLog(prof, 'task_reward', balanceBefore, 'Награда за задание или приглашение');
  // игрок сейчас за столом: его место тоже пополняем, иначе syncProfile
  // затёр бы начисление старым балансом места
  try { for (const r of rooms.values()) for (const x of r.players)
    if (x.profile && String(x.profile.tgId) === String(prof.tgId)) x.balance += amount;
  } catch (e) {}
  prof.updatedAt = Date.now();
  saveProfiles(prof);
}
function claimTask(prof, id, now = Date.now()) {
  if (!isTelegramProfile(prof))
    return { error: 'Задания доступны только Telegram-профилям — войди через Telegram.' };
  const { t, today } = ensureTasksDay(prof, now);
  let reward = 0;
  if (id === 'streak') {
    if (t.streakLastClaim === today)
      return { error: 'Награда за сегодня уже забрана — завтра следующий день серии.' };
    const day = streakTodayDay(t, today);
    reward = TASK_STREAK_REWARDS[day - 1];
    if (t.earned.total + reward > TASK_DAILY_CAP)
      return { error: 'Дневной потолок заданий — ' + TASK_DAILY_CAP.toLocaleString('ru-RU') + ' ₽. Завтра снова.' };
    t.streakDay = day; t.streakLastClaim = today;
  } else if (TASK_DAILY[id]) {
    const def = TASK_DAILY[id];
    if (t.daily.claimed[id]) return { error: 'Это задание сегодня уже оплачено.' };
    if ((t.daily[id] || 0) < def.target)
      return { error: 'Задание ещё не выполнено.' };
    reward = def.reward;
    if (t.earned.total + reward > TASK_DAILY_CAP)
      return { error: 'Дневной потолок заданий — ' + TASK_DAILY_CAP.toLocaleString('ru-RU') + ' ₽. Завтра снова.' };
    t.daily.claimed[id] = 1;
  } else return { error: 'Такого задания нет.' };
  t.earned.total += reward;
  creditTaskReward(prof, reward);
  return { ok: true, reward, balance: prof.balance };
}
function recordTaskProgress(prof, id, now = Date.now()) {
  if (!isTelegramProfile(prof) || !TASK_DAILY[id]) return false;
  const { t } = ensureTasksDay(prof, now);
  if ((t.daily[id] || 0) >= TASK_DAILY[id].target) return false;
  t.daily[id] = (t.daily[id] || 0) + 1;
  prof.updatedAt = Date.now();
  saveProfiles(prof);
  return true;
}
/* рефералка: новый Telegram-профиль по ссылке друга. Бонус обоим — только
   после первой сыгранной руки новичка, один раз, сам себя не пригласить,
   существующий профиль рефералом не становится. */
function attachReferral(newProf, refCode) {
  const refId = String(refCode || '').trim();
  if (!refId || !isTelegramProfile(newProf)) return false;
  if (refId === String(newProf.tgId)) return false;
  const referrer = profiles[refId];
  if (!isTelegramProfile(referrer)) return false;
  const t = tasksOf(newProf);
  if (t.referredBy) return false;
  t.referredBy = refId; t.referralPaid = 0;
  newProf.updatedAt = Date.now();
  saveProfiles(newProf);
  return true;
}
function notifyTaskReward(prof, text) {
  try {
    const set = onlineSockets.get(String(prof.tgId));
    if (set) for (const w of set) if (w.readyState === 1)
      w.send(JSON.stringify({ type: 'taskReward', text }));
  } catch (e) {}
}
function payReferralIfFirstHand(prof) {
  if (!isTelegramProfile(prof)) return false;
  const t = tasksOf(prof);
  if (!t.referredBy || t.referralPaid) return false;
  const referrer = profiles[String(t.referredBy)];
  t.referralPaid = 1; // помечаем до начислений: повторной выплаты не будет
  creditTaskReward(prof, TASK_REFERRAL_REWARD);
  notifyTaskReward(prof, '👥 +' + TASK_REFERRAL_REWARD.toLocaleString('ru-RU') +
    ' ₽ за первую руку по приглашению друга!');
  if (isTelegramProfile(referrer) && String(referrer.tgId) !== String(prof.tgId)) {
    tasksOf(referrer).referrals = (tasksOf(referrer).referrals || 0) + 1;
    creditTaskReward(referrer, TASK_REFERRAL_REWARD);
    notifyTaskReward(referrer, '👥 Друг ' + prof.nick + ' сыграл первую руку: +' +
      TASK_REFERRAL_REWARD.toLocaleString('ru-RU') + ' ₽!');
  }
  return true;
}

/* --- драйвер Postgres по DATABASE_URL (таблица создаётся автоматически) --- */
const PROFILE_TABLE_SQL = `CREATE TABLE IF NOT EXISTS profiles (
  tg_id TEXT PRIMARY KEY,
  nick TEXT NOT NULL DEFAULT 'Игрок',
  username TEXT NOT NULL DEFAULT '',
  balance INTEGER NOT NULL DEFAULT 50000,
  stats JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at BIGINT NOT NULL DEFAULT 0,
  updated_at BIGINT NOT NULL DEFAULT 0,
  is_guest BOOLEAN NOT NULL DEFAULT FALSE, visitor_id TEXT NOT NULL DEFAULT '', linked_tg_id TEXT NOT NULL DEFAULT ''
)`;
const PROFILE_UPSERT_SQL = `INSERT INTO profiles (tg_id, nick, username, balance, stats, created_at, updated_at, is_guest, visitor_id, linked_tg_id)
  VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8, $9, $10)
  ON CONFLICT (tg_id) DO UPDATE SET nick = EXCLUDED.nick, username = EXCLUDED.username,
    balance = EXCLUDED.balance, stats = EXCLUDED.stats, updated_at = EXCLUDED.updated_at,
    is_guest = EXCLUDED.is_guest, visitor_id = EXCLUDED.visitor_id, linked_tg_id = EXCLUDED.linked_tg_id`;
/* подарки друг другу (заказ владельца 01.01.2027): витрина в профиле,
   цена списывается с баланса дарителя и сгорает — обратно в фишки
   получателя подарок не превращается. Каталог в теме клуба, без красного. */
const GIFT_CATALOG = [
  { id: 'chip', icon: '🪙', title: 'Фишка клуба', price: 1000 },
  { id: 'fan', icon: '🃏', title: 'Веер карт', price: 2500 },
  { id: 'rose', icon: '🏵️', title: 'Золотая роза', price: 5000 },
  { id: 'laurel', icon: '🌿', title: 'Лавровый венок', price: 7500 },
  { id: 'crown', icon: '👑', title: 'Корона', price: 10000 },
  { id: 'gerb', icon: '🛡️', title: 'Герб клуба', price: 15000 },
  { id: 'ace', icon: '♦', title: 'Золотой туз буби', price: 25000 },
  { id: 'spade', icon: '♠️', title: 'Пика клуба', price: 50000 },
];
/* «Бриллиант» только у владельца (слово 01.01.2027): в каталоге его нет
   и дарить его нельзя никому. Уже подаренные до запрета не отбираем —
   они остаются на витрине по этому legacy-описанию. */
const GIFT_LEGACY = [{ id: 'diamond', icon: '💎', title: 'Бриллиант', price: 25000 }];
const giftById = id => GIFT_CATALOG.find(g => g.id === String(id || ''))
  || GIFT_LEGACY.find(g => g.id === String(id || '')) || null;
const GIFT_SHOWCASE_LIMIT = 200;
/* ценные подарки сутки светятся у аватарки получателя (слово владельца
   01.01.2027): порог — верхние цены каталога, от 25 000 ₽ */
const GIFT_GLOW_MIN_PRICE = 25000;
const GIFT_GLOW_MS = 24 * 3600e3;
function featuredGift(prof, nowMs) {
  const gifts = prof && prof.stats && Array.isArray(prof.stats.gifts)
    ? prof.stats.gifts : [];
  const now = nowMs === undefined ? Date.now() : Number(nowMs) || 0;
  let best = null;
  for (const x of gifts) {
    const g = x && giftById(x.giftId);
    if (!g || g.price < GIFT_GLOW_MIN_PRICE) continue;
    const at = Math.max(0, Number(x.at) || 0);
    if (!at || now - at >= GIFT_GLOW_MS || at > now) continue;
    if (!best || g.price > best.price || (g.price === best.price && at > best.at))
      best = { giftId: g.id, icon: g.icon, title: g.title, price: g.price,
        fromNick: String(x.fromNick || 'Игрок').slice(0, 40), at,
        until: at + GIFT_GLOW_MS };
  }
  return best;
}
const emptyStats = () => ({ duels: 0, wins: 0, losses: 0, net: 0, bankerDuels: 0,
  bankerWins: 0, playerDuels: 0, playerWins: 0, stukWins: 0,
  goldenWins: 0, allIns: 0, bestWin: 0, leaguePoints: 0,
  // ранг теперь только за «Стуки» (leagueStukV2): очки пропорциональны
  // честному банку, который соперник раздербанил или Банкир довёз/удержал.
  // leagueLegacyPoints — прежние очки за обычные победы, сохранены при
  // пересчёте, но в новый ранг не входят.
  leagueLegacyPoints: 0, leagueStukV2: 1, leagueRankV3: 1, ivoryGrandfather: 0,
  stukHolds: 0, ratedStukHolds: 0,
  // подъёмные из хаты: долг бесплатных фишек. Рейтинг (net), лига, достижения
  // и «При деньгах» считаются без них — слить подъёмные другу и накрутить
  // рейтинг/баланс нельзя, бесплатные фишки помечены долгом до отыгрыша.
  rescueDebt: 0, rescueTotal: 0, rescueCount: 0, lastRescueAt: 0, balanceRounded100: 0,
  autoRefillTarget: 0, registrationBonusGranted: 0, guestBonusMerged: 0, nickChosen: 1,
  startBalanceGrant: 0,
  ratedDuels: 0, ratedWins: 0, ratedBankerDuels: 0, ratedStukWins: 0,
  ratedGoldenWins: 0, ratedAllIns: 0,
  friends: [], friendRequestsIn: [], directMessages: {}, history: [], achievements: {},
  gifts: [], giftsTotal: 0, giftsSent: 0, giftsSpent: 0, giftsSeenAt: 0,
  collection: { back: 'carved', felt: 'green' },
  // напоминание «за катраном собираются» в Telegram: только по явному
  // включению самим игроком, по умолчанию выключено; lastNotifyAt — антиспам
  notifyGather: 0, lastNotifyAt: 0,
  // кругов отбанковано (для «Банкира недели»: кто дольше держал банк)
  bankerRounds: 0,
  // подсмотр отыгранных карт: отметки по числу завершённых дуэлей банкира
  bankerPeekUses: [],
  // управление владельца из админки: блокировка, особый титул
  // (titleOverride null = титул по списку хаты, {rank:null} = снят,
  // {rank,points} = выдан владельцем), журнал действий админки
  blocked: 0, titleOverride: null, adminLog: [], balanceLog: [],
  tasks: emptyTasks(),
  // покупки фишек за Telegram Stars: журнал платежей для идемпотентности
  purchases: [], starsSpent: 0, chipsBought: 0,
  // админка владельца: последний заход и страна по IP (сырой IP не храним)
  lastSeenAt: 0, lastCountryCode: '', lastCountryName: '', lastCountryAt: 0,
  weekly: { key: '', net: 0, duels: 0, wins: 0, bankerRounds: 0 } });
/* старые профили (файл/Neon) дополняем новыми полями без миграции схемы:
   всё социальное живёт внутри stats JSONB */
function normalizeProfile(prof) {
  if (!prof) return prof;
  const hadRated = !!(prof.stats && 'ratedDuels' in prof.stats);
  const hadStukLeague = !!(prof.stats && prof.stats.leagueStukV2);
  const hadRankV3 = !!(prof.stats && prof.stats.leagueRankV3);
  const hadGuestFlag = !!(prof.stats && 'guestBonusMerged' in prof.stats);
  prof.stats = Object.assign(emptyStats(), prof.stats || {});
  // Профили, созданные до введения флага, гостевой перенос уже могли
  // получить — задним числом второй раз не выдаём.
  if (!hadGuestFlag && !prof.isGuest &&
      Number(prof.createdAt) > 0 && Number(prof.createdAt) < Date.parse('2026-12-23T00:00:00Z'))
    prof.stats.guestBonusMerged = 1;
  if (!prof.stats.balanceRounded100) {
    // Все суммы в игре круглые (правило владельца 20.12.2026): старый
    // баланс вида 1 450 ₽ один раз округляем вверх до сотни, никого не
    // обделяя. Флаг — чтобы ставки с шагом 150 ₽ (выход 1 500 ₽) потом
    // не округлялись повторно и не печатали деньги.
    prof.balance = Math.ceil(Math.max(0, Number(prof.balance) || 0) / 100) * 100;
    prof.stats.balanceRounded100 = 1;
  }
  if (!hadRated) { // старые профили: уже заработанное не отбираем задним числом
    const st0 = prof.stats;
    st0.ratedDuels = st0.duels || 0; st0.ratedWins = st0.wins || 0;
    st0.ratedBankerDuels = st0.bankerDuels || 0; st0.ratedStukWins = st0.stukWins || 0;
    st0.ratedGoldenWins = st0.goldenWins || 0; st0.ratedAllIns = st0.allIns || 0;
  }
  for (const k of ['rescueDebt', 'rescueTotal', 'rescueCount', 'lastRescueAt',
    'ratedDuels', 'ratedWins', 'ratedBankerDuels', 'ratedStukWins',
    'ratedGoldenWins', 'ratedAllIns'])
    prof.stats[k] = Math.max(0, Number(prof.stats[k]) || 0);
  const st = prof.stats;
  if (!hadStukLeague) {
    // Переход на ранг за «Стуки»: прежние очки за обычные победы не
    // обнуляем молча — сохраняем в leagueLegacyPoints, а новый счёт
    // пересчитываем из истории: победы соперником на «Стуке» по честной
    // (rated) части выигрыша из расчёта «полный банк „Стука“ при выходе
    // 500 ₽ (1 500 ₽) = 30 очк.»; выход стола в истории не хранится. Отбитые Банкиром «Стуки» в
    // истории дуэлей не записаны — их задним числом не восстановить.
    st.leagueLegacyPoints = Math.max(0, Number(st.leaguePoints) || 0);
    let pts = 0;
    for (const h of (Array.isArray(st.history) ? st.history : [])) {
      if (h && h.stuk && h.role === 'opponent' && h.result === 'win') {
        const rated = Math.max(0, Number(h.ratedNet !== undefined ? h.ratedNet
          : (h.net !== undefined ? h.net : h.bet)) || 0);
        pts += Math.round(rated / 50);
      }
    }
    st.leaguePoints = pts;
    st.leagueStukV2 = 1;
  }
  st.leaguePoints = Math.max(0, Number(st.leaguePoints) || 0);
  st.leagueLegacyPoints = Math.max(0, Number(st.leagueLegacyPoints) || 0);
  if (!hadRankV3) {
    // Шкала рангов владельца: Залётный → Гость → Свой человек →
    // Завсегдатай → Бывалый → Уважаемый → Хозяин катрана → Держатель
    // банка → Легенда хаты. Рубашку «Слоновая кость» теперь даёт
    // «Бывалый» (100 очк.), но у тех,
    // кто успел открыть её по прежнему порогу, не отбираем.
    if (st.leaguePoints >= 60 || st.leagueLegacyPoints >= 80 ||
        (st.collection && st.collection.back === 'ivory'))
      st.ivoryGrandfather = 1;
    st.leagueRankV3 = 1;
  }
  st.ivoryGrandfather = st.ivoryGrandfather ? 1 : 0;
  st.stukHolds = Math.max(0, Number(st.stukHolds) || 0);
  st.ratedStukHolds = Math.max(0, Number(st.ratedStukHolds) || 0);
  if (!Array.isArray(st.friends)) st.friends = [];
  // Друзья — только зарегистрированные Telegram-профили и только взаимно:
  // гостевые id и дубли из старых профилей в список не попадают.
  st.friends = [...new Set(st.friends.map(x => String(x || ''))
    .filter(id => /^\d+$/.test(id) && id !== String(prof.tgId || '')))].slice(0, 200);
  if (!Array.isArray(st.friendRequestsIn)) st.friendRequestsIn = [];
  const reqSeen = new Set();
  st.friendRequestsIn = st.friendRequestsIn
    .map(x => x && typeof x === 'object'
      ? { from: String(x.from || ''), at: Math.max(0, Number(x.at) || 0) }
      : { from: String(x || ''), at: 0 })
    .filter(x => /^\d+$/.test(x.from) && x.from !== String(prof.tgId || '') &&
      !st.friends.includes(x.from) && !reqSeen.has(x.from) && reqSeen.add(x.from))
    .slice(-100);
  if (!st.directMessages || typeof st.directMessages !== 'object' ||
      Array.isArray(st.directMessages)) st.directMessages = {};
  const dmDialogs = [];
  for (const [fid, rows] of Object.entries(st.directMessages)) {
    if (!/^\d+$/.test(String(fid)) || String(fid) === String(prof.tgId || '') ||
        !Array.isArray(rows)) continue;
    const clean = rows.filter(x => x && typeof x === 'object').map(x => ({
      id: String(x.id || '').slice(0, 80),
      from: String(x.from || ''), to: String(x.to || ''),
      text: String(x.text || '').slice(0, 500),
      giftId: giftById(x.giftId) ? String(x.giftId) : undefined,
      at: Math.max(0, Number(x.at) || 0),
      readAt: Math.max(0, Number(x.readAt) || 0),
    })).filter(x => x.id && x.text &&
      ((x.from === String(prof.tgId) && x.to === String(fid)) ||
       (x.from === String(fid) && x.to === String(prof.tgId))))
      .slice(-100);
    if (clean.length) dmDialogs.push([String(fid), clean]);
  }
  dmDialogs.sort((a, b) => (b[1][b[1].length - 1].at || 0) -
    (a[1][a[1].length - 1].at || 0));
  st.directMessages = Object.fromEntries(dmDialogs.slice(0, 100));
  if (!Array.isArray(st.history)) st.history = [];
  if (!st.achievements || typeof st.achievements !== 'object') st.achievements = {};
  st.collection = Object.assign({ back: 'carved', felt: 'green' }, st.collection || {});
  st.notifyGather = st.notifyGather ? 1 : 0;
  st.blocked = st.blocked ? 1 : 0;
  if (st.titleOverride && typeof st.titleOverride === 'object')
    st.titleOverride = { rank: st.titleOverride.rank ? String(st.titleOverride.rank) : null,
      points: Math.max(0, Number(st.titleOverride.points) || 0) };
  else st.titleOverride = null;
  if (!Array.isArray(st.adminLog)) st.adminLog = [];
  if (!Array.isArray(st.balanceLog)) st.balanceLog = [];
  st.balanceLog = st.balanceLog.filter(x => x && typeof x === 'object').slice(-200);
  st.lastNotifyAt = Math.max(0, Number(st.lastNotifyAt) || 0);
  st.bankerRounds = Math.max(0, Number(st.bankerRounds) || 0);
  if (!Array.isArray(st.bankerPeekUses)) st.bankerPeekUses = [];
  st.bankerPeekUses = st.bankerPeekUses.map(Number).filter(n => Number.isSafeInteger(n) && n >= 0);
  st.autoRefillTarget = Math.round(Math.max(0, Number(st.autoRefillTarget) || 0) / 100) * 100;
  if (st.autoRefillTarget <= AUTO_REFILL_THRESHOLD) st.autoRefillTarget = 0;
  if (!st.tasks || typeof st.tasks !== 'object') st.tasks = emptyTasks();
  for (const [k, v] of Object.entries(emptyTasks()))
    if (st.tasks[k] === undefined) st.tasks[k] = v;
  if (!st.tasks.daily || typeof st.tasks.daily !== 'object') st.tasks.daily = emptyTasks().daily;
  for (const [k, v] of Object.entries(emptyTasks().daily))
    if (st.tasks.daily[k] === undefined) st.tasks.daily[k] = v;
  if (!st.tasks.daily.claimed || typeof st.tasks.daily.claimed !== 'object') st.tasks.daily.claimed = {};
  if (!st.tasks.earned || typeof st.tasks.earned !== 'object') st.tasks.earned = emptyTasks().earned;
  st.tasks.streakDay = Math.max(0, Math.min(7, Number(st.tasks.streakDay) || 0));
  st.tasks.referralPaid = st.tasks.referralPaid ? 1 : 0;
  st.tasks.referrals = Math.max(0, Number(st.tasks.referrals) || 0);
  st.tasks.referredBy = st.tasks.referredBy ? String(st.tasks.referredBy) : '';
  if (!Array.isArray(st.purchases)) st.purchases = [];
  st.purchases = st.purchases.filter(x => x && x.id).map(x => ({
    id: String(x.id), pack: String(x.pack || ''),
    chips: Math.max(0, Number(x.chips) || 0),
    stars: Math.max(0, Number(x.stars) || 0),
    at: Math.max(0, Number(x.at) || 0) })).slice(-1000);
  if (!Array.isArray(st.gifts)) st.gifts = [];
  st.gifts = st.gifts.filter(x => x && typeof x === 'object' && giftById(x.giftId))
    .map(x => ({ id: String(x.id || '').slice(0, 80), giftId: String(x.giftId),
      fromId: String(x.fromId || ''), fromNick: String(x.fromNick || 'Игрок').slice(0, 40),
      at: Math.max(0, Number(x.at) || 0) }))
    .filter(x => x.id && /^\d+$/.test(x.fromId))
    .slice(-GIFT_SHOWCASE_LIMIT);
  st.giftsTotal = Math.max(st.gifts.length, Number(st.giftsTotal) || 0);
  st.giftsSent = Math.max(0, Number(st.giftsSent) || 0);
  st.giftsSpent = Math.max(0, Number(st.giftsSpent) || 0);
  st.giftsSeenAt = Math.max(0, Number(st.giftsSeenAt) || 0);
  st.starsSpent = Math.max(0, Number(st.starsSpent) || 0);
  st.chipsBought = Math.max(0, Number(st.chipsBought) || 0);
  st.lastSeenAt = Math.max(0, Number(st.lastSeenAt) || 0);
  st.lastCountryCode = /^[A-Z]{2}$/.test(String(st.lastCountryCode || '')) ? String(st.lastCountryCode) : '';
  st.lastCountryName = st.lastCountryCode ? String(st.lastCountryName || '').slice(0, 80) : '';
  st.lastCountryAt = Math.max(0, Number(st.lastCountryAt) || 0);
  st.weekly = Object.assign({ key: '', net: 0, duels: 0, wins: 0, bankerRounds: 0 }, st.weekly || {});
  st.weekly.bankerRounds = Math.max(0, Number(st.weekly.bankerRounds) || 0);
  return prof;
}
function recordBalanceLog(prof, type, before, note, extra) {
  if (!prof || !Number.isFinite(Number(before))) return null;
  if (!prof.stats || typeof prof.stats !== 'object') normalizeProfile(prof);
  if (!Array.isArray(prof.stats.balanceLog)) prof.stats.balanceLog = [];
  const balanceBefore = Math.round(Number(before) || 0);
  const balanceAfter = Math.round(Number(prof.balance) || 0);
  const delta = balanceAfter - balanceBefore;
  if (!delta) return null;
  const item = Object.assign({
    id: crypto.randomUUID(), at: Date.now(), type: String(type || 'balance_change'),
    before: balanceBefore, after: balanceAfter, delta,
    note: String(note || '').slice(0, 240),
  }, extra || {});
  prof.stats.balanceLog = [...(prof.stats.balanceLog || []), item].slice(-200);
  return item;
}
for (const prof of Object.values(profiles)) normalizeProfile(prof);
const weekKeyOf = (d = new Date()) => {
  const x = new Date(Date.UTC(d.getFullYear(), d.getMonth(), d.getDate()));
  const day = (x.getUTCDay() + 6) % 7; x.setUTCDate(x.getUTCDate() - day + 3);
  const firstThu = new Date(Date.UTC(x.getUTCFullYear(), 0, 4));
  const fday = (firstThu.getUTCDay() + 6) % 7; firstThu.setUTCDate(firstThu.getUTCDate() - fday + 3);
  const week = 1 + Math.round((x - firstThu) / (7 * 864e5));
  return x.getUTCFullYear() + '-W' + String(week).padStart(2, '0');
};
function profileFromRow(row) {
  return normalizeProfile({
    tgId: String(row.tg_id), nick: row.nick || 'Игрок', username: row.username || '',
    // stats не сливаем с emptyStats до normalizeProfile: иначе дефолтный
    // leagueStukV2=1 замаскирует старый профиль и пересчёт ранга не сработает
    balance: Number(row.balance), stats: row.stats || {}, isGuest: !!row.is_guest,
    visitorId: row.visitor_id || '', linkedTgId: row.linked_tg_id || '',
    createdAt: Number(row.created_at) || Date.now(), updatedAt: Number(row.updated_at) || Date.now(),
  });
}
async function ensureProfileTable(pool) {
  await pool.query(PROFILE_TABLE_SQL);
  await pool.query('ALTER TABLE profiles ADD COLUMN IF NOT EXISTS is_guest BOOLEAN NOT NULL DEFAULT FALSE');
  await pool.query("ALTER TABLE profiles ADD COLUMN IF NOT EXISTS visitor_id TEXT NOT NULL DEFAULT ''");
  await pool.query("ALTER TABLE profiles ADD COLUMN IF NOT EXISTS linked_tg_id TEXT NOT NULL DEFAULT ''");
  await pool.query(VISITOR_TABLE_SQL);
  await pool.query("ALTER TABLE visitors ADD COLUMN IF NOT EXISTS ip_hash TEXT NOT NULL DEFAULT ''");
  await pool.query("ALTER TABLE visitors ADD COLUMN IF NOT EXISTS linked_tg_id TEXT NOT NULL DEFAULT ''");
  await pool.query("ALTER TABLE visitors ADD COLUMN IF NOT EXISTS country_code TEXT NOT NULL DEFAULT ''");
  await pool.query("ALTER TABLE visitors ADD COLUMN IF NOT EXISTS country_name TEXT NOT NULL DEFAULT ''");
}
async function loadVisitorsFromDb(pool) {
  const r = await pool.query('SELECT * FROM visitors ORDER BY last_seen DESC LIMIT 5000');
  for (const x of r.rows) visitors.set(x.visitor_id, {
    id:x.visitor_id, firstSeen:Number(x.first_seen), lastSeen:Number(x.last_seen),
    visits:Number(x.visits)||1, nick:x.nickname||'', createdTables:Number(x.created_tables)||0,
    joinedTables:Number(x.joined_tables)||0, lastAction:x.last_action||'visit',
    ipHash:x.ip_hash||'', linkedTgId:x.linked_tg_id||'',
    countryCode:x.country_code||'', countryName:x.country_name||''
  });
}
function visitorToken(id) {
  return id + '.' + crypto.createHmac('sha256', VISITOR_SECRET).update(id).digest('hex');
}
function readVisitorToken(raw) {
  if (!raw) return '';
  const [id,sig] = String(raw).split('.');
  if (!id || !sig) return '';
  const want=crypto.createHmac('sha256',VISITOR_SECRET).update(id).digest('hex');
  const a=Buffer.from(sig), b=Buffer.from(want);
  return a.length===b.length && crypto.timingSafeEqual(a,b) ? id : '';
}
/* битая %-последовательность в cookie не должна ронять весь процесс */
function safeDecode(v) {
  try { return decodeURIComponent(v); } catch (e) { return ''; }
}
function visitorFromRequest(req) {
  const m=/(?:^|;\s*)ochko_visitor=([^;]+)/.exec(req.headers.cookie||'');
  return m ? readVisitorToken(safeDecode(m[1])) : '';
}
function clientIpFromRequest(req) {
  const forwarded = String((req && req.headers && req.headers['x-forwarded-for']) || '')
    .split(',')[0].trim();
  return forwarded || (req && req.socket && req.socket.remoteAddress) || '';
}
function ipHashFromRequest(req) {
  const ip = clientIpFromRequest(req);
  return ip ? crypto.createHmac('sha256', IP_HASH_SECRET).update(ip).digest('hex').slice(0, 16) : '';
}
/* Страна по IP для админки владельца. Сырой IP нигде не сохраняем:
   в профиль/гостя попадают только код и название страны. Сначала смотрим
   заголовки прокси (Cloudflare и подобные), иначе асинхронно спрашиваем
   api.country.is и кэшируем результат по хэшу IP; запрос игрока не ждёт. */
const geoCache = new Map(); // ipHash -> {code,name,at,pending}
const countryDisplayNames = (() => {
  try { return new Intl.DisplayNames(['ru'], { type: ['reg','ion'].join('') }); } catch (e) { return null; }
})();
function countryNameOf(code) {
  const c = String(code || '').toUpperCase();
  if (!/^[A-Z]{2}$/.test(c)) return '';
  try { return (countryDisplayNames && countryDisplayNames.of(c)) || c; } catch (e) { return c; }
}
function normalizeGeo(geo) {
  const code = String((geo && geo.code) || '').toUpperCase();
  if (!/^[A-Z]{2}$/.test(code) || code === 'XX' || code === 'T1') return null;
  return { code, name: String((geo && geo.name) || countryNameOf(code)).slice(0, 80) };
}
function countryFromHeaders(req) {
  const h = (req && req.headers) || {};
  for (const key of ['cf-ipcountry', 'x-vercel-ip-country', 'x-country-code', 'x-geo-country']) {
    const geo = normalizeGeo({ code: h[key] });
    if (geo) return geo;
  }
  return null;
}
function isPublicIp(ip) {
  let value = String(ip || '').trim().toLowerCase();
  if (value.startsWith('::ffff:')) value = value.slice(7);
  if (!value || value === '::1' || value.startsWith('fe80:') ||
      value.startsWith('fc') || value.startsWith('fd')) return false;
  const m = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(value);
  if (!m) return value.includes(':'); // публичный IPv6
  const [a, b] = [Number(m[1]), Number(m[2])];
  if (a === 0 || a === 10 || a === 127 || a >= 224) return false;
  if (a === 169 && b === 254) return false;
  if (a === 172 && b >= 16 && b <= 31) return false;
  if (a === 192 && b === 168) return false;
  if (a === 100 && b >= 64 && b <= 127) return false;
  return true;
}
function geoFromRequest(req, onResolved) {
  const fromHeader = countryFromHeaders(req);
  if (fromHeader) return fromHeader;
  const ip = clientIpFromRequest(req);
  if (!isPublicIp(ip) || typeof fetch !== 'function') return null;
  const ipHash = ipHashFromRequest(req);
  const cached = geoCache.get(ipHash);
  const now = Date.now();
  if (cached && cached.code && now - cached.at < 30 * 24 * 3600 * 1000)
    return { code: cached.code, name: cached.name };
  if (cached && cached.pending) {
    if (onResolved) cached.pending.then(geo => { if (geo) onResolved(geo); }).catch(() => {});
    return null;
  }
  if (cached && !cached.code && now - cached.at < 3600 * 1000) return null;
  if (geoCache.size > 5000) geoCache.clear();
  const pending = (async () => {
    try {
      const r = await fetch('https://api.country.is/' + encodeURIComponent(ip),
        { signal: AbortSignal.timeout(2500) });
      if (!r.ok) throw new Error('geo ' + r.status);
      const data = await r.json();
      const geo = normalizeGeo({ code: data && data.country });
      geoCache.set(ipHash, { code: geo ? geo.code : '', name: geo ? geo.name : '', at: Date.now() });
      return geo;
    } catch (e) {
      geoCache.set(ipHash, { code: '', name: '', at: Date.now() });
      return null;
    }
  })();
  geoCache.set(ipHash, { code: '', name: '', at: now, pending });
  if (onResolved) pending.then(geo => { if (geo) onResolved(geo); }).catch(() => {});
  return null;
}
function saveVisitor(v) {
  if (!v || !pgPool || !pgReady) return;
  pgPool.query(`INSERT INTO visitors
    (visitor_id,first_seen,last_seen,visits,nickname,created_tables,joined_tables,last_action,ip_hash,linked_tg_id,country_code,country_name)
    VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) ON CONFLICT(visitor_id) DO UPDATE SET
    last_seen=EXCLUDED.last_seen,visits=EXCLUDED.visits,nickname=CASE WHEN visitors.nickname='' THEN EXCLUDED.nickname ELSE visitors.nickname END,
    created_tables=EXCLUDED.created_tables,joined_tables=EXCLUDED.joined_tables,last_action=EXCLUDED.last_action,
    ip_hash=CASE WHEN EXCLUDED.ip_hash='' THEN visitors.ip_hash ELSE EXCLUDED.ip_hash END,
    linked_tg_id=EXCLUDED.linked_tg_id,
    country_code=CASE WHEN EXCLUDED.country_code='' THEN visitors.country_code ELSE EXCLUDED.country_code END,
    country_name=CASE WHEN EXCLUDED.country_name='' THEN visitors.country_name ELSE EXCLUDED.country_name END`,
    [v.id,v.firstSeen,v.lastSeen,v.visits,v.nick,v.createdTables,v.joinedTables,v.lastAction,v.ipHash||'',v.linkedTgId||'',v.countryCode||'',v.countryName||''])
    .catch(e=>console.error('Не удалось сохранить гостя:',e.message));
}
function applyVisitorGeo(v, geo) {
  const g = normalizeGeo(geo);
  if (!v || !g) return false;
  if (v.countryCode === g.code && v.countryName === g.name) return false;
  v.countryCode = g.code; v.countryName = g.name;
  saveVisitor(v);
  return true;
}
function trackVisitor(id, action, nick, ipHash, geo) {
  if (!id) return null;
  const now=Date.now();
  let v=visitors.get(id);
  if (!v) v={id,firstSeen:now,lastSeen:now,visits:0,nick:'',createdTables:0,joinedTables:0,lastAction:'visit',countryCode:'',countryName:''};
  if (action==='visit') v.visits++;
  if (action==='create') v.createdTables++;
  if (action==='join') v.joinedTables++;
  if (nick && !v.nick) v.nick=String(nick).slice(0,20);
  if (ipHash) v.ipHash=ipHash;
  const g = normalizeGeo(geo);
  if (g) { v.countryCode = g.code; v.countryName = g.name; }
  v.lastSeen=now; v.lastAction=action;
  if (!visitors.has(id) && visitors.size >= MAX_VISITORS_CACHE) {
    const oldestId = visitors.keys().next().value;
    if (oldestId !== undefined) visitors.delete(oldestId);
  }
  visitors.set(id,v);
  saveVisitor(v);
  return v;
}
function touchProfilePresence(prof, geo) {
  if (!prof) return false;
  normalizeProfile(prof);
  const now = Date.now(), g = normalizeGeo(geo);
  let changed = false;
  if (!prof.stats.lastSeenAt || now - prof.stats.lastSeenAt >= 60 * 1000) {
    prof.stats.lastSeenAt = now; changed = true;
  }
  if (g && (prof.stats.lastCountryCode !== g.code || prof.stats.lastCountryName !== g.name)) {
    prof.stats.lastCountryCode = g.code;
    prof.stats.lastCountryName = g.name;
    prof.stats.lastCountryAt = now;
    changed = true;
  }
  if (changed) { prof.updatedAt = now; saveProfiles(prof); }
  return changed;
}
async function loadProfilesFromDb(pool) {
  const res = await pool.query('SELECT tg_id, nick, username, balance, stats, created_at, updated_at, is_guest, visitor_id, linked_tg_id FROM profiles');
  const out = {};
  for (const row of res.rows) out[String(row.tg_id)] = profileFromRow(row);
  return out;
}
function profileList(profs) {
  if (!profs) return [];
  if (Array.isArray(profs)) return profs.filter(Boolean);
  if (profs instanceof Set)
    return [...profs].map(id => profiles[String(id)]).filter(Boolean);
  return Object.values(profs);
}
async function upsertProfilesToDb(pool, profs) {
  let failure = null;
  for (const prof of profileList(profs)) {
    try {
      await pool.query(PROFILE_UPSERT_SQL, [String(prof.tgId), cleanText(prof.nick || 'Игрок'),
        prof.username || '', Math.round(prof.balance) || 0, JSON.stringify(prof.stats || {}, cleanReviver),
        prof.createdAt || Date.now(), prof.updatedAt || Date.now(), !!prof.isGuest, prof.visitorId || '', prof.linkedTgId || '']);
    } catch (e) {
      failure = failure || e;
      console.error('Профиль ' + prof.tgId + ' не записан в Postgres:', e.message);
    }
  }
  if (failure) throw failure;
}
let pgPool = null, pgReady = false, pgSavePending = false;
let dbLoading = false; // база задана, но профили из неё ещё не прочитаны
const DB_LOADING_TEXT = 'Клуб открывается — повтори через несколько секунд.';
/* dirty-set: в Postgres уходят только изменённые профили, а не все подряд.
   saveProfiles(prof) помечает профиль; дебаунс 150 мс склеивает пачку. */
const dirtyProfileIds = new Set();
function markProfilesDirty(...items) {
  for (const item of items.flat()) {
    if (item === null || item === undefined) continue;
    const id = typeof item === 'object' ? item.tgId : item;
    if (id !== null && id !== undefined && id !== '') dirtyProfileIds.add(String(id));
  }
}
function initProfileDb() {
  if (!DATABASE_URL) {
    console.log('DATABASE_URL не задан: профили хранятся в файле ' + PROFILE_DB_PATH +
      ' (на Render Free сгорят при пересборке). Задайте DATABASE_URL внешней Postgres для вечных профилей.');
    return;
  }
  let Pool;
  try { ({ Pool } = require('pg')); }
  catch (e) { console.error('DATABASE_URL задан, но пакет pg не установлен — профили в файле:', e.message); return; }
  const local = /@(localhost|127\.0\.0\.1)[:/]/.test(DATABASE_URL);
  // pg-connection-string предупреждает об устаревающих alias sslmode.
  // Для удалённой БД явно требуем verify-full и проверку сертификата;
  // локальные подключения остаются без TLS.
  let connectionString = DATABASE_URL;
  if (!local) {
    try {
      const dbUrl = new URL(DATABASE_URL);
      if (['prefer', 'require', 'verify-ca'].includes((dbUrl.searchParams.get('sslmode') || '').toLowerCase()))
        dbUrl.searchParams.set('sslmode', 'verify-full');
      connectionString = dbUrl.toString();
    } catch (e) {
      console.error('DATABASE_URL не удалось разобрать как URL Postgres:', e.message);
      return;
    }
  }
  pgPool = new Pool({
    connectionString, max: 3,
    idleTimeoutMillis: 30000, connectionTimeoutMillis: 10000,
    ssl: local ? false : { rejectUnauthorized: true },
  });
  pgPool.on('error', e => console.error('Ошибка пула Postgres:', e.message));
  dbLoading = true;
  let delay = 2000;
  const load = async () => {
    await ensureProfileTable(pgPool);
    const fromDb = await loadProfilesFromDb(pgPool);
    await loadVisitorsFromDb(pgPool);
    const fileOnly = Object.keys(profiles).filter(id => !fromDb[id]);
    profiles = Object.assign({}, profiles, fromDb); // база главнее файла
    pgReady = true; dbLoading = false;
    console.log('Профили: внешняя Postgres подключена, загружено профилей: ' + Object.keys(fromDb).length);
    if (fileOnly.length) { // переносим в базу только профили, которых там нет
      await upsertProfilesToDb(pgPool, fileOnly.map(id => profiles[id]));
      console.log('Профили: перенесено из файла в базу: ' + fileOnly.length);
    }
    if (pgSavePending || dirtyProfileIds.size) {
      pgSavePending = false;
      await flushProfiles();
    }
  };
  const attempt = () => load().catch(e => {
    console.error((pgReady ? 'Не удалось сохранить профили в Postgres:' :
      'Не удалось подключиться к Postgres, повторю:'), e.message || e.code || e);
    if (pgReady) return;
    const t = setTimeout(attempt, delay);
    if (t.unref) t.unref();
    delay = Math.min(delay * 2, 30000);
  });
  attempt();
}
initProfileDb();

let profileSaveTimer = null, profileFlushPromise = null;
function writeProfilesFile() {
  // файл пишем всегда: локальный фолбэк и кэш на случай падения базы
  try {
    const tmp = PROFILE_DB_PATH + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(profiles));
    fs.renameSync(tmp, PROFILE_DB_PATH);
  } catch (e) { console.error('Не удалось сохранить профили в файл:', e.message); }
}
/* принудительный сброс: файл + только dirty-профили в Postgres.
   Вызывается по дебаунсу и при SIGTERM/SIGINT перед выходом. */
async function flushProfiles() {
  if (profileFlushPromise) return profileFlushPromise;
  profileFlushPromise = (async () => {
    if (profileSaveTimer) { clearTimeout(profileSaveTimer); profileSaveTimer = null; }
    writeProfilesFile();
    while (pgPool && pgReady && dirtyProfileIds.size) {
      const ids = [...dirtyProfileIds];
      dirtyProfileIds.clear();
      try {
        await upsertProfilesToDb(pgPool, ids.map(id => profiles[id]).filter(Boolean));
      } catch (e) {
        ids.forEach(id => dirtyProfileIds.add(id)); // не потеряли — попробуем ещё
        throw e;
      }
      if (dirtyProfileIds.size) writeProfilesFile(); // успели измениться во время записи
    }
    if (pgPool && !pgReady && dirtyProfileIds.size)
      pgSavePending = true; // база ещё подключается — сохраним после загрузки
  })();
  try { await profileFlushPromise; }
  finally { profileFlushPromise = null; }
}
function saveProfiles(...changed) {
  markProfilesDirty(...changed);
  if (profileSaveTimer) return;
  profileSaveTimer = setTimeout(() => {
    profileSaveTimer = null;
    flushProfiles().catch(e =>
      console.error('Не удалось сохранить профили в Postgres:', e.message));
  }, (pgReady ? 60000 : 150));
  if (profileSaveTimer.unref) profileSaveTimer.unref();
}
/* проверка подписи Telegram Mini App initData (документация Telegram):
   secret = HMAC_SHA256(key="WebAppData", msg=bot_token);
   hash = HMAC_SHA256(key=secret, msg=data_check_string из отсортированных пар) */
function verifyTelegramInitData(initData) {
  if (!initData || typeof initData !== 'string') return { ok: false, error: 'нет initData' };
  let params;
  try { params = new URLSearchParams(initData); } catch (e) { return { ok: false, error: 'initData не разобрался' }; }
  let user = null;
  try { user = JSON.parse(params.get('user') || 'null'); } catch (e) {}
  if (!user || !user.id) return { ok: false, error: 'в initData нет пользователя' };
  if (!TG_BOT_TOKEN) return { ok: false, error: 'вход через Telegram временно недоступен: сервер не настроен' };
  const hash = params.get('hash') || '';
  const pairs = [];
  for (const [k, v] of params.entries()) if (k !== 'hash') pairs.push(k + '=' + v);
  pairs.sort();
  const secret = crypto.createHmac('sha256', 'WebAppData').update(TG_BOT_TOKEN).digest();
  const calc = crypto.createHmac('sha256', secret).update(pairs.join('\n')).digest('hex');
  const a = Buffer.from(calc), b = Buffer.from(hash);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b))
    return { ok: false, error: 'подпись Telegram не сошлась' };
  // Telegram подписывает auth_date в каждом initData. Не принимаем
  // payload без времени и с датой из будущего: это закрывает бессрочный
  // replay старых/неполных подписанных данных.
  const authDate = Number(params.get('auth_date') || 0);
  const nowSec = Date.now() / 1000;
  if (!Number.isFinite(authDate) || authDate <= 0 || authDate > nowSec + 300)
    return { ok: false, error: 'данные Telegram не разобрались — перезапусти игру из бота' };
  if (nowSec - authDate > 7 * 24 * 3600)
    return { ok: false, error: 'данные Telegram устарели, перезапусти игру из бота' };
  return { ok: true, verified: true, user };
}
/* проверка подписи Telegram Login Widget (обычный браузер, НЕ Mini App).
   Алгоритм ДРУГОЙ, чем у initData выше (документация Telegram Login Widget):
   secret = SHA256(bot_token) — бинарный хэш, без HMAC "WebAppData";
   data-check-string — все поля кроме hash, отсортированные по ключу, key=value
   через \n; hash = HMAC_SHA256(key=secret, msg=data-check-string) в hex.
   Данные виджета клиент хранит в localStorage, поэтому auth_date здесь —
   момент входа, а не запуска: срок 30 дней (у initData 7 дней, он свежий при
   каждом запуске из бота). Дольше нельзя: подписанный объект в localStorage —
   фактически пропуск к профилю, 30 дней — разумный баланс удобства и риска.
   По истечении клиент сбрасывает сохранённый вход и предлагает войти заново. */
const TG_LOGIN_MAX_AGE_SEC = 30 * 24 * 3600;
const TG_LOGIN_FIELDS = ['id', 'first_name', 'last_name', 'username', 'photo_url', 'auth_date'];
function verifyTelegramLogin(data, botToken) {
  const token = botToken === undefined ? TG_BOT_TOKEN : botToken;
  if (!data || typeof data !== 'object' || Array.isArray(data))
    return { ok: false, code: 'tg_login_invalid', error: 'нет данных входа через Telegram' };
  const clean = {};
  for (const k of TG_LOGIN_FIELDS) {
    const v = data[k];
    if (v === undefined || v === null || v === '') continue;
    if (typeof v !== 'string' && typeof v !== 'number')
      return { ok: false, code: 'tg_login_invalid', error: 'данные входа через Telegram не разобрались' };
    clean[k] = v;
  }
  if (!clean.id)
    return { ok: false, code: 'tg_login_invalid', error: 'в данных входа нет пользователя' };
  const user = { id: clean.id, first_name: clean.first_name || '',
    last_name: clean.last_name || '', username: clean.username || '',
    photo_url: clean.photo_url || '' };
  if (!token) return { ok: false, code: 'tg_auth_unavailable', error: 'вход через Telegram временно недоступен: сервер не настроен' };
  const hash = String(data.hash || '').toLowerCase();
  const dcs = Object.keys(clean).sort().map(k => k + '=' + clean[k]).join('\n');
  const secret = crypto.createHash('sha256').update(token).digest();
  const calc = crypto.createHmac('sha256', secret).update(dcs).digest('hex');
  const a = Buffer.from(calc), b = Buffer.from(hash);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b))
    return { ok: false, code: 'tg_login_invalid', error: 'подпись Telegram не сошлась' };
  const authDate = Number(clean.auth_date || 0);
  const nowSec = Date.now() / 1000;
  if (!authDate || authDate > nowSec + 300)
    return { ok: false, code: 'tg_login_invalid', error: 'данные входа через Telegram не разобрались' };
  if (nowSec - authDate > TG_LOGIN_MAX_AGE_SEC)
    return { ok: false, code: 'tg_login_expired',
      error: 'вход через Telegram устарел — войди через Telegram ещё раз' };
  return { ok: true, verified: true, user };
}
/* один профиль на оба входа: Mini App (initData) и веб-виджет дают один и тот
   же объект profiles[tgId] — баланс, ник и статистика общие везде */
function mergeGuestProfileIntoTelegram(visitorId, telegramProfile) {
  if (!visitorId || !telegramProfile) return false;
  const guestKey = 'guest:' + String(visitorId);
  const guest = normalizeProfile(profiles[guestKey]);
  if (!guest || !guest.isGuest || guest.linkedTgId) return false;
  const target = normalizeProfile(telegramProfile), gs = guest.stats, ts = target.stats;
  // Гостевой бонус — один раз на Telegram-аккаунт, а не на cookie:
  // повторный гость с новой cookie денег и статистики в постоянный
  // профиль больше не добавляет, только помечается привязанным.
  if (ts.guestBonusMerged) {
    guest.linkedTgId = String(target.tgId); guest.updatedAt = Date.now();
    const visitor = visitors.get(String(visitorId));
    if (visitor) { visitor.linkedTgId = String(target.tgId); visitor.lastSeen = Date.now(); }
    saveProfiles(target, guest);
    return false;
  }
  const additive = Object.keys(emptyStats()).filter(k => typeof gs[k] === 'number' && typeof ts[k] === 'number' &&
    !['balanceRounded100','leagueStukV2','leagueRankV3','autoRefillTarget','notifyGather','lastNotifyAt','blocked','registrationBonusGranted','guestBonusMerged','startBalanceGrant'].includes(k));
  for (const k of additive) ts[k] = (Number(ts[k]) || 0) + (Number(gs[k]) || 0);
  ts.history = [...(Array.isArray(ts.history) ? ts.history : []), ...(Array.isArray(gs.history) ? gs.history : [])]
    .sort((a,b) => (Number(b.at)||0) - (Number(a.at)||0)).slice(0,100);
  // друзья/запросы/личные сообщения гостю недоступны и не переносятся
  ts.achievements = Object.assign({}, gs.achievements || {}, ts.achievements || {});
  ts.collection = Object.assign({}, gs.collection || {}, ts.collection || {});
  if (gs.weekly && gs.weekly.key) {
    if (ts.weekly && ts.weekly.key === gs.weekly.key) {
      for (const k of ['net','duels','wins','bankerRounds'])
        ts.weekly[k] = (Number(ts.weekly[k]) || 0) + (Number(gs.weekly[k]) || 0);
    } else if (!ts.weekly || !ts.weekly.key || String(gs.weekly.key) > String(ts.weekly.key)) {
      ts.weekly = Object.assign({}, gs.weekly);
    }
  }
  // Бонус начисляется при создании Telegram-профиля, а не при каждом
  // переносе гостевого профиля. Старые аккаунты не получают его задним числом.
  if (!ts.registrationBonusGranted) ts.registrationBonusGranted = 1;
  ts.guestBonusMerged = 1; // гостевой перенос этому аккаунту больше не положен
  // Стартовые деньги гостя второй раз не печатаем: новый Telegram-профиль
  // свой старт уже получил, существующему старт задним числом не положен.
  // Переносится только то, что гость поднял сверх старта (выигрыш/пополнения).
  const guestGrant = Math.max(0, Math.round(Number(gs.startBalanceGrant) || 0));
  const balanceBefore = Number(target.balance) || 0;
  const transferred = Math.max(0, Math.round(Number(guest.balance) || 0) - guestGrant);
  target.balance += transferred;
  if (transferred > 0) recordBalanceLog(target, 'guest_transfer', balanceBefore,
    'Перенос заработанного остатка из гостевого профиля', { visitorId: String(visitorId) });
  guest.balance = 0; // перенесено целиком — второй раз с этого гостя не снять
  target.updatedAt = Date.now();
  refreshAchievements(target);
  guest.linkedTgId = String(target.tgId); guest.updatedAt = Date.now();
  const visitor = visitors.get(String(visitorId));
  if (visitor) { visitor.linkedTgId = String(target.tgId); visitor.lastSeen = Date.now(); }
  saveProfiles(target, guest);
  if (visitor) trackVisitor(visitorId, 'registered', target.nick, visitor.ipHash);
  return true;
}
function ensureGuestProfile(visitorId, nick, initialBalance) {
  if (!visitorId) return null;
  const key = 'guest:' + String(visitorId);
  let prof = normalizeProfile(profiles[key]);
  if (prof && prof.linkedTgId) return null;
  if (!prof) {
    const now = Date.now();
    const stats = emptyStats();
    stats.registrationBonusGranted = 1;
    stats.startBalanceGrant = NEW_PLAYER_BALANCE;
    stats.nickChosen = 1; // гость уже написал ник при входе
    prof = profiles[key] = { tgId:key, nick:clip(nick || 'Гость', 20), username:'',
      balance:NEW_PLAYER_BALANCE, stats, isGuest:true, visitorId:String(visitorId),
      linkedTgId:'', createdAt:now, updatedAt:now };
    saveProfiles(prof);
  }
  return prof;
}
function profileFromTelegramUser(user, verified, refCode) {
  const tgId = String(user.id);
  let prof = normalizeProfile(profiles[tgId]);
  const isNew = !prof;
  if (!prof) {
    const fullName = cleanText([user.first_name, user.last_name].filter(Boolean).join(' ')).trim();
    const stats = emptyStats();
    stats.registrationBonusGranted = 1;
    stats.startBalanceGrant = NEW_PLAYER_BALANCE;
    stats.nickChosen = 0; // ник напишет сам при регистрации
    prof = profiles[tgId] = {
      tgId, nick: clip(cleanText(fullName || user.username || 'Игрок'), 20),
      username: user.username || '', balance: NEW_PLAYER_BALANCE,
      stats,
      createdAt: Date.now(), updatedAt: Date.now(),
    };
    attachReferral(prof, refCode); // только новый профиль может стать рефералом
  }
  prof.username = user.username || prof.username || '';
  const freshFullName = cleanText([user.first_name, user.last_name].filter(Boolean).join(' ')).trim();
  if (!prof.stats.nickChosen && freshFullName) {
    prof.nick = clip(freshFullName, 20);
  }
  prof.updatedAt = Date.now(); // последняя активность — для админки владельца
  saveProfiles(prof);
  return { profile: prof, verified, isNew };
}
function profileFromInitData(initData, refCode) {
  if (!initData) return null; // гость с сайта — играет как раньше
  const v = verifyTelegramInitData(initData);
  if (!v.ok) return { error: 'Проверка Telegram не прошла: ' + v.error + '.' };
  return profileFromTelegramUser(v.user, v.verified, refCode);
}
function profileFromTelegramLogin(data, refCode) {
  if (!data) return null; // гость с сайта — играет как раньше
  const v = verifyTelegramLogin(data);
  if (!v.ok) return { error: 'Проверка Telegram не прошла: ' + v.error + '.', code: v.code };
  return profileFromTelegramUser(v.user, v.verified, refCode);
}
/* Сессионный токен: сырой tgLogin с hash больше не лежит в localStorage
   30 дней и не гоняется в каждом WebSocket-пакете. Подпись Telegram
   проверяется один раз при auth, сервер выдаёт короткий подписанный
   токен на 7 дней; клиент хранит только его и шлёт полем sessionToken.
   Плюс профиль привязывается к соединению (ws._prof): сообщения того же
   сокета без полей входа идут от уже проверенного профиля. */
const SESSION_TTL_MS = 7 * 24 * 3600 * 1000;
const SESSION_SECRET = TG_BOT_TOKEN
  ? crypto.createHash('sha256').update('ochko-session:' + TG_BOT_TOKEN).digest()
  : crypto.randomBytes(32); // аварийный ключ для локальных неавторизованных тестов; Telegram-вход закрыт
function issueSessionToken(prof, verified) {
  const payload = Buffer.from(JSON.stringify({
    tgId: String(prof.tgId), exp: Date.now() + SESSION_TTL_MS, verified: !!verified,
  })).toString('base64url');
  const sig = crypto.createHmac('sha256', SESSION_SECRET).update(payload).digest('base64url');
  return 'v1.' + payload + '.' + sig;
}
function profileFromSessionToken(token) {
  const parts = String(token || '').split('.');
  if (parts.length !== 3 || parts[0] !== 'v1')
    return { error: 'Сессия входа не разобралась — войди через Telegram ещё раз.',
      code: 'session_invalid' };
  const sig = crypto.createHmac('sha256', SESSION_SECRET).update(parts[1]).digest('base64url');
  const a = Buffer.from(sig), b = Buffer.from(parts[2]);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b))
    return { error: 'Сессия входа не сошлась — войди через Telegram ещё раз.',
      code: 'session_invalid' };
  let data = null;
  try { data = JSON.parse(Buffer.from(parts[1], 'base64url').toString('utf8')); } catch (e) {}
  if (!data || !data.tgId)
    return { error: 'Сессия входа не разобралась — войди через Telegram ещё раз.',
      code: 'session_invalid' };
  if (!data.exp || data.exp < Date.now())
    return { error: 'Сессия входа устарела — войди через Telegram ещё раз.',
      code: 'session_expired' };
  const prof = normalizeProfile(profiles[String(data.tgId)]);
  if (!prof)
    return { error: 'Профиль сессии не нашёлся — войди через Telegram ещё раз.',
      code: 'session_invalid' };
  prof.updatedAt = Date.now();
  saveProfiles(prof);
  return { profile: prof, verified: !!data.verified, viaSession: true };
}
/* общий резолвер для auth/create/join/social/...: sessionToken в приоритете,
   иначе initData (Mini App) / tgLogin (Login Widget) — только для первого
   входа, иначе профиль, уже привязанный к этому соединению, иначе гость */
function resolveProfile(msg, ws) {
  let auth = null;
  if (msg && msg.sessionToken) auth = profileFromSessionToken(msg.sessionToken);
  else if (msg && msg.initData) auth = profileFromInitData(msg.initData, msg.refCode);
  else if (msg && msg.tgLogin) auth = profileFromTelegramLogin(msg.tgLogin, msg.refCode);
  else if (ws && ws._prof) auth = { profile: ws._prof, verified: !!ws._profVerified };
  if (auth && auth.profile && ws) {
    if (ws._visitorId) mergeGuestProfileIntoTelegram(ws._visitorId, auth.profile);
    touchProfilePresence(auth.profile, ws._geo);
    if (auth.isNew) notifyOwnerNewPlayer(auth.profile);
    ws._prof = auth.profile;
    ws._profVerified = !!auth.verified;
  }
  return auth;
}
/* ---------- создатель игры: ранг «Бриллиант» и деньги всегда есть ----------
   Привилегии владельца выдаются ТОЛЬКО по подтверждённому Telegram ID.
   Ник и username изменяемы и никогда не являются доказательством личности.
   OWNER_TG_ID задаётся в Render (можно несколько ID через запятую).
   Если ID не настроен, особые права никому не выдаются (fail closed).
   Деньги создателя: баланс не падает ниже порога, подъёмные и долг
   rescueDebt ему не начисляются и не отображаются, итог дуэлей не
   показывается убытком. Ставки и банк за столом считаются как обычно. */
const OWNER_TG_IDS = new Set(String(process.env.OWNER_TG_ID || '')
  .split(/[,\s]+/).filter(Boolean));
const OWNER_RANK = 'Бриллиант';
const OWNER_BALANCE_FLOOR = 10000;
if (!OWNER_TG_IDS.size)
  console.error('OWNER_TG_ID не задан: привилегии владельца отключены до настройки Telegram ID.');
function isOwnerProfile(prof) {
  return !!(prof && prof.tgId && OWNER_TG_IDS.has(String(prof.tgId)));
}
const isOwnerPlayer = p => !!(p && p.profile && isOwnerProfile(p.profile));
/* ---------- почётные титулы по решению владельца ----------
   RI_Osman — тестер хаты, бывалый: владелец 21.12.2026 выдал ему ранг
   «Легенда хаты» навсегда. Титул не пишет очки в базу, а работает как
   «Бриллиант» создателя: по нику или @username (ведущие #/@ не важны,
   за столом он «#RI_Osman»), поэтому срабатывает и если профиля в базе
   ещё нет — при первом входе. Шкала для остальных прежняя; честно
   заработанные очки выше титула не срезаются. */
const HONORARY_RANKS = [
  { keys: ['ri_osman'], rank: 'Легенда хаты', points: 1400 },
];
const honoraryKey = v => String(v || '').trim().toLowerCase().replace(/^[#@\s]+/, '');
function honoraryTitleOf(prof) {
  if (!prof) return null;
  // титул из админки владельца важнее списка хаты: выданный — действует,
  // снятый ({rank:null}) — отменяет и встроенный (RI_Osman)
  const ov = prof.stats && prof.stats.titleOverride;
  if (ov && typeof ov === 'object')
    return ov.rank ? { rank: String(ov.rank),
      points: Math.max(0, Number(ov.points) || 0) } : null;
  const keys = [honoraryKey(prof.nick), honoraryKey(prof.username)];
  return HONORARY_RANKS.find(t => t.keys.some(k => keys.includes(k))) || null;
}
const isBlockedProfile = prof =>
  !!(prof && normalizeProfile(prof).stats.blocked);
const BLOCKED_TEXT = 'Доступ за стол закрыт владельцем хаты. Если это ошибка — напиши владельцу.';
const honoraryTitleOfNick = nick =>
  HONORARY_RANKS.find(t => t.keys.includes(honoraryKey(nick))) || null;
const honoraryTitleOfPlayer = p => p
  ? (honoraryTitleOf(p.profile) || honoraryTitleOfNick(p.nick)) : null;
function effectiveLeaguePoints(prof) {
  const actual = normalizeProfile(prof).stats.leaguePoints || 0;
  const t = honoraryTitleOf(prof);
  return t ? Math.max(actual, t.points) : actual;
}
function rankOfProfile(prof) {
  return isOwnerProfile(prof) ? OWNER_RANK
    : leagueRank(effectiveLeaguePoints(prof));
}
/* Привилегия банкира: ограниченное число подсмотров за последние 30
   завершённых дуэлей, с квотой по рангу. Только профильный банкир.
   Отметки хранятся в stats JSON, поэтому лимит переживает перезапуск сервера. */
const BANKER_PEEK_WINDOW = 30;
const BANKER_PEEK_QUOTAS = Object.freeze({
  'Залётный': 0, 'Гость': 0, 'Свой человек': 0, 'Завсегдатай': 0,
  'Бывалый': 1, 'Уважаемый': 1, 'Хозяин катрана': 1,
  'Держатель банка': 2, 'Легенда хаты': 2, 'Бриллиант': Infinity,
});
function bankerPeekQuotaForRank(rank) {
  return BANKER_PEEK_QUOTAS[String(rank || '')] || 0;
}
function bankerPeekStatus(player, room) {
  if (!player || !player.profile) return {
    rank: 'Залётный', quota: 0, used: 0, remaining: 0,
    gamesWindow: BANKER_PEEK_WINDOW, hasCards: false, canPeek: false,
  };
  const st = normalizeProfile(player.profile).stats;
  const games = Math.max(0, Number(st.bankerDuels) || 0);
  const uses = st.bankerPeekUses.filter(n => n <= games && games - n < BANKER_PEEK_WINDOW);
  const rank = rankOfProfile(player.profile);
  const rawQuota = bankerPeekQuotaForRank(rank);
  const unlimited = rawQuota === Infinity;
  const quota = unlimited ? null : rawQuota;
  const used = uses.length;
  const hasCards = !!(room && room.roundDuels && room.roundDuels.length);
  return { rank, quota, unlimited, used, remaining: unlimited ? null : Math.max(0, quota - used),
    gamesWindow: BANKER_PEEK_WINDOW, hasCards,
    canPeek: (unlimited || quota > used) && hasCards };
}
function consumeBankerPeek(player, room) {
  if (!player || !player.profile) return { error: 'Подсмотр доступен только игрокам с игровым рангом.' };
  const status = bankerPeekStatus(player, room);
  if (!status.unlimited && !status.quota) return { error: 'Подсмотр открывается с ранга «Бывалый».' };
  if (!status.hasCards) return { error: 'В этом круге пока нет отыгранных рук.' };
  if (!status.unlimited && status.remaining <= 0) return { error: 'Лимит подсмотров исчерпан. Новые возможности появятся после следующих 30 игр банкира.' };
  if (!status.unlimited) {
    const st = normalizeProfile(player.profile).stats;
    const games = Math.max(0, Number(st.bankerDuels) || 0);
    st.bankerPeekUses = st.bankerPeekUses.filter(n =>
      n <= games && games - n < BANKER_PEEK_WINDOW);
    st.bankerPeekUses.push(games);
    player.profile.updatedAt = Date.now();
    saveProfiles(player.profile);
  }
  return bankerPeekStatus(player, room);
}
/* деньги создателя всегда есть: тихий подъём до порога и списание долга
   подъёмных, без записей в роспись и без rescueDebt (привилегия владельца,
   восстановлена 30.12.2026 по его слову «чини все»).
   По прямому слову владельца 31.12.2026: баланс не опускается ниже
   10 000, а выигрыш плюсуется полностью поверх порога. Подъём до порога
   из выигрыша НЕ гасится — это осознанная привилегия создателя, а не
   кредитная линия. Только владелец по OWNER_TG_ID, обычным игрокам
   порог не применяется. */
/* Порог не срабатывает на промежуточном списании внутри руки
   (слово владельца 01.01.2027): баланс 10 000, банк 10 000, ставка
   10 000 снесла банк — итог 20 000, а не 30 000. Подъём до порога
   только после расчёта: рука проиграна — баланс поднимается до
   10 000, выиграл — выплата ложится на честный остаток. То же с
   выходом Банкира: пока его выход лежит в банке цикла, порог ждёт
   конца цикла, иначе подъём печатает деньги поверх банка. */
function ownerMoneyAtRisk(prof) {
  if (!prof || typeof rooms === 'undefined') return false;
  for (const room of rooms.values()) {
    const p = room.players.find(x => x.profile &&
      String(x.profile.tgId) === String(prof.tgId));
    if (!p) continue;
    if (p.role === 'banker' && room.bank > 0 &&
        room.phase !== 'lobby' && room.phase !== 'finished') return true;
    if (room.currentBet > 0 && room.phase !== 'result') {
      const cur = typeof currentOpponent === 'function'
        ? currentOpponent(room) : null;
      if (cur && cur.id === p.id) return true;
      if (room.darkHand && room.darkHand.oppId === p.id) return true;
      if (room.primaz && (room.primaz.contributions || [])
          .some(c => c.id === p.id && c.amount > 0)) return true;
    }
  }
  return false;
}
function ensureOwnerMoney(prof) {
  if (!isOwnerProfile(prof)) return false;
  const st = normalizeProfile(prof).stats;
  let changed = false;
  if (st.ownerFloorCredit) { st.ownerFloorCredit = 0; changed = true; } // наследие кредитной линии 68e5099
  if (!(prof.balance >= OWNER_BALANCE_FLOOR) && !ownerMoneyAtRisk(prof)) {
    prof.balance = OWNER_BALANCE_FLOOR; changed = true;
  }
  if (st.rescueDebt) { st.rescueDebt = 0; changed = true; }
  if (changed) { prof.updatedAt = Date.now(); saveProfiles(prof); }
  return changed;
}
function maybeAutoRefill(player) {
  const prof = player && player.profile;
  if (!prof || player.tournament || isOwnerPlayer(player)) return false;
  const room = [...rooms.values()].find(r => r.players.includes(player));
  if (room && room.currentBet > 0 && room.phase !== 'result') return false;
  const target = normalizeProfile(prof).stats.autoRefillTarget;
  if (!(target > AUTO_REFILL_THRESHOLD) || player.balance > AUTO_REFILL_THRESHOLD) return false;
  const balanceBefore = Number(prof.balance) || 0;
  player.balance = target;
  prof.balance = target;
  recordBalanceLog(prof, 'auto_refill', balanceBefore, 'Автопополнение до ' + target.toLocaleString('ru-RU'));
  prof.updatedAt = Date.now();
  return true;
}
const publicProfile = (prof, verified) => prof ? {
  tgId: prof.tgId, nick: prof.nick,
  avatar: normalizeProfile(prof).stats.avatarDataUrl || null,
  featuredGift: featuredGift(prof),
  balance: (ensureOwnerMoney(prof), prof.balance),
  // личные сообщения и входящие запросы не гоняем в каждом профиле:
  // они отдаются только в social/friendThread самому владельцу
  stats: (() => { const st = { ...normalizeProfile(prof).stats };
    delete st.directMessages; delete st.friendRequestsIn; delete st.avatarDataUrl; return st; })(),
  collection: normalizeProfile(prof).stats.collection,
  isOwner: isOwnerProfile(prof),
  honoraryRank: (honoraryTitleOf(prof) || {}).rank || null,
  leaguePoints: effectiveLeaguePoints(prof),
  leagueRank: rankOfProfile(prof),
  verified: !!verified && !prof.isGuest,
} : null;
const isSeated = player => [...rooms.values()].some(r => r.players.includes(player));
/* Выплата игроку руки или примаза. Он мог уже выйти из-за стола (и даже сесть
   заново): старый объект места хранит устаревший баланс, поэтому деньги идут
   на действующее место, а если его нет — прямо в профиль. */
function payTo(player, amount) {
  const prof = player.profile;
  if (!prof || player.tournament || isSeated(player)) {
    player.balance += amount;
    syncProfile(player);
    return;
  }
  let live = null;
  for (const r of rooms.values())
    live = live || r.players.find(x => x.profile && !x.tournament &&
      String(x.profile.tgId) === String(prof.tgId));
  if (live) { live.balance += amount; player.balance = live.balance; syncProfile(live); }
  else { player.balance = (Number(prof.balance) || 0) + amount; syncProfile(player); }
}
function syncProfile(player) {
  const prof = player && player.profile;
  if (!prof) return;
  if (player.tournament) return; // турнирный стек в постоянный профиль не пишем
  if (maybeAutoRefill(player)) saveProfiles(prof);
  if (isOwnerProfile(prof)) {
    // сначала текущий остаток за столом в профиль, потом порог —
    // иначе подъём считался бы от устаревшего баланса профиля
    prof.balance = player.balance;
    ensureOwnerMoney(prof);
    player.balance = prof.balance;
  }
  // Telegram ID — постоянная личность. Ник профиля фиксируется при первом
  // входе и не перезаписывается значением из клиентского сообщения/места.
  if (prof.balance !== player.balance) {
    prof.balance = player.balance; prof.updatedAt = Date.now();
    saveProfiles(prof);
  }
}

/* ---------- социальное: друзья, достижения, история, рейтинг, коллекция ----------
   Оболочка вокруг игры: правила и математику стола не трогает. Коллекция —
   только косметика, преимущества не даёт. В рейтинге только живые профили
   Telegram, боты туда не попадают. */
/* достижения считаются по рейтинговым счётчикам: дуэли на подъёмных
   фишках их не открывают, «При деньгах» — баланс минус долг подъёмных */
const ACHIEVEMENTS = [
  { id: 'first_duel', icon: '🃏', title: 'Первая дуэль', text: 'Сыграть первую дуэль', test: st => (st.ratedDuels || 0) >= 1 },
  { id: 'first_win', icon: '🏆', title: 'Первая победа', text: 'Выиграть первую дуэль', test: st => (st.ratedWins || 0) >= 1 },
  { id: 'wins10', icon: '🔥', title: 'Десятка побед', text: 'Выиграть 10 дуэлей', test: st => (st.ratedWins || 0) >= 10 },
  { id: 'golden', icon: '✨', title: 'Золотая пара', text: 'Выиграть двумя тузами', test: st => (st.ratedGoldenWins || 0) >= 1 },
  { id: 'allin', icon: '💀', title: 'Весь банк', text: 'Поставить ва-банк и выиграть', test: st => (st.ratedAllIns || 0) >= 1 },
  { id: 'stuk', icon: '👑', title: 'Стук взят', text: 'Выиграть дуэль на «Стуке»', test: st => (st.ratedStukWins || 0) >= 1 },
  { id: 'banker10', icon: '🎩', title: 'Свой Банкир', text: 'Сыграть Банкиром 10 дуэлей', test: st => (st.ratedBankerDuels || 0) >= 10 },
  { id: 'duels50', icon: '♠', title: 'Свой в хате', text: 'Сыграть 50 дуэлей', test: st => (st.ratedDuels || 0) >= 50 },
  { id: 'friend', icon: '🤝', title: 'Свои люди', text: 'Добавить первого друга', test: st => (st.friends || []).length >= 1 },
  { id: 'rich', icon: '💰', title: 'При деньгах', text: 'Баланс 5 000 ₽ и выше (без подъёмных)',
    test: (st, prof) => prof.balance - (st.rescueDebt || 0) >= 5000 },
];
function refreshAchievements(prof) {
  normalizeProfile(prof);
  const fresh = [];
  for (const a of ACHIEVEMENTS) {
    if (!prof.stats.achievements[a.id] && a.test(prof.stats, prof)) {
      prof.stats.achievements[a.id] = Date.now(); fresh.push(a.id);
    }
  }
  return fresh;
}
const COLLECTION = {
  backs: [
    { id: 'carved', title: 'Резная бордовая', hint: 'стоит сейчас', unlocked: () => true },
    { id: 'rose', title: 'Роза Ветров', hint: 'тюремная классика · 10 дуэлей', unlocked: st => (st.ratedDuels || 0) >= 10 },
    { id: 'ivory', title: 'Слоновая кость', hint: 'ранг «Бывалый» за «Стуки» · 100 очк.',
      // кто успел открыть рубашку по прежнему порогу — не отбираем
      unlocked: (st, prof) => (prof ? effectiveLeaguePoints(prof) : (st.leaguePoints || 0)) >= 100 || !!st.ivoryGrandfather },
    { id: 'stuk', title: '«Стук»', hint: 'выиграть дуэль на «Стуке»',
      unlocked: st => (st.ratedStukWins || 0) >= 1 },
    { id: 'golden', title: 'Золотая пара', hint: 'выиграть двумя тузами',
      unlocked: st => (st.ratedGoldenWins || 0) >= 1 },
    { id: 'club', title: 'Герб клуба', hint: '25 дуэлей',
      unlocked: st => (st.ratedDuels || 0) >= 25 },
    { id: 'laurel', title: 'Роза и лавры', hint: '25 побед',
      unlocked: st => (st.ratedWins || 0) >= 25 },
    { id: 'spade', title: 'Пика клуба', hint: 'ранг «Уважаемый» · 250 очк.',
      unlocked: (st, prof) => (prof ? effectiveLeaguePoints(prof) : (st.leaguePoints || 0)) >= 250 },
  ],
  felts: [
    { id: 'green', title: 'Зелёное', hint: 'стоит сейчас', unlocked: () => true },
    { id: 'burgundy', title: 'Бордовое', hint: '10 побед', unlocked: st => (st.ratedWins || 0) >= 10 },
    { id: 'neon', title: 'Голубой неон', hint: '«Стук» взять', unlocked: st => (st.ratedStukWins || 0) >= 1 },
  ],
};
function collectionState(prof) {
  normalizeProfile(prof);
  const st = prof.stats;
  const diamond = rankOfProfile(prof) === OWNER_RANK;
  const pack = list => list.map(x => ({ id: x.id, title: x.title, hint: x.hint,
    unlocked: diamond || !!x.unlocked(st, prof) }));
  return { selected: { ...st.collection }, backs: pack(COLLECTION.backs), felts: pack(COLLECTION.felts) };
}
const onlineSockets = new Map(); // tgId -> Set<ws>: кто сейчас на связи
const activeVisitorSockets = new Map(); // visitorId -> Set<ws>: гости онлайн сейчас
function registerVisitorSocket(ws) {
  if (!ws || !ws._visitorId) return;
  if (!activeVisitorSockets.has(ws._visitorId)) activeVisitorSockets.set(ws._visitorId, new Set());
  activeVisitorSockets.get(ws._visitorId).add(ws);
}
function unregisterVisitorSocket(ws) {
  if (!ws || !ws._visitorId) return;
  const set = activeVisitorSockets.get(ws._visitorId);
  if (set) { set.delete(ws); if (!set.size) activeVisitorSockets.delete(ws._visitorId); }
}
function visitorOnline(visitorId) {
  const set = activeVisitorSockets.get(String(visitorId || ''));
  if (set && [...set].some(w => w.readyState === 1)) return true;
  for (const room of rooms.values())
    if (room.players.some(p => p.connected && p.profile &&
        (String(p.profile.visitorId || '') === String(visitorId) ||
         String(p.profile.tgId || '') === 'guest:' + String(visitorId)))) return true;
  return false;
}
const inviteCooldown = new Map(); // "кто>кого" -> время зова: антиспам приглашений
function registerSocket(ws, prof) {
  if (!ws || !prof) return;
  ws._tgId = String(prof.tgId);
  if (!onlineSockets.has(ws._tgId)) onlineSockets.set(ws._tgId, new Set());
  onlineSockets.get(ws._tgId).add(ws);
}
function unregisterSocket(ws) {
  if (!ws || !ws._tgId) return;
  const set = onlineSockets.get(ws._tgId);
  if (set) { set.delete(ws); if (!set.size) onlineSockets.delete(ws._tgId); }
}
function onlineInfo(tgId) {
  for (const room of rooms.values()) {
    const p = room.players.find(x => x.tgId && String(x.tgId) === String(tgId) && x.connected);
    if (p) return { online: true, roomCode: room.code, bank: room.bank,
      phase: room.phase, seatsFree: Math.max(0, (room.maxPlayers || MAX_PLAYERS) - room.players.length) };
  }
  const set = onlineSockets.get(String(tgId));
  return { online: !!(set && [...set].some(w => w.readyState === 1)), roomCode: null };
}
function leaderboard(period, meId) {
  const wk = weekKeyOf();
  const rows = Object.values(profiles).map(prof => {
    normalizeProfile(prof);
    const st = prof.stats;
    const w = st.weekly && st.weekly.key === wk ? st.weekly : { net: 0, duels: 0, wins: 0 };
    const src = period === 'week' ? w : st;
    const owner = isOwnerProfile(prof);
    if (owner) ensureOwnerMoney(prof);
    return { tgId: String(prof.tgId), nick: prof.nick, username: prof.username || '',
      net: src.net || 0, // итог честный у всех, иначе дуэли/победы не сходятся с итогом
      duels: src.duels || 0, wins: src.wins || 0,
      balance: prof.balance, leaguePoints: effectiveLeaguePoints(prof), isOwner: owner,
      honoraryRank: (honoraryTitleOf(prof) || {}).rank || null,
      leagueRank: rankOfProfile(prof), me: String(prof.tgId) === String(meId) };
  }).filter(r => r.duels > 0)
    .sort((a, b) => b.net - a.net || b.wins - a.wins || b.duels - a.duels);
  rows.forEach((r, i) => { r.place = i + 1; });
  return { period, rows: rows.slice(0, 50), me: rows.find(r => r.me) || null, total: rows.length };
}
/* история своих столов: дуэли из st.history группируем по столу (код +
   одна сессия: разрыв больше 2 часов — уже другой стол). Кто раздербанил
   банк — победа соперника на «Стуке» (моя или против меня Банкиром). */
function tablesHistory(st, meNick) {
  const out = [];
  for (const x of (st.history || [])) {
    const last = out[out.length - 1];
    if (!last || last.code !== x.code || last.firstAt - x.at > 2 * 3600e3) {
      out.push({ code: x.code, at: x.at, firstAt: x.at, duels: 0, net: 0,
        players: [], stuk: false, stukBy: null });
    }
    const t = out[out.length - 1];
    t.firstAt = Math.min(t.firstAt, x.at);
    t.duels += 1; t.net += x.net || 0;
    for (const nick of [x.foeNick, x.bankerNick])
      if (nick && nick !== meNick && !t.players.includes(nick)) t.players.push(nick);
    if (x.stuk) {
      t.stuk = true;
      if (x.role === 'opponent' && x.result === 'win') t.stukBy = 'ты';
      else if (x.role === 'banker' && x.result === 'loss') t.stukBy = x.foeNick;
    }
    if (out.length > 20) break;
  }
  return out.slice(0, 20).map(({ firstAt, ...t }) => t);
}
/* Банкир недели: кто за неделю отбанковал больше всех кругов — дольше
   всех держал банк. Только живые Telegram-профили, боты сюда не попадают. */
function bankerOfWeek(meId) {
  const wk = weekKeyOf();
  let best = null;
  for (const prof of Object.values(profiles)) {
    normalizeProfile(prof);
    const w = prof.stats.weekly;
    const rounds = w && w.key === wk ? (w.bankerRounds || 0) : 0;
    if (rounds > 0 && (!best || rounds > best.rounds))
      best = { tgId: String(prof.tgId), nick: prof.nick, rounds, isOwner: isOwnerProfile(prof),
        honoraryRank: (honoraryTitleOf(prof) || {}).rank || null,
        leagueRank: rankOfProfile(prof),
        me: String(prof.tgId) === String(meId) };
  }
  return best;
}
/* напоминание своим в Telegram: «за катраном собираются». Только друзьям
   создателя стола, кто сам включил notifyGather, не чаще раза в 30 минут
   на получателя. Токен бота — из окружения, в код не попадает. */
const TG_API_BASE = process.env.TELEGRAM_API_BASE || 'https://api.telegram.org';
const PUBLIC_BASE_URL = process.env.PUBLIC_BASE_URL || 'https://o4ko.onrender.com';
/* автообновление Android-приложения: APK при запуске спрашивает
   /api/app-version и, если versionCode новее своего, предлагает
   «Обновить» одной кнопкой. При каждой новой сборке APK поднять
   versionCode/versionName здесь и заменить apkUrl на ссылку файла. */
const APP_VERSION = { versionCode: 15, versionName: '4.2',
  apkUrl: 'https://drive.usercontent.google.com/download?id=1tTbQo9hueJlGfkcqvxGx7Cb63-nzp5AH&export=download&confirm=t', // APK v4.2 на Google Drive владельца, доступ по ссылке
  notes: 'Внизу меню и заставки приложения убрана надпись «ОЧКО» со звёздами. Ставится поверх v4.1, профиль и баланс сохранятся.' };
function tgSendMessage(chatId, text) {
  if (!TG_BOT_TOKEN || typeof fetch !== 'function') return Promise.resolve(false);
  return fetch(`${TG_API_BASE}/bot${TG_BOT_TOKEN}/sendMessage`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ chat_id: chatId, text }),
    signal: AbortSignal.timeout(4000),
  }).then(r => r.ok).catch(() => false); // бот недоступен/игрок не писал боту
}
/* оповещение о ранге: когда владелец в админке поднимает игроку ранг
   или титул, бот пишет ему в Telegram. Только Telegram-профилям, гостям
   не пишем; понижение и тот же ранг — без сообщения. */
function rankUpMessage(prof, beforeRank, afterRank) {
  if (!isTelegramProfile(prof)) return null;
  const idx = r => LEAGUE_RANKS.findIndex(([, name]) => name === r);
  if (idx(afterRank) < 0 || idx(afterRank) <= idx(beforeRank)) return null;
  return '🎩 Клуб 21 · Джентльмен\n\n' +
    `${prof.nick}, твой ранг в хате увеличен: теперь ты «${afterRank}». ` +
    'Поздравляем — за катраном такое уважают.\n\n' +
    `Заходи за стол: ${PUBLIC_BASE_URL}`;
}
function notifyRankUp(prof, beforeRank, afterRank) {
  const text = rankUpMessage(prof, beforeRank, afterRank);
  if (!text || !/^\d+$/.test(String(prof.tgId))) return false;
  tgSendMessage(prof.tgId, text);
  return true;
}

/* ---------- продажа фишек за Telegram Stars (решение владельца 24.12.2026) ----------
   Игрок покупает фишки за звёзды, фишки начисляются на баланс профиля.
   Вывода денег нет: фишки обратно в звёзды/рубли не превращаются.
   Только Telegram-профили, гостям покупка недоступна.
   Оплата: Bot API createInvoiceLink (валюта XTR), в Mini App счёт
   открывается через Telegram.WebApp.openInvoice. Бот подтверждает
   pre_checkout_query и получает successful_payment через webhook;
   начисление идемпотентно по telegram_payment_charge_id — один платёж
   начисляется ровно один раз, запись покупки хранится в stats.purchases. */
const CHIP_PACKS = [
  { id: 'chips10k', chips: 10000, stars: 25 },
  { id: 'chips50k', chips: 50000, stars: 99 },
  { id: 'chips150k', chips: 150000, stars: 249 },
  { id: 'chips500k', chips: 500000, stars: 749 },
];
const chipPackById = id => CHIP_PACKS.find(p => p.id === String(id || '')) || null;
function starsPayload(prof, pack, nonce) {
  const base = ['stars', 'v1', String(prof.tgId), pack.id,
    nonce || crypto.randomBytes(6).toString('hex')].join(':');
  const sig = crypto.createHmac('sha256', SESSION_SECRET).update(base)
    .digest('hex').slice(0, 24);
  return base + ':' + sig; // <= 128 байт, лимит invoice_payload Telegram
}
function parseStarsPayload(payload) {
  const parts = String(payload || '').split(':');
  if (parts.length !== 6 || parts[0] !== 'stars' || parts[1] !== 'v1') return null;
  const base = parts.slice(0, 5).join(':');
  const sig = crypto.createHmac('sha256', SESSION_SECRET).update(base)
    .digest('hex').slice(0, 24);
  const a = Buffer.from(sig), b = Buffer.from(parts[5]);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
  const pack = chipPackById(parts[3]);
  if (!pack || !/^\d+$/.test(parts[2])) return null;
  return { tgId: parts[2], pack };
}
async function tgApiRaw(method, body) {
  if (!TG_BOT_TOKEN || typeof fetch !== 'function') return { ok: false, error_code: 0 };
  try {
    const r = await fetch(`${TG_API_BASE}/bot${TG_BOT_TOKEN}/${method}`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body || {}),
      signal: AbortSignal.timeout(8000),
    });
    const data = await r.json().catch(() => null);
    if (data && data.ok) return { ok: true, result: data.result };
    return { ok: false, error_code: (data && data.error_code) || r.status,
      retry_after: data && data.parameters && Number(data.parameters.retry_after) || 0 };
  } catch (e) { return { ok: false, error_code: 0 }; }
}
async function tgApi(method, body) {
  const r = await tgApiRaw(method, body);
  return r.ok ? r.result : null;
}
/* Отправка с уважением к лимиту Telegram: на 429 ждём retry_after
   (не дольше минуты) и повторяем, максимум 3 попытки. */
async function tgSendWithRetry(body) {
  for (let attempt = 0; attempt < 3; attempt++) {
    const r = await tgApiRaw('sendMessage', body);
    if (r.ok) return r.result;
    if (r.error_code !== 429 || attempt === 2) return null;
    const waitMs = Math.min(60000, Math.max(1000, (r.retry_after || 1) * 1000));
    await new Promise(resolve => setTimeout(resolve, waitMs));
  }
  return null;
}
async function createStarsInvoice(prof, packId) {
  if (!isTelegramProfile(prof) || !/^\d+$/.test(String(prof.tgId)))
    return { error: 'Покупка фишек — только для Telegram-профилей. Войди через Telegram.' };
  const pack = chipPackById(packId);
  if (!pack) return { error: 'Такого пакета фишек нет.' };
  if (!TG_BOT_TOKEN)
    return { error: 'Оплата звёздами временно недоступна: бот не настроен.' };
  const url = await tgApi('createInvoiceLink', {
    title: 'Фишки «21 — Очко»',
    description: pack.chips.toLocaleString('ru-RU') +
      ' фишек на баланс клуба. Фишки только для игры, вывода денег нет.',
    payload: starsPayload(prof, pack),
    currency: 'XTR', // Telegram Stars
    prices: [{ label: pack.chips.toLocaleString('ru-RU') + ' фишек',
      amount: pack.stars }],
  });
  if (!url || typeof url !== 'string')
    return { error: 'Telegram не создал счёт. Попробуй ещё раз через минуту.' };
  return { url, pack };
}
function validateStarsPayment(fromId, currency, totalAmount, payload) {
  const parsed = parseStarsPayload(payload);
  if (!parsed) return { error: 'Счёт не наш: подпись не сошлась.' };
  if (String(fromId) !== parsed.tgId)
    return { error: 'Счёт выписан другому игроку.' };
  if (currency !== 'XTR' || Number(totalAmount) !== parsed.pack.stars)
    return { error: 'Сумма счёта не совпала с пакетом фишек.' };
  const prof = profiles[parsed.tgId];
  if (!prof || !isTelegramProfile(prof))
    return { error: 'Telegram-профиль покупателя не нашёлся.' };
  return { prof: normalizeProfile(prof), pack: parsed.pack };
}
function creditStarsPurchase(fromId, payment) {
  const chargeId = String((payment && payment.telegram_payment_charge_id) || '');
  if (!chargeId) return { error: 'В платеже нет номера — начислять нечего.' };
  const v = validateStarsPayment(fromId, payment.currency,
    payment.total_amount, payment.invoice_payload);
  if (v.error) return v;
  const { prof, pack } = v;
  if (prof.stats.purchases.some(x => x.id === chargeId))
    return { ok: true, duplicate: true, prof, pack, balance: prof.balance };
  const balanceBefore = Number(prof.balance) || 0;
  prof.balance += pack.chips;
  recordBalanceLog(prof, 'stars_purchase', balanceBefore,
    'Покупка ' + pack.chips.toLocaleString('ru-RU') + ' фишек за ' + pack.stars + ' ⭐',
    { stars: pack.stars, purchaseId: String(chargeId) });
  prof.stats.purchases.push({ id: chargeId, pack: pack.id,
    chips: pack.chips, stars: pack.stars, at: Date.now() });
  prof.stats.starsSpent += pack.stars;
  prof.stats.chipsBought += pack.chips;
  prof.updatedAt = Date.now();
  // игрок за столом: место хранит свой баланс, синхронизация профиля
  // перезаписала бы начисление — добавляем и на место, стол обновляем
  for (const room of rooms.values()) {
    let touched = false;
    for (const player of room.players)
      if (player.profile === prof ||
          (player.tgId && String(player.tgId) === String(prof.tgId))) {
        player.balance += pack.chips; touched = true;
      }
    if (touched) broadcast(room);
  }
  saveProfiles(prof);
  return { ok: true, duplicate: false, prof, pack, balance: prof.balance };
}
/* оповещение владельцу о покупке: при каждой успешной покупке фишек
   за звёзды бот пишет владельцу в Telegram по OWNER_TG_ID — кто купил,
   какой пакет, сколько звёзд и фишек, и сколько всего куплено у игрока.
   Повторная доставка платежа (duplicate) сюда не попадает. */
function purchaseOwnerMessage(prof, pack) {
  if (!prof || !pack) return null;
  const st = prof.stats || {};
  return '🎩 Клуб 21 · Джентльмен\n\n' +
    '⭐ Покупка фишек: ' + (prof.nick || 'Игрок') +
    (prof.username ? ' (@' + prof.username + ')' : '') +
    ' купил пакет ' + pack.chips.toLocaleString('ru-RU') +
    ' фишек за ' + pack.stars + ' ⭐.\n' +
    'Всего у него куплено: ' + (Number(st.starsSpent) || 0) + ' ⭐ · ' +
    (Number(st.chipsBought) || 0).toLocaleString('ru-RU') + ' фишек.';
}
function notifyOwnerPurchase(prof, pack) {
  const text = purchaseOwnerMessage(prof, pack);
  if (!text) return 0;
  let sent = 0;
  for (const id of OWNER_TG_IDS) {
    if (!/^\d+$/.test(String(id))) continue;
    tgSendMessage(id, text);
    sent++;
  }
  return sent;
}
/* оповещение владельцу о новом игроке: при регистрации нового
   Telegram-профиля бот пишет владельцу в Telegram по OWNER_TG_ID —
   ник, username и страну, если известна. Гости без регистрации и
   повторные входы не оповещаются, сам владелец — тоже. Страна по IP
   определяется асинхронно, поэтому отправка с небольшой задержкой:
   к этому моменту страна уже записана в профиль. */
function newPlayerOwnerMessage(prof) {
  if (!prof || !isTelegramProfile(prof)) return null;
  const st = prof.stats || {};
  const country = st.lastCountryName ||
    (st.lastCountryCode ? countryNameOf(st.lastCountryCode) : '');
  return '🎩 Клуб 21 · Джентльмен\n\n' +
    '🆕 Новый игрок зарегистрировался: ' + (prof.nick || 'Игрок') +
    (prof.username ? ' (@' + prof.username + ')' : '') + '.' +
    (country ? '\nСтрана: ' + country +
      (st.lastCountryCode ? ' (' + st.lastCountryCode + ')' : '') + '.' : '') +
    '\nСтартовый баланс: ' +
    (Number(prof.balance) || 0).toLocaleString('ru-RU') + ' фишек.';
}
function notifyOwnerNewPlayer(prof, delayMs) {
  if (!prof || !isTelegramProfile(prof) || isOwnerProfile(prof)) return 0;
  const send = () => {
    const text = newPlayerOwnerMessage(prof);
    if (!text) return;
    for (const id of OWNER_TG_IDS)
      if (/^\d+$/.test(String(id))) tgSendMessage(id, text);
  };
  const delay = delayMs === undefined ? 5000 : Number(delayMs) || 0;
  if (delay > 0) { const tm = setTimeout(send, delay); if (tm.unref) tm.unref(); }
  else send();
  return OWNER_TG_IDS.size;
}
function pushToProfile(prof, obj) {
  const set = onlineSockets.get(String(prof.tgId));
  if (!set) return;
  for (const ws of set)
    if (ws.readyState === 1) { try { ws.send(JSON.stringify(obj)); } catch (e) {} }
}
const telegramSupportPending = new Set();
function telegramMainKeyboard() {
  // Постоянная нижняя клавиатура Telegram: доступна в чате и после выхода из игры.
  // Кнопка запуска Mini App остаётся отдельной кнопкой меню Telegram «🎮 Играть».
  return {
    keyboard: [
      [{ text: '👤 Мой профиль' }, { text: '💰 Баланс' }],
      [{ text: '📊 Статистика' }, { text: '🏆 Рейтинг' }],
      [{ text: '📖 Правила' }, { text: '📢 Новости клуба' }],
      [{ text: '🛟 Поддержка' }, { text: '⚙️ Настройки' }],
      [{ text: '🏠 Главное меню' }],
    ],
    resize_keyboard: true,
    is_persistent: true,
    one_time_keyboard: false,
    input_field_placeholder: 'Выбери раздел клуба',
  };
}
function telegramBackKeyboard() {
  return telegramMainKeyboard();
}
async function telegramShowMenu(chatId, messageId) {
  const body = { chat_id: chatId,
    text: '🎩 КЛУБ 21 · ДЖЕНТЛЬМЕН\n\nДобро пожаловать за катран.\nВыбери нужный раздел:',
    reply_markup: telegramMainKeyboard() };
  if (messageId != null) {
    const edited = await tgApi('editMessageText', { ...body, message_id: messageId });
    if (edited) return true;
  }
  return !!(await tgApi('sendMessage', body));
}
function telegramMenuProfile(tgId) {
  const prof = profiles[String(tgId)];
  if (!prof || !isTelegramProfile(prof))
    return '👤 МОЙ ПРОФИЛЬ\n\nПрофиль пока не найден. Нажми «🎮 ИГРАТЬ» и войди через Telegram — тогда здесь появятся твои данные.';
  normalizeProfile(prof);
  const st = prof.stats;
  return '👤 МОЙ ПРОФИЛЬ\n\n' +
    '🎩 Ник: ' + (prof.nick || 'Игрок') + '\n' +
    '🏅 Ранг: ' + rankOfProfile(prof) + '\n' +
    '💰 Баланс: ' + (Number(prof.balance) || 0).toLocaleString('ru-RU') + ' фишек\n' +
    '⚔️ Дуэлей: ' + (Number(st.duels) || 0) + '\n' +
    '🏆 Побед: ' + (Number(st.wins) || 0) + '\n' +
    '📈 Очки рейтинга: ' + effectiveLeaguePoints(prof);
}
function telegramMenuBalance(tgId) {
  const prof = profiles[String(tgId)];
  if (!prof || !isTelegramProfile(prof))
    return '💰 БАЛАНС\n\nПрофиль пока не найден. Нажми «🎮 Играть» и войди через Telegram.';
  normalizeProfile(prof);
  return '💰 ТВОЙ БАЛАНС\n\n' +
    'На счету: ' + (Number(prof.balance) || 0).toLocaleString('ru-RU') + ' фишек.';
}
function telegramMenuStats(tgId) {
  const prof = profiles[String(tgId)];
  if (!prof || !isTelegramProfile(prof))
    return '📊 СТАТИСТИКА\n\nПрофиль пока не найден. Нажми «🎮 Играть» и войди через Telegram.';
  normalizeProfile(prof);
  const st = prof.stats;
  return '📊 ТВОЯ СТАТИСТИКА\n\n' +
    '⚔️ Всего дуэлей: ' + (Number(st.duels) || 0) + '\n' +
    '🏆 Побед: ' + (Number(st.wins) || 0) + '\n' +
    '📉 Поражений: ' + (Number(st.losses) || 0) + '\n' +
    '👑 Дуэлей Банкиром: ' + (Number(st.bankerDuels) || 0) + '\n' +
    '💎 Побед Банкиром: ' + (Number(st.bankerWins) || 0) + '\n' +
    '🃏 Побед игроком: ' + (Number(st.playerWins) || 0) + '\n' +
    '🔔 Побед на «Стуке»: ' + (Number(st.stukWins) || 0) + '\n' +
    '✨ Золотых пар: ' + (Number(st.goldenWins) || 0);
}
function telegramMenuRating(tgId) {
  const board = leaderboard('all', String(tgId));
  if (!board.rows.length) return '🏆 РЕЙТИНГ КЛУБА\n\nРейтинг появится после первых завершённых дуэлей.';
  const lines = board.rows.slice(0, 7).map(r => {
    const prof = profiles[String(r.tgId)];
    const actualNick = (prof && prof.nick) ? prof.nick : r.nick;
    const bal = prof ? (Number(prof.balance) || 0) : (Number(r.balance) || 0);
    const rank = prof ? rankOfProfile(prof) : (r.leagueRank || 'Залётный');
    return (r.me ? '👉 ' : '') + r.place + '. ' + actualNick + ' — ' +
      bal.toLocaleString('ru-RU') + ' фишек · ' + rank + (r.me ? '  ← ты' : '');
  });
  const mine = board.me && board.me.place > 7
    ? '\n\nТвоё место: №' + board.me.place + ' · ' + board.me.nick : '';
  return '🏆 РЕЙТИНГ КЛУБА\n\n' + lines.join('\n') + mine;
}
async function telegramMenuAction(action, chatId, tgId, messageId) {
  if (action === 'home') return telegramShowMenu(chatId, messageId);
  let body = '', markup = telegramBackKeyboard();
  if (action === 'profile') body = telegramMenuProfile(tgId);
  else if (action === 'balance') body = telegramMenuBalance(tgId);
  else if (action === 'stats') body = telegramMenuStats(tgId);
  else if (action === 'rating') body = telegramMenuRating(tgId);
  else if (action === 'rules') body =
    '📖 ПРАВИЛА КЛУБА\n\nПолные правила игры доступны на сайте клуба. Открой «🎮 Играть» и выбери раздел правил за игровым столом. Игровые правила в боте не изменяются.';
  else if (action === 'news') body =
    '🎩 НОВОСТИ КЛУБА 21 ДЖЕНТЛЬМЕН\n\n' +
    '📸 Теперь можно менять аватарку!\n\n' +
    'Каждый игрок может самостоятельно выбрать фотографию для своего профиля.\n\n' +
    '• Выбери фото из галереи телефона.\n' +
    '• Посмотри предварительный вариант.\n' +
    '• Подтверди сохранение — и аватар появится в профиле и за игровым столом.\n\n' +
    'Изменение бесплатное. Фишки за смену фотографии не списываются.\n\n' +
    '⚠️ ВАЖНО: сейчас в игру пока можно зайти только через VPN. Если сайт или игра не открываются, включи VPN и попробуй снова.\n\n' +
    'Открой «🎮 Играть» → «Мой профиль» → «Изменить аватар».\n\n' +
    'Добро пожаловать в клуб, джентльмены! 🎩\n\n' + PUBLIC_BASE_URL;
  else if (action === 'support') {
    telegramSupportPending.add(String(chatId));
    body = '🛟 ПОДДЕРЖКА\n\nНапиши следующим сообщением, что случилось. Обращение будет передано администрации клуба. Не отправляй пароли и коды подтверждения.';
  } else if (action === 'settings') {
    const prof = profiles[String(tgId)];
    if (!prof || !isTelegramProfile(prof)) {
      body = '⚙️ НАСТРОЙКИ\n\nСначала войди в игру через Telegram — настройки будут привязаны к твоему профилю.';
    } else {
      normalizeProfile(prof);
      body = '⚙️ НАСТРОЙКИ\n\n🔔 Уведомления о сборе за столом: ' +
        (prof.stats.notifyGather ? 'Включены' : 'Выключены') +
        '\n\nЭта настройка управляет только приглашениями от друзей.';
      markup = { inline_keyboard: [
        [{ text: prof.stats.notifyGather ? '🔕 Выключить уведомления' : '🔔 Включить уведомления',
          callback_data: 'menu:toggle_gather' }],
        [{ text: '⬅️ Главное меню', callback_data: 'menu:home' }],
      ] };
    }
  } else if (action === 'toggle_gather') {
    const prof = profiles[String(tgId)];
    if (!prof || !isTelegramProfile(prof)) body = 'Профиль не найден. Сначала войди через Telegram.';
    else {
      normalizeProfile(prof);
      prof.stats.notifyGather = prof.stats.notifyGather ? 0 : 1;
      prof.updatedAt = Date.now();
      saveProfiles(prof);
      body = '⚙️ НАСТРОЙКИ\n\n🔔 Уведомления о сборе за столом: ' +
        (prof.stats.notifyGather ? 'Включены' : 'Выключены') +
        '\n\nНастройка сохранена в твоём профиле.';
      markup = { inline_keyboard: [
        [{ text: prof.stats.notifyGather ? '🔕 Выключить уведомления' : '🔔 Включить уведомления',
          callback_data: 'menu:toggle_gather' }],
        [{ text: '⬅️ Главное меню', callback_data: 'menu:home' }],
      ] };
    }
  } else return false;
  const edited = messageId != null && await tgApi('editMessageText', {
    chat_id: chatId, message_id: messageId, text: body, reply_markup: markup });
  if (!edited) await tgApi('sendMessage', { chat_id: chatId, text: body, reply_markup: markup });
  return true;
}
const CLUB_NEWS_BROADCAST_TEXT =
  '🎩 НОВОСТИ КЛУБА 21 ДЖЕНТЛЬМЕН\n\n' +
  '📸 Теперь можно менять аватарку!\n\n' +
  'Каждый игрок может самостоятельно выбрать фотографию для своего профиля.\n\n' +
  '• Выбери фото из галереи телефона.\n' +
  '• Посмотри предварительный вариант.\n' +
  '• Подтверди сохранение — и аватар появится в профиле и за игровым столом.\n\n' +
  'Изменение бесплатное. Фишки за смену фотографии не списываются.\n\n' +
  '⚠️ ВАЖНО: сейчас в игру пока можно зайти только через VPN. Если сайт или игра не открываются, включи VPN и попробуй снова.\n\n' +
  'Открой «🎮 Играть» → «Мой профиль» → «Изменить аватар».\n\n' +
  'Добро пожаловать в клуб, джентльмены! 🎩\n\n' + PUBLIC_BASE_URL;

const CLUB_NEWS_VERSION = '2026-12-29-avatar-vpn-v1';

const clubNewsShownNoProfile = new Map(); // tgId -> версия: без профиля новость показываем один раз за запуск сервера
async function sendLatestClubNewsOnStart(tgId, chatId) {
  const prof = profiles[String(tgId)];
  if (prof && isTelegramProfile(prof)) {
    normalizeProfile(prof);
    if (prof.stats.lastClubNewsId === CLUB_NEWS_VERSION) return false;
  } else if (clubNewsShownNoProfile.get(String(tgId)) === CLUB_NEWS_VERSION) {
    return false; // профиля ещё нет — не спамим новостью при каждом /start
  }
  const sent = await tgSendWithRetry({ chat_id: chatId, text: CLUB_NEWS_BROADCAST_TEXT });
  if (sent && prof && isTelegramProfile(prof)) {
    prof.stats.lastClubNewsId = CLUB_NEWS_VERSION;
    saveProfiles(prof);
  } else if (sent) {
    clubNewsShownNoProfile.set(String(tgId), CLUB_NEWS_VERSION);
  }
  return !!sent;
}

/* Рассылка новости: тем, кто эту версию уже получил (lastClubNewsId),
   повторно не шлём. Повтор всем — только явным /newsbroadcast force. */
let newsBroadcastBusy = false;
const newsBroadcastSeen = new Set(); // update_id: Telegram повторяет долгие запросы
async function broadcastClubNews(force = false) {
  const recipients = [...new Set(Object.values(profiles)
    .filter(p => isTelegramProfile(p) && /^\d+$/.test(String(p.tgId)))
    .map(p => String(p.tgId)))];
  let sent = 0, failed = 0, skipped = 0;
  for (const id of recipients) {
    const prof = profiles[String(id)];
    if (!force && prof) {
      normalizeProfile(prof);
      if (prof.stats.lastClubNewsId === CLUB_NEWS_VERSION) { skipped++; continue; }
    }
    const result = await tgSendWithRetry({ chat_id: id, text: CLUB_NEWS_BROADCAST_TEXT });
    if (result) {
      sent++;
      if (prof) { normalizeProfile(prof); prof.stats.lastClubNewsId = CLUB_NEWS_VERSION; saveProfiles(prof); }
    } else failed++;
    await new Promise(resolve => setTimeout(resolve, 40));
  }
  return { total: recipients.length, sent, failed, skipped };
}

async function handleTelegramUpdate(update) {
  if (!update || typeof update !== 'object') return { ok: false };
  const pcq = update.pre_checkout_query;
  if (pcq) {
    const v = validateStarsPayment(pcq.from && pcq.from.id,
      pcq.currency, pcq.total_amount, pcq.invoice_payload);
    await tgApi('answerPreCheckoutQuery', v.error
      ? { pre_checkout_query_id: pcq.id, ok: false, error_message: v.error }
      : { pre_checkout_query_id: pcq.id, ok: true });
    return { ok: !v.error, preCheckout: true };
  }
  const cq = update.callback_query;
  if (cq && cq.from && cq.message && cq.message.chat) {
    const chatId = cq.message.chat.id, tgId = cq.from.id;
    const action = String(cq.data || '').startsWith('menu:')
      ? String(cq.data).slice(5) : '';
    await tgApi('answerCallbackQuery', { callback_query_id: cq.id });
    if (action) await telegramMenuAction(action, chatId, tgId, cq.message.message_id);
    return { ok: true, callback: action || 'ignored' };
  }
  const msg = update.message;
  if (msg && msg.chat && msg.chat.id != null && msg.from) {
    const chatId = msg.chat.id, tgId = msg.from.id;
    const text = String(msg.text || '').trim();
    const command = text.split(/\s+/, 1)[0].split('@')[0].toLowerCase();
    if (command === '/newsbroadcast') {
      if (!OWNER_TG_IDS.has(String(tgId))) {
        await tgApi('sendMessage', { chat_id: chatId, text: 'Эта команда доступна только администрации клуба.' });
        return { ok: true, command: 'newsbroadcast', denied: true };
      }
      const updateId = update.update_id;
      if (newsBroadcastBusy || (updateId != null && newsBroadcastSeen.has(updateId)))
        return { ok: true, command: 'newsbroadcast', duplicate: true };
      if (updateId != null) newsBroadcastSeen.add(updateId);
      const force = /\b(force|повторно|всем)\b/i.test(text);
      newsBroadcastBusy = true;
      let result;
      try { result = await broadcastClubNews(force); }
      finally { newsBroadcastBusy = false; }
      await tgApi('sendMessage', { chat_id: chatId,
        text: '📢 Рассылка новости клуба завершена.\n' +
          'Успешно отправлено: ' + result.sent + ' из ' + result.total +
          (result.skipped ? '\nУже получали эту новость, пропущено: ' + result.skipped +
            ' (повтор всем — /newsbroadcast force)' : '') +
          (result.failed ? '\nНе доставлено: ' + result.failed : '') });
      return { ok: true, command: 'newsbroadcast', ...result };
    }
    if (command === '/start' || command === '/menu') {
      telegramSupportPending.delete(String(chatId));
      await telegramShowMenu(chatId);
      const newsShown = await sendLatestClubNewsOnStart(tgId, chatId);
      return { ok: true, command: 'menu', newsShown };
    }
    const commands = { '/profile': 'profile', '/balance': 'balance',
      '/stats': 'stats', '/rating': 'rating', '/rules': 'rules',
      '/news': 'news', '/support': 'support', '/settings': 'settings' };
    const keyboardActions = {
      '👤 мой профиль': 'profile', '💰 баланс': 'balance',
      '📊 статистика': 'stats', '🏆 рейтинг': 'rating',
      '📖 правила': 'rules', '📢 новости клуба': 'news',
      '🛟 поддержка': 'support', '⚙️ настройки': 'settings',
      '🏠 главное меню': 'home',
    };
    const menuAction = commands[command] || keyboardActions[text.toLowerCase()];
    if (menuAction) {
      telegramSupportPending.delete(String(chatId));
      await telegramMenuAction(menuAction, chatId, tgId, null);
      return { ok: true, command: command.startsWith('/') ? command : 'menu_button',
        action: menuAction };
    }
    if (telegramSupportPending.has(String(chatId)) && text && !text.startsWith('/')) {
      telegramSupportPending.delete(String(chatId));
      const sender = (msg.from.first_name || 'Игрок') +
        (msg.from.username ? ' (@' + msg.from.username + ')' : '');
      const report = '🛟 Обращение в поддержку клуба\n\nОт: ' + sender +
        '\nTelegram ID: ' + tgId + '\n\n' + text.slice(0, 3500);
      let delivered = 0;
      for (const ownerId of OWNER_TG_IDS) {
        if (/^\d+$/.test(String(ownerId)) &&
            await tgApi('sendMessage', { chat_id: ownerId, text: report })) delivered++;
      }
      await tgApi('sendMessage', { chat_id: chatId,
        text: delivered ? '✅ Обращение передано администрации. Спасибо.' :
          '⚠️ Не удалось доставить обращение. Попробуй позже или открой поддержку на сайте.',
        reply_markup: telegramMainKeyboard() });
      return { ok: true, supportDelivered: delivered };
    }
    if (command === '/test') {
      await tgApi('sendMessage', { chat_id: chatId,
        text: '✅ Бот на связи. Главное меню доступно по /start.' ,
        reply_markup: telegramMainKeyboard() });
      return { ok: true, command: 'test' };
    }
  }
  const payment = msg && msg.successful_payment;
  if (payment) {
    const res = creditStarsPurchase(msg.from && msg.from.id, payment);
    if (res.ok && !res.duplicate) {
      pushToProfile(res.prof, { type: 'purchaseDone',
        chips: res.pack.chips, stars: res.pack.stars, balance: res.balance,
        text: '⭐ Фишки начислены: +' +
          res.pack.chips.toLocaleString('ru-RU') + ' ₽ на баланс.' });
      tgSendMessage(res.prof.tgId, '🎩 Клуб 21 · Джентльмен\n\n' +
        'Фишки начислены: +' + res.pack.chips.toLocaleString('ru-RU') +
        ' ₽ на твой баланс. Садись за катран: ' + PUBLIC_BASE_URL);
      notifyOwnerPurchase(res.prof, res.pack);
    }
    return { ok: !!res.ok, duplicate: !!res.duplicate };
  }
  return { ok: true, ignored: true };
}
const telegramWebhookSecret = () => TG_BOT_TOKEN
  ? crypto.createHash('sha256').update('ochko-webhook:' + TG_BOT_TOKEN)
      .digest('hex').slice(0, 48)
  : '';
async function setupTelegramWebhook() {
  // webhook нужен боту для pre_checkout_query и successful_payment;
  // без него звёзды спишутся, а фишки не начислятся
  if (!TG_BOT_TOKEN || !/^https:\/\//.test(PUBLIC_BASE_URL)) return false;
  if (process.env.TELEGRAM_WEBHOOK_DISABLE === '1') return false;
  const ok = await tgApi('setWebhook', {
    url: PUBLIC_BASE_URL + '/telegram/webhook',
    secret_token: telegramWebhookSecret(),
    allowed_updates: ['pre_checkout_query', 'message', 'callback_query'],
    drop_pending_updates: false,
  });
  if (ok) {
    await tgApi('setMyCommands', { commands: [
      { command: 'start', description: 'Главное меню клуба' },
      { command: 'profile', description: 'Мой профиль' },
      { command: 'rating', description: 'Рейтинг клуба' },
      { command: 'news', description: 'Новости клуба' },
      { command: 'support', description: 'Поддержка' },
      { command: 'settings', description: 'Настройки' },
    ] });
    await tgApi('setChatMenuButton', { menu_button: {
      type: 'web_app', text: '🎮 Играть', web_app: { url: PUBLIC_BASE_URL }
    } });
    console.log('Telegram webhook и меню клуба настроены.');
  } else console.error('Не удалось установить Telegram webhook: оплата звёздами может не начислять фишки.');
  return !!ok;
}

/* ---------- друзья: запрос -> принятие, личные сообщения, онлайн ----------
   Дружба только взаимная и только между Telegram-профилями. Запрос лежит
   у получателя (friendRequestsIn), исходящие вычисляются по профилям.
   Личные сообщения дублируются в stats обоих друзей (JSONB, без новой
   таблицы): диалог виден только им, гостям и чужим не отдаётся. */
const FRIEND_LIMIT = 200;
const FRIEND_REQUEST_LIMIT = 100;
const DM_TEXT_LIMIT = 500;
const dmRate = new Map(); // tgId -> [timestamps]: антиспам личных сообщений
function areFriends(a, b) {
  if (!a || !b || !isTelegramProfile(a) || !isTelegramProfile(b)) return false;
  normalizeProfile(a); normalizeProfile(b);
  return a.stats.friends.includes(String(b.tgId)) &&
    b.stats.friends.includes(String(a.tgId));
}
function friendSummary(fp, me) {
  normalizeProfile(fp);
  const on = onlineInfo(fp.tgId);
  const rows = me ? (normalizeProfile(me).stats.directMessages[String(fp.tgId)] || []) : [];
  const last = rows.length ? rows[rows.length - 1] : null;
  return { tgId: String(fp.tgId), nick: fp.nick, username: fp.username || '',
    isOwner: isOwnerProfile(fp), leagueRank: rankOfProfile(fp),
    honoraryRank: (honoraryTitleOf(fp) || {}).rank || null,
    leaguePoints: effectiveLeaguePoints(fp), balance: fp.balance,
    net: fp.stats.net || 0, giftsCount: fp.stats.giftsTotal || 0,
    featuredGift: featuredGift(fp),
    duels: fp.stats.duels || 0, wins: fp.stats.wins || 0,
    updatedAt: fp.updatedAt || 0,
    unread: me ? rows.filter(x => x.from === String(fp.tgId) && !x.readAt).length : 0,
    lastMessage: last ? { text: last.text, at: last.at,
      mine: me ? last.from === String(me.tgId) : false } : null,
    ...on };
}
function friendRequestsOutOf(prof) {
  const meId = String(prof.tgId), out = [];
  for (const fp of Object.values(profiles)) {
    if (!isTelegramProfile(fp) || String(fp.tgId) === meId) continue;
    normalizeProfile(fp);
    const req = fp.stats.friendRequestsIn.find(x => x.from === meId);
    if (req) out.push({ ...friendSummary(fp, prof), at: req.at || 0 });
  }
  return out.sort((a, b) => (b.at || 0) - (a.at || 0));
}
function friendRelation(me, target) {
  if (!me || !target || !isTelegramProfile(me) || !isTelegramProfile(target) ||
      String(me.tgId) === String(target.tgId))
    return { isFriend: false, requestIn: false, requestOut: false, canAddFriend: false };
  normalizeProfile(me); normalizeProfile(target);
  const isFriend = areFriends(me, target);
  const requestIn = me.stats.friendRequestsIn.some(x => x.from === String(target.tgId));
  const requestOut = target.stats.friendRequestsIn.some(x => x.from === String(me.tgId));
  return { isFriend, requestIn, requestOut,
    canAddFriend: !isFriend && !requestIn && !requestOut && !isBlockedProfile(target) };
}
function clearFriendRequestsBetween(a, b) {
  normalizeProfile(a); normalizeProfile(b);
  a.stats.friendRequestsIn = a.stats.friendRequestsIn
    .filter(x => x.from !== String(b.tgId));
  b.stats.friendRequestsIn = b.stats.friendRequestsIn
    .filter(x => x.from !== String(a.tgId));
}
function addMutualFriends(a, b) {
  if (!a || !b || String(a.tgId) === String(b.tgId)) return false;
  normalizeProfile(a); normalizeProfile(b);
  if (!a.stats.friends.includes(String(b.tgId))) a.stats.friends.push(String(b.tgId));
  if (!b.stats.friends.includes(String(a.tgId))) b.stats.friends.push(String(a.tgId));
  clearFriendRequestsBetween(a, b);
  refreshAchievements(a); refreshAchievements(b);
  return true;
}
function sendFriendRequest(prof, target) {
  if (!isTelegramProfile(prof))
    return { error: 'Друзья доступны только Telegram-профилям — войди через Telegram.' };
  if (!target || !isTelegramProfile(target))
    return { error: 'Такого зарегистрированного игрока не нашлось. Друг должен хоть раз зайти в игру через Telegram.' };
  if (String(target.tgId) === String(prof.tgId))
    return { error: 'Себя в друзья не добавить.' };
  if (isBlockedProfile(prof)) return { error: BLOCKED_TEXT };
  if (isBlockedProfile(target)) return { error: 'Этому игроку запрос отправить нельзя.' };
  normalizeProfile(prof); normalizeProfile(target);
  if (areFriends(prof, target)) return { ok: true, kind: 'already', target };
  // встречный запрос = оба согласны: принимаем сразу, без второго круга
  if (prof.stats.friendRequestsIn.some(x => x.from === String(target.tgId))) {
    addMutualFriends(prof, target);
    prof.updatedAt = target.updatedAt = Date.now();
    saveProfiles(prof, target);
    return { ok: true, kind: 'accepted', target };
  }
  if (target.stats.friendRequestsIn.some(x => x.from === String(prof.tgId)))
    return { ok: true, kind: 'alreadySent', target };
  if (prof.stats.friends.length >= FRIEND_LIMIT)
    return { error: 'Список друзей полон.' };
  if (target.stats.friendRequestsIn.length >= FRIEND_REQUEST_LIMIT)
    return { error: 'У этого игрока слишком много входящих запросов. Попробуй позже.' };
  target.stats.friendRequestsIn.push({ from: String(prof.tgId), at: Date.now() });
  target.updatedAt = Date.now();
  saveProfiles(target);
  return { ok: true, kind: 'sent', target };
}
function respondFriendRequest(prof, fromId, accept) {
  if (!isTelegramProfile(prof))
    return { error: 'Друзья доступны только Telegram-профилям — войди через Telegram.' };
  const target = profiles[String(fromId || '')];
  if (!target || !isTelegramProfile(target))
    return { error: 'Такого зарегистрированного игрока не нашлось.' };
  normalizeProfile(prof); normalizeProfile(target);
  if (!prof.stats.friendRequestsIn.some(x => x.from === String(target.tgId)))
    return { error: 'Запроса от этого игрока уже нет.' };
  prof.stats.friendRequestsIn = prof.stats.friendRequestsIn
    .filter(x => x.from !== String(target.tgId));
  if (accept) {
    if (prof.stats.friends.length >= FRIEND_LIMIT ||
        target.stats.friends.length >= FRIEND_LIMIT)
      return { error: 'Список друзей полон.' };
    addMutualFriends(prof, target);
  }
  prof.updatedAt = target.updatedAt = Date.now();
  saveProfiles(prof, target);
  return { ok: true, kind: accept ? 'accepted' : 'declined', target };
}
function cancelFriendRequest(prof, targetId) {
  if (!isTelegramProfile(prof))
    return { error: 'Друзья доступны только Telegram-профилям — войди через Telegram.' };
  const target = profiles[String(targetId || '')];
  if (!target || !isTelegramProfile(target))
    return { error: 'Такого зарегистрированного игрока не нашлось.' };
  normalizeProfile(target);
  const before = target.stats.friendRequestsIn.length;
  target.stats.friendRequestsIn = target.stats.friendRequestsIn
    .filter(x => x.from !== String(prof.tgId));
  if (target.stats.friendRequestsIn.length === before)
    return { error: 'Исходящего запроса этому игроку уже нет.' };
  target.updatedAt = Date.now(); saveProfiles(target);
  return { ok: true, kind: 'cancelled', target };
}
function removeFriend(prof, targetId) {
  if (!isTelegramProfile(prof))
    return { error: 'Друзья доступны только Telegram-профилям — войди через Telegram.' };
  const target = profiles[String(targetId || '')];
  if (!target || !isTelegramProfile(target))
    return { error: 'Такого зарегистрированного игрока не нашлось.' };
  normalizeProfile(prof); normalizeProfile(target);
  prof.stats.friends = prof.stats.friends.filter(id => id !== String(target.tgId));
  target.stats.friends = target.stats.friends.filter(id => id !== String(prof.tgId));
  clearFriendRequestsBetween(prof, target);
  prof.updatedAt = target.updatedAt = Date.now();
  saveProfiles(prof, target);
  return { ok: true, kind: 'removed', target };
}
function directThreadData(prof, target, markRead = true) {
  if (!isTelegramProfile(prof))
    return { error: 'Личные сообщения доступны только Telegram-профилям — войди через Telegram.' };
  if (!target || !isTelegramProfile(target))
    return { error: 'Такого зарегистрированного игрока не нашлось.' };
  if (!areFriends(prof, target))
    return { error: 'Писать можно только друзьям. Сначала отправь запрос и дождись принятия.' };
  normalizeProfile(prof); normalizeProfile(target);
  const myRows = prof.stats.directMessages[String(target.tgId)] || [];
  let readMarked = 0;
  if (markRead) {
    const now = Date.now(); let changed = false;
    for (const x of myRows)
      if (x.from === String(target.tgId) && !x.readAt) {
        x.readAt = now; changed = true; readMarked++;
      }
    const theirRows = target.stats.directMessages[String(prof.tgId)] || [];
    for (const x of theirRows)
      if (x.from === String(target.tgId) && !x.readAt) { x.readAt = now; changed = true; }
    if (changed) saveProfiles(prof, target);
  }
  return { ok: true, type: 'friendThread', friend: friendSummary(target, prof),
    readMarked,
    messages: myRows.map(x => ({ ...x, mine: x.from === String(prof.tgId) })) };
}
function sendDirectMessage(prof, target, rawText) {
  if (!isTelegramProfile(prof))
    return { error: 'Личные сообщения доступны только Telegram-профилям — войди через Telegram.' };
  if (!target || !isTelegramProfile(target))
    return { error: 'Такого зарегистрированного игрока не нашлось.' };
  if (isBlockedProfile(prof)) return { error: BLOCKED_TEXT };
  if (!areFriends(prof, target))
    return { error: 'Писать можно только друзьям. Сначала отправь запрос и дождись принятия.' };
  const text = clip(String(rawText || '').replace(/\s+/g, ' ').trim(), DM_TEXT_LIMIT);
  if (!text) return { error: 'Напиши сообщение.' };
  const now = Date.now(), key = String(prof.tgId);
  const recent = (dmRate.get(key) || []).filter(t => now - t < 60e3);
  if (recent.length >= 30) return { error: 'Слишком много сообщений подряд. Подожди минуту.' };
  recent.push(now); dmRate.set(key, recent);
  normalizeProfile(prof); normalizeProfile(target);
  const message = { id: now.toString(36) + '-' +
      crypto.randomBytes(5).toString('hex'),
    from: String(prof.tgId), to: String(target.tgId), text, at: now, readAt: 0 };
  for (const [owner, other] of [[prof, target], [target, prof]]) {
    const rows = owner.stats.directMessages[String(other.tgId)] || [];
    rows.push({ ...message });
    owner.stats.directMessages[String(other.tgId)] = rows.slice(-100);
  }
  prof.updatedAt = target.updatedAt = now;
  saveProfiles(prof, target);
  return { ok: true, message, target };
}
/* оповещение ботом о личном сообщении (решение владельца 25.12.2026):
   написал другу в игре — бот сразу пишет получателю в Telegram, чтобы
   веселье было сразу, а не когда он сам зайдёт. Антиспам: не чаще
   одного оповещения в минуту от одного отправителя одному получателю,
   остальные сообщения пачки он увидит в игре по бейджу непрочитанных. */
const dmNotifyAt = new Map(); // "from->to" -> время последнего оповещения
function directMessageBotText(fromProf, message) {
  if (!fromProf || !message || !isTelegramProfile(fromProf)) return null;
  const preview = String(message.text || '').slice(0, 200);
  if (!preview) return null;
  return '🎩 Клуб 21 · Джентльмен\n\n' +
    '💬 ' + (fromProf.nick || 'Друг') + ' написал тебе в игре:\n«' +
    preview + '»\n\nОтветить: ' + PUBLIC_BASE_URL;
}
function notifyDirectMessage(fromProf, target, message, nowMs) {
  if (!target || !isTelegramProfile(target) ||
      !/^\d+$/.test(String(target.tgId))) return false;
  const text = directMessageBotText(fromProf, message);
  if (!text) return false;
  const now = nowMs === undefined ? Date.now() : Number(nowMs) || 0;
  const key = String(fromProf.tgId) + '->' + String(target.tgId);
  if (now - (dmNotifyAt.get(key) || 0) < 60e3) return false;
  dmNotifyAt.set(key, now);
  tgSendMessage(target.tgId, text);
  return true;
}
function giftShowcase(prof) {
  normalizeProfile(prof);
  return [...prof.stats.gifts].reverse().map(x => {
    const g = giftById(x.giftId);
    return { id: x.id, giftId: x.giftId, icon: g.icon, title: g.title,
      price: g.price, fromId: x.fromId, fromNick: x.fromNick, at: x.at };
  });
}
function giftUnreadCount(prof) {
  normalizeProfile(prof);
  const seen = prof.stats.giftsSeenAt || 0;
  return prof.stats.gifts.filter(x => (x.at || 0) > seen).length;
}
const giftRate = new Map(); // tgId -> [timestamps], антиспам витрины
function sendGift(prof, target, giftId, nowMs) {
  if (!prof || !isTelegramProfile(prof))
    return { error: 'Подарки доступны только Telegram-профилям — войди через Telegram.' };
  if (!target || !isTelegramProfile(target))
    return { error: 'Подарить можно только зарегистрированному игроку с Telegram-профилем.' };
  if (String(target.tgId) === String(prof.tgId))
    return { error: 'Самому себе подарок не отправить.' };
  if (String(giftId || '') === 'diamond')
    return { error: 'Бриллиант только у владельца клуба, его дарить нельзя.' };
  const gift = GIFT_CATALOG.find(g => g.id === String(giftId || '')) || null;
  if (!gift) return { error: 'Такого подарка в каталоге нет.' };
  if (isBlockedProfile(prof)) return { error: BLOCKED_TEXT };
  if (isBlockedProfile(target)) return { error: 'Этому игроку подарок отправить нельзя.' };
  const now = nowMs === undefined ? Date.now() : Number(nowMs) || 0;
  const key = String(prof.tgId);
  const recent = (giftRate.get(key) || []).filter(t => now - t < 3600e3);
  if (recent.length >= 30) return { error: 'Слишком много подарков подряд. Подожди час.' };
  normalizeProfile(prof); normalizeProfile(target);
  // даритель может сидеть за столом: живой остаток места — источник правды
  let live = null;
  for (const r of rooms.values())
    live = live || r.players.find(x => x.profile && !x.tournament &&
      String(x.profile.tgId) === String(prof.tgId));
  if (live) prof.balance = live.balance;
  ensureOwnerMoney(prof);
  const before = Math.round(Number(prof.balance) || 0);
  if (before < gift.price)
    return { error: 'Не хватает фишек: подарок стоит ' +
      gift.price.toLocaleString('ru-RU') + ' ₽, твой баланс ' +
      before.toLocaleString('ru-RU') + ' ₽.' };
  prof.balance = before - gift.price;
  recordBalanceLog(prof, 'gift_sent', before,
    'Подарок «' + gift.title + '» для ' + target.nick);
  // порог владельца работает как при остальных списаниях: ниже 10 000 не падает
  ensureOwnerMoney(prof);
  if (live) live.balance = prof.balance;
  prof.stats.giftsSent += 1;
  prof.stats.giftsSpent += gift.price;
  const item = { id: now.toString(36) + '-' + crypto.randomBytes(5).toString('hex'),
    giftId: gift.id, fromId: String(prof.tgId),
    fromNick: String(prof.nick || 'Игрок').slice(0, 40), at: now };
  target.stats.gifts.push(item);
  target.stats.giftsTotal = Math.max(target.stats.giftsTotal || 0,
    target.stats.gifts.length);
  if (target.stats.gifts.length > GIFT_SHOWCASE_LIMIT)
    target.stats.gifts = target.stats.gifts.slice(-GIFT_SHOWCASE_LIMIT);
  recent.push(now); giftRate.set(key, recent);
  // друзьям подарок отмечается прямо в переписке, чтобы было видно в чате
  if (areFriends(prof, target)) {
    const mark = { id: item.id + '-dm', from: String(prof.tgId),
      to: String(target.tgId), giftId: gift.id,
      text: '🎁 Подарок: «' + gift.title + '» · ' +
        gift.price.toLocaleString('ru-RU') + ' ₽', at: now, readAt: 0 };
    for (const [owner, other] of [[prof, target], [target, prof]]) {
      const rows = owner.stats.directMessages[String(other.tgId)] || [];
      rows.push({ ...mark });
      owner.stats.directMessages[String(other.tgId)] = rows.slice(-100);
    }
  }
  prof.updatedAt = target.updatedAt = now;
  saveProfiles(prof, target);
  return { ok: true, gift, item, target, balance: prof.balance };
}
const giftNotifyAt = new Map(); // id подарка -> время: дубль того же подарка не шлём, каждый новый уведомляем
function giftBotText(fromProf, gift) {
  if (!fromProf || !gift || !isTelegramProfile(fromProf)) return null;
  return '🎩 Клуб 21 · Джентльмен\n\n' +
    '🎁 ' + (fromProf.nick || 'Друг') + ' подарил тебе «' + gift.title +
    '» ' + gift.icon + '\nПодарок уже на витрине твоего профиля.\n\n' +
    'Открыть игру: ' + PUBLIC_BASE_URL;
}
function notifyGift(fromProf, target, gift, nowMs, itemId) {
  if (!target || !isTelegramProfile(target) ||
      !/^\d+$/.test(String(target.tgId))) return false;
  const text = giftBotText(fromProf, gift);
  if (!text) return false;
  // каждый подарок уведомляется: антиспам по минуте глушил второй подарок,
  // дубли режем только по id самого подарка
  const key = itemId ? 'gift:' + itemId
    : String(fromProf.tgId) + '->' + String(target.tgId) + ':' + gift.id + ':' +
      (nowMs === undefined ? Date.now() : Number(nowMs) || 0);
  if (giftNotifyAt.has(key)) return false;
  giftNotifyAt.set(key, Date.now());
  if (giftNotifyAt.size > 5000) giftNotifyAt.clear();
  tgSendMessage(target.tgId, text);
  return true;
}
function pushFriendEvent(target, event) {
  if (!target || !isTelegramProfile(target)) return;
  pushToProfile(target, { type: 'friendEvent', ...event });
  pushToProfile(target, socialData(target));
}
function notifyGatherFriends(room, creatorProf) {
  if (!creatorProf) return 0;
  normalizeProfile(creatorProf);
  const now = Date.now();
  let sent = 0;
  for (const id of creatorProf.stats.friends || []) {
    const fp = profiles[String(id)];
    if (!fp || String(fp.tgId) === String(creatorProf.tgId)) continue;
    if (!areFriends(creatorProf, fp)) continue;
    normalizeProfile(fp);
    if (!fp.stats.notifyGather) continue; // сам не включил — не пишем
    if (now - (fp.stats.lastNotifyAt || 0) < 30 * 60e3) continue; // антиспам
    fp.stats.lastNotifyAt = now;
    tgSendMessage(fp.tgId, `🃏 За катраном собираются: ${creatorProf.nick} открыл стол «21 — Очко»` +
      (room.duel ? ' (один на один)' : '') + `. Заходи: ${PUBLIC_BASE_URL}/?room=${room.code}`);
    saveProfiles(fp);
    sent++;
  }
  return sent;
}
function socialData(prof) {
  normalizeProfile(prof);
  if (refreshAchievements(prof).length) saveProfiles(prof);
  const st = prof.stats;
  const friends = (st.friends || []).map(id => profiles[String(id)])
    .filter(fp => fp && areFriends(prof, fp))
    .map(fp => friendSummary(fp, prof))
    .sort((a, b) => (b.online - a.online) ||
      ((b.lastMessage && b.lastMessage.at) || 0) -
        ((a.lastMessage && a.lastMessage.at) || 0) ||
      (b.updatedAt - a.updatedAt));
  const friendRequestsIn = (st.friendRequestsIn || [])
    .map(req => { const fp = profiles[String(req.from)];
      return fp && isTelegramProfile(fp) && !areFriends(prof, fp)
        ? { ...friendSummary(fp, prof), at: req.at || 0 } : null; })
    .filter(Boolean).sort((a, b) => (b.at || 0) - (a.at || 0));
  const friendRequestsOut = friendRequestsOutOf(prof);
  const friendUnreadTotal = friends.reduce((sum, f) => sum + (f.unread || 0), 0);
  const owner = isOwnerProfile(prof);
  if (owner) ensureOwnerMoney(prof);
  const rankPts = effectiveLeaguePoints(prof);
  const nextRank = owner ? null : LEAGUE_RANKS.find(([min]) => min > rankPts);
  const history = (st.history || []).slice(0, 60); // итог честный, без клампа в ноль
  return {
    type: 'social',
    me: { tgId: String(prof.tgId), nick: prof.nick, username: prof.username || '',
      isOwner: owner, honoraryRank: (honoraryTitleOf(prof) || {}).rank || null,
      balance: prof.balance, createdAt: prof.createdAt,
      stats: { duels: st.duels, wins: st.wins, losses: st.losses,
        net: st.net || 0,
        bankerDuels: st.bankerDuels, bankerWins: st.bankerWins,
        playerDuels: st.playerDuels, playerWins: st.playerWins,
        stukWins: st.stukWins, stukHolds: st.stukHolds || 0,
        goldenWins: st.goldenWins || 0,
        allIns: st.allIns || 0, bestWin: st.bestWin || 0,
        rescueDebt: st.rescueDebt || 0, rescueTotal: st.rescueTotal || 0 },
      notifyGather: !!st.notifyGather,
      gifts: giftShowcase(prof), giftsTotal: st.giftsTotal || 0,
      featuredGift: featuredGift(prof),
      giftsSent: st.giftsSent || 0, giftsSpent: st.giftsSpent || 0,
      giftUnread: giftUnreadCount(prof),
      avatar: st.avatarDataUrl || null,
      leaguePoints: rankPts, leagueRank: rankOfProfile(prof),
      nextRank: nextRank ? { name: nextRank[1], points: nextRank[0] } : null },
    giftCatalog: GIFT_CATALOG,
    friends, friendRequestsIn, friendRequestsOut, friendUnreadTotal,
    achievements: ACHIEVEMENTS.map(a => ({ id: a.id, icon: a.icon, title: a.title,
      text: a.text, unlockedAt: st.achievements[a.id] || null })),
    history,
    tables: tablesHistory({ history }, prof.nick),
    bankerWeek: bankerOfWeek(prof.tgId),
    leaderboardWeek: leaderboard('week', prof.tgId),
    leaderboardAll: leaderboard('all', prof.tgId),
    collection: collectionState(prof),
  };
}
/* публичный профиль любого игрока, мини соцсеть по слову владельца
   01.01.2027: витрина, достижения, статистика и ранг видны всем, а
   баланс, личные сообщения и текущая рука за столом сюда не попадают */
function publicPlayerProfile(meProf, target) {
  if (!target || !isTelegramProfile(target)) return null;
  const prof = normalizeProfile(target), st = prof.stats;
  const owner = isOwnerProfile(prof);
  const rel = friendRelation(meProf, prof);
  const on = onlineInfo(prof.tgId);
  return { bot: false, guest: false, publicProfile: true,
    tgId: String(prof.tgId), nick: prof.nick, username: prof.username || '',
    avatar: st.avatarDataUrl || null, isOwner: owner,
    isSelf: !!(meProf && String(meProf.tgId) === String(prof.tgId)),
    honoraryRank: (honoraryTitleOf(prof) || {}).rank || null,
    leagueRank: rankOfProfile(prof),
    leaguePoints: effectiveLeaguePoints(prof),
    online: !!on.online, roomCode: on.roomCode || null,
    lastSeenAt: Math.max(Number(st.lastSeenAt) || 0, Number(prof.updatedAt) || 0),
    createdAt: prof.createdAt || 0,
    duels: st.duels || 0, wins: st.wins || 0, losses: st.losses || 0,
    net: st.net || 0,
    playerDuels: st.playerDuels || 0, playerWins: st.playerWins || 0,
    bankerDuels: st.bankerDuels || 0, bankerWins: st.bankerWins || 0,
    stukWins: st.stukWins || 0, stukHolds: st.stukHolds || 0,
    goldenWins: st.goldenWins || 0, allIns: st.allIns || 0,
    bestWin: st.bestWin || 0,
    gifts: giftShowcase(prof).slice(0, 24),
    giftsTotal: st.giftsTotal || 0,
    giftsSent: st.giftsSent || 0, giftsSpent: st.giftsSpent || 0,
    featuredGift: featuredGift(prof),
    achievements: ACHIEVEMENTS.map(a => ({ id: a.id, icon: a.icon,
      title: a.title, text: a.text,
      unlockedAt: st.achievements[a.id] || null })),
    canGift: !!(meProf && isTelegramProfile(meProf) &&
      String(meProf.tgId) !== String(prof.tgId)),
    isFriend: rel.isFriend, requestIn: rel.requestIn,
    requestOut: rel.requestOut, canAddFriend: rel.canAddFriend };
}
function findProfileByQuery(query) {
  const q = String(query || '').trim().replace(/^@/, '').toLowerCase();
  if (!q) return null;
  const all = Object.values(profiles).filter(isTelegramProfile);
  return all.find(p => String(p.tgId) === q) ||
    all.find(p => (p.username || '').toLowerCase() === q) ||
    all.find(p => (p.nick || '').toLowerCase() === q) || null;
}
/* запись дуэли в профиль: история, неделя, достижения. Очки ранга здесь
   не начисляются: ранг растёт только от «Стуков» (awardStukRankPoints).
   Базовую статистику уже посчитал statDuel — здесь только оболочка. */
function applyProfileDuel(room, p, isWin, role, foe, banker, bet, ratedBet, tag, myTotal, foeTotal, bankBefore, duelId) {
  if (!p.profile) return;
  const prof = normalizeProfile(p.profile), st = prof.stats;
  const wk = weekKeyOf();
  if (!st.weekly || st.weekly.key !== wk) st.weekly = { key: wk, net: 0, duels: 0, wins: 0, bankerRounds: 0 };
  st.weekly.duels += 1; st.weekly.net += isWin ? ratedBet : -ratedBet;
  if (isWin && ratedBet > 0) {
    st.weekly.wins += 1;
    st.bestWin = Math.max(st.bestWin || 0, ratedBet);
    if (tag === 'golden') {
      st.goldenWins = (st.goldenWins || 0) + 1;
      st.ratedGoldenWins = (st.ratedGoldenWins || 0) + 1;
    }
    if (role === 'opponent' && bankBefore > 0 && bet >= bankBefore) {
      st.allIns = (st.allIns || 0) + 1;
      st.ratedAllIns = (st.ratedAllIns || 0) + 1;
    }
  }
  st.history.unshift({ duelId: String(duelId || ''), at: Date.now(), code: room.code,
    foeNick: foe.nick, bankerNick: banker.nick, result: isWin ? 'win' : 'loss',
    bet, net: isWin ? bet : -bet, ratedNet: isWin ? ratedBet : -ratedBet,
    myTotal, foeTotal,
    tag: tag || '', stuk: !!room.stuk, round: bankerRoundOf(room) });
  if (st.history.length > 100) st.history.length = 100;
  refreshAchievements(prof);
  prof.updatedAt = Date.now();
}
function recordProfileDuel(room, opp, banker, result, bet, tag, oppTotal, bankerTotal, bankBefore, ratedBet) {
  if (ratedBet === undefined) ratedBet = bet; // рейтинговая часть ставки (без подъёмных)
  const duelId = crypto.randomUUID();
  applyProfileDuel(room, opp, result === 'opp', 'opponent', banker, banker,
    bet, ratedBet, tag, oppTotal, bankerTotal, bankBefore, duelId);
  applyProfileDuel(room, banker, result === 'banker', 'banker', opp, banker,
    bet, ratedBet, tag, bankerTotal, oppTotal, bankBefore, duelId);
  saveProfiles(opp.profile, banker.profile);
}

const SUITS = ['♠', '♥', '♦', '♣'];
const RANKS = [['7', 7], ['8', 8], ['9', 9], ['10', 10], ['В', 2], ['Д', 3], ['К', 4], ['Т', 11]];
const MAX_OPPONENTS = 5, MAX_PLAYERS = 6;
const EXIT_OPTIONS = [200, 500, 1000, 1500, 2000, 5000];
const TABLE_ENTRY_MIN_BALANCE = 10000;
function tableEntryBalanceError(profile) {
  const balance = Math.max(0, Number(profile && profile.balance) || 0);
  return balance < TABLE_ENTRY_MIN_BALANCE
    ? `Для входа за любой стол нужно минимум ${TABLE_ENTRY_MIN_BALANCE.toLocaleString('ru-RU')} ₽. Твой баланс: ${balance.toLocaleString('ru-RU')} ₽.`
    : null;
}
const TOURNAMENT_OPTIONS = [0, 15, 30, 60];
// Настройки стола (правила владельца 20.12.2026): выход Банкира — круглый,
// «Стук» = x3 выхода, стартовый баланс = 4 выхода (при выходе 500 — 2 000 ₽).
// Минимум ставки: выход до 500 ₽ включительно — 100 ₽; выход больше 500 ₽ —
// 10% выхода (1 000 → 100, 1 500 → 150, 2 000 → 200, 5 000 → 500). Шаг ставки равен
// минимуму, все суммы (банк, ставки, балансы, выход) круглые и кратные
// минимуму — никаких 340/40/20.
const exitOf = room => room.settings.exit;
const minBetOf = room => Math.max(100, room.settings.exit / 10);
const stukOf = room => room.settings.exit * 3;
// потолка ставки нет (решение владельца 20.12.2026): бить можно на любую
// сумму, сколько лежит в банке, если позволяет свой баланс (кратно минимуму).
const startBalanceOf = room => room.settings.exit * 4;
const canAfford = (player, amount) => !!player &&
  Number.isSafeInteger(amount) && amount >= 0 &&
  Number.isSafeInteger(player.balance) && player.balance >= amount;
// очки ранга: полный банк «Стука» = 30 очк. при любом выходе (шкала и
// пороги владельца не меняются от размера выхода и минимума ставки)
const rankUnitOf = room => stukOf(room) / 30;
/* ---------- подъёмные из хаты: бесплатные фишки помечены долгом ----------
   Игрок без гроша получает подъёмный набор и продолжает играть, но эти
   фишки не накручивают рейтинг, лигу, достижения и «При деньгах»:
   - ставка подъёмными (полностью или частично) даёт ratedBet меньше bet,
     рейтинг/лига/достижения считаются только по ratedBet — ни у ставившего,
     ни у того, кому он слил подъёмные;
   - выигрыш из банка, где лежат подъёмные, тоже помечается долгом у
     получившего (taint в банке: bankRescueOwn — выход Банкира подъёмными,
     bankRescueOther — проигранные подъёмные ставки соперников);
   - долг гасится отыгрышем: подъёмная часть ставки уходит из долга при
     любом исходе, нерейтинговый выигрыш Банкира при взятии банка — тоже.
   Бесконечно сливать и получать можно только ради самой игры: рейтинг,
   достижения и эффективный баланс (баланс минус долг) от этого не растут. */
const rescueDebtOf = p => (p && p.profile && !isOwnerPlayer(p))
  ? Math.max(0, normalizeProfile(p.profile).stats.rescueDebt || 0) : 0;
function addRescueDebt(p, amount) {
  if (!p || !p.profile || !(amount > 0) || isOwnerPlayer(p)) return 0;
  const st = normalizeProfile(p.profile).stats;
  st.rescueDebt = Math.max(0, (st.rescueDebt || 0) + amount);
  p.profile.updatedAt = Date.now();
  saveProfiles(p.profile);
  return amount;
}
function repayRescueDebt(p, amount) {
  if (!p || !p.profile || !(amount > 0)) return 0;
  const st = normalizeProfile(p.profile).stats;
  const repaid = Math.min(st.rescueDebt || 0, amount);
  if (repaid > 0) {
    st.rescueDebt -= repaid;
    p.profile.updatedAt = Date.now();
    saveProfiles(p.profile);
  }
  return repaid;
}
/* Банкир забирает банк целиком: подъёмные ставки соперников в банке
   становятся его долгом, а честный выигрыш сверх выхода долг гасит. */
function bankerTakesBank(room, banker) {
  const bank = room.bank;
  if (banker && bank > 0) {
    const otherTaint = Math.min(room.bankRescueOther || 0, bank);
    if (otherTaint > 0) addRescueDebt(banker, otherTaint);
    const honestProfit = Math.max(0, bank - exitOf(room) - otherTaint);
    if (honestProfit > 0) repayRescueDebt(banker, honestProfit);
    banker.balance += bank;
  }
  room.bank = 0;
  room.bankRescueOwn = 0;
  room.bankRescueOther = 0;
}
// боты за катраном, у каждого свой характер: порог добора и жадность ставки
const BOT_PROFILES = [
  { nick: 'Батя', standAt: 17, greed: 1.5, phrases: {
    win: ['Батя своё забрал. По-честному.', 'Так, спокойно. Монета у Бати.', 'Видал? Учись, пока Батя за столом.'],
    lose: ['Ладно. Батя не сердится, Батя запоминает.', 'Круг твой. Следующий посмотрим.'],
    bust: ['Перебор. Батя сам виноват, никто не тянул.', 'Лишняя карта. Бывает и у Бати.'],
    stand: ['Батя встал. Вскрывайся, Банкир.', 'Хватит. Дальше — твоя работа.'],
    bigbet: ['Батя ставит по-взрослому.', 'Крупно идём. Держитесь, ребят.', 'Не газуй… хотя Батя сам знает, что делает.'],
    rebuy: ['Рано Батю списывать — подъёмные взял, сидим дальше.', 'Хата подкинула. Батя ещё посидит.'],
    stuk: ['Стук! Вот теперь по-серьёзному.', 'Стук. Весь банк на столе, шутки кончились.'] } },
  { nick: 'Дед', standAt: 18, greed: 0.8, phrases: {
    win: ['Дед не спешит — Дед забирает.', 'Потихоньку, по-свойски. Моё.', 'Хорошего понемногу, а монета моя.', 'Забираю по-честному, карты всё видели.'],
    lose: ['Эх, Дед, Дед…', 'Не мой круг, видать. Поживём — увидим.'],
    bust: ['Туда её, в отбой… Не пошла масть.', 'Перебор. Дед, ну как так.'],
    stand: ['Мне хватит, карта сегодня скользкая.', 'Дед стоит. Хорошего понемногу.', 'Встал ровно. Вскрывайся, Банкир.'],
    bigbet: ['Редко, но метко ставлю.', 'Дед решил рискнуть. Не дрогни, Банкир.'],
    rebuy: ['Хата подкинула — Дед ещё посидит.', 'Рано уходить, подъёмные взял.'],
    stuk: ['Стук… Дед, соберись.'] } },
  { nick: 'Старший', standAt: 16, greed: 1.1, phrases: {
    win: ['Старший своё берёт тихо и по правилам.', 'Порядок за столом — монета моя.', 'Банк пухнет — пора забирать своё.'],
    lose: ['Соскользнуло… бывает. Без обид.', 'Круг твой, уважаю. Ещё сыграем.'],
    bust: ['Перебрал. Забирай монету, Банкир.', 'Эх, жадность сгубила…'],
    stand: ['Хватит, дальше только перебор кормить.', 'Старший встал ровно. Твой выход.', 'Хватит. Дальше только моросить.'],
    bigbet: ['Ставим по-взрослому, держи карман шире.', 'Заходим крепко, но с уважением.'],
    rebuy: ['Докупился из хаты — сидим дальше.', 'Старший не уходит, подъёмные в деле.', 'Подъёмные взял. Теперь без газа, аккуратно.'],
    stuk: ['Стук! Порядок такой: играем за весь банк.'] } },
  { nick: 'Тихий', standAt: 17, greed: 1.0, phrases: {
    win: ['Тихо забрал. Спасибо за игру.', 'Моё. Без шума.', 'Очко. Снимай шляпу, Банкир.'],
    lose: ['Бывает. Тихо посижу ещё.', 'Не мой круг. Следующий — мой.'],
    bust: ['Перебор… слегка перестарался.', 'Лишняя карта. Жаль.'],
    stand: ['Тихий стоит. Вскрывайтесь.', 'Хватит — дальше только перебор кормить.'],
    bigbet: ['Тихо, но крупно ставлю.', 'Покубаторил — и на весь банк.', 'Заходим по-взрослому, господа.'],
    rebuy: ['Докупился. Сижу дальше, не шумлю.', 'Подъёмные из хаты, и снова в деле.'],
    stuk: ['Стук. Теперь тихо и внимательно.'] } },
  { nick: 'Молчун', standAt: 18, greed: 1.3, phrases: {
    win: ['Моё.', 'Забрал.', 'Чистая работа.'],
    lose: ['Бывает.', 'Ладно.'],
    bust: ['Перебор.', 'Лишняя была.'],
    stand: ['Хватит.', 'Стою. Вскрывайся.'],
    bigbet: ['Крупно.', 'Гулять так гулять.', 'Ставка — как слово. Одно.'],
    rebuy: ['Докупился.', 'Сижу дальше.'],
    stuk: ['Стук. Играем.'] } },
  { nick: 'Крепкий', standAt: 16, greed: 1.6, phrases: {
    win: ['Крепкий прошёл — банк мой.', 'Тяжёлая поступь, лёгкие деньги.', 'Бетон! Попробуй сдвинь.'],
    lose: ['Крепкого одним кругом не свалить.', 'Хм. Земля дрогнула, но я стою.'],
    bust: ['Перебор! Крепкий перестарался.', 'Эх, жадность сгубила…'],
    stand: ['Крепкий встал. Земля не дрогнет.', 'Стою ровно — пусть Банкир потеет.'],
    bigbet: ['Крепкий ставит по-большому!', 'Держите стол, иду крупно.', 'Банк пухнет — Крепкий забирает своё!'],
    rebuy: ['Крепкий докупился — рано списывать!', 'Подъёмные взял. Поступь продолжается.', 'Хата подкинула — сижу дальше, не ухожу.'],
    stuk: ['СТУК! Крепкий идёт за всем банком!'] } },
];

// короткая карточка бота по нажатию на его место за столом
const BOT_DESCS = {
  'Батя': 'Старший за столом. Ставит по-взрослому, говорит по делу, своих не бросает.',
  'Дед': 'Осторожный и мудрый. Не спешит, считает очки и чифир ценит.',
  'Старший': 'Порядок за столом — его работа. Играет честно и ровно.',
  'Тихий': 'Молчит, покубаторит — и тихо забирает своё.',
  'Молчун': 'Слов мало, дела хватает. Одно слово — как ставка.',
  'Крепкий': 'Тяжёлая поступь, крупные ставки. Сдвинуть такого трудно.',
};
// фраза без повтора подряд: последняя сказанная этим ботом исключается из пула
const pickPhrase = (arr, avoid) => {
  if (!arr || !arr.length) return null;
  const pool = arr.length > 1 && avoid ? arr.filter(t => t !== avoid) : arr;
  return pool[Math.floor(Math.random() * pool.length)];
};
/* реакции ботов на действия живого игрока: ухмылка, прищур, ответная фраза
   облачком у иконки бота (отдельный канал botReact, выкрик игрока не затирает) */
const BOT_REACTIONS = {
  'Батя': { flex: ['😏 Высоко сидишь…', 'Батя прищурился: посмотрим.'],
    emote: ['😏', 'Батя всё видит.'],
    allin: ['Весь банк? Смело, уважаю.', 'Батя насторожился.', 'Ух, на весь банк!', 'Не газуй, вась. Покубаторь.'],
    golden: ['Два туза! Красиво, по-взрослому.', '😏 Вот это ход.'] },
  'Дед': { flex: ['Эх, красуется…', 'Дед прищурился.'],
    emote: ['😏', 'По-свойски, по-свойски.', 'Чифир будешь?'],
    allin: ['Весь банк?! Дед, держись.', 'Редко так ходят. Уважаю.', 'Покубаторил крепко, однако.'],
    golden: ['Золотая пара… Дед снял шляпу.', 'Два туза. Бывает же.'] },
  'Старший': { flex: ['Светится… посмотрим по порядку.', '😏 Девятнадцать, говоришь?'],
    emote: ['😏', 'Порядок за столом.'],
    allin: ['Весь банк — по-взрослому!', 'Старший присвистнул.', 'Иду на весь банк! Держись, Банкир.'],
    golden: ['Два туза. Чисто, по правилам.', '😏 Золото, ничего не скажешь.'] },
  'Тихий': { flex: ['😏 Тихо красуется…', 'Тихий оценил.'],
    emote: ['😏', 'Тихий улыбается.'],
    allin: ['Весь банк. Тихо и смело.', 'Тихий поднял бровь.'],
    golden: ['Два туза. Красиво.', 'Золото. Тихий аплодирует.'] },
  'Молчун': { flex: ['😏', 'Вижу.'],
    emote: ['😏', '…'],
    allin: ['Весь банк. Сильно.', 'Ух.', 'Фильтруй базар — весь банк идёт!'],
    golden: ['Два туза. Золото.', '😏 Красиво.'] },
  'Крепкий': { flex: ['Светится, как бивень.', 'Крепкий фыркнул. 😏'],
    emote: ['😏', 'Земля дрогнула.'],
    allin: ['ВЕСЬ БАНК! Вот это поступь!', 'Крепкий уважает тяжёлый ход.', 'Гулять так гулять — на всю котлету!'],
    golden: ['Два туза! Крепкий аж сел.', 'Золотая пара. Сильно.', 'Два туза. Золото само пришло.'] },
};
let botReactSeq = 0;
/* kind: flex|emote|allin|golden; actor — живой игрок. Не чаще раза в дуэль
   на бота; на обычные эмоции ещё и пауза между реакциями, чтобы не спамить. */
function botReact(room, kind, actor) {
  if (!actor || actor.bot || actor.ai) return false;
  const now = Date.now();
  if (kind === 'emote' && now - (room.botReactAt || 0) < 6000) return false;
  const duelKey = room.round + ':' + room.turnSeat;
  const bots = room.players.filter(p => p.bot && p.phrases &&
    room.botReacted[p.id] !== duelKey);
  if (!bots.length) return false;
  const bot = bots[Math.floor(Math.random() * bots.length)];
  const pool = (BOT_REACTIONS[bot.nick] || {})[kind];
  const text = pickPhrase(pool, bot._lastPhrase);
  if (!text) return false;
  bot._lastPhrase = text;
  room.botReacted[bot.id] = duelKey;
  room.botReactAt = now;
  clearTimeout(room.reactTimer);
  room.reactTimer = setTimeout(() => {
    room.reactTimer = null;
    if (!room.players.includes(bot)) return;
    room.botReact = { id: ++botReactSeq, playerId: bot.id, nick: bot.nick, kind, text };
    broadcast(room);
  }, pace(650));
  return true;
}
/* атмосфера катрана по референсу владельца (Толя Киселёв, «Криминальный
   ликбез»): общие реплики поверх характеров ботов — ставка, добор, «Петля»,
   ставка на «Стуке». «Казна» и «Бетон» уже канонические выкрики в shoutFor,
   их не дублируем. Без повторов подряд — через _lastPhrase, как у всех. */
const ATMOSPHERE_PHRASES = {
  bet: ['Ставлю по-свойски, без газа.', 'Фильтруй базар, смотри карты.'],
  minbet: ['По маленькой, для порядка.', 'Ставлю по-свойски, без газа.'],
  hit: ['Ещё одну. Покубаторил — беру.', 'Ещё карту. Без газа, аккуратно.'],
  petlya: ['Петля, вась. Хочешь не хочешь — бери.',
    'Петля… беру. Покубаторил — деваться некуда.',
    'Петля. Не газуй, карта сама придёт.'],
  stukBet: ['За весь банк иду. Покубаторил крепко.',
    'Покубаторил — и на весь банк.', 'Стук есть стук. Иду за всем банком.'],
  // Банкир выиграл на равенстве очков: спокойно и с уважением к сопернику,
  // без подколок — ничья за Банкиром по правилам, а не по хитрости
  tieWin: ['Ровно разошлись. По правилам банк остаётся у Банкира.',
    'Ничья — за Банкиром, так заведено. Хорошо сыграл.',
    'Поровну вышло. Монета остаётся дома, без обид.',
    'Ровный счёт. Банк держу я — следующий круг твой шанс.'],
};
function petlyaShout(room, banker) {
  if (!banker.bot) return shout(room, banker, 'Петля… беру');
  const text = pickPhrase(ATMOSPHERE_PHRASES.petlya, banker._lastPhrase);
  banker._lastPhrase = text;
  shout(room, banker, text);
}
function botPhrase(room, player, kind, prob) {
  if (!player || !player.bot || !player.phrases) return false;
  if (Math.random() > (prob == null ? 0.5 : prob)) return false;
  const text = pickPhrase(player.phrases[kind] || ATMOSPHERE_PHRASES[kind],
    player._lastPhrase);
  if (!text) return false;
  player._lastPhrase = text; // та же фраза подряд у этого бота не повторится
  shout(room, player, text);
  return true;
}
const BOT_DELAY = process.env.BOT_DELAY_MS ? Number(process.env.BOT_DELAY_MS) : null; // тесты ускоряют ботов
const pace = ms => BOT_DELAY !== null ? BOT_DELAY : ms; // в тестах все паузы ужимаются

function freshDeck() {
  const d = [];
  for (const [r, v] of RANKS) for (const s of SUITS) d.push({ r, s, v });
  return d;
}
function shuffled(deck) {
  // криптографический Fisher–Yates: каждая перестановка равновероятна
  const d = deck.slice();
  for (let i = d.length - 1; i > 0; i--) {
    const j = crypto.randomInt(i + 1);
    [d[i], d[j]] = [d[j], d[i]];
  }
  return d;
}
function seededShuffle(deck, seed) {
  const d = deck.slice(); let counter = 0;
  const rnd = () => {
    const h = crypto.createHash('sha256').update(seed + ':' + (counter++)).digest();
    return h.readUInt32BE(0) / 4294967296;
  };
  for (let i = d.length - 1; i > 0; i--) { const j = Math.floor(rnd() * (i + 1)); [d[i], d[j]] = [d[j], d[i]]; }
  return d;
}
const deckCode = deck => deck.map(c => c.r + c.s).join(' ');
const fairHash = (seed, deck) => crypto.createHash('sha256').update(seed + ':' + deckCode(deck)).digest('hex');
function revealFair(room) {
  if (!room.fair || !room.fair.seed) return;
  room.fairRevealed = { round: room.fair.round, bankerRound: bankerRoundOf(room), hash: room.fair.hash, seed: room.fair.seed, deck: room.fair.deck };
  room.fair = null;
}
/* Ранг — только за «Стуки», очки пропорциональны размеру честного банка:
   полный банк «Стука» = 30 очк. при любом выходе (600/1 500/3 000/4 500/
   6 000 ₽) — столы не фармятся размером выхода, а минимум ставки на
   скорость ранга не влияет.
   Соперник получает очки за честную часть банка, которую раздербанил
   победой на «Стуке»; Банкир — за честный банк, который довёз/удержал
   до последней руки и забрал. Обычные победы очков ранга не дают,
   подъёмные фишки — тоже (rated-часть).
   Шкала владельца, девять ступеней: «Залётный» — 0, «Гость» — 10
   (треть полного банка «Стука»), «Свой человек» — 25, «Завсегдатай» —
   50, «Бывалый» — 100. С «Уважаемого» ранги статусные и даются тяжело
   (позже за них привилегии и скидки): «Уважаемый» — 250, «Хозяин
   катрана» — 500, «Держатель банка» — 850, «Легенда хаты» — 1 400
   (около 47 полных банков лично взятых/довезённых) — недели и месяцы
   регулярных «Стуков», «Легенда хаты» очень редко. */
const LEAGUE_RANKS = [[0,'Залётный'],[10,'Гость'],[25,'Свой человек'],[50,'Завсегдатай'],[100,'Бывалый'],[250,'Уважаемый'],[500,'Хозяин катрана'],[850,'Держатель банка'],[1400,'Легенда хаты']];
const leagueRank = pts => LEAGUE_RANKS.filter(([min]) => pts >= min).pop()[1];
const total = hand => hand.reduce((a, c) => a + c.v, 0);
const cardStr = c => c.r + c.s;
const handStr = hand => hand.map(cardStr).join(' ');
const isGolden = hand => hand.length === 2 && hand[0].r === 'Т' && hand[1].r === 'Т';
/* Счёт руки для всех исходов и показов: два туза первыми двумя картами —
   «золотое очко» = 21 и у соперника, и у Банкира, а не перебор 22.
   Туз третьей картой сюда не попадает: isGolden требует ровно 2 карты,
   поэтому 12+Т остаётся честными 23 и перебором. */
const handTotal = hand => isGolden(hand) ? 21 : total(hand);
const uid = () => crypto.randomBytes(8).toString('hex');
const money = n => n.toLocaleString('ru-RU') + ' ₽';

/* ---------- комнаты ---------- */
const rooms = new Map();
// Один человек — один стол. После обрыва связи даём 30 секунд на
// автоматическое переподключение; затем освобождаем забытое место штатным
// leavePlayer(), чтобы не оставлять игрока навечно за несуществующим столом.
const DISCONNECTED_SEAT_GRACE_MS = 30 * 1000;
/* Периодическая чистка забытых мест: отключившийся дольше грейса
   освобождает место штатным leavePlayer(), не дожидаясь своей попытки
   сесть. Грейс не укорачиваем — мобильному переподключению нужно время. */
function cleanupStaleSeats(now = Date.now()) {
  let removed = 0;
  for (const room of [...rooms.values()]) {
    const stale = room.players.filter(p => !p.bot && !p.ai &&
      !p.connected && !(p.ws && p.ws.readyState === 1) &&
      p.disconnectedAt && now - p.disconnectedAt >= DISCONNECTED_SEAT_GRACE_MS);
    for (const p of stale) {
      if (!room.players.includes(p)) continue;
      leavePlayer(room, p);
      removed++;
    }
    if (stale.length && rooms.has(room.code)) broadcast(room);
  }
  return removed;
}
function seatedRoomOf(profile, now = Date.now()) {
  if (!profile) return null;
  for (const r of rooms.values()) {
    const seated = r.players.find(x => !x.bot && !x.ai && x.tgId &&
      String(x.tgId) === String(profile.tgId));
    if (!seated) continue;
    if (seated.connected || (seated.ws && seated.ws.readyState === 1)) return r;
    if (seated.disconnectedAt && now - seated.disconnectedAt < DISCONNECTED_SEAT_GRACE_MS)
      return r;
    // Старые записи без отметки disconnect тоже считаем осиротевшими.
    leavePlayer(r, seated);
  }
  return null;
}
const ONE_TABLE_TEXT = 'Ты уже сидишь за другим столом. Сначала выйди с него — потом садись за новый.';

function makeCode() {
  const alphabet = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
  let code;
  do {
    code = Array.from({ length: 5 }, () => alphabet[crypto.randomInt(alphabet.length)]).join('');
  } while (rooms.has(code));
  return code;
}

function newRoom(creatorNick, aiBanker, testDeck, bots, bankerMode, open, settings, profile) {
  const mode = ['ace', 'me', 'ai'].includes(bankerMode) ? bankerMode : (aiBanker ? 'ai' : 'me');
  const exit = EXIT_OPTIONS.includes(Number(settings && settings.exit)) ? Number(settings.exit) : 500;
  // Турниры пока убраны решением владельца: сервер их не создаёт,
  // что бы ни прислал клиент. Данные турниров в базе не трогаем.
  const tournamentMinutes = 0;
  const testTournamentSec = 0;
  // лимит хода: 20 секунд любому игроку, на «Стуке» — 25 секунд
  // (правило владельца: последний круг, человеку надо покубаторить);
  // в тестах базовый лимит ужимается, «Стук» масштабируется 25/20
  const turnMs = ALLOW_TEST_DECK && settings && Number(settings.turnMs) > 0
    ? Math.max(50, Math.min(60000, Number(settings.turnMs))) : 20000;
  // формат «один на один»: дуэль с другом без полного стола, правила те же,
  // мест ровно два, ботов нет
  const duel = !!(settings && settings.duel);
  const room = {
    code: makeCode(),
    settings: { exit, tournamentMinutes }, turnMs, turnLimitMs: turnMs, turnTimer: null, turnKey: '', turnDeadline: null, turnActorId: null,
    tournament: { minutes: tournamentMinutes, testSec: testTournamentSec, endsAt: null,
      timeUp: false, finished: false, winnerNick: null, standings: null },
    stats: { biggestBank: 0, stukCount: 0, cycles: 0, players: {} },
    emoteAt: {},
    chat: [], chatSeq: 0, chatMuted: Object.create(null), chatRateAt: Object.create(null),
    playerEmote: null,    // адресная реакция не сбрасывается на границе круга
    seatSwapRequest: null, // одноразовый запрос обмена местами между двумя игроками
    seatSwapPending: null, // подтверждённый обмен применяется только на границе кругов
    bankerCycleId: null,
    bankerCycleNet: {},
    lastSummary: null,
    duel, maxPlayers: duel ? 2 : MAX_PLAYERS,
    open: duel ? false : open !== false, // дуэль 1х1 — только свои по ссылке; открытый стол виден в списке
    createdAt: Date.now(), lastLiveAt: Date.now(),
    bankerMode: mode,
    aiBanker: mode === 'ai',
    players: [],          // {id, token, nick, role:'banker'|'opponent', balance, connected, ws, hand:[]}
    creatorId: null,
    phase: 'lobby',       // lobby | bet | playerDraw | banker | pause
    bank: 0, bankRescueOwn: 0, bankRescueOther: 0, round: 0, bankerRound: 0, bankerRoundBankerId: null, stuk: false, stukPending: false,
    deck: [], discard: [],
    turnSeat: 0,          // индекс в opponents()
    currentBet: 0,
    primaz: null,         // примаз на «Стуке» к последней руке: {oppId, contributions:[{id,nick,amount}], total, exitTaken, deadline}
    primazTimer: null, primazBotTimers: [],
    log: [],
    lastEvent: '',
    lastShowdown: null,   // вскрытие последней дуэли: руки — только участникам (showdownFor)
    roundDuels: [],       // дуэли текущего круга: наружу НЕ отправляются до конца круга
    lastRoundBoard: null, // табло отбоя прошлого круга: публикуется только после круга
    shout: null,          // выкрик по комбинации: {id, playerId, nick, text}
    flexId: null,         // добровольная янтарная подсветка руки на 19–20 (право повыпендриваться)
    botReact: null,       // реакция бота облачком: {id, playerId, nick, kind, text}
    botReacted: {},       // botId -> ключ дуэли, в которой бот уже реагировал
    botReactAt: 0, reactTimer: null,
    testDeck: testDeck || null, fair: null, fairRevealed: null,
    aiTimer: null, botTimer: null, resultTimer: null, darkRevealTimer: null, bots: 0, aceDeal: [], aceWinner: null,
  };
  rooms.set(room.code, room);
  const creator = addPlayer(room, creatorNick, mode === 'me' ? 'banker' : 'opponent', false, profile);
  room.creatorId = creator.id;
  if (room.aiBanker) {
    room.players.unshift({ id: 'ai-banker', token: null, nick: 'Банкир-ИИ', role: 'banker', balance: startBalanceOf(room), connected: true, ws: null, hand: [], ai: true });
  }
  addBots(room, duel ? 0 : bots);
  return { room, player: creator };
}

function addPlayer(room, nick, role, waiting, profile) {
  const p = {
    id: uid(), token: uid() + uid(),
    // Для Telegram-профиля всегда используем серверный сохранённый ник.
    // Клиентский nick допустим только для гостя без подтверждённой личности.
    nick: clip((profile && profile.nick) || nick || 'Игрок', 20),
    role: role || 'opponent',
    // waiting: сел посреди круга — наблюдатель до следующего круга
    waiting: !!waiting,
    // зарегистрированный через Telegram играет на свой постоянный баланс
    balance: profile ? (ensureOwnerMoney(profile), profile.balance)
      : startBalanceOf(room),
    profile: profile || null, tgId: profile ? profile.tgId : null,
    connected: true, ws: null, hand: [],
  };
  if (profile) syncProfile(p); // ник мог поменяться в игре — сохраняем в профиль
  room.players.push(p);
  statEntry(room, p);
  return p;
}
function addBots(room, count, waiting) {
  // обычный катран всегда на шестерых: создатель/ИИ-Банкир занимают свои
  // места, остальные свободные места могут занять до пяти ботов
  const capacity = Math.max(0, (room.maxPlayers || MAX_PLAYERS) - room.players.length);
  const n = Math.max(0, Math.min(Math.floor(Number(count) || 0), capacity));
  const used = new Set(room.players.map(p => p.nick));
  const profiles = shuffled(BOT_PROFILES).filter(x => !used.has(x.nick));
  for (let i = 0; i < n; i++) {
    const prof = profiles[i] || { nick: 'Бот ' + (i + 1), standAt: 17, greed: 1 };
    room.players.push({
      id: 'bot-' + uid(), token: null, nick: prof.nick,
      role: 'opponent', balance: startBalanceOf(room), connected: true, ws: null, hand: [],
      bot: true, waiting: !!waiting, leaveAfterRound: false,
      standAt: prof.standAt,
      greed: prof.greed,
      phrases: prof.phrases || null,
    });
    statEntry(room, room.players[room.players.length - 1]);
  }
  room.bots = room.players.filter(p => p.bot).length;
  return room.bots;
}
const bankerOf = room => room.players.find(p => p.role === 'banker');
const replaceableBotOf = room => room.players.find(p => p.bot && !p.leaveAfterRound);


/* Хозяин стола управляет ботами прямо за катраном. В лобби бот садится
   и уходит сразу. Посреди круга новый бот — наблюдатель до следующего
   круга, а уходящий доигрывает круг и встаёт на границе круга: очередь,
   банк, примаз и карты идущего круга не ломаются. */
function hostAddBot(room, me) {
  if (!me || me.id !== room.creatorId) return 'Ботами управляет только хозяин стола.';
  if (room.duel) return 'В формате «один на один» боты не садятся.';
  if (room.phase === 'finished') return 'Турнир окончен: ботов добавим в лобби или на реванше.';
  if (room.players.length >= (room.maxPlayers || MAX_PLAYERS))
    return 'Стол полон: все шесть мест заняты.';
  const before = new Set(room.players.map(p => p.id));
  addBots(room, 1, room.phase !== 'lobby');
  const bot = room.players.find(p => p.bot && !before.has(p.id));
  if (!bot) return 'Не удалось посадить бота.';
  log(room, room.phase === 'lobby'
    ? `Хозяин посадил бота ${bot.nick} на свободное место.`
    : `Хозяин посадил бота ${bot.nick} на свободное место — в игре со следующего круга.`);
  return null;
}
function hostRemoveBot(room, me) {
  if (!me || me.id !== room.creatorId) return 'Ботами управляет только хозяин стола.';
  if (room.duel) return 'В формате «один на один» ботов нет.';
  const candidates = room.players.filter(p => p.bot && !p.leaveAfterRound);
  if (!candidates.length) return 'За столом нет бота, которого можно убрать.';
  // сначала убираем только что севшего наблюдателя, иначе последнего бота
  const bot = [...candidates].reverse().find(p => p.waiting) || candidates[candidates.length - 1];
  if (room.phase === 'lobby' || bot.waiting) {
    room.players = room.players.filter(p => p.id !== bot.id);
    room.bots = room.players.filter(p => p.bot).length;
    log(room, `Хозяин убрал бота ${bot.nick} — место свободно.`);
    return null;
  }
  const remaining = room.players.filter(p => p.id !== bot.id && !p.leaveAfterRound);
  const bankerRemains = remaining.some(p => p.role === 'banker');
  const opponentsRemain = bankerRemains
    ? remaining.filter(p => p.role === 'opponent').length
    : remaining.length - 1;
  if (remaining.length < 2 || opponentsRemain < 1)
    return 'Нельзя убрать последнего соперника посреди игры — стол встанет. Сначала посади ещё кого-нибудь.';
  bot.leaveAfterRound = true;
  log(room, `Хозяин убирает бота ${bot.nick}: он доиграет круг и встанет, место освободится.`);
  return null;
}
function applyPendingBotRemovals(room) {
  const flagged = room.players.filter(p => p.bot && p.leaveAfterRound);
  if (!flagged.length) return true;
  const oldPlayers = room.players.slice();
  const oldBanker = bankerOf(room);
  const oldBankerIdx = oldBanker ? oldPlayers.findIndex(p => p.id === oldBanker.id) : -1;
  room.players = room.players.filter(p => !flagged.includes(p));
  room.bots = room.players.filter(p => p.bot).length;
  for (const bot of flagged) log(room, `Бот ${bot.nick} встал из-за стола — место свободно.`);
  const human = room.players.find(p => !p.bot && !p.ai);
  if (!human || room.players.length < 2) {
    const keeper = bankerOf(room) || human || room.players[0];
    if (keeper && room.bank > 0) {
      const kept = room.bank;
      bankerTakesBank(room, keeper);
      log(room, `Стол закрывается, банк ${money(kept)} остаётся у ${keeper.nick}.`);
    }
    toLobby(room);
    return false;
  }
  if (!bankerOf(room)) {
    let next = null;
    for (let i = 1; i <= oldPlayers.length; i++) {
      const cand = oldPlayers[(oldBankerIdx + i + oldPlayers.length) % oldPlayers.length];
      if (cand && room.players.includes(cand) && !cand.ai) { next = cand; break; }
    }
    if (!next) next = human;
    for (const p of room.players) if (!p.ai) p.role = p.id === next.id ? 'banker' : 'opponent';
    next.waiting = false;
    log(room, `Банк ${money(room.bank)} переходит следующему Банкиру — ${next.nick}.`, 'stuk');
  }
  if (!room.players.some(p => p.role === 'opponent')) { toLobby(room); return false; }
  return true;
}
const opponentsOf = room => {
  // только играющие в текущем круге: наблюдатели (waiting) вступают со следующего
  const isOpp = p => p.role === 'opponent' && !p.waiting;
  const opps = room.players.filter(isOpp);
  const bi = room.players.findIndex(p => p.role === 'banker');
  if (bi < 0) return opps;
  const after = room.players.slice(bi + 1).filter(isOpp);
  const before = room.players.slice(0, bi).filter(isOpp);
  return [...after, ...before];
};
const currentOpponent = room => opponentsOf(room)[room.turnSeat] || (room.darkHand && room.darkHand.oppPlayer) || null;

const ROOM_LOG_LIMIT = 1000; // роспись длинной партии не обрезается на 200 строках
/* see — id тех, кому запись можно показывать целиком (карты/очки дуэли).
   Правило владельца: никто, кроме Банкира, не видит карты отыгравшего;
   руки вскрытия видят только активный соперник и Банкир. Остальным
   сервер карты и счёт в росписи не отправляет — только итог дуэли.
   Проверка честности колоды после круга — как раньше, целиком. */
function log(room, text, kind, see) {
  room.log.push({ text, kind: kind || '', see: see || null });
  if (room.log.length > ROOM_LOG_LIMIT)
    room.log.splice(0, room.log.length - ROOM_LOG_LIMIT);
  room.lastEvent = text;
  room.lastEventSee = see || null;
}
const CARD_TOKEN = /(?:10|[7-9ВДКТ])[♠♥♦♣]/g;
function redactCards(text) {
  return String(text || '')
    .replace(CARD_TOKEN, '🂠')
    .replace(/Ничья \d+:\d+/g, 'Вскрытие по очкам')
    .replace(/\d+ против \d+/g, 'по очкам')
    .replace(/Перебор (соперника|Банкира) \(\d+\)/g, 'Перебор $1')
    .replace(/ = \d+/g, '')
    .replace(/встаёт на \d+/g, 'встаёт')
    .replace(/стало \d+/g, 'карта взята')
    .replace(/приходит 🂠, /g, '')
    .replace(/«[^»]*»/g, '«…»');
}
const canSee = (see, me) => !see || !!(me && see.includes(me.id));
function logFor(room, me) {
  return room.log.slice(-200).map(l => canSee(l.see, me)
    ? { text: l.text, kind: l.kind }
    : { text: redactCards(l.text), kind: l.kind });
}
/* Вскрытие дуэли, правило владельца 30.12.2026: карты игрока видят
   только сам игрок и Банкир; карты Банкира — только Банкир и текущий
   соперник; примазавшиеся — руку, к которой примазались, и Банкира.
   Третьим НЕ отдаём ничьи карты и суммы рук — только кто выиграл/
   проиграл и сумму денег (headline без «Бетон 20»/«Казна 17»/счёта,
   tag срезан: он выдаёт сумму руки). До исхода чужие карты в stateFor
   не попадают: свои — себе; Банкир до исхода карты соперника не видит;
   на «Стуке» текущий соперник и примазавшиеся — первую карту Банкира.
   Неотработанная первая карта Банкира (bankerCardKept) закрыта всем,
   кроме самого Банкира и, на «Стуке», текущего соперника/примаза. */
function redactShowdown(sd, me) {
  const participant = !!(me && (me.id === sd.oppId || me.id === sd.bankerId));
  const primaz = !!(me && Array.isArray(sd.primaz) && sd.primaz.some(c => c.id === me.id));
  if (participant || primaz) return sd; // участники и примазавшиеся видят обе руки
  const winnerNick = sd.result === 'opp' ? (sd.oppNick || 'Игрок') : (sd.bankerNick || 'Банкир');
  const loserNick = sd.result === 'opp' ? (sd.bankerNick || 'Банкир') : (sd.oppNick || 'Игрок');
  return { ...sd,
    oppHand: (sd.oppHand || []).map(() => null),
    bankerHand: (sd.bankerHand || []).map(() => null),
    oppTotal: null, bankerTotal: null, tag: null,
    headline: winnerNick + ' +' + money(sd.bet || 0),
    reason: loserNick + ' проиграл дуэль.' };
}
/* кому можно показывать карты/суммы текущей дуэли в росписи и выкриках:
   соперник, Банкир и примазавшиеся к этой руке */
function duelSee(room, opp, banker) {
  const ids = [opp && opp.id, banker && banker.id];
  if (room.primaz && opp && room.primaz.oppId === opp.id)
    for (const c of room.primaz.contributions) ids.push(c.id);
  if (room.lastShowdown && opp && room.lastShowdown.oppId === opp.id)
    for (const c of room.lastShowdown.primaz || []) ids.push(c.id);
  return [...new Set(ids.filter(Boolean))];
}
function showdownFor(room, me) {
  const sd = room.lastShowdown;
  if (!sd) return null;
  return redactShowdown(sd, me);
}
/* Табло отбоя прошлого круга — та же приватность, что и вскрытие:
   третьим по каждой чужой дуэли не видны ничьи карты и суммы, обе руки
   вырезаны и из общего отбоя тоже (иначе карты утекали через discard). */
function roundBoardFor(room, me) {
  const board = room.lastRoundBoard;
  if (!board) return null;
  const hidden = new Set();
  const entries = (board.entries || []).map(e => {
    const out = redactShowdown(e, me);
    if (out !== e) {
      (e.oppHand || []).forEach(c => { if (c) hidden.add(c.r + c.s); });
      (e.bankerHand || []).forEach(c => { if (c) hidden.add(c.r + c.s); });
    }
    return out;
  });
  return { ...board, entries,
    discardCards: (board.discardCards || []).filter(c => c && !hidden.has(c.r + c.s)) };
}

/* ---------- статистика стола/вечера ---------- */
function statEntry(room, p) {
  if (!room.stats.players[p.id]) {
    room.stats.players[p.id] = { id: p.id, nick: p.nick, bot: !!p.bot, ai: !!p.ai,
      isOwner: isOwnerPlayer(p),
      honoraryRank: (honoraryTitleOfPlayer(p) || {}).rank || null,
      honoraryPoints: (honoraryTitleOfPlayer(p) || {}).points || 0,
      won: 0, lost: 0, duels: 0, wins: 0, losses: 0, streak: 0, bestStreak: 0,
      leaguePoints: 0, stukHolds: 0,
      bankerDuels: 0, bankerWins: 0, playerDuels: 0, playerWins: 0,
      stukWins: 0, allIns: 0, bestCombo: '' };
  }
  room.stats.players[p.id].nick = p.nick;
  room.stats.players[p.id].isOwner = isOwnerPlayer(p);
  room.stats.players[p.id].honoraryRank = (honoraryTitleOfPlayer(p) || {}).rank || null;
  room.stats.players[p.id].honoraryPoints = (honoraryTitleOfPlayer(p) || {}).points || 0;
  return room.stats.players[p.id];
}
function applyTableStat(room, p, isWin, bet, ratedBet, banker) {
  const e = statEntry(room, p);
  if (isWin) { e.won += bet; e.wins += 1; } else { e.lost += bet; e.losses += 1; }
  e.duels += 1;
  e.streak = isWin ? (e.streak > 0 ? e.streak + 1 : 1)
                   : (e.streak < 0 ? e.streak - 1 : -1);
  e.bestStreak = Math.max(e.bestStreak, e.streak);
  if (banker && p.id === banker.id) { e.bankerDuels += 1; if (isWin) e.bankerWins += 1; }
  else { e.playerDuels += 1; if (isWin) e.playerWins += 1; }
  if (room.stuk && isWin && banker && p.id !== banker.id) e.stukWins += 1;
  // постоянная статистика профиля Telegram: net — чистый рейтинговый итог,
  // подъёмная часть ставки в него не попадает ни у победителя, ни у проигравшего
  if (p.profile) {
    const ps = normalizeProfile(p.profile).stats;
    ps.duels += 1; ps.net += isWin ? ratedBet : -ratedBet;
    if (isWin) ps.wins += 1; else ps.losses += 1;
    if (banker && p.id === banker.id) { ps.bankerDuels += 1; if (isWin) ps.bankerWins += 1; }
    else { ps.playerDuels += 1; if (isWin) ps.playerWins += 1; }
    if (ratedBet > 0) {
      ps.ratedDuels += 1;
      if (isWin) ps.ratedWins += 1;
      if (banker && p.id === banker.id) ps.ratedBankerDuels += 1;
      if (room.stuk && isWin && banker && p.id !== banker.id) {
        ps.stukWins += 1; ps.ratedStukWins += 1;
      }
    }
    p.profile.updatedAt = Date.now();
  }
  return e;
}
function statDuel(room, winner, loser, bet, ratedBet) {
  if (ratedBet === undefined) ratedBet = bet;
  const banker = bankerOf(room);
  applyTableStat(room, winner, true, bet, ratedBet, banker);
  applyTableStat(room, loser, false, bet, ratedBet, banker);
  saveProfiles(winner.profile, loser.profile);
  // очков ранга за обычную победу нет: ранг — только за «Стуки»
  room.stats.biggestBank = Math.max(room.stats.biggestBank, room.bank);
}
function statsState(room, meId) {
  const rows = Object.values(room.stats.players)
    .map(r => ({ ...r, bestCombo: r.id === meId ? r.bestCombo
        : String(r.bestCombo || '').replace(/^21: .*/, '21'), net: r.won - r.lost,
      leaguePoints: Math.max(r.leaguePoints || 0, r.honoraryPoints || 0),
      leagueRank: r.isOwner ? OWNER_RANK
        : leagueRank(Math.max(r.leaguePoints || 0, r.honoraryPoints || 0)) }))
    .sort((a, b) => b.net - a.net);
  return { biggestBank: room.stats.biggestBank, stukCount: room.stats.stukCount,
    cycles: room.stats.cycles, rows };
}
function cycleSummary(room, title) {
  try {
    const st = statsState(room);
    const top = Array.isArray(st.rows)
      ? st.rows.slice(0, 3)
        .map(r => `${r.nick} ${r.net >= 0 ? '+' : ''}${money(r.net)}`).join(' · ')
      : '';
    room.lastSummary = { title, text: top, at: Date.now() };
    log(room, `${title} Итоги вечера: ${top}. Самый крупный банк: ${money(st.biggestBank)}. «Стуков»: ${st.stukCount}.`, 'stuk');
  } catch (e) {
    console.error('cycleSummary error:', e);
    room.lastSummary = { title, text: '', at: Date.now() };
    log(room, title, 'stuk');
  }
}

/* ---------- выкрики по комбинациям (пузырь у места + роспись) ---------- */
let shoutSeq = 0;
let playerEmoteSeq = 0;
const PLAYER_EMOTES = new Set(['😏', '🔥', '💀', 'Банкуй!', 'Красиво!', 'Ещё круг!', 'В банке…',
  'Иду на…', 'На сколько бьёшь?', '✨ Гляньте!', 'Не газуй', 'Покубаторь', 'Фильтруй базар',
  'Не мороси 😏', 'По-свойски', 'Чифир будешь?', 'Красиво ушёл', 'Сам знаю', 'Фраерок',
  'Голубчик..', 'Эээ Вася...']);
function isAllowedPlayerEmote(text) {
  return PLAYER_EMOTES.has(String(text || ''));
}
function shout(room, player, text, see) {
  if (!player || !text) return;
  room.shout = { id: ++shoutSeq, playerId: player.id, nick: player.nick, text, see: see || null };
  log(room, `💬 ${player.nick}: «${text}»`, 'shout', see || null);
}
/* текст выкрика по руке; role: 'opp'|'banker', tag — особый исход дуэли */
function shoutFor(hand, role, tag) {
  if (!hand || hand.length < 2) return null;
  const ranks = hand.map(c => c.r).sort().join(',');
  const t = handTotal(hand);
  if (isGolden(hand)) return 'Золотая пара! Два туза!';
  // «Бетон» и «Казна» — правила только Банкира: соперник их не выкрикивает,
  // даже если выиграл дуэль у Банкира с «Казной»
  if (role === 'banker' && tag === 'beton') return 'Бетон! Двадцать — банкирское очко!';
  if (role === 'banker' && tag === 'kazna') return 'У меня казна, я больше не могу';
  if (t > 21 && hand[hand.length - 1].r === 'Т') {
    return t - 11 === 11 ? 'Не очко обычно губит, а к одиннадцати туз' : 'Туз подвёл… перебор!';
  }
  if (t !== 21) return null;
  const combo = {
    '8,9,К': 'Девять, восемь, король — получите бандероль!',
    '9,9,Д': 'Тёлочка на девяносто девятке подъехала!',
    '7,7,7': 'Три семёрки!',
    '10,Т': 'Очко с двух карт!',
    '10,9,В': 'Десять, девять, валет — очко, вопросов нет!',
    '10,8,Д': 'Десять, восемь, дама — банк едет к нам!',
    '10,7,К': 'Десять, семь, король — ещё одна бандероль!',
    '7,Д,Т': 'Туз, семь, дама — очко по всем правилам!',
    '8,В,Т': 'Туз, восемь, валет — очко, обратного хода нет!',
  }[ranks];
  if (combo) return combo;
  return role === 'banker' ? 'Очко у Банкира! Банк остаётся дома.'
                           : 'Очко! Двадцать одно — всё моё!';
}

/* Круги у каждого Банкира свои: наружу показываем круг текущего
   Банкира (новый Банкир/новый цикл — снова круг 1), а room.round —
   внутренний общий счёт стола для механики и честности колоды. */
function bankerRoundOf(room) {
  return room && room.bankerRound !== undefined ? room.bankerRound : (room ? room.round : 0);
}
function resetBankerRound(room, banker) {
  room.bankerRound = 0;
  room.bankerRoundBankerId = banker ? banker.id : null;
}

/* ---------- публичное состояние (персонально для каждого) ---------- */
function stateFor(room, me) {
  const cur = currentOpponent(room);
  const banker = bankerOf(room);
  return {
    type: 'state',
    code: room.code,
    phase: room.phase,
    aiBanker: room.aiBanker, bankerMode: room.bankerMode, open: room.open,
    duel: !!room.duel, maxPlayers: room.maxPlayers || MAX_PLAYERS,
    aceDeal: room.aceDeal, aceWinner: room.aceWinner,
    bank: room.bank,
    bankerExit: exitOf(room), minBet: minBetOf(room), stukBank: stukOf(room),
    startBalance: startBalanceOf(room), stukPending: room.stukPending,
    settings: room.settings,
    tournament: { minutes: room.tournament.minutes, endsAt: room.tournament.endsAt,
      finished: room.tournament.finished, winnerNick: room.tournament.winnerNick,
      standings: room.tournament.standings },
    stats: statsState(room, me && me.id), lastSummary: room.lastSummary,
    fair: room.fair ? { round: room.fair.round, bankerRound: bankerRoundOf(room), hash: room.fair.hash } : null,
    fairRevealed: room.fairRevealed,
    round: room.round,
    bankerRound: bankerRoundOf(room),
    stuk: room.stuk,
    currentBet: room.currentBet,
    seatsFree: Math.max(0, (room.maxPlayers || MAX_PLAYERS) - room.players.length),
    chatMessages: room.chat.slice(-80),
    chatMutedIds: Object.keys(room.chatMuted).filter(id => room.chatMuted[id]),
    hostBots: {
      canManage: !!(me && me.id === room.creatorId && !room.duel),
      bots: room.players.filter(p => p.bot).length,
      pendingRemoval: room.players.filter(p => p.bot && p.leaveAfterRound).length,
      canAdd: !!(me && me.id === room.creatorId && !room.duel && room.phase !== 'finished' &&
        room.players.length < (room.maxPlayers || MAX_PLAYERS)),
      canRemove: !!(me && me.id === room.creatorId && !room.duel &&
        room.players.some(p => p.bot && !p.leaveAfterRound)),
    },
    primaz: room.primaz ? {
      oppId: room.primaz.oppId,
      oppNick: (room.players.find(x => x.id === room.primaz.oppId) || {}).nick || '',
      contributions: room.primaz.contributions.map(c => ({ id: c.id, nick: c.nick, amount: c.amount })),
      total: room.primaz.total,
      exitTaken: !!room.primaz.exitTaken,
      exitAmount: exitOf(room),
      capLeft: Math.max(0, room.bank - room.currentBet - room.primaz.total),
      deadline: room.primaz.deadline,
      stage: room.primaz.stage || 'offer',
      offerId: room.primaz.offerId || null,
      offerNick: (room.players.find(x => x.id === room.primaz.offerId) || {}).nick || '',
      queue: (room.primaz.queue || []).map(id =>
        (room.players.find(x => x.id === id) || {}).nick || ''),
      passed: (room.primaz.passed || []).map(id =>
        (room.players.find(x => x.id === id) || {}).nick || ''),
      canPrimaz: !!(me && room.phase === 'primaz' && room.primaz.stage === 'offer' &&
        room.primaz.offerId === me.id && primazEligible(room, me)),
      canAnswerPrimaz: !!(me && room.phase === 'primaz' && room.primaz.stage === 'ask' &&
        room.primaz.oppId === me.id),
      allowed: room.primaz.allowed === undefined ? null : room.primaz.allowed,
      myAmount: me ? (room.primaz.contributions.find(c => c.id === me.id) || {}).amount || 0 : 0,
      canTakeExit: !!(me && room.phase === 'primaz' && banker && me.id === banker.id &&
        !room.primaz.exitTaken && room.primaz.total > 0),
    } : null,
    shuffling: !!(room.shuffleUntil && Date.now() < room.shuffleUntil),
    shuffleLeftMs: Math.max(0, (room.shuffleUntil || 0) - Date.now()),
    turnMs: room.turnLimitMs || room.turnMs || 20000, turnDeadline: room.turnDeadline || null,
    turnActorId: room.turnActorId || null,
    deckLeft: room.deck.length,
    lastEvent: canSee(room.lastEventSee, me) ? room.lastEvent : redactCards(room.lastEvent),
    lastShowdown: showdownFor(room, me),
    roundBoard: roundBoardFor(room, me),
    // Квота подсмотра видна только Банкиру; сами карты выдаются отдельным
    // приватным ответом после серверной проверки ранга и лимита.
    bankerPeekInfo: me && banker && me.id === banker.id
      ? bankerPeekStatus(me, room) : null,
    darkPending: !!(room.darkHand && me && room.darkHand.oppId === me.id),
    darkCardCount: room.darkHand && me && room.darkHand.oppId === me.id
      ? (room.darkHand.cards || (room.darkHand.card ? [room.darkHand.card] : [])).length : 0,
    darkLookAvailable: !!(me && banker && banker.id === me.id &&
      room.phase === 'darkReveal' && room.darkHand && !room.darkRevealRequested),
    darkRevealRequested: !!room.darkRevealRequested,
    shout: room.shout && !canSee(room.shout.see, me)
      ? { ...room.shout, text: 'Красиво!', see: undefined }
      : (room.shout ? { ...room.shout, see: undefined } : null),
    flexId: room.flexId || null,
    botReact: room.botReact || null,
    playerEmote: room.playerEmote || null,
    bankerCycleNet: bankerCycleNetFor(room, me, banker),
    turnIceServers: turnIceServersFromEnv(),
    log: logFor(room, me),
    you: me ? {
      id: me.id, nick: me.nick, role: me.role, balance: me.balance, waiting: !!me.waiting,
      waitingReason: me.waitingReason || null,
      isOwner: isOwnerPlayer(me),
      profile: publicProfile(me.profile, true),
      hand: me.hand, handTotal: handTotal(me.hand),
      isCreator: me.id === room.creatorId,
      isTurn: !!(cur && me.id === cur.id && (room.phase === 'bet' || room.phase === 'playerDraw')),
      isBankerTurn: !!(banker && me.id === banker.id && room.phase === 'banker'),
      quests: (() => { const e = statEntry(room, me);
        const pts = Math.max(e.leaguePoints || 0, e.honoraryPoints || 0,
          me.profile ? effectiveLeaguePoints(me.profile) : 0); return {
        wins: e.wins, bankerDuels: e.bankerDuels, stukWins: e.stukWins, allIns: e.allIns,
        leaguePoints: pts,
        leagueRank: isOwnerPlayer(me) ? OWNER_RANK : leagueRank(pts),
        bankerWins: e.bankerWins, playerWins: e.playerWins, playerDuels: e.playerDuels,
        bestCombo: e.bestCombo }; })(),
    } : null,
    bankerId: banker ? banker.id : null,
    currentId: cur ? cur.id : null,
    seatSwapRequest: room.seatSwapRequest && me &&
      [room.seatSwapRequest.fromId, room.seatSwapRequest.toId].includes(me.id)
      ? { fromId: room.seatSwapRequest.fromId, toId: room.seatSwapRequest.toId,
          fromNick: room.seatSwapRequest.fromNick, toNick: room.seatSwapRequest.toNick,
          expiresAt: room.seatSwapRequest.expiresAt, incoming: room.seatSwapRequest.toId === me.id }
      : null,
    players: room.players.map(p => ({
      id: p.id, nick: p.nick, role: p.role, balance: p.balance, waiting: !!p.waiting,
      avatar: p.profile && p.profile.stats ? (p.profile.stats.avatarDataUrl || null) : null,
      featuredGift: p.profile ? featuredGift(p.profile) : null,
      waitingReason: p.waitingReason || null,
      skippedRound: p.skippedRound === room.round,
      isOwner: isOwnerPlayer(p),
      honoraryRank: (honoraryTitleOfPlayer(p) || {}).rank || null,
      leagueRank: p.profile ? rankOfProfile(p.profile)
        : ((honoraryTitleOfNick(p.nick) || {}).rank || null),
      isBanker: p.role === 'banker',
      handOrder: (() => { const i = opponentsOf(room).findIndex(x => x.id === p.id);
        return i < 0 ? null : i + 1; })(),
      isLastHand: (() => { const o = opponentsOf(room);
        return o.length > 1 && o[o.length - 1].id === p.id; })(),
      connected: p.connected, ai: !!p.ai, bot: !!p.bot,
      chatMuted: !!room.chatMuted[p.id],
      leaveAfterRound: !!p.leaveAfterRound,
      cardCount: p.hand.length,
      // До исхода каждый видит только собственную руку.
      // Банкир получает карты соперника только в персональном вскрытии после исхода.
      // Остальные места не получают чужие карты ни до, ни после дуэли.
      handTotal: me && (p.id === me.id ||
        (room.primaz && room.primaz.oppId === p.id &&
          room.primaz.contributions.some(c => c.id === me.id)))
        ? handTotal(p.hand) : null,
      primazSharedHand: !!(me && ((room.primaz && room.primaz.oppId === p.id &&
          room.primaz.contributions.some(c => c.id === me.id)) ||
        (room.lastShowdown && room.lastShowdown.oppId === p.id &&
          (room.lastShowdown.primaz || []).some(c => c.id === me.id)))),
      hand: me && p.id === me.id ? p.hand :
        (me && room.primaz && room.primaz.oppId === p.id &&
          room.primaz.contributions.some(c => c.id === me.id) ? p.hand :
        (room.stuk && me && banker && p.id === banker.id && banker.hand.length &&
          ((cur && me.id === cur.id) ||
           (room.primaz && cur && room.primaz.oppId === cur.id &&
             room.primaz.contributions.some(c => c.id === me.id)))
          ? [banker.hand[0], ...banker.hand.slice(1).map(() => null)] : null)),
      isTurn: !!(cur && p.id === cur.id && (room.phase === 'bet' || room.phase === 'playerDraw')),
      isBankerTurn: !!(banker && p.id === banker.id && room.phase === 'banker'),
    })),
  };
}

/* ---------- лимит хода: 20 секунд любому игроку ----------
   Не успел на ставке: паса в текущих правилах нет — автоматическая
   минимальная ставка. Не успел на доборе: «Хватит». Банкир не успел:
   «Хватит», а на «Петле» 15 / с одной картой — обязан брать, берёт сам.
   Боты и ИИ ходят своими паузами заметно раньше лимита. */
function turnActor(room) {
  if (room.phase === 'bet' || room.phase === 'playerDraw') return currentOpponent(room);
  if (room.phase === 'banker') return bankerOf(room);
  return null;
}
function clearTurnTimer(room) {
  clearTimeout(room.turnTimer); room.turnTimer = null;
  room.turnKey = ''; room.turnDeadline = null; room.turnActorId = null;
}
function turnLimitOf(room) {
  // обычный круг — 20 секунд, «Стук» — 25: последний круг, покубаторить
  const base = room.turnMs || 20000;
  return room.stuk ? Math.round(base * 25 / 20) : base;
}
/* ---------- AFK: три круга подряд без ручного хода — подъём из-за стола ----------
   Правило владельца: пропустил 3 круга подряд — автоматический подъём.
   Считаем именно три подряд истёкших ответа игрока. Любое его ручное
   действие сбрасывает счётчик. Удаление касается только текущего стола:
   профиль, баланс, рейтинг и другие игровые данные не блокируются.
   Ботов и ИИ правило не касается. */
const AFK_TEXT = 'Тебя подняли из-за стола: три круга подряд не ответил в отведённое время. ' +
  'Место освобождено для живых игроков. Заходи снова, когда будешь готов играть.';
function markAfkAuto(room, a) {
  if (!a || a.bot || a.ai) return false;
  a.afkMisses = (a.afkMisses || 0) + 1;
  return a.afkMisses >= 3;
}
function markAfkManual(room, a) {
  if (!a || a.bot || a.ai) return;
  a.afkMisses = 0;
}
const shufflingNow = room => !!(room && room.shuffleUntil && Date.now() < room.shuffleUntil);
function armTurnTimer(room) {
  // тасовка между кругами: ход и его таймер начинаются только после неё
  if (shufflingNow(room)) {
    clearTurnTimer(room);
    if (!room.shuffleTimer) {
      room.shuffleTimer = setTimeout(() => {
        room.shuffleTimer = null; room.shuffleUntil = 0;
        if (rooms.has(room.code)) broadcast(room);
      }, Math.max(0, room.shuffleUntil - Date.now()));
      if (room.shuffleTimer.unref) room.shuffleTimer.unref();
    }
    return;
  }
  const actor = turnActor(room);
  room.turnLimitMs = turnLimitOf(room);
  if (!actor || !rooms.has(room.code)) { clearTurnTimer(room); return; }
  const key = [room.phase, actor.id, room.round, room.turnSeat,
    actor.hand.length, room.currentBet, room.stuk ? 'stuk' : ''].join(':');
  if (key === room.turnKey && room.turnTimer) return; // тот же ход — срок не сдвигаем
  clearTimeout(room.turnTimer);
  room.turnKey = key; room.turnActorId = actor.id;
  room.turnDeadline = Date.now() + room.turnLimitMs;
  room.turnTimer = setTimeout(() => {
    room.turnTimer = null;
    if (!rooms.has(room.code) || room.turnKey !== key) return;
    const a = turnActor(room);
    if (!a || a.id !== actor.id || !room.players.includes(a)) return;
    // Отключение WebSocket не отменяет ход: таймер продолжает идти,
    // иначе отключившийся игрок навсегда блокирует очередь за столом.
    room.turnKey = ''; room.turnDeadline = null; room.turnActorId = null;
    if (markAfkAuto(room, a)) {
      if (a.ws && a.ws.readyState === 1) {
        a.ws.send(JSON.stringify({ type: 'left', afk: true, text: AFK_TEXT,
          profile: publicProfile(a.profile, true) }));
      }
      log(room, `${a.nick} трижды не ответил вовремя — автоматически убран из-за стола.`, 'stuk');
      leavePlayer(room, a);
      broadcast(room);
      return;
    }
    if (room.phase === 'bet') {
      const minBet = minBetOf(room);
      log(room, `Время вышло: ${a.nick} не успел поставить — автоматическая минимальная ставка ${money(minBet)}.`, 'stuk');
      const err = placeBet(room, a, Math.min(minBet, room.bank, a.balance));
      if (err) { // поставить невозможно — ход пропускается, ставка не списывается
        log(room, `${a.nick} не может поставить (${err}) — ход пропущен.`);
        room.discard.push(...a.hand); a.hand = []; room.currentBet = 0;
        advance(room);
      }
    } else if (room.phase === 'playerDraw') {
      log(room, `Время вышло: ${a.nick} не успел — автоматически «Хватит».`, 'stuk');
      playerStand(room, a);
    } else if (room.phase === 'banker') {
      const t = handTotal(a.hand);
      if (a.hand.length < 2 || t === 15) { // с двух карт встать можно на любой сумме, кроме Петли 15
        log(room, `Время вышло: Банкир ${a.nick} обязан брать — карта сама.`, 'stuk');
        bankerHit(room);
      } else {
        log(room, `Время вышло: Банкир ${a.nick} не успел — автоматически «Хватит».`, 'stuk');
        // «Казна» 17 вскрывает сама bankerStand: отдельный showdown здесь
        // не нужен и раньше был мёртвой веткой (функция возвращает null)
        bankerStand(room);
      }
    }
    broadcast(room);
  }, room.turnLimitMs);
  if (room.turnTimer.unref) room.turnTimer.unref();
}
function broadcast(room) {
  armTurnTimer(room);
  for (const p of room.players) syncProfile(p);
  for (const p of room.players) {
    if (p.ws && p.ws.readyState === 1) p.ws.send(JSON.stringify(stateFor(room, p)));
  }
  maybeBotAct(room);
}
/* сторожевой круг: раз в секунду оживляем зависшие переходы —
   ход бота без таймера, Банкир-бот без таймера, результат без таймера,
   истёкший лимит хода без срабатывания. Игра не стоит никогда. */
setInterval(() => {
  const now = Date.now();
  try { cleanupStaleSeats(now); } catch (e) { console.error('stale seats', e); }
  for (const room of rooms.values()) {
    try {
      if (room.phase === 'darkReveal' && room.darkHand &&
          now - (room.darkRevealAt || 0) > 4000) {
        // раскрытие тёмной не висит: Банкир не нажал «Смотри» (или таймер
        // бота потерялся) — открываем сами, итог руки показывается всегда
        const b = bankerOf(room);
        if (b && !room.darkRevealRequested) requestDarkLook(room, b);
        else if (room.darkRevealRequested) {
          room.darkRevealRequested = false;
          const tag = room.darkRevealTag || null; room.darkRevealTag = null;
          resolveDarkHand(room, tag);
        }
        broadcast(room); continue;
      }
      const resultMaxWait = (room.lastShowdown && room.lastShowdown.primaz && room.lastShowdown.primaz.length)
        ? 5000 : (room.lastShowdown && room.lastShowdown.darkBet) ? 4800 : 4600;
      if (room.phase === 'result' && (!room.resultTimer || now - (room.resultTimerAt || 0) > resultMaxWait)) {
        if (room.resultTimer) { clearTimeout(room.resultTimer); room.resultTimer = null; }
        try {
          advance(room);
        } catch (err) {
          console.error('advance error:', err);
          room.stukPending = false;
          newRound(room);
        }
        broadcast(room);
        continue;
      }
      // Последняя рука могла оставить turnSeat за пределами списка соперников
      // (например, после выхода игрока или восстановления после ошибки).
      // Такой стол не имеет turnActor и не попадёт в обычный watchdog ходов.
      if (room.phase === 'bet' && room.turnSeat >= opponentsOf(room).length) {
        log(room, 'Сторож завершает зависший переход после последней руки.', 'stuk');
        room.phase = 'result';
        room.resultTimer = null;
        room.resultTimerAt = 0;
        advance(room);
        broadcast(room);
        continue;
      }
      if (shufflingNow(room)) continue; // ход начнётся после тасовки
      const actor = turnActor(room);
      // Защита перехода: если активный ход уже назначен, но broadcast/таймер
      // потерялся при смене фазы (в том числе сразу после объявления «Стука»),
      // не ждём несуществующий deadline — немедленно восстанавливаем ход и UI.
      if (actor && !room.turnTimer && !room.turnDeadline) {
        room.turnKey = '';
        log(room, `Сторож восстановил ход: ${actor.nick} — ${room.phase}.`, 'stuk');
        broadcast(room);
        continue;
      }
      if (actor && room.turnDeadline && now > room.turnDeadline + 1500 && !room.turnTimer) {
        room.turnKey = ''; armTurnTimer(room);
        // срок уже вышел: ужимаем ожидание до мгновения
        if (room.turnTimer) {
          clearTimeout(room.turnTimer);
          room.turnDeadline = now + 50;
          const key = room.turnKey;
          room.turnTimer = setTimeout(() => {
            room.turnTimer = null;
            if (room.turnKey !== key) return;
            room.turnKey = ''; room.turnDeadline = null; room.turnActorId = null;
            const a = turnActor(room);
            if (!a || a.id !== actor.id) return;
            if (room.phase === 'bet') {
              const err = placeBet(room, a, Math.min(minBetOf(room), room.bank, a.balance));
              if (err) { room.discard.push(...a.hand); a.hand = []; room.currentBet = 0; advance(room); }
            } else if (room.phase === 'playerDraw') playerStand(room, a);
            else if (room.phase === 'banker') {
              const t = handTotal(a.hand);
              if (a.hand.length < 2 || t === 15) bankerHit(room);
              else bankerStand(room); // «Казна» 17 вскрывает сама
            }
            broadcast(room);
          }, 50);
          if (room.turnTimer.unref) room.turnTimer.unref();
        }
        continue;
      }
      if ((room.phase === 'bet' || room.phase === 'playerDraw')) {
        const cur = currentOpponent(room);
        if (cur && cur.bot && !room.botTimer) maybeBotAct(room);
        else if (cur && cur.bot && now - (room.botTimerAt || 0) > 4000) maybeBotAct(room);
      }
      if (room.phase === 'banker') {
        const b = bankerOf(room);
        if (b && (b.bot || b.ai) && (!room.aiTimer || now - (room.aiTimerAt || 0) > 3000)) scheduleAi(room); // добор Банкира не висит без движения
      }
    } catch (e) { console.error('watchdog', e); }
  }
}, 1000).unref();
function sendError(ws, text, code) {
  if (ws && ws.readyState === 1)
    ws.send(JSON.stringify(code ? { type: 'error', text, code } : { type: 'error', text }));
}

/* Единый голосовой канал стола: сервер ретранслирует WebRTC-сигналинг
   только всем живым игрокам; аудио напрямую между клиентами, не хранится. */
const VOICE_KINDS = new Set(['offer', 'answer', 'ice', 'talkStart', 'talkStop']);
function voiceEligible(p) {
  return !!(p && !p.bot && !p.ai && !p.waiting);
}
function voiceRecipients(room, me, to) {
  if (!room || !voiceEligible(me) || !room.players.includes(me) || to !== 'table') return null;
  return room.players.filter(p => p.id !== me.id && voiceEligible(p) &&
    p.ws && p.ws.readyState === 1);
}

/* ---------- игровой поток ---------- */
/* Технический резерв паспорта: колода закончилась посреди круга/дуэли
   (при 6 игроках почти не случается) — отбой автоматически перетасовывается
   в новую колоду. Карты на руках в отбой не попадают и не дублируются.
   null — только если пусты и колода, и отбой (все карты на руках);
   вызывающие места обязаны не класть null в руку и не падать. */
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
  if (!applyPendingBotRemovals(room)) return;
  const tournament = !!(room.tournament.minutes || room.tournament.testSec);
  for (const p of room.players) {
    p.afkStreak = 0; p.afkAutoRound = -1; p.afkManualRound = -1;
    p.tournament = tournament;
    // турнир — равные стартовые балансы; обычный стол — профиль Telegram
    // сохраняет свой постоянный баланс, гостям выдаётся стартовый
    if (tournament || !p.profile) p.balance = startBalanceOf(room);
    statEntry(room, p);
  }
  room.round = 0; resetBankerRound(room, bankerOf(room)); room.roundDuels = []; room.lastRoundBoard = null;
  room.tournament.finished = false; room.tournament.timeUp = false;
  room.tournament.winnerNick = null; room.tournament.standings = null;
  const durMs = room.tournament.testSec ? room.tournament.testSec * 1000
    : room.tournament.minutes ? room.tournament.minutes * 60 * 1000 : 0;
  room.tournament.endsAt = durMs ? Date.now() + durMs : null;
  if (durMs) log(room, `Турнир вечера: ${room.tournament.minutes ? room.tournament.minutes + ' минут' : 'короткий тест'}, стартовые балансы равны — ${money(startBalanceOf(room))}.`, 'stuk');
  if (room.bankerMode === 'ace' && !bankerOf(room)) return aceCeremony(room);
  newCycle(room, true);
}

/* Первый Банкир — по тузу буби: открытая сдача по одной по часовой стрелке,
   кому выпал Т♦, тот Банкир и делает выход. Только на старте стола. */
function aceCeremony(room) {
  room.phase = 'ace';
  room.aceDeal = []; room.aceWinner = null; room.aceFast = false;
  room.deck = shuffled(freshDeck());
  room.discard = [];
  for (const p of room.players) p.hand = [];
  log(room, 'Сдача на Банкира: карты в открытую по кругу — кому выпадет туз буби, тот и Банкир.', 'ace');
  broadcast(room);
  const participants = room.players.slice(); // севшие во время церемонии — наблюдатели, в сдаче не участвуют
  room.aceParticipants = participants;
  // старт сдачи — случайное место: иначе при 5–6 игроках первые места
  // получали туз чаще (32 карты не делятся на число мест нацело)
  let seat = crypto.randomInt(participants.length);
  log(room, `Сдачу начинает ${participants[seat].nick}.`, 'ace');
  const step = () => {
    const alive = participants.filter(x => room.players.includes(x));
    if (alive.length < 2) { // участники разошлись посреди церемонии
      const remaining = room.players.filter(p => !p.ai);
      if (alive.length === 1 && remaining.length >= 2) {
        // остался один участник и наблюдатели: он Банкир, наблюдатели
        // вступают с первого круга (waiting снимает newRound)
        alive[0].role = 'banker'; alive[0].waiting = false;
        room.aceDeal = []; newCycle(room, true);
      } else if (remaining.length >= 2) {
        // участников не осталось, только наблюдатели: церемония заново
        // с ними, иначе стол завис бы в фазе ace без таймера
        for (const p of remaining) { p.waiting = false; p.role = 'opponent'; }
        log(room, 'Участники сдачи разошлись — сдача на Банкира заново для оставшихся.', 'ace');
        aceCeremony(room);
        return;
      } else {
        // один или никого: играть не с кем, стол ждёт в лобби
        // (waiting и роли сбрасывает toLobby)
        toLobby(room);
      }
      broadcast(room);
      return;
    }
    let p = participants[seat % participants.length];
    while (!room.players.includes(p)) { seat += 1; p = participants[seat % participants.length]; }
    const c = room.deck.shift();
    room.aceDeal.push({ nick: p.nick, card: c, isAce: c.r === 'Т' && c.s === '♦' });
    if (c.r === 'Т' && c.s === '♦') {
      room.aceWinner = p.nick;
      p.role = 'banker';
      for (const x of participants) if (x.id !== p.id) x.role = 'opponent';
      log(room, `Туз буби у ${p.nick} — он Банкир и делает выход ${money(exitOf(room))}.`, 'ace');
      broadcast(room);
      room.aceTimer = setTimeout(() => { room.aceDeal = []; newCycle(room, true); broadcast(room); },
        BOT_DELAY !== null ? BOT_DELAY * 2 : room.aceFast ? 800 : 1400);
      return;
    }
    seat += 1;
    broadcast(room);
    // Динамичный нарастающий ритм раскидки: первые карты читаются, затем темп разгоняется
    const n = room.aceDeal.length;
    const delay = room.aceFast ? 30 : n < 4 ? 260 : n < 9 ? 160 : n < 16 ? 95 : 55;
    room.aceTimer = setTimeout(step, BOT_DELAY !== null ? BOT_DELAY : delay);
  };
  room.aceStep = step;
  room.aceTimer = setTimeout(step, BOT_DELAY !== null ? BOT_DELAY : 550);
}

/* Ротация Банкира: первый — по тузу буби, дальше каждый закрытый цикл
   право банковать переходит следующему по часовой стрелке по кругу через
   всех участников (живые и боты, включая наблюдателей, вступивших к новому
   циклу). Порядок мест — порядок room.players, он же порядок хода.
   В явных режимах «Я — Банкир» / «ИИ-Банкир» Банкир задан режимом — без ротации. */
function rotateBanker(room) {
  if (room.skipRotateOnce) { room.skipRotateOnce = false; return; }
  if (room.bankerMode !== 'ace' || room.players.length < 2) return;
  const bi = room.players.findIndex(p => p.role === 'banker');
  if (bi < 0) return;
  const prev = room.players[bi];
  let next = null;
  for (let i = 1; i <= room.players.length; i++) {
    const cand = room.players[(bi + i) % room.players.length];
    if (cand && !cand.ai) { next = cand; break; }
  }
  if (!next || next.id === prev.id) return;
  prev.role = 'opponent'; prev.waiting = false;
  next.role = 'banker'; next.waiting = false;
  log(room, `Право банковать переходит по часовой стрелке: ${prev.nick} → ${next.nick}.`, 'stuk');
}

function resetBankerCycleNet(room, banker) {
  room.bankerCycleId = banker.id;
  room.bankerCycleNet = {};
}

function bankerCycleNetFor(room, me, banker) {
  return me && banker && me.id === banker.id
    ? { ...(room.bankerCycleNet || {}) } : null;
}

function recordBankerCycleNet(room, banker, stakes, result) {
  if (room.bankerCycleId !== banker.id) resetBankerCycleNet(room, banker);
  const direction = result === 'opp' ? 1 : -1;
  for (const { p, amount } of stakes) {
    room.bankerCycleNet[p.id] = (room.bankerCycleNet[p.id] || 0) + direction * amount;
  }
}

function newCycle(room, first, keepBanker) {
  // закрытие цикла (банк опустел / «Стук» разобран или отбит) — Банкир меняется;
  // keepBanker — Банкир уже назначен (уход прежнего Банкира из-за стола)
  if (!first && !keepBanker) rotateBanker(room);
  const banker = bankerOf(room);
  if (!banker || !canAfford(banker, exitOf(room))) {
    room.bank = 0;
    room.bankRescueOwn = 0; room.bankRescueOther = 0;
    room.phase = 'lobby';
    log(room, banker
      ? `Банкир ${banker.nick} не может внести выход ${money(exitOf(room))}. Цикл не начат — подъёмных нет.`
      : 'Нет Банкира, способного внести выход. Стол ждёт нового Банкира.', 'stuk');
    return false;
  }
  resetBankerCycleNet(room, banker);
  resetBankerRound(room, banker); // новый цикл/Банкир — его круги с первого
  banker.balance -= exitOf(room);
  room.bank = exitOf(room);
  // выход подъёмными помечен в банке: выигрыш соперника из него — не рейтинговый
  room.bankRescueOwn = Math.min(rescueDebtOf(banker), exitOf(room));
  room.bankRescueOther = 0;
  room.stats.biggestBank = Math.max(room.stats.biggestBank, room.bank);
  room.stuk = false; room.stukPending = false;
  log(room, (first ? 'Игра началась. ' : 'Новый цикл. ') +
    `Банкир ${banker.nick} вышел на ${money(exitOf(room))}. Банк: ${money(room.bank)}. «Стук» — на ${money(stukOf(room))}. Ставка — вплоть до всего банка.`);
  newRound(room);
}

function endRoundWithoutEligibleOpponents(room) {
  // Выход уже списан в newCycle. Если ни один соперник не может сделать
  // минимальную ставку, нельзя оставлять этот банк запертым в лобби.
  // В обычной игре возвращаем весь остаток действующему Банкиру;
  // в турнире штатно завершаем турнир (finishTournament сам рассчитывает банк).
  if (room.tournament && (room.tournament.minutes || room.tournament.testSec))
    return finishTournament(room), false;
  const banker = bankerOf(room);
  if (banker && room.bank > 0) {
    const returned = room.bank;
    bankerTakesBank(room, banker);
    log(room, `Нет соперников с минимальной ставкой. Банк ${money(returned)} возвращён Банкиру ${banker.nick}.`, 'stuk');
  }
  toLobby(room);
  return false;
}

function newRound(room) {
  if (!applyPendingBotRemovals(room)) return;
  // Гарантированный сброс зависших таймеров перед раздачей нового круга (особенно на Стуке)
  clearTurnTimer(room);
  clearPrimazTimers(room);
  room.primaz = null;
  room.darkHand = null;
  room.darkRevealRequested = false;
  if (room.botTimer) { clearTimeout(room.botTimer); room.botTimer = null; }
  if (room.aiTimer) { clearTimeout(room.aiTimer); room.aiTimer = null; }
  // Подтверждённая пересадка выполняется только сейчас — после завершения
  // предыдущего круга, до раздачи новых карт. Текущую раздачу не трогаем.
  if (room.seatSwapPending) {
    const pending = room.seatSwapPending;
    const a = room.players.findIndex(p => p.id === pending.fromId);
    const b = room.players.findIndex(p => p.id === pending.toId);
    if (a >= 0 && b >= 0) {
      [room.players[a], room.players[b]] = [room.players[b], room.players[a]];
      log(room, `${pending.fromNick} и ${pending.toNick} поменялись местами — следующий круг начинается на новых местах.`, 'shout');
    } else {
      log(room, 'Обмен местами отменён: один из игроков покинул стол.');
    }
    room.seatSwapPending = null;
  }
  // В круг входят только игроки, у которых хватает баланса на минимум.
  // Недостаток средств означает пропуск круга, а не бесплатные подъёмные.
  for (const p of room.players) {
    if (p.role === 'banker') continue;
    if (!canAfford(p, minBetOf(room))) {
      if (!p.waiting || p.waitingReason !== 'insufficientFunds')
        log(room, `${p.nick} пропускает круг: на балансе меньше минимальной ставки ${money(minBetOf(room))}.`);
      p.waiting = true;
      p.waitingReason = 'insufficientFunds';
    } else if (p.waiting) {
      p.waiting = false;
      p.waitingReason = null;
      p.role = 'opponent';
      log(room, `${p.nick} возвращается в игру: средств на минимальную ставку хватает.`);
    }
  }
  revealFair(room); // прошлый круг раскрываем: seed и порядок колоды — в проверку
  room.round += 1;
  { const bp0 = bankerOf(room);
    if (!bp0 || room.bankerRoundBankerId !== bp0.id) resetBankerRound(room, bp0);
    room.bankerRound += 1; }
  // тестовая колода: плоский массив — только первый круг; массив массивов —
  // колода на каждый круг (нужно детерминированно дойти до «Стука»)
  const testDeckRound = room.testDeck
    ? (Array.isArray(room.testDeck[0]) ? room.testDeck[room.round - 1]
      : (room.round === 1 ? room.testDeck : null)) : null;
  if (testDeckRound) {
    room.deck = testDeckRound.map(r => { const f = RANKS.find(x => x[0] === r); return { r, s: '♠', v: f[1] }; });
    const seed = 'test-seed-' + room.round;
    room.fair = { round: room.round, seed, deck: deckCode(room.deck), hash: fairHash(seed, room.deck) };
  } else {
    const seed = crypto.randomBytes(16).toString('hex');
    room.deck = seededShuffle(freshDeck(), seed);
    room.fair = { round: room.round, seed, deck: deckCode(room.deck), hash: fairHash(seed, room.deck) };
  }
  log(room, `Колода круга ${bankerRoundOf(room)} запечатана: хэш ${room.fair.hash.slice(0, 12)}… (проверка после круга).`, 'fair');
  room.discard = [];
  room.lastShowdown = null;
  room.roundDuels = [];
  room.shout = null;
  for (const p of room.players) p.hand = [];
  // по одной закрытой карте: Банкир, затем соперники по часовой стрелке
  { const c = drawCard(room); if (c) bankerOf(room).hand.push(c); }
  for (const p of opponentsOf(room)) { const c = drawCard(room); if (c) p.hand.push(c); }
  // «Банкир недели»: круг засчитан тому, кто держит банк в этом круге
  { const bp = bankerOf(room);
    if (bp && bp.profile) {
      const prof = normalizeProfile(bp.profile), st = prof.stats;
      const wk = weekKeyOf();
      if (!st.weekly || st.weekly.key !== wk)
        st.weekly = { key: wk, net: 0, duels: 0, wins: 0, bankerRounds: 0 };
      st.weekly.bankerRounds = (st.weekly.bankerRounds || 0) + 1;
      st.bankerRounds = (st.bankerRounds || 0) + 1;
      saveProfiles(prof);
    } }
  room.turnSeat = 0;
  room.currentBet = 0;
  room.phase = 'bet';
  // тасовка между кругами (на «Стуке» дольше): панель ставок неактивна,
  // таймер хода не идёт — ход первого игрока начнётся после тасовки
  clearTimeout(room.shuffleTimer); room.shuffleTimer = null;
  room.shuffleUntil = Date.now() + pace(room.stuk ? 3400 : 2200);
  const cur = currentOpponent(room);
  if (!cur) return endRoundWithoutEligibleOpponents(room);
  log(room, (room.stuk ? '«Стук»! Решающий круг за весь банк. ' : `Новый круг — ${bankerRoundOf(room)}. `) +
    `Банк: ${money(room.bank)}. Ход: ${cur.nick} (1-я рука) — смотрит свою карту и ставит.`);
}

/* Очки ранга за «Стук»: пропорциональны честному размеру банка.
   kind 'opp' — соперник раздербанил часть банка победой на «Стуке»
   (ratedAmount — честная часть выигрыша); kind 'banker' — Банкир устоял
   до последней руки и забрал банк (ratedAmount — честная часть банка
   без подъёмных). Полный банк «Стука» = 30 очк. */
function awardStukRankPoints(room, player, ratedAmount, kind) {
  if (!player || !(ratedAmount > 0)) return 0;
  const pts = Math.round(ratedAmount / rankUnitOf(room));
  if (!(pts > 0)) return 0;
  const e = statEntry(room, player);
  e.leaguePoints = (e.leaguePoints || 0) + pts;
  if (kind === 'banker') e.stukHolds = (e.stukHolds || 0) + 1;
  if (player.profile) {
    const st = normalizeProfile(player.profile).stats;
    st.leaguePoints = (st.leaguePoints || 0) + pts;
    if (kind === 'banker') {
      st.stukHolds = (st.stukHolds || 0) + 1;
      st.ratedStukHolds = (st.ratedStukHolds || 0) + 1;
    }
    refreshAchievements(player.profile);
    player.profile.updatedAt = Date.now();
    saveProfiles(player.profile);
  }
  log(room, kind === 'banker'
    ? `🏆 Банкир ${player.nick} довёз банк «Стука» ${money(ratedAmount)} — +${pts} очк. ранга (ранг: ${(isOwnerPlayer(player) ? OWNER_RANK : player.profile ? rankOfProfile(player.profile) : leagueRank(Math.max(e.leaguePoints || 0, e.honoraryPoints || 0)))}).`
    : `🏆 ${player.nick} раздербанил на «Стуке» ${money(ratedAmount)} из банка — +${pts} очк. ранга (ранг: ${(isOwnerPlayer(player) ? OWNER_RANK : player.profile ? rankOfProfile(player.profile) : leagueRank(Math.max(e.leaguePoints || 0, e.honoraryPoints || 0)))}).`,
    'stuk');
  return pts;
}

/* Табло отбоя: дуэли круга копятся внутри сервера и публикуются всем
   только после завершения круга — во время круга карты отыгравшего
   по-прежнему видит только Банкир и сам соперник. */
function finalizeRoundBoard(room) {
  if (!room.roundDuels || !room.roundDuels.length) return;
  const seen = new Set();
  const discardCards = [];
  const addCard = c => {
    if (!c || seen.has(c)) return;
    seen.add(c); discardCards.push({ r: c.r, s: c.s, v: c.v });
  };
  for (const e of room.roundDuels) {
    (e.oppHand || []).forEach(addCard);
    (e.bankerHand || []).forEach(addCard);
  }
  (room.discard || []).forEach(addCard);
  for (const p of room.players) (p.hand || []).forEach(addCard);
  room.lastRoundBoard = {
    round: room.round,
    bankerRound: bankerRoundOf(room),
    stuk: !!room.stuk,
    entries: room.roundDuels.map(e => ({ ...e,
      oppHand: (e.oppHand || []).map(c => ({ r: c.r, s: c.s, v: c.v })),
      bankerHand: (e.bankerHand || []).map(c => ({ r: c.r, s: c.s, v: c.v })),
      primaz: (e.primaz || []).map(c => ({ ...c })) })),
    discardCards,
  };
  room.roundDuels = [];
}

function settleDuel(room, opp, result, reason, tag) {
  // result: 'opp' | 'banker'; tag — особый исход: '21'|'golden'|'beton'|'banker21'|'kazna'|'bustOpp'|'bustBanker'
  clearTurnTimer(room); // дуэль окончена: полоса хода на результате не тикает
  const banker = bankerOf(room);
  // ставки дуэли: рука + примаз к ней на «Стуке» (если был). Выигрыш и
  // проигрыш делятся пропорционально вкладам: каждый получает/теряет
  // ровно свой вклад 1 к 1.
  const primazStakes = (room.primaz && room.primaz.oppId === opp.id)
    ? room.primaz.contributions
        .map(c => ({ p: c.player || room.players.find(x => x.id === c.id), amount: c.amount }))
        .filter(x => x.p && x.amount > 0)
    : [];
  const stakes = [{ p: opp, amount: room.currentBet, hand: true }, ...primazStakes];
  const bet = stakes.reduce((a, x) => a + x.amount, 0);
  recordBankerCycleNet(room, banker, stakes, result);
  const primazTotal = bet - room.currentBet;
  clearPrimazTimers(room); room.primaz = null;
  const wasDarkBet = !!room.darkRevealResult;
  room.darkRevealResult = false;
  const oppTotal = handTotal(opp.hand);
  const bankerTotal = handTotal(banker.hand);
  // короткий заголовок итога: не обрезается на узких экранах,
  // подробности (банк, «Стук») клиент показывает второй строкой
  const score = `${oppTotal}:${bankerTotal}`;
  let headline;
  if (result === 'opp') {
    const win = `${opp.nick} +${money(bet)}`;
    headline = tag === 'golden' ? `Золотая пара! ${win}`
      : tag === '21' ? `21! ${win}`
      : tag === 'bustBanker' ? `Перебор Банкира · ${win}`
      : tag === 'kazna' ? `Казна 17 · ${win}`
      : `${win} (${score})`;
  } else {
    headline = tag === 'golden' ? `Золотая пара Банкира · +${money(bet)}`
      : tag === 'beton' ? `Бетон 20 · Банкир +${money(bet)}`
      : tag === 'banker21' ? `21 у Банкира · +${money(bet)}`
      : tag === 'bustOpp' ? `Перебор (${oppTotal}) · Банкир +${money(bet)}`
      : tag === 'kazna' ? `Казна 17 · Банкир +${money(bet)}`
      : `Банкир ${banker.nick} +${money(bet)} (${bankerTotal}:${oppTotal})`;
  }
  // выкрик по комбинации: сначала победитель, иначе перебор на тузе у проигравшего
  const winShout = result === 'opp' ? shoutFor(opp.hand, 'opp', tag) : shoutFor(banker.hand, 'banker', tag);
  const loseShout = result === 'opp' ? shoutFor(banker.hand, 'banker', tag) : shoutFor(opp.hand, 'opp', tag);
  if (winShout) shout(room, result === 'opp' ? opp : banker, winShout,
    [opp.id, banker.id, ...primazStakes.map(x => x.p.id)]);
  else if (loseShout) shout(room, result === 'opp' ? banker : opp, loseShout,
    [opp.id, banker.id, ...primazStakes.map(x => x.p.id)]);
  if (tag === 'golden') botReact(room, 'golden', result === 'opp' ? opp : banker);
  // Правило владельца: карта Банкира не меняется, пока он её не отыграл.
  // Соперник перебрал / получил 21 / золотое очко без игры Банкира —
  // Банкир продолжает против следующей руки с той же первой картой,
  // и она не вскрывается в результате (иначе следующий соперник её знает).
  // «Бетон»/21/золотое/«Казна»/перебор Банкира и вскрытие — рука отыгрывалась.
  const bankerCardKept = banker.hand.length === 1 &&
    (tag === 'bustOpp' || tag === '21' || (tag === 'golden' && result === 'opp'));
  room.lastShowdown = {
    oppId: opp.id, bankerId: banker.id,
    oppNick: opp.nick, oppHand: opp.hand, oppTotal,
    bankerNick: banker.nick,
    bankerHand: bankerCardKept ? (room.stuk ? [banker.hand[0]] : [null]) : banker.hand,
    bankerTotal: bankerCardKept ? null : bankerTotal,
    bankerCardKept,
    result, reason, bet, headline, tag: tag || null,
    darkBet: wasDarkBet,
    oppBet: room.currentBet,
    primaz: primazStakes.map(x => ({ id: x.p.id, nick: x.p.nick, amount: x.amount })),
  };
  if (!room.roundDuels) room.roundDuels = [];
  room.roundDuels.push({
    oppId: opp.id, bankerId: banker.id,
    oppNick: opp.nick, bankerNick: banker.nick,
    winnerNick: result === 'opp' ? opp.nick : banker.nick,
    loserNick: result === 'opp' ? banker.nick : opp.nick,
    result, tag: tag || null, headline,
    oppHand: opp.hand.slice(),
    bankerHand: bankerCardKept ? [] : banker.hand.slice(),
    oppTotal, bankerTotal: bankerCardKept ? null : bankerTotal,
    bankerCardKept,
    bet, oppBet: room.currentBet,
    primaz: primazStakes.map(x => ({ id: x.p.id, nick: x.p.nick, amount: x.amount })),
  });
  const bankBefore = room.bank;
  // рейтинговая часть каждой ставки: подъёмная часть вклада и подъёмная
  // часть выигрыша из банка рейтинг не создают ни одной из сторон
  const bankTaint = (room.bankRescueOwn || 0) + (room.bankRescueOther || 0);
  const taintShareTotal = bankBefore > 0 && bankTaint > 0
    ? Math.min(bet, Math.round(bet * bankTaint / bankBefore / minBetOf(room)) * minBetOf(room)) : 0;
  let taintLeft = taintShareTotal;
  stakes.forEach((x, i) => {
    x.rescue = Math.min(rescueDebtOf(x.p), x.amount);
    x.taint = i === stakes.length - 1 ? taintLeft
      : Math.min(taintLeft, Math.round(taintShareTotal * x.amount / Math.max(1, bet) / minBetOf(room)) * minBetOf(room));
    taintLeft -= x.taint;
    x.rated = Math.max(0, x.amount - Math.max(x.rescue, x.taint));
  });
  const ratedBet = stakes.reduce((a, x) => a + x.rated, 0);
  let taintPaid = 0;
  if (result === 'opp') {
    taintPaid = taintShareTotal;
    const ownPaid = bankTaint > 0
      ? Math.min(room.bankRescueOwn || 0,
          Math.round(taintPaid * (room.bankRescueOwn || 0) / bankTaint / minBetOf(room)) * minBetOf(room)) : 0;
    room.bankRescueOwn = (room.bankRescueOwn || 0) - ownPaid;
    room.bankRescueOther = Math.max(0, (room.bankRescueOther || 0) - (taintPaid - ownPaid));
    if (ownPaid > 0) repayRescueDebt(banker, ownPaid); // подъёмный выход Банкира ушёл соперникам
    for (const x of stakes) if (x.taint > 0) addRescueDebt(x.p, x.taint);
  } else {
    const rescueSum = stakes.reduce((a, x) => a + x.rescue, 0);
    if (rescueSum > 0) room.bankRescueOther = (room.bankRescueOther || 0) + rescueSum;
  }
  for (const x of stakes) if (x.rescue > 0) repayRescueDebt(x.p, x.rescue);
  if (primazStakes.length) {
    for (const x of stakes) {
      applyTableStat(room, x.p, result === 'opp', x.amount, x.rated, banker);
      applyProfileDuel(room, x.p, result === 'opp', 'opponent', banker, banker,
        x.amount, x.rated, tag, oppTotal, bankerTotal, bankBefore);
    }
    applyTableStat(room, banker, result === 'banker', bet, ratedBet, banker);
    applyProfileDuel(room, banker, result === 'banker', 'banker', opp, banker,
      bet, ratedBet, tag, bankerTotal, oppTotal, bankBefore);
    saveProfiles(banker.profile, ...stakes.map(x => x.p.profile));
    room.stats.biggestBank = Math.max(room.stats.biggestBank, room.bank);
  } else {
    statDuel(room, result === 'opp' ? opp : banker, result === 'opp' ? banker : opp, bet, ratedBet);
    recordProfileDuel(room, opp, banker, result, bet, tag, oppTotal, bankerTotal, bankBefore, ratedBet);
  }
  // ранг за «Стук»: каждый вкладчик раздербанил честную часть банка —
  // очки пропорционально его вкладу; Банкир получит свои, только если
  // устоит до последней руки и заберёт оставшийся банк (см. advance).
  if (room.stuk && result === 'opp')
    for (const x of stakes) awardStukRankPoints(room, x.p, x.rated, 'opp');
  const winEntry = statEntry(room, result === 'opp' ? opp : banker);
  const winHand = result === 'opp' ? opp.hand : banker.hand;
  if (isGolden(winHand)) winEntry.bestCombo = 'Золотая пара (два туза)';
  else if (handTotal(winHand) === 21 && !winEntry.bestCombo) winEntry.bestCombo = '21: ' + handStr(winHand);
  if (result === 'opp') {
    room.bank -= bet;
    for (const x of stakes) payTo(x.p, x.amount * 2); // вклад назад + выплата 1 к 1
    log(room, `${opp.nick} выигрывает ${money(bet)} из банка` +
      (primazTotal > 0 ? ` (рука ${money(room.currentBet)} + примаз ${money(primazTotal)} — каждый забрал свой вклад с выигрышем)` : '') +
      `. ${reason} Банк: ${money(room.bank)}.`, 'win', [opp.id, banker.id, ...primazStakes.map(x => x.p.id)]);
  } else {
    room.bank += bet;
    log(room, `${opp.nick} проигрывает ставку ${money(bet)} в банк` +
      (primazTotal > 0 ? ` (рука ${money(room.currentBet)} + примаз ${money(primazTotal)} — вклады примазавшихся ушли в банк)` : '') +
      `. ${reason} Банк: ${money(room.bank)}.`, 'lose', [opp.id, banker.id, ...primazStakes.map(x => x.p.id)]);
  }
  if (!winShout && !loseShout) {
    // фраза бота на выигрыш/проигрыш — не чаще раза в дуэль и с вероятностью
    const winner = result === 'opp' ? opp : banker;
    const loser = result === 'opp' ? banker : opp;
    const bust = tag === 'bustOpp' || tag === 'bustBanker';
    // равенство очков — победа Банкира: у бота-Банкира своя спокойная
    // реплика про ничью, а не обычная фраза атаки
    const isTie = result === 'banker' && oppTotal === bankerTotal;
    if (!(bust && botPhrase(room, loser, 'bust', 0.55)) &&
        !(isTie && botPhrase(room, winner, 'tieWin', 0.75)) &&
        !botPhrase(room, winner, 'win', 0.5)) botPhrase(room, loser, 'lose', 0.4);
  }
  room.stats.biggestBank = Math.max(room.stats.biggestBank, room.bank);
  for (const x of stakes) if (isSeated(x.p)) syncProfile(x.p); // ушедшим выплату уже сделал payTo
  syncProfile(banker);
  /* задания: прогресс только по реальному исходу дуэли, считает сервер */
  const taskPlayers = [...new Map([...stakes.map(x => x.p), banker]
    .filter(x => x && x.profile && !x.bot && !x.ai)
    .map(x => [String(x.profile.tgId), x])).values()];
  for (const x of taskPlayers) {
    recordTaskProgress(x.profile, 'hands10');
    payReferralIfFirstHand(x.profile);
  }
  if (oppTotal === 21 || (tag === 'golden' && result === 'opp'))
    recordTaskProgress(opp.profile, 'got21');
  if (bankerTotal === 21 || (tag === 'golden' && result === 'banker'))
    recordTaskProgress(banker.profile, 'got21');
  if (room.stuk && result === 'opp')
    for (const x of stakes) recordTaskProgress(x.p.profile, 'stukWin');
  const creatorP = room.players.find(x => x.id === room.creatorId);
  if (creatorP && creatorP.profile &&
      taskPlayers.some(x => x.id !== creatorP.id))
    recordTaskProgress(creatorP.profile, 'inviteTable');
  room.discard.push(...opp.hand);
  opp.hand = [];
  if (bankerCardKept) {
    log(room, 'Карта Банкира не отыгрывалась — он продолжает с ней против следующей руки.');
  } else {
    room.discard.push(...banker.hand);
    banker.hand = [];
  }
  room.currentBet = 0;
  // пауза с крупным результатом: карты вскрыты, ход следующему — только после неё
  room.phase = 'result';
  clearTimeout(room.resultTimer);
  room.resultTimerAt = Date.now();
  room.resultTimer = setTimeout(() => {
    room.resultTimer = null;
    try {
      advance(room);
    } catch (err) {
      console.error('Ошибка в advance после settleDuel:', err);
      // Не переводим незавершённый результат в bet: при последней руке
      // currentOpponent уже отсутствует, и стол остаётся без активного хода.
      // Оставляем фазу result — сторож повторит переход и не потеряет круг.
      room.phase = 'result';
      room.resultTimer = null;
      room.resultTimerAt = Date.now() - 12000;
      clearTurnTimer(room);
      room.turnKey = '';
      room.turnDeadline = null;
      room.turnActorId = null;
    }
    broadcast(room);
  }, pace(primazStakes.length ? 3500 : wasDarkBet ? 3400 : 3200));
}

function advance(room) {
  if (!room || room.phase === 'finished' || room.phase === 'lobby') return;
  if (room.resultTimer) { clearTimeout(room.resultTimer); room.resultTimer = null; }
  room.resultTimerAt = 0;
  if (room.botTimer) { clearTimeout(room.botTimer); room.botTimer = null; }
  if (room.aiTimer) { clearTimeout(room.aiTimer); room.aiTimer = null; }
  clearTurnTimer(room);
  room.flexId = null;

  if (room.tournament && room.tournament.timeUp) {
    finalizeRoundBoard(room);
    return finishTournament(room);
  }

  if (room.bank <= 0) {
    room.bankRescueOwn = 0; room.bankRescueOther = 0;
    room.stats.cycles += 1;
    const unplayed = opponentsOf(room).slice(room.turnSeat + 1).filter(p => p.hand.length);
    log(room, unplayed.length
      ? `Банк опустел посреди круга — цикл закрыт. Неотработанные карты (${unplayed.map(p => p.nick).join(', ')}) уходят в отбой, сдаём заново новому Банкиру.`
      : 'Банк опустел — цикл закрыт.');
    cycleSummary(room, 'Цикл закрыт.');
    finalizeRoundBoard(room);
    if (room.tournament && room.tournament.timeUp) return finishTournament(room);
    return newCycle(room, false);
  }

  if (!room.stuk && room.bank >= stukOf(room)) room.stukPending = true;

  room.turnSeat += 1;
  const activeOpps = opponentsOf(room);
  if (room.turnSeat < activeOpps.length) {
    const banker = bankerOf(room);
    if (banker && !banker.hand.length) {
      const c = drawCard(room);
      if (c) banker.hand.push(c);
    }
    room.phase = 'bet';
    const cur = currentOpponent(room);
    if (cur) log(room, `Ход переходит по часовой стрелке: ${cur.nick} (${room.turnSeat + 1}-я рука).`);
    return;
  }

  finalizeRoundBoard(room);

  if (room.stuk) {
    const banker = bankerOf(room);
    log(room, `Банкир устоял до последней руки и забирает весь банк ${money(room.bank)}. Цикл закрыт.`, 'stuk');
    const ratedBank = Math.max(0, room.bank -
      (room.bankRescueOwn || 0) - (room.bankRescueOther || 0));
    awardStukRankPoints(room, banker, ratedBank, 'banker');
    bankerTakesBank(room, banker);
    room.stats.cycles += 1;
    cycleSummary(room, '«Стук» отбит, цикл закрыт.');
    if (room.tournament && room.tournament.timeUp) return finishTournament(room);
    return newCycle(room, false);
  }

  if (room.stukPending && room.bank >= stukOf(room)) {
    room.stukPending = false;
    room.stuk = true;
    room.stats.stukCount += 1;
    room.stats.biggestBank = Math.max(room.stats.biggestBank, room.bank);
    log(room, `Банк достиг ${money(room.bank)} («Стук» на ${money(stukOf(room))}) — «Стук»! Начинается главный решающий круг за весь банк. На ход — 25 секунд, покубаторьте.`, 'stuk');
    cycleSummary(room, '«Стук» — главный решающий круг начался!');
    const botAtTable = room.players.find(p => p.bot);
    if (botAtTable) botPhrase(room, botAtTable, 'stuk', 0.85);
  } else if (room.stukPending) {
    room.stukPending = false;
    log(room, `«Стук» сбит: в банке осталось ${money(room.bank)} (нужно от ${money(stukOf(room))}). Игра продолжается до нового «Стука».`, 'stuk');
  } else {
    room.stukPending = false;
  }

  newRound(room);
}
/* ---------- действия соперника ---------- */
function placeBet(room, opp, amount) {
  if (shufflingNow(room)) return 'Мешаем колоду — ставка после тасовки.';
  if (room.flexId === opp.id) room.flexId = null;
  amount = Number(amount);
  if (!Number.isSafeInteger(amount) || amount <= 0)
    return 'Сумма ставки должна быть целым положительным числом.';
  const minBet = minBetOf(room);
  if (amount < minBet || amount % minBet !== 0) return `Ставка — от ${minBet} ₽ и кратна ${minBet} ₽.`;
  if (amount > room.bank) return 'Ставка не может превышать банк.';
  if (amount > opp.balance) return 'Ставка не может превышать твой баланс.';
  if (!room.deck.length && !room.discard.length)
    return 'Колода и отбой пусты — вторую карту взять неоткуда.';
  // allIns стола питает задание «Поставь ва-банк» — считается в момент
  // ставки; профильный allIns («ва-банков выиграно») отдельный, в settleDuel
  if (amount >= room.bank) statEntry(room, opp).allIns += 1;
  opp.balance -= amount;
  room.currentBet = amount;
  log(room, `${opp.nick} ставит ${money(amount)} и берёт вторую карту.`);
  if (opp.bot && amount >= room.bank && amount > minBet) {
    log(room, `${opp.nick} идёт ва-банк — весь банк ${money(amount)}!`, 'stuk');
    botPhrase(room, opp, room.stuk ? 'stukBet' : 'bigbet', 0.85);
  } else if (opp.bot && (amount >= minBet * 4 || amount >= room.bank / 3)) {
    botPhrase(room, opp, 'bigbet', 0.55);
  } else if (opp.bot && amount === minBet) {
    botPhrase(room, opp, 'minbet', 0.3);
  } else if (opp.bot) {
    botPhrase(room, opp, 'bet', 0.2);
  }
  if (shouldOpenPrimaz(room, opp, amount)) { openPrimaz(room, opp); return null; }
  return proceedAfterBet(room, opp);
}

/* ---------- примаз на «Стуке» к последней руке ----------
   Правило владельца: у последней руки мало денег, а в банке много —
   отыгравшие и наблюдатели могут примазаться к её ставке своими
   деньгами. Выигрыш делится пропорционально вкладам, проигрыш уходит
   в банк. В момент примаза Банкир может забрать свой выход (выход
   500 ₽ — забирает 500 ₽), дальше примаз идёт за оставшийся банк.
   Суммы круглые, кратные минимуму; примаз не выше банка минус ставка
   руки. Окно примаза — 25 секунд, как ход на «Стуке». Сначала сама
   последняя рука разрешает или запрещает примаз к себе: может, она
   сама хочет бить за весь банк. Нет разрешения — примаза нет. */
function primazEligible(room, p) {
  if (!p || !room.primaz) return false;
  const banker = bankerOf(room);
  return p.id !== room.primaz.oppId && (!banker || p.id !== banker.id) && !p.ai;
}
function shouldOpenPrimaz(room, opp, amount) {
  if (!room.stuk || amount >= room.bank) return false;
  const opps = opponentsOf(room);
  if (opps.length < 2 || opps[opps.length - 1].id !== opp.id) return false;
  const banker = bankerOf(room);
  return room.players.some(p => p.id !== opp.id && (!banker || p.id !== banker.id) &&
    !p.ai && p.balance >= minBetOf(room));
}
function clearPrimazTimers(room) {
  clearTimeout(room.primazTimer); room.primazTimer = null;
  for (const t of room.primazBotTimers || []) clearTimeout(t);
  room.primazBotTimers = [];
}
function refundPrimaz(room, why) {
  if (!room.primaz) return 0;
  let refunded = 0;
  for (const c of room.primaz.contributions) {
    const p = c.player || room.players.find(x => x.id === c.id);
    if (p) { payTo(p, c.amount); refunded += c.amount; }
  }
  if (refunded > 0) log(room, `Примаз ${money(refunded)} возвращён вкладчикам${why ? ' — ' + why : ''}.`);
  clearPrimazTimers(room); room.primaz = null;
  return refunded;
}
function primazQueue(room, opp) {
  // Первым предложение получает тот, кто больше всех проиграл в общий банк
  // за текущий цикл этого Банкира. При равном чистом проигрыше сохраняется
  // исходный порядок по часовой стрелке от последней руки.
  const banker = bankerOf(room);
  const idx = room.players.findIndex(x => x.id === opp.id);
  const queue = [];
  for (let i = 1; i <= room.players.length; i++) {
    const cand = room.players[(idx + i) % room.players.length];
    if (cand.id === opp.id || (banker && cand.id === banker.id) || cand.ai) continue;
    if (cand.balance >= minBetOf(room)) queue.push(cand.id);
  }
  const net = room.bankerCycleId === (banker && banker.id) ? (room.bankerCycleNet || {}) : {};
  // Чем больше отрицательное net, тем больше игрок чистыми проиграл Банку.
  // Игроки без чистого проигрыша идут после проигравших; между собой — по часовой.
  return queue.sort((a, b) =>
    Math.max(0, -(Number(net[b]) || 0)) - Math.max(0, -(Number(net[a]) || 0)));
}
function primazBotAllows(bot, bank, bet, random) {
  const rnd = typeof random === 'function' ? random : Math.random;
  const greed = Math.max(0.6, Math.min(1.8, Number(bot && bot.greed) || 1));
  const balance = Math.max(0, Number(bot && bot.balance) || 0);
  const need = Math.max(0, bank - bet);
  let chance = 0.84 - 0.30 * Math.max(0, greed - 0.8);
  if (need > 0 && balance < need / 2) chance += 0.18; // своих мало — помощь уместна
  if (balance >= need && greed >= 1.25) chance -= 0.34; // может и сам, жадный характер
  if (bank > 0 && bet / bank >= 0.65 && greed >= 1.1) chance -= 0.22; // почти весь банк уже его
  if (balance > bank) chance -= 0.12;
  chance = Math.max(0.05, Math.min(0.95, chance));
  return rnd() < chance;
}
function primazAnswer(room, p, allow, timedOut) {
  if (room.phase !== 'primaz' || !room.primaz || room.primaz.stage !== 'ask' ||
      room.primaz.oppId !== p.id) return 'Сейчас разрешение на примаз спрашиваем не у тебя.';
  clearPrimazTimers(room);
  room.primaz.allowed = !!allow;
  if (allow) {
    room.primaz.stage = 'offer';
    log(room, `${p.nick} разрешил примаз к своей руке. ` +
      `Предлагают всем по часовой стрелке: кто хочет — примазывается своими деньгами, ` +
      `кто отказывается — предложение дальше по кругу. Банкир в этот момент может ` +
      `забрать свой выход ${money(exitOf(room))}.`, 'stuk');
    nextPrimazOffer(room);
  } else {
    log(room, timedOut
      ? `${p.nick} не ответил про примаз — разрешения нет, последняя рука бьёт сама.`
      : `${p.nick} запретил примаз к своей руке — бьёт за банк сам.`, 'stuk');
    room.primaz = null;
    proceedAfterBet(room, p);
  }
  return null;
}
function openPrimaz(room, opp) {
  room.phase = 'primaz';
  room.primaz = { oppId: opp.id, contributions: [], total: 0,
    exitTaken: false, stage: 'ask', allowed: null, queue: primazQueue(room, opp),
    offerId: null, passed: [], deadline: Date.now() + turnLimitOf(room) };
  log(room, `«Стук», последняя рука: ${opp.nick} поставил ${money(room.currentBet)}, в банке ${money(room.bank)}. ` +
    `Сначала сама рука решает: разрешить примаз к себе или бить за весь банк самой?`, 'stuk');
  armPrimazTimer(room);
  if (opp.bot) {
    const t = setTimeout(() => {
      if (!rooms.has(room.code) || room.phase !== 'primaz' || !room.primaz ||
          room.primaz.stage !== 'ask' || room.primaz.oppId !== opp.id) return;
      primazAnswer(room, opp, primazBotAllows(opp, room.bank, room.currentBet));
      broadcast(room);
    }, pace(600 + Math.random() * 1100));
    if (t.unref) t.unref();
    room.primazBotTimers.push(t);
  }
}
function armPrimazTimer(room) {
  clearPrimazTimers(room);
  room.primaz.deadline = Date.now() + turnLimitOf(room);
  room.primazTimer = setTimeout(() => {
    room.primazTimer = null;
    if (!rooms.has(room.code) || room.phase !== 'primaz' || !room.primaz) return;
    if (room.primaz.stage === 'ask') {
      const p = room.players.find(x => x.id === room.primaz.oppId);
      if (p && markAfkAuto(room, p)) {
        log(room, `${p.nick} трижды не ответил вовремя — автоматически убран из-за стола.`, 'stuk');
        leavePlayer(room, p);
      } else if (p) primazAnswer(room, p, false, true);
      else { clearPrimazTimers(room); room.primaz = null; }
    } else if (room.primaz.stage === 'offer' && room.primaz.offerId) {
      const p = room.players.find(x => x.id === room.primaz.offerId);
      if (p && markAfkAuto(room, p)) {
        log(room, `${p.nick} трижды не ответил вовремя — автоматически убран из-за стола.`, 'stuk');
        leavePlayer(room, p);
      } else {
        if (p) { room.primaz.passed.push(p.id);
          log(room, `${p.nick} не ответил на предложение примаза — отказ, дальше по кругу.`); }
        nextPrimazOffer(room);
      }
    } else closePrimaz(room);
    broadcast(room);
  }, turnLimitOf(room));
  if (room.primazTimer.unref) room.primazTimer.unref();
}
function nextPrimazOffer(room) {
  if (!room.primaz) return;
  // Если после выхода/вкладов свободного места меньше минимальной ставки,
  // новые предложения бессмысленны — сразу завершаем очередь.
  if (room.bank - room.currentBet - room.primaz.total < minBetOf(room))
    room.primaz.queue = [];
  while (room.primaz.queue.length) {
    const id = room.primaz.queue.shift();
    const p = room.players.find(x => x.id === id);
    if (!p || p.balance < minBetOf(room)) continue;
    room.primaz.stage = 'offer';
    room.primaz.offerId = id;
    log(room, `Примаз предлагают: ${p.nick}.`, 'stuk');
    armPrimazTimer(room);
    if (p.bot) {
      const greed = p.greed || 1;
      const t = setTimeout(() => {
        if (!rooms.has(room.code) || room.phase !== 'primaz' || !room.primaz ||
            room.primaz.offerId !== p.id) return;
        const minBet = minBetOf(room);
        const capLeft = room.bank - room.currentBet - room.primaz.total;
        const cap = Math.floor(Math.min(capLeft, p.balance) / minBet) * minBet;
        if (cap >= minBet && Math.random() < 0.30 + 0.35 * Math.min(1.6, greed) / 1.6) {
          const want = Math.round((minBet * (2 + Math.random() * 6) * greed) / minBet) * minBet;
          primazAdd(room, p, Math.max(minBet, Math.min(want, cap)));
        } else primazPass(room, p);
        broadcast(room);
      }, pace(600 + Math.random() * 1500));
      if (t.unref) t.unref();
      room.primazBotTimers.push(t);
    }
    return;
  }
  // круг предложений завершён: если примазались и Банкир ещё не забрал
  // выход — его слово: забрать выход или играем за весь оставшийся банк
  room.primaz.offerId = null;
  const banker = bankerOf(room);
  if (room.primaz.total > 0 && !room.primaz.exitTaken && banker && !banker.bot && !banker.ai) {
    room.primaz.stage = 'banker';
    log(room, `Круг примаза завершён: примаз ${money(room.primaz.total)}. ` +
      `Банкир ${banker.nick} — забираешь свой выход ${money(exitOf(room))} или играем за весь банк?`, 'stuk');
    armPrimazTimer(room);
    return;
  }
  if (room.primaz.total > 0 && !room.primaz.exitTaken && banker && (banker.bot || banker.ai) &&
      room.primaz.total >= exitOf(room)) bankerTakeExit(room, banker);
  closePrimaz(room);
}
function primazPass(room, p) {
  if (room.phase !== 'primaz' || !room.primaz || room.primaz.stage !== 'offer' ||
      room.primaz.offerId !== p.id) return 'Сейчас предложение примаза не тебе.';
  room.primaz.passed.push(p.id);
  log(room, `${p.nick} отказался от примаза — предложение дальше по кругу.`);
  nextPrimazOffer(room);
  return null;
}
function primazAdd(room, p, amount) {
  if (room.phase !== 'primaz' || !room.primaz) return 'Сейчас примаза нет.';
  if (!primazEligible(room, p)) return 'Примазаться могут отыгравшие и наблюдатели, не Банкир и не сама рука.';
  if (room.primaz.stage !== 'offer' || room.primaz.offerId !== p.id)
    return 'Примаз предлагают по часовой стрелке — сейчас предложение не тебе.';
  amount = Number(amount);
  if (!Number.isSafeInteger(amount) || amount <= 0)
    return 'Сумма примаза должна быть целым положительным числом.';
  const minBet = minBetOf(room);
  if (amount < minBet || amount % minBet !== 0)
    return `Примаз — от ${minBet} ₽ и кратен ${minBet} ₽.`;
  if (amount > p.balance) return 'Примаз не может превышать твой баланс.';
  const capLeft = room.bank - room.currentBet - room.primaz.total;
  if (amount > capLeft)
    return capLeft >= minBet ? `В банке под примаз осталось ${money(capLeft)}.`
                             : 'Банк уже накрыт ставкой и примазом целиком.';
  p.balance -= amount;
  const existing = room.primaz.contributions.find(c => c.id === p.id);
  if (existing) existing.amount += amount;
  else room.primaz.contributions.push({ id: p.id, nick: p.nick, amount, player: p });
  room.primaz.total += amount;
  log(room, `${p.nick} примазался к последней руке на ${money(amount)}` +
    (existing ? ` (всего его вклад ${money(existing.amount)})` : '') +
    `. Ставка руки ${money(room.currentBet)} + примаз ${money(room.primaz.total)} против банка ${money(room.bank)}.`, 'stuk');
  if (room.bank - room.currentBet - room.primaz.total < minBet) {
    // банк накрыт целиком: предложений больше нет, слово Банкиру/играем
    room.primaz.queue = [];
    nextPrimazOffer(room);
  } else nextPrimazOffer(room);
  return null;
}
// Рассчитываем возвраты примаза до изменения балансов и банка.
// Это делает снятие выхода атомарным: при нехватке банка ничего не меняется.
function planPrimazExit(bank, currentBet, exit, contributions, expectedTotal) {
  const values = [bank, currentBet, exit, expectedTotal];
  if (!values.every(Number.isSafeInteger) || values.some(x => x < 0))
    return { ok: false, error: 'Некорректные суммы банка или выхода.' };
  if (!Array.isArray(contributions))
    return { ok: false, error: 'Некорректный список вкладов примаза.' };
  const source = contributions;
  if (source.some(c => !c || typeof c !== 'object' ||
    !Number.isSafeInteger(c.amount) || c.amount < 0 ||
    typeof c.id !== 'string' || !c.id))
    return { ok: false, error: 'Некорректный список вкладов примаза.' };
  const total = source.reduce((sum, c) => sum + c.amount, 0);
  if (!Number.isSafeInteger(total) || total !== expectedTotal)
    return { ok: false, error: 'Сумма вкладов примаза не совпадает с общим итогом.' };
  const capacity = bank - currentBet - exit;
  if (capacity < 0)
    return { ok: false, error: 'В банке не хватает на выход поверх ставки.' };
  let excess = Math.max(0, total - capacity);
  const remaining = source.map(c => ({ ...c }));
  const refunds = [];
  while (excess > 0 && remaining.length) {
    const c = remaining[remaining.length - 1];
    const back = Math.min(c.amount, excess);
    if (back > 0) refunds.push({ id: c.id, nick: c.nick, amount: back });
    c.amount -= back;
    excess -= back;
    if (c.amount === 0) remaining.pop();
  }
  if (excess > 0)
    return { ok: false, error: 'Вклады примаза не покрывают требуемый возврат.' };
  return {
    ok: true,
    refunds,
    contributions: remaining,
    total: remaining.reduce((sum, c) => sum + c.amount, 0),
  };
}
function bankerTakeExit(room, banker) {
  if (room.phase !== 'primaz' || !room.primaz) return 'Сейчас примаза нет.';
  if (!banker || banker.id !== (bankerOf(room) || {}).id) return 'Выход забирает только Банкир.';
  if (room.primaz.exitTaken) return 'Выход уже забран.';
  if (room.primaz.total <= 0) return 'Пока никто не примазался — выход забирать рано.';
  const exit = exitOf(room);
  const plan = planPrimazExit(room.bank, room.currentBet, exit, room.primaz.contributions, room.primaz.total);
  if (!plan.ok) return plan.error;
  for (const refund of plan.refunds) {
    const src = room.primaz.contributions.find(x => x.id === refund.id);
    const contributor = (src && src.player) || room.players.find(x => x.id === refund.id);
    if (!contributor) return 'Участник примаза покинул стол — обнови состояние и повтори действие.';
    refund.player = contributor;
  }
  for (const refund of plan.refunds) {
    const contributor = refund.player;
    payTo(contributor, refund.amount);
    log(room, `Банкир забирает выход — ${refund.nick} получает обратно ${money(refund.amount)} из примаза.`);
  }
  room.primaz.contributions = plan.contributions;
  room.primaz.total = plan.total;
  room.bank -= exit;
  banker.balance += exit;
  room.primaz.exitTaken = true;
  const ownTaint = Math.min(room.bankRescueOwn || 0, exit);
  room.bankRescueOwn = (room.bankRescueOwn || 0) - ownTaint;
  const maxOtherTaint = Math.max(0, room.bank - room.bankRescueOwn);
  room.bankRescueOther = Math.min(room.bankRescueOther || 0, maxOtherTaint);
  log(room, `Банкир ${banker.nick} забрал свой выход ${money(exit)}. В банке осталось ${money(room.bank)} — примаз дальше идёт за оставшийся банк.`, 'stuk');
  if (room.primaz.stage === 'banker' ||
      room.bank - room.currentBet - room.primaz.total < minBetOf(room)) {
    room.primaz.queue = [];
    nextPrimazOffer(room);
  }
  return null;
}
function closePrimaz(room) {
  if (room.phase !== 'primaz' || !room.primaz) return;
  clearPrimazTimers(room);
  const opp = room.players.find(x => x.id === room.primaz.oppId);
  if (!opp) { refundPrimaz(room, 'последняя рука ушла из-за стола'); return; }
  if (room.primaz.total > 0)
    log(room, `Примаз закрыт: рука ${money(room.currentBet)} + примаз ${money(room.primaz.total)} ` +
      `(${room.primaz.contributions.map(c => c.nick + ' ' + money(c.amount)).join(', ')}) против банка ${money(room.bank)}. Играем.`, 'stuk');
  else {
    log(room, 'Примаза не случилось — последняя рука играет своей ставкой.');
    room.primaz = null;
  }
  proceedAfterBet(room, opp);
}
function proceedAfterBet(room, opp) {
  const second = drawCard(room);
  if (second) opp.hand.push(second);
  if (isGolden(opp.hand)) {
    log(room, `«Золотая пара» у ${opp.nick}: ${handStr(opp.hand)} — мгновенная победа, Банкир не играет.`, 'win', duelSee(room, opp, bankerOf(room)));
    settleDuel(room, opp, 'opp', '«Золотая пара» из двух тузов.', 'golden');
    return null;
  }
  if (handTotal(opp.hand) === 21) {
    log(room, `21 у ${opp.nick}: ${handStr(opp.hand)} — мгновенная победа, Банкир не играет.`, 'win', duelSee(room, opp, bankerOf(room)));
    settleDuel(room, opp, 'opp', '21 у соперника — мгновенная победа.', '21');
    return null;
  }
  room.phase = 'playerDraw';
  if (!opp.bot && room.currentBet >= room.bank) botReact(room, 'allin', opp);
  return null;
}

function playerHit(room, opp) {
  if (room.flexId === opp.id) room.flexId = null; // добрал — выпендрёж закончился
  const c = drawCard(room);
  if (!c) return 'Колода и отбой пусты — добрать неоткуда, жми «Хватит».';
  opp.hand.push(c);
  const t = handTotal(opp.hand);
  if (opp.bot && t < 21) botPhrase(room, opp, 'hit', 0.25);
  if (t > 21) {
    log(room, `${opp.nick} перебрал: ${handStr(opp.hand)} = ${t}.`, '', duelSee(room, opp, bankerOf(room)));
    settleDuel(room, opp, 'banker', `Перебор соперника (${t}).`, 'bustOpp');
    return null;
  }
  if (t === 21) {
    log(room, `21 у ${opp.nick}: ${handStr(opp.hand)} — мгновенная победа, Банкир не играет.`, 'win', duelSee(room, opp, bankerOf(room)));
    settleDuel(room, opp, 'opp', '21 у соперника — мгновенная победа.', '21');
    return null;
  }
  return null;
}

function playerSkipRound(room, opp) {
  if (room.phase !== 'bet' || !opp || currentOpponent(room)?.id !== opp.id)
    return 'Пропустить круг можно только в свой ход.';
  if (Number(bankerRoundOf(room)) < 2)
    return 'В первом круге пропускать раздачу нельзя.';
  if (opp.role !== 'opponent' || opp.bot || opp.ai)
    return 'Эта кнопка доступна только обычному игроку.';
  if (!Array.isArray(opp.hand) || opp.hand.length !== 1 || room.currentBet !== 0)
    return 'Круг уже начат — пропустить его нельзя.';
  // Первая карта уходит в закрытый отбой; баланс и банк не меняются.
  room.discard.push(...opp.hand);
  opp.hand = [];
  opp.skippedRound = room.round;
  log(room, opp.nick + ' добровольно пропускает круг. В следующем круге снова сможет играть.');
  markAfkManual(room, opp);
  advance(room);
  return null;
}

function playerPass(room, opp) {
  if (shufflingNow(room)) return 'Мешаем колоду — пас после тасовки.';
  if (room.phase !== 'bet')
    return 'Пас доступен только в свой ход на ставке.';
  if (!opp || currentOpponent(room)?.id !== opp.id)
    return 'Сейчас пас не твой.';
  if (!Array.isArray(opp.hand) || opp.hand.length !== 1)
    return 'Паснуть можно только первую, ещё неотыгранную карту.';
  const card = opp.hand[0];
  // Паснутая карта уходит в закрытый отбой (биту), а не наверх колоды:
  // паснувший не должен знать следующую карту.
  room.discard.push(card);
  opp.hand = [];
  room.currentBet = 0;
  log(room, opp.nick + ' объявляет «Пас» — карта ушла в биту. Карта Банкира остаётся неотыгранной.');
  markAfkManual(room, opp);
  advance(room);
  return null;
}

function playerStand(room, opp) {
  log(room, opp.nick + ' говорит «Хватит» (карт: ' + opp.hand.length + '). Ход Банкира.');
  if (opp.bot) botPhrase(room, opp, 'stand', 0.3);
  return bankerTurn(room);
}

function isLastOpponent(room, opp) {
  const opponents = opponentsOf(room);
  return !!(opponents.length && opponents[opponents.length - 1].id === opp.id);
}
function isHeadsUpOrLast(room, opp) {
  const opponents = opponentsOf(room);
  return !!(room.duel || opponents.length === 1 ||
    (opponents.length && opponents[opponents.length - 1].id === opp.id));
}
function playerDark(room, opp, finish = false, customBet = null) {
  const headsUp = isHeadsUpOrLast(room, opp);
  if (finish) {
    if (!opp || room.phase !== 'playerDraw' || !room.darkHand || room.darkHand.oppId !== opp.id)
      return 'Сейчас завершать тёмную руку не нужно.';
    markAfkManual(room, opp);
    log(room, opp.nick + ' завершает набор в тёмную (' + room.darkHand.cards.length +
      ' закрытых карт) и передаёт ход Банкиру. Карты остаются закрытыми до команды «Смотри».');
    return bankerTurn(room);
  }
  if (room.phase === 'playerDraw' && room.darkHand && room.darkHand.oppId === opp.id) {
    if (!headsUp) return 'Дополнительный добор в тёмную доступен только при игре один на один или на последней руке.';
    if (!room.deck.length && !room.discard.length) return 'Колода и отбой пусты — взять карту невозможно.';
    const extraCard = drawCard(room);
    if (!extraCard) return 'Колода и отбой пусты — взять карту невозможно.';
    room.darkHand.cards.push(extraCard);
    markAfkManual(room, opp);
    log(room, opp.nick + ' берёт ещё одну карту в тёмную (закрытых карт: ' + room.darkHand.cards.length + ').');
    return null;
  }
  if (shufflingNow(room)) return 'Мешаем колоду — ход после тасовки.';
  if (!opp || room.phase !== 'bet' || currentOpponent(room)?.id !== opp.id)
    return '«В тёмную» можно сыграть только перед ставкой в свой ход.';
  if (room.darkHand) return 'Сначала должна завершиться текущая тёмная рука.';
  if (!Array.isArray(opp.hand) || opp.hand.length !== 1) return '«В тёмную» доступно только с первой открытой картой.';
  if (!room.deck.length && !room.discard.length) return 'Колода и отбой пусты — взять карту невозможно.';
  // Правило владельца: «В тёмную» — только за весь банк целиком и только
  // при балансе не меньше банка, в том числе один на один и последняя рука.
  if (opp.balance < room.bank)
    return 'В тёмную можно только за весь банк: нужно ' + money(room.bank) +
      ', у тебя ' + money(Math.max(0, opp.balance)) + '. Играй в открытую.';
  if (customBet != null && Number(customBet) !== room.bank)
    return 'В тёмную можно только за весь банк: нужно ' + money(room.bank) + '.';
  const targetBet = room.bank;
  const hiddenCard = drawCard(room);
  if (!hiddenCard) return 'Колода и отбой пусты — взять карту невозможно.';
  if (targetBet >= room.bank) statEntry(room, opp).allIns += 1;
  opp.balance -= targetBet;
  room.currentBet = targetBet;
  room.darkHand = { oppId: opp.id, oppNick: opp.nick, oppHand: opp.hand.slice(), oppPlayer: null, cards: [hiddenCard] };
  markAfkManual(room, opp);
  if (headsUp) {
    room.phase = 'playerDraw';
    log(room, opp.nick + ' идёт «В тёмную» за весь банк: ' + money(targetBet) +
      '. Взята 1 закрытая карта — можно взять ещё в тёмную или сказать «Хватит».');
    return null;
  }
  log(room, opp.nick + ' объявляет «В тёмную» за весь банк: ' + money(targetBet) +
    '. Вторая карта остаётся закрытой, Банкир играет как обычно.');
  log(room, opp.nick + ' передаёт ход Банкиру. Карта остаётся закрытой до команды «Смотри».');
  return bankerTurn(room);
}
function beginDarkReveal(room, bankerTag) {
  if (!room.darkHand) return false;
  clearTurnTimer(room);
  clearTimeout(room.darkRevealTimer);
  room.phase = 'darkReveal';
  room.darkRevealTag = bankerTag || null;
  room.darkRevealRequested = false;
  room.darkRevealAt = Date.now();
  log(room, 'Банкир завершил свою руку. Последняя карта остаётся закрытой — нажми «Смотри», чтобы открыть её.');
  const banker = bankerOf(room);
  if (banker && (banker.ai || banker.bot)) {
    room.darkRevealTimer = setTimeout(() => {
      room.darkRevealTimer = null;
      if (room.phase !== 'darkReveal' || !room.darkHand || room.darkRevealRequested) return;
      const err = requestDarkLook(room, banker);
      if (!err) broadcast(room);
    }, pace(900));
    if (room.darkRevealTimer.unref) room.darkRevealTimer.unref();
  } else if (banker) {
    // Живой Банкир не может навсегда удерживать комнату на закрытой карте.
    room.darkRevealTimer = setTimeout(() => {
      room.darkRevealTimer = null;
      if (room.phase !== 'darkReveal' || !room.darkHand || room.darkRevealRequested) return;
      const err = requestDarkLook(room, banker);
      if (!err) broadcast(room);
    }, 15000);
    if (room.darkRevealTimer.unref) room.darkRevealTimer.unref();
  }
  return true;
}
function requestDarkLook(room, banker) {
  const currentBanker = bankerOf(room);
  if (!room || room.phase !== 'darkReveal' || !room.darkHand ||
      !banker || !currentBanker || currentBanker.id !== banker.id)
    return 'Команда «Смотри» сейчас недоступна.';
  if (room.darkRevealRequested) return 'Раскрытие уже началось.';
  room.darkRevealRequested = true;
  room.darkRevealAt = Date.now(); // сторож отсчитывает от «Смотри», раскрытие не срезается
  log(room, 'Банкир говорит: «Смотри». Карта раскрывается…');
  const tag = room.darkRevealTag || null;
  clearTimeout(room.darkRevealTimer);
  room.darkRevealTimer = setTimeout(() => {
    room.darkRevealTimer = null;
    if (room.phase !== 'darkReveal' || !room.darkHand || !room.darkRevealRequested) return;
    room.darkRevealRequested = false;
    room.darkRevealTag = null;
    resolveDarkHand(room, tag);
    broadcast(room);
  }, pace(2600)); // раскрытие тёмной спокойное: карту успевают увидеть
  if (room.darkRevealTimer.unref) room.darkRevealTimer.unref();
  return null;
}
function resolveDarkHand(room, bankerTag) {
  const hidden = room.darkHand;
  if (!hidden) return false;
  const opp = room.players.find(p => p.id === hidden.oppId) || hidden.oppPlayer;
  const banker = bankerOf(room);
  if (!opp || !banker) { room.darkHand = null; return false; }
  const hiddenCards = hidden.cards || (hidden.card ? [hidden.card] : []);
  if (hidden.oppLeft && Array.isArray(hidden.oppHand)) opp.hand = hidden.oppHand.slice();
  opp.hand.push(...hiddenCards);
  room.darkHand = null;
  const ot = handTotal(opp.hand), bt = handTotal(banker.hand);
  // Флаг переносится в lastShowdown, чтобы проигравший успел увидеть свою карту.
  room.darkRevealResult = true;
  log(room, opp.nick + ' открывает «Тёмную»: ' + handStr(opp.hand) + ' = ' + ot + '.', '', duelSee(room, opp, banker));
  if (isGolden(opp.hand)) {
    settleDuel(room, opp, 'opp', '«Золотая пара» в тёмную — мгновенная победа.', 'golden');
  } else if (ot === 21) {
    settleDuel(room, opp, 'opp', '21 в тёмную — мгновенная победа.', '21');
  } else if (ot > 21) {
    log(room, 'Перебор в тёмную — рука проигрывает, даже если Банкир тоже перебрал.');
    settleDuel(room, opp, 'banker', 'Перебор руки в тёмную (' + ot + ').', 'bustOpp');
  } else if (bankerTag === 'bustBanker') {
    settleDuel(room, opp, 'opp', 'Перебор Банкира после тёмного добора.', 'bustBanker');
  } else if (bankerTag === 'golden' || bankerTag === 'beton' || bankerTag === 'banker21') {
    settleDuel(room, opp, 'banker',
      bankerTag === 'golden' ? '«Золотая пара» Банкира после тёмной карты.' :
      bankerTag === 'beton' ? '«Бетон» Банкира после тёмной карты.' :
      '21 Банкира после тёмной карты.', bankerTag);
  } else if (ot > bt) {
    settleDuel(room, opp, 'opp', ot + ' против ' + bt + ' после тёмной карты.', bankerTag || null);
  } else {
    settleDuel(room, opp, 'banker', ot === bt
      ? 'Ничья ' + ot + ':' + bt + ' после тёмной карты — победа Банкира.'
      : bt + ' против ' + ot + ' после тёмной карты — победа Банкира.', bankerTag || null);
  }
  return true;
}

/* ---------- ход Банкира ---------- */
function bankerTurn(room) {
  room.phase = 'banker';
  const banker = bankerOf(room);
  if (!banker.hand.length) { const c = drawCard(room); if (c) banker.hand.push(c); }
  if (banker.ai || banker.bot) scheduleAi(room);
  return null;
}

/* «Казна»: у Банкира ровно 17 — брать больше нельзя. Он встаёт, показывает
   карты и вскрывается. Единый путь для всех случаев: после добранной карты,
   по кнопке «Хватит» и по попытке добрать на 17 — объявление в лог одно. */
function kaznaReveal(room, banker) {
  const opp = currentOpponent(room);
  log(room, `«Казна»! У Банкира 17: ${handStr(banker.hand)}. «У меня казна, я больше не могу» — вскрытие.`, 'kazna',
    opp ? duelSee(room, opp, banker) : [banker.id]);
  showdown(room, 'kazna');
}

/* Проверка мгновенных исходов и «Казны» после каждой карты Банкира.
   Возвращает true, если дуэль завершена. */
function bankerCheck(room) {
  const banker = bankerOf(room);
  const opp = currentOpponent(room);
  const t = handTotal(banker.hand);
  if (isGolden(banker.hand)) {
    log(room, `«Золотая пара» у Банкира: ${handStr(banker.hand)} = 21 — мгновенная победа Банкира.`, 'win', duelSee(room, opp, banker));
    if (room.darkHand && beginDarkReveal(room, 'golden')) return true;
    settleDuel(room, opp, 'banker', '«Золотая пара» Банкира из двух тузов.', 'golden');
    return true;
  }
  if (banker.hand.length >= 2 && t === 20) {
    log(room, `«Бетон»! У Банкира 20: ${handStr(banker.hand)} — банкирское очко, мгновенная победа.`, 'beton', duelSee(room, opp, banker));
    if (room.darkHand && beginDarkReveal(room, 'beton')) return true;
    settleDuel(room, opp, 'banker', '«Бетон» 20 — мгновенная победа Банкира.', 'beton');
    return true;
  }
  if (banker.hand.length >= 2 && t === 21) {
    log(room, `21 у Банкира: ${handStr(banker.hand)} — мгновенная победа.`, 'beton', duelSee(room, opp, banker));
    if (room.darkHand && beginDarkReveal(room, 'banker21')) return true;
    settleDuel(room, opp, 'banker', '21 у Банкира — мгновенная победа.', 'banker21');
    return true;
  }
  if (t > 21) {
    log(room, `Банкир перебрал: ${handStr(banker.hand)} = ${t}.`, '', duelSee(room, opp, banker));
    if (room.darkHand && beginDarkReveal(room, 'bustBanker')) return true;
    settleDuel(room, opp, 'opp', `Перебор Банкира (${t}).`, 'bustBanker');
    return true;
  }
  if (banker.hand.length >= 2 && t === 15) {
    petlyaShout(room, banker);
  }
  if (banker.hand.length >= 2 && t === 17) {
    kaznaReveal(room, banker);
    return true;
  }
  return false;
}

function showdown(room, tag) {
  const banker = bankerOf(room);
  const opp = currentOpponent(room);
  if (room.darkHand && beginDarkReveal(room, tag)) return;
  const bt = handTotal(banker.hand), ot = handTotal(opp.hand);
  log(room, `Вскрытие: ${opp.nick} — ${handStr(opp.hand)} = ${ot}; Банкир — ${handStr(banker.hand)} = ${bt}.`, '', duelSee(room, opp, banker));
  if (ot > bt) settleDuel(room, opp, 'opp', `${ot} против ${bt}.`, tag);
  else if (ot === bt) settleDuel(room, opp, 'banker', `Ничья ${ot}:${bt} — победа Банкира.`, tag);
  else settleDuel(room, opp, 'banker', `${bt} против ${ot}.`, tag);
}

function bankerHit(room) {
  const banker = bankerOf(room);
  if (room.flexId === banker.id) room.flexId = null;
  if (isGolden(banker.hand)) { bankerCheck(room); return null; }
  const t = handTotal(banker.hand);
  if (banker.hand.length >= 2 && t === 17) {
    // на 17 добор запрещён — попытка «Ещё» превращается во вскрытие «Казны»
    kaznaReveal(room, banker);
    return null;
  }
  if (t === 15 && banker.hand.length >= 2 &&
      !(room.shout && room.shout.playerId === banker.id && room.shout.text.startsWith('Петля'))) {
    petlyaShout(room, banker);
  }
  const c = drawCard(room);
  if (!c) { // колода и отбой пусты: вскрываемся с тем, что на руках
    log(room, 'Колода и отбой пусты — Банкир вскрывается с картами на руках.');
    showdown(room);
    return null;
  }
  banker.hand.push(c);
  const nt = handTotal(banker.hand);
  if (t === 15) log(room, `«Петля»: на 15 Банкир обязан брать — приходит ${cardStr(c)}, стало ${nt}.`, 'petlya', [banker.id]);
  if (!bankerCheck(room) && (banker.ai || banker.bot)) scheduleAi(room);
  return null;
}

function bankerStand(room) {
  const banker = bankerOf(room);
  if (isGolden(banker.hand)) { bankerCheck(room); return null; }
  const t = handTotal(banker.hand);
  if (banker.hand.length < 2) return 'Банкир сначала берёт вторую карту.';
  if (t === 15) return '«Петля»: на 15 встать нельзя, обязан брать.';
  if (t === 17) { kaznaReveal(room, banker); return null; }
  log(room, `Банкир встаёт на ${t}.`, '', currentOpponent(room) ? duelSee(room, currentOpponent(room), banker) : [banker.id]);
  if (banker.bot) botPhrase(room, banker, 'stand', 0.25);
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
  const t = handTotal(banker.hand);
  if (banker.hand.length < 2) return { hit: true, why: 'первая карта — берёт вторую' };
  if (t <= 14) return { hit: true, why: `на ${t} добирает` }; // бот сам решает, правило встать с двух карт не запрещает
  if (t === 15) return { hit: true, why: '«Петля» — обязан брать' };
  const pool = unseenCards(room);
  const n = pool.length || 1;
  let bust = 0, instant = 0, safe = 0;
  for (const c of pool) {
    const nt = isGolden([...banker.hand, c]) ? 21 : t + c.v;
    if (nt > 21) bust++;
    else if (nt === 20 || nt === 21) instant++;
    else safe++;
  }
  // оценка шанса победы при остановке: счёт + число карт соперника (2 — рука вероятнее сильна)
  const base = { 16: 0.30, 18: 0.52, 19: 0.68 }[t] ?? 0.4;
  const adj = opp.hand.length <= 2 ? -0.10 : opp.hand.length >= 4 ? 0.06 : 0;
  // При «Тёмной» ИИ не знает скрытых карт и снижает уверенность
  // в победе при остановке, не подсматривая в руку соперника.
  const darkThreat = room.darkHand && room.darkHand.oppId === opp.id ? 0.12 : 0;
  const standWin = Math.max(0.02, Math.min(0.95, base + adj - darkThreat));
  const hitWin = instant / n + (safe / n) * Math.min(0.95, standWin + 0.18);
  const hit = hitWin > standWin;
  const why = `на ${t}: невидимых карт ${n}, перебор ${bust}/${n}, «Бетон»+21 ${instant}/${n}; ` +
    `оценка встать ≈${Math.round(standWin * 100)}%, брать ≈${Math.round(hitWin * 100)}% — ` +
    (hit ? 'берёт' : 'встаёт');
  return { hit, why };
}
function scheduleAi(room) {
  clearTimeout(room.aiTimer);
  room.aiTimerAt = Date.now();
  room.aiTimer = setTimeout(() => {
    room.aiTimer = null;
    const banker = bankerOf(room);
    if (room.phase !== 'banker' || !(banker.ai || banker.bot)) return;
    const d = aiDecide(room);
    log(room, `${banker.ai ? 'Банкир-ИИ' : 'Банкир ' + banker.nick} ${d.why}.`, 'ai', [banker.id]);
    if (d.hit) bankerHit(room);
    else bankerStand(room); // встать: «Казна» 17 вскрывает сама
    broadcast(room);
  }, pace(room.stuk ? 1400 : 900));
}

/* ---------- боты-соперники ---------- */
// карты, которых бот не видел: своя рука и отбой известны, чужие закрытые — нет
function unseenForBot(room, bot) {
  const seen = [...room.discard, ...bot.hand];
  const pool = freshDeck();
  for (const c of seen) {
    const i = pool.findIndex(x => x.r === c.r && x.s === c.s);
    if (i >= 0) pool.splice(i, 1);
  }
  return pool;
}
function botBet(room, bot) {
  const v = bot.hand[0] ? bot.hand[0].v : 7;
  const minBet = minBetOf(room);
  const greed = bot.greed || 1;
  // предел — банк и свой баланс, округлённые вниз до кратных минимуму:
  // ставка бота всегда круглая, не ниже минимума и не выше банка/баланса
  const cap = Math.floor(Math.min(room.bank, bot.balance) / minBet) * minBet;
  if (cap <= minBet) return Math.max(minBet, cap);
  // бот считает отбой: сколько хороших вторых карт ещё в колоде
  const pool = unseenForBot(room, bot);
  const good = pool.filter(c => (v === 11 && c.v === 11) || (v + c.v >= 19 && v + c.v <= 21)).length;
  const pGood = pool.length ? good / pool.length : 0;
  const poolFactor = 0.85 + Math.min(0.4, pGood); // много сильных карт осталось — смелее
  // ва-банк: на тузе при небольшом банке и на «Стуке», жадные боты — чаще.
  // «Небольшой банк» — в выходах Банкира, как раньше (банк <= выход на тузе)
  const bankExits = room.bank / exitOf(room);
  let allInP = 0;
  if (v === 11) allInP = room.stuk ? 0.38 * greed : bankExits <= 1 ? 0.24 * greed : 0.07 * greed;
  else if (v === 10) allInP = room.stuk ? 0.20 * greed : bankExits <= 0.6 ? 0.06 * greed : 0;
  else if (v === 9 && room.stuk) allInP = 0.09 * greed;
  // ва-банк возможен всегда: потолка ставки нет, предел — банк и свой баланс
  if (cap > minBet * 2 && Math.random() < Math.min(0.65, allInP)) return cap;
  // целевая ставка в единицах по 10% выхода (прежняя рублёвая шкала бота:
  // туз ~5,5 единиц, десятка ~3,2, слабые — около одной), затем округляем
  // до кратной минимуму: при выходе 500 ₽ туз бьёт ~300 ₽, слабые — 100 ₽
  const unit = exitOf(room) / 10;
  const target = { 11: 5.5, 10: 3.2, 9: 2.0, 8: 1.8, 7: 1.6, 4: 1.4, 3: 1.3, 2: 1.2 }[v] || 1.2;
  let amount = target * unit * greed * poolFactor * (0.8 + Math.random() * 0.65);
  if (room.stuk) amount *= 2.2; // на «Стуке» лезут за банком смелее
  amount = Math.round(amount / minBet) * minBet;
  // обычная ставка не съедает весь банк: ва-банк — только по решению выше
  return Math.max(minBet, Math.min(amount, cap - minBet));
}
function botWantsHit(room, bot) {
  const t = handTotal(bot.hand);
  if (t >= 20) return false;
  if (t <= 13) return true;
  // добор по оставшейся колоде: сравниваем шанс победы «встать» и «брать»
  const pool = unseenForBot(room, bot);
  const n = pool.length || 1;
  // оценка победы при остановке против Банкира (ничья и «Бетон» — за Банкира)
  const standWinOf = x => ({ 14: 0.12, 15: 0.18, 16: 0.26, 17: 0.36, 18: 0.46, 19: 0.59, 20: 0.74, 21: 1 }[x] ?? 0.08);
  let hitWin = 0;
  for (const c of pool) {
    const nt = t + c.v;
    if (nt > 21) continue;
    // после добора бот ещё сможет решить: на слабом счёте возьмёт ещё, на сильном встанет
    hitWin += nt <= 14 ? Math.max(standWinOf(nt), 0.30) : standWinOf(nt);
  }
  hitWin /= n;
  const standWin = standWinOf(t);
  // характер: жадные рискуют охотнее, осторожный Дед встаёт раньше; плюс живая ошибка
  const bias = (1 - (bot.greed || 1)) * 0.05 + (bot.standAt >= 18 ? 0.03 : bot.standAt <= 16 ? -0.02 : 0)
    - (t <= 16 ? 0.04 : 0); // на 15–16 стоять почти всегда хуже, чем лезть
  const noise = (Math.random() - 0.5) * 0.10;
  return hitWin > standWin + bias + noise;
}
function maybeBotAct(room) {
  if (shufflingNow(room)) return; // боты тоже ждут конца тасовки
  // сторожевой сброс: таймер бота старше 4 с — зависший, планируем заново,
  // иначе рука бота стоит весь лимит хода (видео владельца 24.12: Батя 20 с)
  if (room.botTimer && Date.now() - (room.botTimerAt || 0) > 4000) {
    clearTimeout(room.botTimer); room.botTimer = null;
  }
  if (room.botTimer) return;
  if (room.phase !== 'bet' && room.phase !== 'playerDraw') return;
  const cur = currentOpponent(room);
  if (!cur || !cur.bot) return;
  const delay = BOT_DELAY !== null ? BOT_DELAY
    : (room.stuk ? 1600 + Math.random() * 800 : 900 + Math.random() * 500);
  room.botTimerAt = Date.now();
  room.botTimer = setTimeout(() => {
    room.botTimer = null; room.botTimerAt = 0;
    const c = currentOpponent(room);
    if (!c || !c.bot) return;
    if (room.phase === 'bet') {
      // Бот без минимальной ставки пропускает ход — бесплатных фишек нет.
      if (!canAfford(c, minBetOf(room))) {
        log(room, `${c.nick} пропускает ход: не хватает на минимальную ставку ${money(minBetOf(room))}.`);
        room.discard.push(...c.hand); c.hand = []; room.currentBet = 0;
        advance(room);
        broadcast(room);
        return;
      }
      const firstCardTotal = handTotal(c.hand);
      const darkChance = firstCardTotal >= 13 && firstCardTotal <= 19
        ? Math.max(0.05, Math.min(0.30, 0.10 + ((c.greed || 1) - 1) * 0.10)) : 0;
      const err = Math.random() < darkChance
        ? playerDark(room, c, false)
        : placeBet(room, c, botBet(room, c));
      if (err) {
        log(room, `${c.nick} не смог поставить (${err}) — ход пропущен.`);
        room.discard.push(...c.hand); c.hand = []; room.currentBet = 0;
        advance(room);
      }
    } else if (room.phase === 'playerDraw') {
      // Если тёмная рука уже начата, бот только завершает её — не запускает заново.
      if (room.darkHand && room.darkHand.oppId === c.id) {
        playerDark(room, c, true);
      } else {
        const last = isLastOpponent(room, c);
        const total = handTotal(c.hand);
        const darkChance = last && total >= 13 && total <= 19
          ? Math.max(0.05, Math.min(0.30, 0.10 + ((c.greed || 1) - 1) * 0.10)) : 0;
        if (Math.random() < darkChance) {
          playerDark(room, c, false);
          if (room.phase === 'playerDraw' && room.darkHand && room.darkHand.oppId === c.id) {
            const pool = unseenForBot(room, c);
            const risk = pool.length
              ? pool.filter(x => handTotal(c.hand) + x.v > 21).length / pool.length : 0.5;
            const extra = Math.max(0, Math.min(2,
              Math.floor((c.greed || 1) * 1.2 - risk * 1.5 + Math.random())));
            for (let i = 0; i < extra && room.phase === 'playerDraw' &&
                room.darkHand && room.darkHand.oppId === c.id; i++) {
              if (playerDark(room, c, false)) break;
            }
            if (room.phase === 'playerDraw' && room.darkHand && room.darkHand.oppId === c.id)
              playerDark(room, c, true);
          }
        } else if (botWantsHit(room, c)) {
          const err = playerHit(room, c);
          if (err) playerStand(room, c); // добрать неоткуда — встаёт, а не крутится в повторах
        } else {
          playerStand(room, c);
        }
      }
    }
    broadcast(room);
  }, delay);
}

/* ---------- выход из-за стола ---------- */
const humanPlayers = room => room.players.filter(p => !p.bot && !p.ai);
function closeRoom(room) {
  clearTimeout(room.aceTimer);
  clearTimeout(room.aiTimer); clearTimeout(room.botTimer); clearTimeout(room.resultTimer);
  clearTimeout(room.darkRevealTimer); clearTimeout(room.reactTimer);
  clearTurnTimer(room); clearPrimazTimers(room);
  rooms.delete(room.code);
}
function toLobby(room) {
  revealFair(room);
  clearTimeout(room.aceTimer);
  clearTimeout(room.aiTimer); clearTimeout(room.botTimer); clearTimeout(room.resultTimer);
  clearTimeout(room.darkRevealTimer); clearTimeout(room.reactTimer);
  clearTurnTimer(room);
  refundPrimaz(room, 'стол вернулся в лобби');
  room.phase = 'lobby'; room.bank = 0; room.round = 0; resetBankerRound(room, null);
  room.stuk = false; room.stukPending = false; room.currentBet = 0;
  room.darkHand = null; room.darkRevealRequested = false; room.darkRevealTag = null;
  room.tournament.endsAt = null; room.tournament.timeUp = false; room.tournament.finished = false;
  room.lastShowdown = null; room.roundDuels = []; room.lastRoundBoard = null;
  room.aceDeal = []; room.aceWinner = null;
  room.players = room.players.filter(p => !(p.bot && p.leaveAfterRound));
  room.bots = room.players.filter(p => p.bot).length;
  for (const p of room.players) {
    p.hand = []; p.waiting = false; p.leaveAfterRound = false;
    if (room.bankerMode === 'ace' && !p.ai) p.role = 'opponent';
  }
  const human = humanPlayers(room)[0];
  if (human) room.creatorId = human.id;
  log(room, 'Стол ждёт игроков в лобби.');
}
function leavePlayer(room, me) {
  const wasBanker = me.role === 'banker';
  const wasCreator = me.id === room.creatorId;
  const oppIdx = opponentsOf(room).findIndex(x => x.id === me.id);
  const isCurrent = oppIdx >= 0 && oppIdx === room.turnSeat &&
    ['bet', 'primaz', 'playerDraw', 'banker', 'darkReveal', 'result'].includes(room.phase);
  // Примазался — отмазаться нельзя: вклад ушедшего не возвращается,
  // остаётся в ставке и рассчитывается по исходу руки (выигрыш придёт
  // в профиль, даже если вкладчик уже вышел из-за стола).
  let advancePrimazAfterLeave = false;
  if (room.primaz && room.primaz.oppId !== me.id && me.role !== 'banker') {
    const c = room.primaz.contributions.find(x => x.id === me.id);
    if (c) {
      c.player = me;
      log(room, `${me.nick} ушёл — его примаз ${money(c.amount)} остаётся в ставке до расчёта руки.`);
    }
    if (Array.isArray(room.primaz.queue))
      room.primaz.queue = room.primaz.queue.filter(id => id !== me.id);
    if (room.phase === 'primaz' && room.primaz.stage === 'offer' &&
        room.primaz.offerId === me.id)
      advancePrimazAfterLeave = true;
  }
  const bankerIdx = room.players.findIndex(p => p.role === 'banker');
  log(room, `${me.nick} вышел из-за стола.`);
  me.connected = false; me.ws = null;

  // Банкир уходит посреди незакрытого банка: банк целиком переходит следующему по часовой
  if (wasBanker && room.phase !== 'lobby') {
    clearTimeout(room.aiTimer); clearTimeout(room.botTimer); clearTimeout(room.resultTimer); clearTimeout(room.reactTimer); clearTurnTimer(room);
    refundPrimaz(room, 'Банкир ушёл из-за стола');
    if (room.currentBet > 0) {
      const cur = currentOpponent(room);
      if (cur) {
        const rescuePart = Math.min(rescueDebtOf(cur), room.currentBet);
        if (rescuePart > 0) {
          room.bankRescueOther = (room.bankRescueOther || 0) + rescuePart;
          repayRescueDebt(cur, rescuePart);
        }
      }
      room.bank += room.currentBet;
      log(room, `Ставка ${money(room.currentBet)} остаётся в банке.`);
      room.currentBet = 0;
    }
    for (const p of room.players) { room.discard.push(...p.hand); p.hand = []; }
    room.players = room.players.filter(p => p.id !== me.id);
    if (!humanPlayers(room).length) return closeRoom(room);
    let next = null;
    for (let i = 1; i <= room.players.length; i++) {
      const cand = room.players[(bankerIdx + i - 1 + room.players.length) % room.players.length];
      if (cand && !cand.ai) { next = cand; break; }
    }
    if (!next) return toLobby(room);
    next.role = 'banker'; next.waiting = false;
    room.bankRescueOther = (room.bankRescueOther || 0) + (room.bankRescueOwn || 0);
    room.bankRescueOwn = 0;
    if (wasCreator) { const h = humanPlayers(room)[0]; if (h) room.creatorId = h.id; }
    log(room, `Банк ${money(room.bank)} переходит следующему Банкиру — ${next.nick}. «Стук» — на ${money(stukOf(room))}.`, 'stuk');
    finalizeRoundBoard(room);
    if (room.bank <= 0) newCycle(room, false, true); else newRound(room);
    return;
  }

  // текущий соперник уходит посреди своей дуэли: ставка остаётся в банке
  if (isCurrent && room.phase === 'primaz') {
    refundPrimaz(room, 'последняя рука ушла из-за стола');
    if (room.currentBet > 0) {
      // Уход во время примаза не отменяет уже поставленную ставку последней руки.
      const rescuePart = Math.min(rescueDebtOf(me), room.currentBet);
      if (rescuePart > 0) {
        room.bankRescueOther = (room.bankRescueOther || 0) + rescuePart;
        repayRescueDebt(me, rescuePart);
      }
      room.bank += room.currentBet;
      log(room, `Ставка последней руки ${money(room.currentBet)} остаётся в банке после выхода игрока.`);
      room.currentBet = 0;
    }
    room.discard.push(...me.hand); me.hand = [];
    room.players = room.players.filter(p => p.id !== me.id);
    if (!humanPlayers(room).length) return closeRoom(room);
    if (wasCreator) { const h = humanPlayers(room)[0]; if (h) room.creatorId = h.id; }
    if (!opponentsOf(room).length) return endRoundWithoutEligibleOpponents(room);
    if (advancePrimazAfterLeave && room.phase === 'primaz' && room.primaz) {
      nextPrimazOffer(room);
      broadcast(room);
      return;
    }
    room.turnSeat = Math.min(oppIdx, opponentsOf(room).length - 1);
    advance(room);
    return;
  }
  if (isCurrent && (room.phase === 'playerDraw' || room.phase === 'banker' || room.phase === 'darkReveal')) {
    if (room.darkHand && room.darkHand.oppId === me.id && room.darkHand.cards && room.darkHand.cards.length) {
      room.darkHand.oppLeft = true;
      room.darkHand.oppNick = me.nick;
      room.darkHand.oppHand = me.hand.slice();
      room.darkHand.oppPlayer = me;
      me.hand = [];
      room.players = room.players.filter(p => p.id !== me.id);
      if (!humanPlayers(room).length) return closeRoom(room);
      if (wasCreator) { const h = humanPlayers(room)[0]; if (h) room.creatorId = h.id; }
      log(room, me.nick + ' вышел после хода «В тёмную» — закрытые карты остаются на столе.');
      if (room.phase === 'playerDraw') bankerTurn(room);
      else if (room.phase === 'darkReveal') {
        clearTimeout(room.darkRevealTimer);
        room.darkRevealTimer = null;
        resolveDarkHand(room, room.darkRevealTag || null);
        broadcast(room);
      }
      return;
    }
    const banker = bankerOf(room);
    if (room.currentBet > 0) {
      const rescuePart = Math.min(rescueDebtOf(me), room.currentBet);
      if (rescuePart > 0) {
        room.bankRescueOther = (room.bankRescueOther || 0) + rescuePart;
        repayRescueDebt(me, rescuePart);
      }
      room.bank += room.currentBet;
      log(room, `Ставка ${me.nick} ${money(room.currentBet)} остаётся в банке. Банк: ${money(room.bank)}.`);
      room.currentBet = 0;
    }
    room.discard.push(...me.hand);
    me.hand = [];
    // Банкир ещё не играл свою карту (одна на руках) — она сохраняется
    // против следующей руки; отыгранная рука уходит в отбой
    if (banker && banker.hand.length !== 1) {
      room.discard.push(...banker.hand); banker.hand = [];
    }
    room.players = room.players.filter(p => p.id !== me.id);
    if (!humanPlayers(room).length) return closeRoom(room);
    if (wasCreator) { const h = humanPlayers(room)[0]; if (h) room.creatorId = h.id; }
    if (!opponentsOf(room).length) return endRoundWithoutEligibleOpponents(room);
    if (oppIdx >= opponentsOf(room).length) {
      room.turnSeat = oppIdx - 1;
      advance(room); // круг завершён / Стук / новый круг
    } else {
      room.turnSeat = oppIdx;
      if (!bankerOf(room).hand.length) {
        const c = drawCard(room); if (c) bankerOf(room).hand.push(c);
      }
      room.phase = 'bet';
      log(room, `Ход переходит по часовой стрелке: ${currentOpponent(room).nick}.`);
    }
    return;
  }

  // обычный выход: лобби, наблюдатель, не свой ход, пауза результата, церемония
  room.discard.push(...me.hand); me.hand = [];
  const wasCurrentBet = isCurrent && room.phase === 'bet';
  room.players = room.players.filter(p => p.id !== me.id);
  if (!humanPlayers(room).length) return closeRoom(room);
  if (wasCreator) { const h = humanPlayers(room)[0]; if (h) room.creatorId = h.id; }
  if (room.phase === 'lobby') {
    if (wasBanker && room.bankerMode === 'me') {
      const h = humanPlayers(room)[0];
      if (h) h.role = 'banker';
    }
    return;
  }
  if (room.phase === 'ace') return; // церемония сама пропустит ушедшего
  if (advancePrimazAfterLeave && room.phase === 'primaz' && room.primaz) {
    nextPrimazOffer(room);
    broadcast(room);
    return;
  }
  if (!opponentsOf(room).length) return endRoundWithoutEligibleOpponents(room);
  if (wasCurrentBet) {
    // соперник ушёл на ставке: карта Банкира не отыгрывалась — сохраняется
    const banker = bankerOf(room);
    if (banker && !banker.hand.length) {
      const c = drawCard(room); banker.hand = c ? [c] : [];
    }
    if (oppIdx >= opponentsOf(room).length) { room.turnSeat = oppIdx - 1; advance(room); }
    else {
      room.turnSeat = oppIdx;
      log(room, `Ход переходит по часовой стрелке: ${currentOpponent(room).nick}.`);
    }
    return;
  }
  if (oppIdx >= 0 && oppIdx < room.turnSeat) room.turnSeat -= 1;
  else if (oppIdx >= 0 && oppIdx === room.turnSeat && room.phase === 'result') room.turnSeat -= 1;
}

/* ---------- турнир вечера ---------- */
function finishTournament(room) {
  if (room.tournament.finished) return;
  clearTimeout(room.aiTimer); clearTimeout(room.botTimer); clearTimeout(room.resultTimer); clearTimeout(room.reactTimer); clearTurnTimer(room);
  const banker = bankerOf(room);
  if (room.currentBet > 0) { // незавершённая ставка возвращается сопернику
    const cur = currentOpponent(room);
    if (cur) cur.balance += room.currentBet;
    room.currentBet = 0;
  }
  refundPrimaz(room, 'турнир окончен');
  if (banker && room.bank > 0) bankerTakesBank(room, banker);
  finalizeRoundBoard(room);
  for (const p of room.players) p.hand = [];
  revealFair(room);
  room.phase = 'finished';
  room.tournament.finished = true;
  const st = statsState(room);
  const netById = Object.fromEntries(st.rows.map(r => [r.id, r.net]));
  room.tournament.standings = room.players
    .map(p => ({ id: p.id, nick: p.nick, bot: !!p.bot, ai: !!p.ai,
      balance: p.balance, net: netById[p.id] || 0 }))
    .sort((a, b) => b.balance - a.balance);
  room.tournament.winnerNick = room.tournament.standings.length
    ? room.tournament.standings[0].nick : null;
  log(room, `Турнир окончен! Победитель — ${room.tournament.winnerNick}. ` +
    room.tournament.standings.map((r, i) => `${i + 1}. ${r.nick} — ${money(r.balance)}`).join(' · '), 'stuk');
  cycleSummary(room, 'Турнир окончен.');
  for (const p of room.players) syncProfile(p);
}
// проверка времени турнира: в фазе ставки без ставки — финиш сразу,
// посреди дуэли — доигрываем дуэль и финишируем в advance()
setInterval(() => {
  for (const room of rooms.values()) {
    const t = room.tournament;
    if (!t.endsAt || t.finished || room.phase === 'lobby' || room.phase === 'finished') continue;
    if (Date.now() < t.endsAt) continue;
    if (!t.timeUp) {
      t.timeUp = true;
      log(room, 'Время турнира вышло — доигрываем текущую дуэль.', 'stuk');
      broadcast(room);
    }
    if (room.phase === 'bet' && room.currentBet === 0) {
      finishTournament(room);
      broadcast(room);
    }
  }
}, 500).unref();

/* ---------- публичный список открытых столов ---------- */
const MODE_LABEL = { ace: 'Банкир — по тузу буби', ai: 'ИИ-Банкир', me: 'Создатель — Банкир' };
function phaseLabel(room) {
  if (room.phase === 'lobby') return 'лобби';
  if (room.phase === 'ace') return 'туз буби';
  if (room.phase === 'finished') return 'турнир окончен';
  if (room.phase === 'primaz') return 'примаз на «Стуке»';
  if (room.stuk) return 'Стук';
  return 'игра идёт';
}
function publicRoom(room) {
  const creator = room.players.find(p => p.id === room.creatorId);
  const banker = bankerOf(room);
  return {
    code: room.code,
    creatorNick: creator ? creator.nick : '',
    bankerMode: room.bankerMode,
    modeLabel: MODE_LABEL[room.bankerMode] || room.bankerMode,
    bankerNick: banker ? banker.nick : null,
    players: room.players.filter(p => !(p.bot && p.leaveAfterRound)).map(p => ({
      nick: p.nick, tgId: p.profile && isTelegramProfile(p.profile)
        ? String(p.profile.tgId) : null,
      role: p.role, isBanker: p.role === 'banker',
      bot: !!p.bot, ai: !!p.ai, connected: !!p.connected, waiting: !!p.waiting,
      waitingReason: p.waitingReason || null,
    })),
    duel: !!room.duel, maxPlayers: room.maxPlayers || MAX_PLAYERS,
    seatsTaken: room.players.filter(p => !(p.bot && p.leaveAfterRound)).length,
    seatsFree: Math.max(0, (room.maxPlayers || MAX_PLAYERS) -
      room.players.filter(p => !(p.bot && p.leaveAfterRound)).length),
    isFull: room.players.filter(p => !(p.bot && p.leaveAfterRound)).length >= (room.maxPlayers || MAX_PLAYERS)
      && !replaceableBotOf(room),
    bank: room.bank, round: bankerRoundOf(room),
    bankerExit: exitOf(room), minBet: minBetOf(room), stukBank: stukOf(room),
    tournamentMinutes: room.tournament.minutes,
    phase: room.phase, phaseLabel: phaseLabel(room), stuk: !!room.stuk,
  };
}
function listPublicRooms() {
  const out = [];
  for (const room of rooms.values()) {
    if (!room.open) continue; // закрытые столы в список не попадают
    const liveHumans = room.players.some(p => !p.bot && !p.ai && p.connected);
    if (!liveHumans) continue; // никого живого онлайн — стол не показываем
    out.push(publicRoom(room));
  }
  return out.sort((a, b) => a.code.localeCompare(b.code));
}
// чистка: комнаты без живых игроков онлайн дольше 10 минут удаляем, список не зарастает
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    const liveHumans = room.players.some(p => !p.bot && !p.ai && p.connected);
    if (!liveHumans && now - (room.lastLiveAt || room.createdAt || now) > 10 * 60 * 1000) {
      closeRoom(room); // все таймеры, включая aceTimer церемонии туза буби
    }
  }
}, 60 * 1000).unref();

/* ---------- закрытая админка владельца (/admin) ----------
   Доступ только по паролю из переменной окружения ADMIN_PASSWORD.
   Без переменной админка закрыта: страница честно объясняет, как включить,
   данные игроков не отдаются. После ввода пароля — httpOnly cookie-сессия
   на 7 дней, подписанная HMAC от пароля (смена пароля сбрасывает сессии). */
const ADMIN_COOKIE = 'ochko_admin';
const ADMIN_SESSION_MS = 7 * 24 * 3600 * 1000;
const adminPassword = () => process.env.ADMIN_PASSWORD || '';
function adminSessionToken(exp) {
  const sig = crypto.createHmac('sha256', 'ochko-admin:' + adminPassword())
    .update(String(exp)).digest('hex');
  return exp + '.' + sig;
}
function adminAuthed(req) {
  if (!adminPassword()) return false;
  const m = /(?:^|;\s*)ochko_admin=([^;]+)/.exec(req.headers.cookie || '');
  if (!m) return false;
  const [exp, sig] = safeDecode(m[1]).split('.');
  if (!exp || !sig || Number(exp) < Date.now()) return false;
  const want = adminSessionToken(exp).split('.')[1];
  const a = Buffer.from(sig), b = Buffer.from(want);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}
const adminLoginAttempts = new Map(); // ip -> [timestamps], защита от перебора
const adminLoginFails = []; // все неудачные попытки: X-Forwarded-For подделывается
const ADMIN_GLOBAL_FAIL_LIMIT = 100;
function adminLoginAllowed(ip) {
  const now = Date.now();
  while (adminLoginFails.length && now - adminLoginFails[0] >= 10 * 60 * 1000) adminLoginFails.shift();
  if (adminLoginFails.length >= ADMIN_GLOBAL_FAIL_LIMIT) return false;
  const list = (adminLoginAttempts.get(ip) || []).filter(t => now - t < 10 * 60 * 1000);
  if (list.length) adminLoginAttempts.set(ip, list);
  else adminLoginAttempts.delete(ip);
  if (adminLoginAttempts.size > 5000) adminLoginAttempts.clear();
  return list.length < 10;
}
// периодическая очистка попыток входа в админку: память не растёт от перебора с разных IP
setInterval(() => {
  const now = Date.now();
  for (const [ip, list] of adminLoginAttempts) {
    const fresh = list.filter(t => now - t < 10 * 60 * 1000);
    if (fresh.length) adminLoginAttempts.set(ip, fresh);
    else adminLoginAttempts.delete(ip);
  }
}, 10 * 60 * 1000).unref();
function adminRoomsData() {
  const now = Date.now();
  return [...rooms.values()].map(room => ({
    code:room.code, open:!!room.open, phaseLabel:phaseLabel(room), round:bankerRoundOf(room)||0,
    bank:Math.round(room.bank||0), seatsTaken:room.players.length,
    maxPlayers:room.maxPlayers||MAX_PLAYERS, createdAt:room.createdAt||0,
    live:room.players.some(p=>!p.bot&&!p.ai&&p.connected),
    players:room.players.map(p=>({nick:p.nick||'Игрок',role:p.role,connected:!!p.connected,bot:!!p.bot,ai:!!p.ai}))
  })).sort((a,b)=>Number(b.live)-Number(a.live));
}
function adminOverviewData() {
  const onlineRegistered = [...onlineSockets.values()].filter(set =>
    [...set].some(ws => ws && ws.readyState === 1)).length;
  const onlineGuests = [...activeVisitorSockets.values()].filter(set =>
    [...set].some(ws => ws && ws.readyState === 1)).length;
  const liveRooms = [...rooms.values()].filter(room =>
    room.players.some(p => !p.bot && !p.ai && p.connected)).length;
  const activeSeats = new Set();
  for (const room of rooms.values()) for (const p of room.players) {
    if (!p.bot && !p.ai && p.connected)
      activeSeats.add(p.tgId ? 'tg:' + p.tgId : 'seat:' + p.id);
  }
  return {
    registered: Object.values(profiles).filter(p => !p.isGuest).length,
    visitors: visitors.size,
    onlineRegistered, onlineGuests, onlineNow: onlineRegistered + onlineGuests,
    activeSeats: activeSeats.size,
    rooms: rooms.size, liveRooms,
    uptimeSeconds: Math.floor(process.uptime()),
    memoryMb: Math.round(process.memoryUsage().rss / 1024 / 1024),
    database: pgPool && pgReady ? 'postgres' : 'file',
    at: Date.now(),
  };
}
function adminRoomDetail(code) {
  const room=rooms.get(String(code||'').toUpperCase()); if(!room)return null;
  const banker=bankerOf(room), current=currentOpponent(room);
  return {code:room.code,open:!!room.open,phaseLabel:phaseLabel(room),round:bankerRoundOf(room)||0,
    bank:room.bank||0,currentBet:room.currentBet||0,deckLeft:room.deck.length,
    bankerNick:banker?banker.nick:null,currentNick:current?current.nick:null,
    players:room.players.map(p=>({nick:p.nick||'Игрок',role:p.role,balance:Math.round(p.balance||0),
      connected:!!p.connected,bot:!!p.bot,ai:!!p.ai,hand:p.hand,handTotal:handTotal(p.hand)})),
    log:room.log.slice(-80).map(x=>({text:x.text,kind:x.kind})),lastSummary:room.lastSummary||null};
}
function adminPlayersData(query, sort) {
  const q = String(query || '').trim().toLowerCase();
  const now = Date.now();
  // день владельца — Europe/Samara (UTC+4), а не UTC сервера Render
  const dayStart = Date.parse(taskDayKey(now) + 'T00:00:00+04:00');
  const visitorByLinked = new Map();
  for (const v of visitors.values())
    if (v.linkedTgId) visitorByLinked.set(String(v.linkedTgId), v);
  const geoOfProfile = p => {
    const st = p.stats || {};
    if (st.lastCountryCode) return { code: st.lastCountryCode, name: st.lastCountryName || countryNameOf(st.lastCountryCode) };
    const v = (p.visitorId && visitors.get(String(p.visitorId))) || visitorByLinked.get(String(p.tgId));
    return v && v.countryCode ? { code: v.countryCode, name: v.countryName || countryNameOf(v.countryCode) } : { code: '', name: '' };
  };
  const lastSeenOfProfile = p => {
    const v = (p.visitorId && visitors.get(String(p.visitorId))) || visitorByLinked.get(String(p.tgId));
    return Math.max(Number(p.stats && p.stats.lastSeenAt) || 0,
      Number(v && v.lastSeen) || 0, Number(p.updatedAt) || 0);
  };
  let list = Object.values(profiles).filter(p => !p.isGuest).map(p => {
    const geo = geoOfProfile(p), on = onlineInfo(p.tgId);
    return {
    tgId: p.tgId, nick: p.nick || 'Игрок', username: p.username || '',
    balance: Math.round(p.balance) || 0,
    duels: (p.stats && p.stats.duels) || 0,
    wins: (p.stats && p.stats.wins) || 0,
    net: (p.stats && p.stats.net) || 0,
    stukWins: (p.stats && p.stats.stukWins) || 0,
    leaguePoints: effectiveLeaguePoints(p), leagueRank: rankOfProfile(p),
    honoraryRank: (honoraryTitleOf(p) || {}).rank || null,
    autoRefillTarget: p.stats && p.stats.autoRefillTarget || 0,
    actualPoints: (p.stats && p.stats.leaguePoints) || 0,
    purchasesCount: Array.isArray(p.stats && p.stats.purchases) ? p.stats.purchases.length : 0,
    starsSpent: Number(p.stats && p.stats.starsSpent) || 0,
    chipsBought: Number(p.stats && p.stats.chipsBought) || 0,
    giftsCount: Number(p.stats && p.stats.giftsTotal) || 0,
    giftsSent: Number(p.stats && p.stats.giftsSent) || 0,
    giftsSpent: Number(p.stats && p.stats.giftsSpent) || 0,
    blocked: !!((p.stats || {}).blocked), isOwner: isOwnerProfile(p),
    titleOverride: !p.stats || !p.stats.titleOverride ? ''
      : (p.stats.titleOverride.rank || 'none'),
    createdAt: p.createdAt || 0, updatedAt: p.updatedAt || 0,
    lastSeenAt: lastSeenOfProfile(p),
    countryCode: geo.code, countryName: geo.name,
    online: !!on.online, roomCode: on.roomCode || null,
    };
  });
  const allRegistered = list.slice();
  if (q) list = list.filter(p => p.nick.toLowerCase().includes(q) ||
    p.username.toLowerCase().includes(q) || String(p.tgId).includes(q) ||
    p.countryCode.toLowerCase().includes(q) || p.countryName.toLowerCase().includes(q) ||
    String(p.leagueRank || '').toLowerCase().includes(q));
  const sorters = {
    balance: (a, b) => b.balance - a.balance,
    date: (a, b) => b.createdAt - a.createdAt,
    activity: (a, b) => b.lastSeenAt - a.lastSeenAt,
    lastSeen: (a, b) => b.lastSeenAt - a.lastSeenAt,
    online: (a, b) => Number(b.online) - Number(a.online) || b.lastSeenAt - a.lastSeenAt,
    country: (a, b) => String(a.countryName || 'яяя').localeCompare(String(b.countryName || 'яяя'), 'ru') || b.lastSeenAt - a.lastSeenAt,
    stars: (a, b) => b.starsSpent - a.starsSpent || b.purchasesCount - a.purchasesCount,
    duels: (a, b) => b.duels - a.duels,
    net: (a, b) => b.net - a.net,
  };
  list.sort(sorters[sort] || sorters.date);
  const all = Object.values(profiles);
  let guestList = [...visitors.values()].map(v=>{
      const gp = profiles['guest:' + v.id];
      return { id:v.id.slice(0,8)+'…', visitorId:v.id, nick:v.nick||'Гость', firstSeen:v.firstSeen,lastSeen:v.lastSeen,
        lastSeenAt:v.lastSeen, visits:v.visits, createdTables:v.createdTables, joinedTables:v.joinedTables,lastAction:v.lastAction,
        ipTag:v.ipHash ? v.ipHash.slice(0,8) : '', linked:!!v.linkedTgId,
        countryCode:v.countryCode || '', countryName:v.countryName || (v.countryCode ? countryNameOf(v.countryCode) : ''),
        online:visitorOnline(v.id),
        balance:gp ? Math.round(gp.balance)||0 : null,
        rank:gp ? rankOfProfile(gp) : (v.linkedTgId ? 'Зарегистрирован' : 'Залётный'),
        duels:gp ? gp.stats.duels||0 : 0, leaguePoints:gp ? gp.stats.leaguePoints||0 : 0 };
    });
  const allGuests = guestList.slice();
  if (q) guestList = guestList.filter(g => g.nick.toLowerCase().includes(q) ||
    g.id.toLowerCase().includes(q) || g.countryCode.toLowerCase().includes(q) ||
    g.countryName.toLowerCase().includes(q) || String(g.rank || '').toLowerCase().includes(q));
  const guestSorters = {
    balance: (a,b)=>(b.balance||0)-(a.balance||0),
    date: (a,b)=>b.firstSeen-a.firstSeen,
    activity: (a,b)=>b.lastSeen-a.lastSeen,
    lastSeen: (a,b)=>b.lastSeen-a.lastSeen,
    online: (a,b)=>Number(b.online)-Number(a.online)||b.lastSeen-a.lastSeen,
    country: (a,b)=>String(a.countryName||'яяя').localeCompare(String(b.countryName||'яяя'),'ru')||b.lastSeen-a.lastSeen,
    duels: (a,b)=>b.duels-a.duels,
  };
  guestList.sort(guestSorters[sort] || guestSorters.lastSeen);
  const onlinePlayers = allRegistered.filter(p => p.online).length;
  const onlineGuests = allGuests.filter(g => g.online && !g.linked).length;
  const purchasesCount = allRegistered.reduce((sum,p)=>sum+p.purchasesCount,0);
  const totalStars = allRegistered.reduce((sum,p)=>sum+p.starsSpent,0);
  const newToday = allRegistered.filter(p => (p.createdAt || 0) >= dayStart).length;
  return {
    total: allRegistered.length,
    shown: list.length,
    onlineNow: onlinePlayers + onlineGuests,
    onlinePlayers, onlineGuests,
    purchasesCount, totalStars,
    newToday, registeredToday: newToday,
    guestsToday: allGuests.filter(g => g.firstSeen >= dayStart).length,
    summary: { totalPlayers: allRegistered.length, totalGuests: visitors.size,
      onlineNow: onlinePlayers + onlineGuests, onlinePlayers, onlineGuests,
      purchasesCount, totalStars, newToday },
    totalBalance: all.filter(p => !p.isGuest).reduce((s, p) => s + (Math.round(p.balance) || 0), 0),
    totalDuels: all.filter(p => !p.isGuest).reduce((s, p) => s + ((p.stats && p.stats.duels) || 0), 0),
    totalChipsBought: all.filter(p => !p.isGuest).reduce((s, p) => s + (Number(p.stats && p.stats.chipsBought) || 0), 0),
    activeToday: allRegistered.filter(p => p.lastSeenAt >= dayStart).length,
    source: pgPool && pgReady ? 'postgres' : 'file',
    players: list,
    visitors: guestList.slice(0,500).map(({visitorId, ...g}) => g),
    visitorTotals: { total:visitors.size, shown:guestList.length,
      online:onlineGuests,
      visitedToday:allGuests.filter(g=>g.lastSeen>=dayStart).length,
      newToday:allGuests.filter(g=>g.firstSeen>=dayStart).length,
      triedPlaying:allGuests.filter(g=>g.createdTables||g.joinedTables).length },
  };
}
function adminFinanceData(query, limit) {
  const q = String(query || '').trim().toLowerCase();
  const max = Math.max(1, Math.min(500, Number(limit) || 250));
  const items = [];
  for (const prof of Object.values(profiles)) {
    if (!prof || !prof.stats) continue;
    const nick = String(prof.nick || 'Игрок');
    const tgId = String(prof.tgId || '');
    const username = String(prof.username || '');
    const matches = !q || nick.toLowerCase().includes(q) ||
      username.toLowerCase().includes(q) || tgId.includes(q);
    if (!matches) continue;
    for (const x of (Array.isArray(prof.stats.balanceLog) ? prof.stats.balanceLog : [])) {
      items.push({
        at: Number(x.at) || 0, tgId, nick, username,
        kind: String(x.type || 'balance_change'),
        delta: Number(x.delta) || 0,
        before: Number.isFinite(Number(x.before)) ? Number(x.before) : null,
        after: Number.isFinite(Number(x.after)) ? Number(x.after) : null,
        stars: Number(x.stars) || 0,
        note: String(x.note || ''),
      });
    }
    // Существующая история дуэлей дополняет новый журнал: старые игровые
    // результаты доступны сразу, без пересчёта и без изменения балансов.
    for (const h of (Array.isArray(prof.stats.history) ? prof.stats.history : [])) {
      const net = Number(h.net) || 0;
      items.push({
        at: Number(h.at) || 0, tgId, nick, username, kind: 'duel',
        delta: net, before: null, after: null, stars: 0,
        note: (h.role === 'banker' ? 'Банкир' : 'Соперник') +
          ' · ' + (h.result === 'win' ? 'победа' : 'проигрыш') +
          ' · против ' + String(h.foeNick || '—') +
          ' · стол ' + String(h.code || '—') +
          (h.stuk ? ' · Стук' : '') +
          (h.tag ? ' · ' + String(h.tag) : ''),
        bet: Number(h.bet) || 0, ratedNet: Number(h.ratedNet) || 0,
      });
    }
  }
  items.sort((a, b) => b.at - a.at);
  const recent = items.slice(0, max);
  return {
    items: recent, total: items.length,
    positive: recent.reduce((n, x) => n + Math.max(0, Number(x.delta) || 0), 0),
    negative: recent.reduce((n, x) => n + Math.min(0, Number(x.delta) || 0), 0),
    duelNet: recent.filter(x => x.kind === 'duel').reduce((n, x) => n + (Number(x.delta) || 0), 0),
    balanceEvents: recent.filter(x => x.kind !== 'duel').length,
    duelEvents: recent.filter(x => x.kind === 'duel').length,
  };
}
function adminGameHistoryData(query, limit) {
  const q = String(query || '').trim().toLowerCase();
  const max = Math.max(1, Math.min(1000, Number(limit) || 500));
  const players = [];
  for (const prof of Object.values(profiles)) {
    if (!prof || !prof.stats) continue;
    const nick = String(prof.nick || 'Игрок'), username = String(prof.username || '');
    const tgId = String(prof.tgId || '');
    for (const h of (Array.isArray(prof.stats.history) ? prof.stats.history : [])) {
      const item = { duelId:String(h.duelId||''), at:Number(h.at)||0, code:String(h.code||''),
        nick, username, tgId, role:h.role==='banker'?'Банкир':'Соперник',
        foeNick:String(h.foeNick||'—'), bankerNick:String(h.bankerNick||'—'),
        result:h.result==='win'?'Победа':'Поражение', bet:Number(h.bet)||0,
        net:Number(h.net)||0, myTotal:Number(h.myTotal)||0, foeTotal:Number(h.foeTotal)||0,
        stuk:!!h.stuk, round:Number(h.round)||0, tag:String(h.tag||'') };
      if (q && ![nick,username,tgId,item.foeNick,item.bankerNick,item.code,item.result,item.role].join(' ').toLowerCase().includes(q)) continue;
      players.push(item);
    }
  }
  players.sort((a,b)=>b.at-a.at);
  const unique = [];
  for (const item of players) {
    const opponentNick = item.role === 'Соперник' ? item.nick : item.foeNick;
    const bankerNick = item.role === 'Банкир' ? item.nick : item.bankerNick;
    const oppTotal = item.role === 'Соперник' ? item.myTotal : item.foeTotal;
    const bankerTotal = item.role === 'Банкир' ? item.myTotal : item.foeTotal;
    let existing = item.duelId ? unique.find(x => x.duelId === item.duelId) : null;
    if (!existing && !item.duelId) existing = unique.find(x => !x.duelId &&
      x.code === item.code && x.opponentNick === opponentNick && x.bankerNick === bankerNick &&
      x.bet === item.bet && x.stuk === item.stuk && x.round === item.round &&
      x.oppTotal === oppTotal && x.bankerTotal === bankerTotal &&
      x.role !== item.role && Math.abs(x.at-item.at) <= 5000);
    if (existing) {
      if (!existing.participants.some(p => p.tgId === item.tgId))
        existing.participants.push({nick:item.nick,tgId:item.tgId,role:item.role,result:item.result,net:item.net});
      if (item.role === 'Соперник') {
        existing.opponentNick=item.nick; existing.opponentResult=item.result;
        existing.oppTotal=item.myTotal; existing.bankerTotal=item.foeTotal;
        existing.winnerNick=item.result==='Победа'?item.nick:existing.bankerNick;
      }
      continue;
    }
    const opponentWon = item.role === 'Соперник' ? item.result === 'Победа' : item.result === 'Поражение';
    unique.push({ duelId:item.duelId, at:item.at, code:item.code,
      opponentNick, bankerNick, winnerNick:opponentWon?opponentNick:bankerNick,
      role:item.role, result:item.result, bet:item.bet, net:item.net,
      myTotal:item.myTotal, foeTotal:item.foeTotal, oppTotal, bankerTotal,
      stuk:item.stuk, round:item.round, tag:item.tag,
      participants:[{nick:item.nick,tgId:item.tgId,role:item.role,result:item.result,net:item.net}] });
  }
  unique.sort((a,b)=>b.at-a.at);
  const tableMap = new Map();
  for (const duel of unique) {
    const code = duel.code || 'Без кода';
    if (!tableMap.has(code)) tableMap.set(code,{code,duels:[]});
    tableMap.get(code).duels.push(duel);
  }
  return { items:unique.slice(0,max), players:players.slice(0,max),
    tables:[...tableMap.values()].map(t=>({code:t.code,duels:t.duels.slice(0,max)})),
    total:unique.length, playerTotal:players.length };
}
function adminAuditData() {
  const items = Object.values(profiles).flatMap(prof => {
    const history = prof && prof.stats && Array.isArray(prof.stats.adminLog) ? prof.stats.adminLog : [];
    return history.map(entry => ({
      at: Number(entry.at) || 0, tgId: String(prof.tgId || ''),
      nick: String(prof.nick || 'Игрок'), username: String(prof.username || ''),
      action: String(entry.action || ''), note: String(entry.note || ''),
      balanceBefore: Number.isFinite(Number(entry.balanceBefore)) ? Number(entry.balanceBefore) : null,
      balanceAfter: Number.isFinite(Number(entry.balanceAfter)) ? Number(entry.balanceAfter) : null,
    }));
  });
  items.sort((a, b) => b.at - a.at);
  return { items: items.slice(0, 100), total: items.length };
}
/* действия владельца из админки: баланс, очки ранга, особый титул,
   блокировка. Всё пишется в профиль (stats JSONB в Neon) и сразу
   применяется к живым столам: баланс обновляется, заблокированный
   высаживается из-за стола и больше не садится. */
function adminPlayerAction(body) {
  const prof = profiles[String((body || {}).tgId || '')];
  if (!prof || prof.isGuest) return { code: 404, error: 'Игрок не найден.' };
  normalizeProfile(prof);
  const rankBefore = rankOfProfile(prof); // до st: normalize пересоздаёт stats
  const st = prof.stats;
  const balanceBefore = Math.round(Number(prof.balance) || 0);
  const action = String(body.action || '');
  let note = '';
  if (action === 'setBalance') {
    const rawBal = Number(body.value);
    if (!Number.isFinite(rawBal)) return { code: 400, error: 'Укажи корректную сумму баланса.' };
    const v = Math.round(rawBal / 100) * 100;
    if (!(v >= 0 && v <= 10000000)) return { code: 400, error: 'Баланс: от 0 до 10 000 000 ₽, круглыми сотнями.' };
    prof.balance = v; note = 'баланс ' + v + ' ₽';
  } else if (action === 'addBalance') {
    // кнопки «+500 / +1 000 / +2 000 ₽»: прибавляют к балансу, а не задают итог
    const v = Math.round((Number(body.value) || 0) / 100) * 100;
    if (!(v > 0 && v <= 1000000)) return { code: 400, error: 'Добавить: от 100 до 1 000 000 ₽, круглыми сотнями.' };
    const next = (Math.round(prof.balance) || 0) + v;
    if (next > 10000000) return { code: 400, error: 'Баланс не может превысить 10 000 000 ₽.' };
    prof.balance = next;
    note = '+' + v.toLocaleString('ru-RU') + ' ₽, баланс ' + next.toLocaleString('ru-RU') + ' ₽';
  } else if (action === 'setAutoRefill') {
    if (isOwnerProfile(prof)) return { code: 400, error: 'Автопополнение для создателя не требуется.' };
    const raw = Number(body.value);
    if (!Number.isFinite(raw)) return { code: 400, error: 'Укажи цель автопополнения.' };
    if (raw === 0) {
      st.autoRefillTarget = 0;
      note = 'автопополнение выключено';
    } else {
      const v = Math.round(raw / 100) * 100;
      if (!(v > AUTO_REFILL_THRESHOLD && v <= 10000000))
        return { code: 400, error: 'Цель автопополнения: от 1 100 до 10 000 000 ₽, круглыми сотнями.' };
      st.autoRefillTarget = v;
      if (prof.balance <= AUTO_REFILL_THRESHOLD) prof.balance = v;
      note = 'автопополнение до ' + v.toLocaleString('ru-RU') +
        ' ₽ при остатке ' + AUTO_REFILL_THRESHOLD.toLocaleString('ru-RU') + ' ₽ или меньше';
    }
  } else if (action === 'setPoints') {
    const v = Math.floor(Number(body.value));
    if (!(v >= 0 && v <= 100000)) return { code: 400, error: 'Очки ранга: от 0 до 100 000.' };
    st.leaguePoints = v; note = 'очки ранга ' + v;
  } else if (action === 'setTitle') {
    const v = String(body.value || '');
    if (v === '') { st.titleOverride = null; note = 'титул по списку хаты'; }
    else if (v === 'none') { st.titleOverride = { rank: null, points: 0 }; note = 'особый титул снят'; }
    else {
      const rung = LEAGUE_RANKS.find(([, name]) => name === v);
      if (!rung) return { code: 400, error: 'Такого ранга в лестнице нет.' };
      st.titleOverride = { rank: rung[1], points: rung[0] };
      note = 'титул «' + rung[1] + '»';
    }
  } else if (action === 'setBlocked') {
    if (isOwnerProfile(prof)) return { code: 400, error: 'Создателя игры заблокировать нельзя.' };
    st.blocked = body.value ? 1 : 0;
    note = st.blocked ? 'заблокирован' : 'разблокирован';
  } else return { code: 400, error: 'Неизвестное действие.' };
  if (st.autoRefillTarget > AUTO_REFILL_THRESHOLD && prof.balance <= AUTO_REFILL_THRESHOLD) {
    prof.balance = st.autoRefillTarget;
    if (action !== 'setAutoRefill')
      note += '; автопополнение до ' + st.autoRefillTarget.toLocaleString('ru-RU') + ' ₽';
  }
  recordBalanceLog(prof, 'admin_' + action, balanceBefore,
    'Изменение баланса владельцем: ' + note);
  st.adminLog = [...(st.adminLog || []),
    { at: Date.now(), action, note, balanceBefore,
      balanceAfter: Math.round(Number(prof.balance) || 0) }].slice(-20);
  prof.updatedAt = Date.now();
  saveProfiles(prof); // запись в базу профилей (Neon / файл)
  if (action === 'setTitle' || action === 'setPoints')
    notifyRankUp(prof, rankBefore, rankOfProfile(prof));
  // применить к живым столам
  for (const room of [...rooms.values()]) {
    const seated = room.players.filter(x => x.tgId &&
      String(x.tgId) === String(prof.tgId));
    if (!seated.length) continue;
    for (const pl of seated) {
      if ((action === 'setBalance' || action === 'addBalance' || action === 'setAutoRefill') &&
          !room.tournament.minutes)
        pl.balance = prof.balance;
      if (action === 'setBlocked' && st.blocked) {
        if (pl.ws && pl.ws.readyState === 1)
          pl.ws.send(JSON.stringify({ type: 'left', blocked: true,
            text: BLOCKED_TEXT, profile: publicProfile(prof, true) }));
        leavePlayer(room, pl);
      }
    }
    if (rooms.has(room.code)) broadcast(room);
  }
  return { code: 200, ok: true, note,
    player: adminPlayersData('', 'date').players
      .find(x => String(x.tgId) === String(prof.tgId)) || null };
}
const ADMIN_PAGE = `<!doctype html><html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Админка · 21 — Очко</title><style>
*{box-sizing:border-box}body{margin:0;font-family:system-ui,-apple-system,sans-serif;
background:radial-gradient(120% 90% at 50% 0%,#123528 0%,#0a1a14 55%,#060d0a 100%);
color:#efe6d5;min-height:100vh;padding:18px 14px 40px}
.wrap{max-width:1240px;margin:0 auto}h1{font-size:26px;margin:6px 0 2px;color:#e8c97a}
.sub{color:#b9ac8f;font-size:14px;margin-bottom:18px}
.card{background:#171009;border:1px solid rgba(201,162,89,.35);
border-radius:16px;padding:18px;box-shadow:0 12px 32px rgba(0,0,0,.45)}
input,select{width:100%;padding:13px 14px;border-radius:12px;border:1px solid rgba(201,162,89,.4);
background:#140e0a;color:#efe6d5;font-size:16px}
button{padding:13px 20px;border:0;border-radius:12px;background:linear-gradient(180deg,#e8c97a,#c9a259);
color:#231710;font-weight:700;font-size:16px;cursor:pointer}
button.ghost{background:transparent;color:#e8c97a;border:1px solid rgba(201,162,89,.5);padding:9px 14px;font-size:14px}
.err{color:#ff9d8a;margin-top:10px;min-height:20px;font-size:14px}
.stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:10px;margin-bottom:14px}
.stat{background:#171009;cursor:pointer;border:1px solid rgba(201,162,89,.3);border-radius:14px;padding:12px;min-width:0;overflow-wrap:anywhere}
.badge.online{background:#1d3a28;color:#9fe8b4;border:1px solid rgba(120,220,150,.45)}
.badge.country{background:rgba(201,162,89,.16);color:#e8c97a;border:1px solid rgba(201,162,89,.4)}
.presence{color:#b9ac8f;font-size:12.5px;margin-top:6px;line-height:1.5;overflow-wrap:anywhere}
.stat b{display:block;font-size:24px;color:#e8c97a;margin-bottom:2px}.stat span{display:block}.stat span{font-size:12px;color:#b9ac8f}
.tools{display:flex;gap:10px;flex-wrap:wrap;margin-bottom:12px}
.tools input{flex:2 1 180px;min-width:0}.tools select{flex:1 1 150px;min-width:0;width:auto}
.pos{color:#8fe3a8}.neg{color:#ff9d8a}.muted{color:#b9ac8f}
.top{display:flex;justify-content:space-between;align-items:flex-start;gap:12px}
/* карточки игроков: на телефоне одна колонка, листать вбок не надо */
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(100%,340px),1fr));gap:14px}
.pcard{background:#171009;border:1px solid rgba(201,162,89,.35);
border-radius:16px;padding:16px;box-shadow:0 10px 26px rgba(0,0,0,.4);min-width:0}
.pcard .nick{font-size:20px;font-weight:800;color:#efe6d5;overflow-wrap:anywhere}
.pcard .who{color:#b9ac8f;font-size:13px;margin-top:2px;overflow-wrap:anywhere}
.pcard .badges{margin-top:8px;display:flex;gap:6px;flex-wrap:wrap}
.pcard .balrow{display:flex;justify-content:space-between;align-items:baseline;gap:10px;
margin:14px 0 4px;padding-top:12px;border-top:1px solid rgba(239,230,213,.1)}
.pcard .balrow span{color:#b9ac8f;font-size:13px}
.pcard .balrow b{font-size:22px;color:#e8c97a;white-space:nowrap}
.pcard .meta{color:#b9ac8f;font-size:12.5px;line-height:1.55;margin-top:10px;overflow-wrap:anywhere}
.lbl{display:block;color:#b9ac8f;font-size:11.5px;font-weight:700;letter-spacing:.05em;
text-transform:uppercase;margin:14px 0 7px}
.addrow{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}
.addrow button{padding:14px 4px;font-size:16px;border-radius:12px;white-space:nowrap}
.ctl{display:flex;gap:8px;align-items:stretch}
.ctl input{flex:1;min-width:0;padding:12px;font-size:16px;border-radius:12px}
.ctl select{flex:1;min-width:0;width:auto;padding:12px;font-size:15px;border-radius:12px}
.ctl button{padding:12px 16px;font-size:15px;border-radius:12px;white-space:nowrap}
.blockbtn{width:100%;margin-top:16px;padding:14px;font-size:16px}
@media (max-width:640px){body{padding:14px 10px 34px}h1{font-size:22px}
.stats{grid-template-columns:repeat(2,1fr)}.stat b{font-size:20px}}
button.danger{background:linear-gradient(180deg,#4a3826,#33261a);color:#e8c97a;border:1px solid rgba(201,162,89,.55)}
button:disabled{opacity:.45;cursor:not-allowed}
.badge{display:inline-block;padding:1px 8px;border-radius:999px;font-size:11px;font-weight:800}
.badge.block{background:#5a1f16;color:#ffb59d}.badge.legend{background:#d4af37;color:#2a1d05}
.section-head{display:flex;align-items:center;justify-content:space-between;gap:12px;margin:22px 0 12px}
.section-head h2{margin:0;color:#e8c97a;font-size:21px;letter-spacing:.01em}
.section-kicker{color:#b9ac8f;font-size:12px;margin-top:3px}
.history-mode{border:1px solid #d4af5f55;background:#ffffff0b;color:var(--cream);border-radius:999px;padding:9px 16px;font-weight:700;cursor:pointer}
.history-mode.active{background:#d4af5f22;border-color:#d4af5f;color:#f5d98b}
.history-chip{display:inline;border:0;background:#d4af5f18;color:#f2d58a;border-radius:999px;padding:2px 8px;font:inherit;font-weight:700;cursor:pointer}
.history-table-group{margin:8px 0 14px;padding:8px;border:1px solid #d4af5f33;border-radius:14px;background:#ffffff05}
.history-table-group>header{display:flex;justify-content:space-between;align-items:center;gap:8px;color:#e9d39a;font-weight:800;margin:2px 2px 8px}
.history-table-group>header span{font-size:12px;opacity:.75}
.audit-bal.pos,.pos{color:#a8e6a1!important}.audit-bal.neg,.neg{color:#ffabab!important}
.high-bet{display:inline-block;margin-left:4px;padding:2px 7px;border-radius:999px;background:#8b5a16;color:#ffe4a3;font-size:10px;font-weight:900;letter-spacing:.3px}
.member-panel{padding:18px;margin:14px 0 18px;background:linear-gradient(145deg,rgba(35,29,18,.94),rgba(14,24,18,.96));border:1px solid rgba(201,162,89,.42);border-radius:18px;box-shadow:0 14px 36px rgba(0,0,0,.28)}
.member-panel .cards{margin-top:14px}
.guest-fold{margin:20px 0 26px;border:1px solid rgba(201,162,89,.32);border-radius:16px;background:rgba(15,20,16,.82);overflow:hidden}
.guest-fold summary{list-style:none;cursor:pointer;padding:17px 18px;display:flex;align-items:center;justify-content:space-between;gap:12px;color:#e8c97a;font-weight:800;font-size:17px}
.guest-fold summary::-webkit-details-marker{display:none}
.guest-fold summary:after{content:'＋';font-size:20px;color:#e8c97a;transition:transform .2s}
.guest-fold[open] summary:after{content:'−'}
.guest-fold summary:hover{background:rgba(201,162,89,.07)}
.guest-content{padding:0 16px 16px;border-top:1px solid rgba(201,162,89,.2)}
.guest-stats{color:#b9ac8f;font-size:13px;padding:12px 2px}
.guest-empty{color:#b9ac8f;padding:14px 2px}
.admin-intro{padding:18px 20px;margin:14px 0;background:linear-gradient(115deg,rgba(34,48,35,.95),rgba(27,20,13,.95));border:1px solid rgba(201,162,89,.35);border-radius:18px}
.admin-intro strong{display:block;color:#e8c97a;font-size:18px}
.admin-intro span{display:block;color:#b9ac8f;font-size:13px;margin-top:4px}
.tools{margin-top:12px}
 .audit-list{display:grid;gap:8px}.audit-item{padding:12px;border:1px solid rgba(201,162,89,.25);border-radius:12px;background:rgba(20,14,10,.62)}.audit-head{display:flex;justify-content:space-between;gap:10px;align-items:center}.audit-head b{color:#e8c97a}.audit-head time{font-size:12px;color:#b9ac8f}.audit-bal{font-size:12px;color:#8fe3a8;margin-top:6px}
@media(max-width:640px){.member-panel{padding:13px}.section-head h2{font-size:18px}.guest-fold summary{padding:15px;font-size:15px}}
.rooms-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(100%,300px),1fr));gap:10px}.room-card{background:rgba(20,14,10,.72);border:1px solid rgba(201,162,89,.35);border-radius:14px;padding:14px}.room-card h3{margin:0 0 7px;color:#e8c97a}.room-card .meta{font-size:13px;color:#b9ac8f;line-height:1.55}.room-card button{margin-top:10px}.room-detail pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#100d09;padding:12px;border-radius:10px;color:#efe6d5;font-size:13px}
#msg{min-height:22px;color:#8fe3a8;font-size:14px;margin:4px 0 10px}
.registration-toast{position:fixed;right:18px;top:18px;z-index:99999;max-width:min(420px,calc(100vw - 36px));padding:15px 18px;border:1px solid rgba(232,201,122,.65);border-radius:14px;background:linear-gradient(145deg,#203126,#17130d);color:#f5e7c4;box-shadow:0 16px 42px rgba(0,0,0,.48);font-weight:700;animation:toastIn .25s ease-out}
.registration-toast small{display:block;color:#c5b58f;font-weight:500;margin-top:4px}
.notify-tools{display:flex;align-items:center;gap:12px;flex-wrap:wrap;margin-top:14px}
.notify-tools button{padding:10px 14px}
.notify-state{font-size:12px;color:#c5b58f}
@keyframes toastIn{from{opacity:0;transform:translateY(-8px)}to{opacity:1;transform:translateY(0)}}
@media(max-width:640px){.registration-toast{left:12px;right:12px;top:12px;max-width:none}}
code{background:#140e0a;padding:2px 7px;border-radius:6px;color:#e8c97a}
</style></head><body><div class="wrap">
<div class="top"><div><h1>♠ Админка «21 — Очко»</h1>
<div class="sub">Клиентская база: зарегистрированные через Telegram игроки</div></div>
<button class="ghost" id="logout" style="display:none">Выйти</button></div>
<div id="view"></div><div id="roomsMount"></div></div>
<script>
const view=document.getElementById('view');
let registrationKnownIds=null, registrationPoll=null;
const REGISTRATION_SEEN_KEY='o4ko_admin_seen_registered_v1';
function saveRegistrationIds(){
 try{localStorage.setItem(REGISTRATION_SEEN_KEY,JSON.stringify([...registrationKnownIds].slice(-12000)));}catch(e){}
}
function announceNewRegistration(p){
 const nick=String(p.nick||'Новый игрок');
 const handle=p.username?' (@'+String(p.username).replace(/^@/,'')+')':'';
 const message='♟ Новый игрок зарегистрировался: '+nick+handle;
 const toast=document.createElement('div');toast.className='registration-toast';toast.textContent=message;
 document.body.appendChild(toast);setTimeout(()=>{if(toast.parentNode)toast.parentNode.removeChild(toast);},9000);
 if('Notification' in window&&Notification.permission==='granted'){
  try{const n=new Notification('Новый участник клуба 21',{body:nick+handle});n.onclick=()=>{window.focus();n.close();};}catch(e){}
 }
}
function startRegistrationWatcher(players){
 const ids=(players||[]).map(p=>String(p.tgId));
 if(registrationKnownIds===null){
  let saved=null;try{saved=JSON.parse(localStorage.getItem(REGISTRATION_SEEN_KEY)||'null');}catch(e){}
  registrationKnownIds=new Set(Array.isArray(saved)?saved.map(String):ids);
  if(Array.isArray(saved)){
   const fresh=(players||[]).filter(p=>!registrationKnownIds.has(String(p.tgId))).sort((a,b)=>(a.createdAt||0)-(b.createdAt||0));
   fresh.forEach(announceNewRegistration);
  }
  ids.forEach(id=>registrationKnownIds.add(id));saveRegistrationIds();
 }
 if(registrationPoll)return;
 registrationPoll=setInterval(async()=>{
  try{
   const r=await api('/admin/api/players?sort=date');
   if(r.status===401){clearInterval(registrationPoll);registrationPoll=null;return;}
   if(r.status!==200||!r.data||!Array.isArray(r.data.players))return;
   const current=r.data.players;
   const fresh=current.filter(p=>!registrationKnownIds.has(String(p.tgId))).sort((a,b)=>(a.createdAt||0)-(b.createdAt||0));
   fresh.forEach(p=>{registrationKnownIds.add(String(p.tgId));announceNewRegistration(p);});
   current.forEach(p=>registrationKnownIds.add(String(p.tgId)));saveRegistrationIds();
  }catch(e){}
 },15000);
}
function showFatal(err){
 const msg=err&&err.message?err.message:String(err||'Неизвестная ошибка');
 view.innerHTML='<div class="card"><b style="color:#ff9d8a">Не удалось загрузить админку</b><p class="muted">Ошибка интерфейса или соединения с сервером:</p><pre>'+String(msg).replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]))+'</pre><button onclick="location.reload()">Повторить загрузку</button></div>';
}
window.addEventListener('error',e=>showFatal(e.error||e.message||'Ошибка JavaScript'));
window.addEventListener('unhandledrejection',e=>showFatal(e.reason||'Ошибка асинхронного запроса'));
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const money=n=>(n<0?'−':'')+Math.abs(n).toLocaleString('ru-RU')+' ₽';
const date=t=>t?new Date(t).toLocaleString('ru-RU',{day:'2-digit',month:'2-digit',year:'2-digit',hour:'2-digit',minute:'2-digit'}):'—';
const flag=code=>/^[A-Z]{2}$/.test(String(code||''))?String.fromCodePoint(...[...String(code)].map(c=>127397+c.charCodeAt(0))):'🌍';
const countryText=x=>x&&x.countryCode?flag(x.countryCode)+' '+esc(x.countryName||x.countryCode)+' ('+esc(x.countryCode)+')':'страна пока не определена';
const ago=t=>{if(!t)return '—';const d=Math.max(0,Date.now()-t);if(d<60000)return 'только что';if(d<3600000)return Math.floor(d/60000)+' мин назад';if(d<86400000)return Math.floor(d/3600000)+' ч назад';return Math.floor(d/86400000)+' дн назад';};
const presence=x=>'<div class="presence">'+(x.online?'<span class="badge online">🟢 онлайн сейчас'+(x.roomCode?' · стол '+esc(x.roomCode):'')+'</span> ':'<span class="badge country">⚪ не в сети</span> ')+'<span class="badge country">'+countryText(x)+'</span><br>Последний заход: '+date(x.lastSeenAt||x.lastSeen)+' · '+ago(x.lastSeenAt||x.lastSeen)+'</div>';
async function api(path,opts){try{const r=await fetch(path,opts);let d=null;try{d=await r.json()}catch(e){throw new Error('Сервер вернул не JSON ('+r.status+') для '+path);}
  return {status:r.status,data:d};}catch(e){throw new Error('Запрос '+path+': '+(e&&e.message||e));}}
function showDisabled(){view.innerHTML='<div class="card"><b>Админка пока закрыта.</b>'+
 '<p>Чтобы включить: в Render открой сервис O4ko → Environment → Add variable: '+
 'Key <code>ADMIN_PASSWORD</code>, Value — придумай пароль → Save, rebuild, and deploy. '+
 'Потом обнови эту страницу и введи пароль.</p></div>';}
function showLogin(msg){document.getElementById('logout').style.display='none';
 view.innerHTML='<div class="card"><b>Пароль владельца</b>'+
 '<p class="muted">Данные игроков видны только после ввода пароля.</p>'+
 '<input id="pw" type="password" autocomplete="current-password" placeholder="Пароль">'+
 '<div class="err">'+esc(msg||'')+'</div><button id="go">Открыть админку</button></div>';
 const go=async()=>{const pw=document.getElementById('pw').value;
  const r=await api('/admin/login',{method:'POST',headers:{'Content-Type':'application/json'},
   body:JSON.stringify({password:pw})});
  if(r.status===200)load();else showLogin((r.data&&r.data.error)||'Не получилось.');};
 document.getElementById('go').onclick=go;
 document.getElementById('pw').onkeydown=e=>{if(e.key==='Enter')go();};
 document.getElementById('pw').focus();}
let selectedRoom='',roomsPoll=null;
 const roomsMount=document.getElementById('roomsMount');
 const roomMoney=n=>(Number(n)||0).toLocaleString('ru-RU')+' ₽';
 async function loadRooms(){
  const r=await api('/admin/api/rooms');if(r.status!==200)return;
  const list=r.data.rooms||[];
  roomsMount.innerHTML='<section class="card" style="margin:14px 0"><div class="top"><div><h2 style="margin:0;color:#e8c97a">♠ Игровые столы · '+list.length+'</h2><div class="muted">Все столы, включая закрытые паролем. Обновление каждые 8 секунд. Просмотр не занимает место за столом.</div></div><button class="ghost" id="roomsRefresh">Обновить</button></div><div class="stats" style="margin-top:12px"><div class="stat"><b>'+list.length+'</b><span>столов</span></div><div class="stat"><b>'+list.filter(x=>x.live).length+'</b><span>с игроками онлайн</span></div><div class="stat"><b>'+list.filter(x=>!x.open).length+'</b><span>закрытых паролем</span></div></div><div class="rooms-grid">'+(list.map(x=>'<div class="room-card"><h3>Стол '+esc(x.code)+' '+(x.open?'🌐':'🔒')+'</h3><div class="meta">'+esc(x.phaseLabel)+' · круг '+x.round+'<br>Игроков: '+x.seatsTaken+'/'+x.maxPlayers+' · банк '+roomMoney(x.bank)+'<br>'+x.players.map(p=>esc(p.nick)+(p.role==='banker'?' (банкир)':'')+(p.connected?' 🟢':' ⚪')).join(', ')+'</div><button data-watch="'+esc(x.code)+'">Наблюдать</button></div>').join('')||'<div class="muted">Столов сейчас нет.</div>')+'</div>'+(selectedRoom?'<div id="roomDetail" style="margin-top:16px">Загрузка…</div>':'')+'</section>';
  document.getElementById('roomsRefresh').onclick=loadRooms;
  roomsMount.querySelectorAll('[data-watch]').forEach(b=>b.onclick=()=>{selectedRoom=b.dataset.watch;loadRooms();});
  if(selectedRoom)loadRoomDetail();
 }
 async function loadRoomDetail(){
  const r=await api('/admin/api/room?code='+encodeURIComponent(selectedRoom)),el=document.getElementById('roomDetail');if(!el)return;
  if(r.status!==200){el.textContent=(r.data&&r.data.error)||'Стол недоступен';return;}
  const d=r.data;
  el.innerHTML='<div class="top"><h2 style="color:#e8c97a">Наблюдение · '+esc(d.code)+'</h2><button class="ghost" id="closeWatch">Закрыть просмотр</button></div><div class="meta">'+(d.open?'Открытый стол':'Закрытый паролем')+' · '+esc(d.phaseLabel)+' · круг '+d.round+' · банк '+roomMoney(d.bank)+' · ставка '+roomMoney(d.currentBet)+'<br>Банкир: '+esc(d.bankerNick||'—')+' · ход: '+esc(d.currentNick||'—')+' · карт в колоде: '+d.deckLeft+'</div><div class="rooms-grid" style="margin-top:10px">'+d.players.map(p=>'<div class="pcard"><div class="nick">'+esc(p.nick)+(p.role==='banker'?' · БАНКИР':'')+'</div><div class="meta">'+(p.connected?'В сети':'Не в сети')+' · баланс '+roomMoney(p.balance)+'<br>Карты: '+(p.hand&&p.hand.length?p.hand.map(esc).join(' · '):'—')+' · очки '+p.handTotal+'</div></div>').join('')+'</div><h3>Журнал стола</h3><pre>'+esc((d.log||[]).map(x=>x.text).join('\\n'))+'</pre>'+(d.lastSummary?'<h3>Последний итог</h3><pre>'+esc(JSON.stringify(d.lastSummary,null,2))+'</pre>':'');
  document.getElementById('closeWatch').onclick=()=>{selectedRoom='';loadRooms();};
 }
 function startRooms(){loadRooms();if(roomsPoll)clearInterval(roomsPoll);roomsPoll=setInterval(loadRooms,8000);}
 let auditPoll=null,overviewPoll=null;
 async function loadOverview(){
  const mount=document.getElementById('overviewRows');if(!mount)return;
  try{
   const r=await api('/admin/api/overview');
   if(r.status!==200){mount.textContent=(r.data&&r.data.error)||'Не удалось загрузить показатели.';return;}
   const d=r.data||{},fmt=n=>Number(n||0).toLocaleString('ru-RU');
   const duration=Number(d.uptimeSeconds)||0,days=Math.floor(duration/86400),
    hours=Math.floor(duration%86400/3600),minutes=Math.floor(duration%3600/60);
   const uptime=(days?days+' д ':'')+hours+' ч '+minutes+' мин';
   const cards=[
    ['Онлайн всего',fmt(d.onlineNow),'зарегистрированные + гости'],
    ['Игроки онлайн',fmt(d.onlineRegistered),'активные Telegram-подключения'],
    ['Гости онлайн',fmt(d.onlineGuests),'активные гостевые подключения'],
    ['За столами',fmt(d.activeSeats),'уникальные подключённые места'],
    ['Столы в игре',fmt(d.liveRooms),'из '+fmt(d.rooms)+' комнат в памяти'],
    ['Участники',fmt(d.registered),'постоянные профили'],
    ['Посетители',fmt(d.visitors),'учтённые гостевые браузеры'],
    ['Работа сервера',uptime,'с момента последнего запуска'],
    ['Память процесса',fmt(d.memoryMb)+' МБ','текущее RSS'],
    ['Хранилище',d.database==='postgres'?'Neon / PostgreSQL':'Файл сервера','источник профилей']
   ];
   mount.innerHTML=cards.map(x=>'<div class="stat"><b>'+esc(x[1])+'</b><span>'+esc(x[0])+'</span><div class="presence">'+esc(x[2])+'</div></div>').join('');
  }catch(e){mount.textContent='Не удалось получить состояние клуба.';}
 }
 function startOverview(){loadOverview();if(!overviewPoll)overviewPoll=setInterval(loadOverview,15000);}
 async function loadAudit(){
  const mount=document.getElementById('auditRows');if(!mount)return;
  const r=await api('/admin/api/audit');
  if(r.status!==200){mount.textContent=(r.data&&r.data.error)||'Не удалось загрузить журнал.';return;}
  const items=r.data.items||[];
  const labels={setBalance:'Задание баланса',addBalance:'Пополнение владельцем',setAutoRefill:'Автопополнение',setPoints:'Изменение очков',setTitle:'Изменение титула',setBlocked:'Блокировка игрока'};
  mount.innerHTML=items.length?'<div class="audit-list">'+items.map(x=>'<article class="audit-item"><div class="audit-head"><b>'+esc(x.nick)+'</b><time>'+date(x.at)+'</time></div><div class="meta">'+esc(labels[x.action]||x.action)+' · '+esc(x.note)+'</div><div class="audit-bal">Баланс: '+(x.balanceBefore===null?'история до обновления':roomMoney(x.balanceBefore)+' → '+roomMoney(x.balanceAfter))+'</div></article>').join('')+'</div>':'<div class="muted">Пока нет действий владельца.</div>';
 }
 function startAudit(){loadAudit();if(!auditPoll)auditPoll=setInterval(loadAudit,15000);}
 let gameHistoryTimer=null,gameHistoryMode='tables';
 function gameHistoryFilter(value){
  const input=document.getElementById('gameHistoryQuery');
  if(input){input.value=value;loadGameHistory();}
 }
 function renderGameHistory(data){
  const mount=document.getElementById('gameHistoryRows');
  const items=gameHistoryMode==='players'?(data.players||[]):(data.items||[]);
  const chip=(label,value)=>'<button type="button" class="history-chip" data-history-filter="'+esc(value)+'" title="Фильтр: '+esc(value)+'">'+esc(label)+'</button>';
  const row=x=>{
   const high=Number(x.bet)>=5000;
   if(gameHistoryMode==='players') return '<article class="audit-item"><div class="audit-head"><b>'+chip(x.nick,x.nick)+' · <span class="'+(x.result==='Победа'?'pos':'neg')+'">'+esc(x.result)+'</span></b><time>'+date(x.at)+'</time></div>'+
    '<div class="meta">'+chip('Стол '+(x.code||'—'),x.code)+' · '+esc(x.role)+' · соперник: '+chip(x.foeNick,x.foeNick)+' · банкир: '+chip(x.bankerNick,x.bankerNick)+(x.stuk?' · <b>СТУК</b>':'')+(x.round?' · круг '+x.round:'')+(x.tag?' · '+esc(x.tag):'')+'</div>'+
    '<div class="audit-bal '+(x.result==='Победа'?'pos':'neg')+'">Ставка: '+roomMoney(x.bet)+(high?' <span class="high-bet">КРУПНАЯ СТАВКА</span>':'')+' · результат: '+(x.net>0?'+':'')+roomMoney(x.net)+' · очки: '+x.myTotal+' : '+x.foeTotal+'</div></article>';
   return '<article class="audit-item"><div class="audit-head"><b>'+chip(x.opponentNick,x.opponentNick)+' против '+chip(x.bankerNick,x.bankerNick)+' — <span class="'+(x.winnerNick===x.opponentNick?'pos':'neg')+'">Победил '+esc(x.winnerNick)+'</span></b><time>'+date(x.at)+'</time></div>'+
    '<div class="meta">'+chip('Стол '+(x.code||'—'),x.code)+(x.stuk?' · <b>СТУК</b>':'')+(x.round?' · круг '+x.round:'')+(x.tag?' · '+esc(x.tag):'')+'</div>'+
    '<div class="audit-bal">Ставка: '+roomMoney(x.bet)+(high?' <span class="high-bet">КРУПНАЯ СТАВКА</span>':'')+' · очки: '+x.oppTotal+' : '+x.bankerTotal+'</div></article>';
  };
  if(gameHistoryMode==='tables'){
   const groups=new Map();
   for(const x of items){const k=x.code||'Без кода';if(!groups.has(k))groups.set(k,[]);groups.get(k).push(x);}
   mount.innerHTML=groups.size?[...groups.entries()].map(([code,duels])=>'<section class="history-table-group"><header>'+chip('Стол '+code,code)+'<span>'+duels.length+' дуэлей</span></header>'+duels.map(row).join('')+'</section>').join(''):'<div class="muted">Сохранённых дуэлей по этому запросу нет.</div>';
  }else mount.innerHTML=items.length?items.map(row).join(''):'<div class="muted">Сохранённых дуэлей по этому запросу нет.</div>';
 }
 async function loadGameHistory(){
  const mount=document.getElementById('gameHistoryRows'),count=document.getElementById('gameHistoryCount');
  const input=document.getElementById('gameHistoryQuery');
  if(!mount||!count)return;
  try{
   const r=await api('/admin/api/games?limit=500&q='+encodeURIComponent(input?input.value:''));
   if(r.status!==200){mount.textContent=(r.data&&r.data.error)||'Не удалось загрузить историю игр.';return;}
   const d=r.data||{};
   count.textContent='Уникальных дуэлей: '+Number(d.total||0)+' · записей в профилях: '+Number(d.playerTotal||0)+' · режим: '+(gameHistoryMode==='tables'?'по столам':'по игрокам')+'.';
   renderGameHistory(d);
  }catch(e){mount.textContent='Не удалось загрузить историю игр.';}
 }
 function startGameHistory(){
  loadGameHistory();
  const input=document.getElementById('gameHistoryQuery');
  if(input)input.oninput=()=>{clearTimeout(gameHistoryTimer);gameHistoryTimer=setTimeout(loadGameHistory,250);};
  const mount=document.getElementById('gameHistoryRows');
  if(mount)mount.onclick=e=>{const b=e.target.closest('[data-history-filter]');if(b){e.preventDefault();gameHistoryFilter(b.getAttribute('data-history-filter')||'');}};
  const tables=document.getElementById('gameHistoryTables'),players=document.getElementById('gameHistoryPlayers');
  if(tables)tables.onclick=()=>{gameHistoryMode='tables';tables.classList.add('active');if(players)players.classList.remove('active');loadGameHistory();};
  if(players)players.onclick=()=>{gameHistoryMode='players';players.classList.add('active');if(tables)tables.classList.remove('active');loadGameHistory();};
  if(gameHistoryTimer)clearInterval(gameHistoryTimer);
  gameHistoryTimer=setInterval(loadGameHistory,30000);
 }
 let financePoll=null;
 async function loadFinance(){
  const mount=document.getElementById('financeRows'),summary=document.getElementById('financeSummary');
  if(!mount||!summary)return;
  try{
   const r=await api('/admin/api/finance?limit=250');
   if(r.status!==200){mount.textContent=(r.data&&r.data.error)||'Не удалось загрузить историю.';return;}
   const d=r.data||{},items=d.items||[],fmt=n=>Number(n||0).toLocaleString('ru-RU');
   summary.innerHTML=[['Операций',fmt(d.total)],['Плюс в выборке','+'+fmt(d.positive)],['Минус в выборке',fmt(d.negative)],['Итог дуэлей', (d.duelNet>0?'+':'')+fmt(d.duelNet)]].map(x=>'<div class="stat"><b>'+esc(x[1])+'</b><span>'+esc(x[0])+'</span></div>').join('');
   const labels={duel:'Дуэль',task_reward:'Награда задания',auto_refill:'Автопополнение',stars_purchase:'Покупка за ⭐',guest_transfer:'Перенос гостевого баланса',admin_setBalance:'Баланс задан владельцем',admin_addBalance:'Пополнение владельцем',admin_setAutoRefill:'Автопополнение владельцем'};
   mount.innerHTML=items.length?items.map(x=>'<article class="audit-item"><div class="audit-head"><b>'+esc(x.nick)+' · '+esc(labels[x.kind]||x.kind)+'</b><time>'+date(x.at)+'</time></div><div class="meta">'+esc(x.note||'')+(x.stars?' · '+fmt(x.stars)+' ⭐':'')+'</div><div class="audit-bal '+(x.delta>=0?'pos':'neg')+'">'+(x.delta>0?'+':'')+fmt(x.delta)+' фишек'+(x.before!==null&&x.after!==null?' · '+roomMoney(x.before)+' → '+roomMoney(x.after):'')+'</div></article>').join(''):'<div class="muted">Пока нет сохранённых операций.</div>';
  }catch(e){mount.textContent='Не удалось загрузить историю балансов.';}
 }
 function startFinance(){loadFinance();if(!financePoll)financePoll=setInterval(loadFinance,30000);}
 let sort='date',query='';
async function load(){try{
 const r=await api('/admin/api/players?sort='+sort+'&q='+encodeURIComponent(query));
 if(r.status===503)return showDisabled();
 if(r.status===401)return showLogin('Сессия истекла. Войди снова.');
 if(r.status!==200)throw new Error('Сервер ответил статусом '+r.status);
 const d=r.data;
 if(!d||!Array.isArray(d.players))throw new Error('Ответ сервера не содержит список игроков.');
 startRegistrationWatcher(d.players);
 document.getElementById('logout').style.display='';
 startRooms();
 const guests=d.visitors||[];
 const guestBlock='<details class="guest-fold"><summary><span>♟ Гости и посетители · '+((d.visitorTotals||{}).total||0)+'<small style="display:block;font-size:12px;font-weight:500;color:#b9ac8f;margin-top:3px">Отдельная база · нажмите, чтобы развернуть список</small></span></summary>'+
 '<div class="guest-content"><div class="guest-stats">Онлайн сейчас: '+((d.visitorTotals||{}).online||0)+' · Сегодня заходили: '+((d.visitorTotals||{}).visitedToday||0)+' · Новых гостей сегодня: '+((d.visitorTotals||{}).newToday||0)+' · Пробовали играть: '+((d.visitorTotals||{}).triedPlaying||0)+' · Показано по поиску: '+((d.visitorTotals||{}).shown||0)+'</div>'+
 (guests.length?'<div class="cards">'+guests.map(g=>'<div class="pcard"><div class="nick">'+esc(g.nick)+'</div>'+presence(g)+
 '<div class="meta">Впервые: '+new Date(g.firstSeen).toLocaleString()+'<br>Последний визит: '+new Date(g.lastSeen).toLocaleString()+
 '<br>Заходов: '+g.visits+' · Столов создано: '+g.createdTables+' · Входов за стол: '+g.joinedTables+
 '<br>Баланс: '+(g.balance===null?'—':Number(g.balance).toLocaleString('ru-RU')+' ₽')+' · Ранг: '+esc(g.rank||'Залётный')+
 ' · Дуэлей: '+(g.duels||0)+' · Очки: '+(g.leaguePoints||0)+
 '<br>IP-метка: '+esc(g.ipTag||'—')+' · '+(g.linked?'Прогресс перенесён в Telegram':'Гостевой профиль')+
 '<br>Последнее действие: '+esc(g.lastAction)+'</div></div>').join('')+'</div>':'<div class="guest-empty">По этому поиску гостей не нашлось.</div>')+'</div></details>';
 const RANKS=['Залётный','Гость','Свой человек','Завсегдатай','Бывалый','Уважаемый','Хозяин катрана','Держатель банка','Легенда хаты'];
 const cards=d.players.map(p=>{
  const id=esc(p.tgId);
  const titleOpts='<option value=""'+(p.titleOverride===''?' selected':'')+'>Титул: по списку хаты</option>'+
   '<option value="none"'+(p.titleOverride==='none'?' selected':'')+'>Титул: нет</option>'+
   RANKS.map(r=>'<option value="'+esc(r)+'"'+(p.titleOverride===r?' selected':'')+'>Титул: '+esc(r)+'</option>').join('');
  const addBtn=v=>'<button data-act="addBalance" data-val="'+v+'" data-bal="'+p.balance+
   '" data-id="'+id+'" data-nick="'+esc(p.nick)+'">+'+v.toLocaleString('ru-RU')+' ₽</button>';
  return '<details class="pcard"><summary style="cursor:pointer;list-style:none"><span class="nick">'+esc(p.nick)+'</span> <b style="color:#e8c97a;float:right">'+money(p.balance)+'</b><div class="who">'+(p.username?'@'+esc(p.username)+' · ':'')+'нажми, чтобы открыть управление</div>'+presence(p)+'</summary>'+
  '<div class="who">'+(p.username?'@'+esc(p.username)+' · ':'')+
  esc(p.leagueRank||'Залётный')+' · '+(p.leaguePoints||0)+' очк.</div>'+
  ((p.blocked||p.honoraryRank)?'<div class="badges">'+
   (p.honoraryRank?'<span class="badge legend">👑 '+esc(p.honoraryRank)+'</span>':'')+
   (p.blocked?'<span class="badge block">⛔ заблокирован</span>':'')+'</div>':'')+
  '<div class="balrow"><span>Баланс сейчас</span><b>'+money(p.balance)+'</b></div>'+
  '<span class="lbl">Добавить денег одним нажатием</span>'+
  '<div class="addrow">'+addBtn(500)+addBtn(1000)+addBtn(2000)+'</div>'+
  '<span class="lbl">Или задать итог вручную</span>'+
  '<div class="ctl"><input id="bal-'+id+'" type="number" min="0" step="100" inputmode="numeric" value="'+p.balance+'">'+
  '<button class="ghost" data-act="setBalance" data-id="'+id+'" data-nick="'+esc(p.nick)+'">Задать итог</button></div>'+
  '<span class="lbl">Автопополнение · только выбранный игрок</span>'+
  '<div class="ctl"><input id="refill-'+id+'" type="number" min="1100" max="10000000" step="100" inputmode="numeric" value="'+(p.autoRefillTarget||15000)+'"'+(p.isOwner?' disabled':'')+'>'+
  '<button class="ghost" data-act="setAutoRefill" data-val="set" data-id="'+id+'" data-nick="'+esc(p.nick)+'"'+(p.isOwner?' disabled':'')+'>'+(p.autoRefillTarget?'Сохранить цель':'Включить')+'</button></div>'+
  (p.autoRefillTarget?'<button class="ghost blockbtn" data-act="setAutoRefill" data-val="0" data-id="'+id+'" data-nick="'+esc(p.nick)+'">Выключить автопополнение</button>':'')+
  '<div class="muted" style="font-size:12px;line-height:1.45;margin-top:6px">Если баланс упадёт до 1 000 ₽ или ниже — восстановится до указанной суммы. Выигрыш выше цели не списывается.</div>'+
  '<span class="lbl">Очки ранга</span>'+
  '<div class="ctl"><input id="pts-'+id+'" type="number" min="0" step="1" inputmode="numeric" value="'+(p.actualPoints||0)+'">'+
  '<button class="ghost" data-act="setPoints" data-id="'+id+'" data-nick="'+esc(p.nick)+'">Задать</button></div>'+
  '<span class="lbl">Особый титул</span>'+
  '<div class="ctl"><select id="ttl-'+id+'" data-id="'+id+'" data-nick="'+esc(p.nick)+'"'+(p.isOwner?' disabled':'')+'>'+titleOpts+'</select></div>'+
  (p.blocked
    ? '<button class="blockbtn" data-act="setBlocked" data-val="0" data-id="'+id+'" data-nick="'+esc(p.nick)+'">Разблокировать</button>'
    : '<button class="danger blockbtn" data-act="setBlocked" data-val="1" data-id="'+id+'" data-nick="'+esc(p.nick)+'"'+(p.isOwner?' disabled':'')+'>Заблокировать</button>')+
  '<div class="meta">Дуэлей: '+p.duels+' · побед: '+p.wins+' · итог: <span class="'+
  (p.net>=0?'pos':'neg')+'">'+(p.net>0?'+':'')+money(p.net)+'</span><br>'+
  '⭐ Покупки фишек: '+(p.purchasesCount||0)+' · всего '+(p.starsSpent||0)+' ⭐ · '+
  Number(p.chipsBought||0).toLocaleString('ru-RU')+' фишек куплено<br>'+
  '🎁 Подарков получено: '+(p.giftsCount||0)+' · подарено: '+(p.giftsSent||0)+
  ' на '+Number(p.giftsSpent||0).toLocaleString('ru-RU')+' ₽<br>'+
  'Регистрация: '+date(p.createdAt)+' · последний заход: '+date(p.lastSeenAt)+' ('+ago(p.lastSeenAt)+')<br>Страна: '+countryText(p)+'</div></details>';}).join('');
 view.innerHTML='<div class="admin-intro"><strong>♠ Панель управления клубом</strong><span>Сначала зарегистрированные участники и управление их профилями. Гостевая база — отдельно, внизу страницы.</span><div class="notify-tools"><button type="button" class="ghost" id="notifyEnable">🔔 Включить уведомления</button><span class="notify-state" id="notifyState">Оповещения в панели активны · проверка каждые 15 секунд</span></div></div>'+
  '<div class="stats">'+
  '<div class="stat" data-scroll="members"><b>'+d.total+'</b><span>игроков всего · гостей '+((d.visitorTotals||{}).total||0)+'</span></div>'+
  '<div class="stat" data-scroll="members"><b>🟢 '+(d.onlineNow||0)+'</b><span>онлайн сейчас · игроков '+(d.onlinePlayers||0)+' · гостей '+(d.onlineGuests||0)+'</span></div>'+
  '<div class="stat" data-scroll="members"><b>'+(d.purchasesCount||0)+' ⭐</b><span>покупок звёзд · звёзд за фишки всего '+(d.totalStars||0)+' ⭐ · '+Number(d.totalChipsBought||0).toLocaleString('ru-RU')+' фишек</span></div>'+
  '<div class="stat" data-scroll="members"><b>'+d.newToday+'</b><span>новых игроков за день · гостей '+(d.guestsToday||0)+'</span></div>'+
  '<div class="stat" data-scroll="members"><b>'+d.activeToday+'</b><span>активных сегодня</span></div>'+
  '<div class="stat" data-scroll="members"><b>'+money(d.totalBalance)+'</b><span>сумма балансов</span></div>'+
  '<div class="stat" data-scroll="members"><b>'+d.totalDuels+'</b><span>дуэлей сыграно</span></div></div>'+
  '<section class="member-panel" id="members"><div class="section-head" style="margin:0"><div><h2>♛ Зарегистрированные участники</h2><div class="section-kicker">Профили Telegram · баланс · ранги · статистика и управление</div></div><span class="badge legend">'+d.total+' игроков</span></div>'+
  '<div class="tools"><input id="q" placeholder="Поиск: ник, @username, страна, ID" value="'+esc(query)+'">'+
  '<select id="sort"><option value="date">Сначала новые</option><option value="online">Онлайн сейчас</option>'+
  '<option value="lastSeen">Последний заход</option><option value="balance">По балансу</option>'+
  '<option value="activity">По активности</option><option value="country">По стране</option>'+
  '<option value="stars">Покупки звёзд</option><option value="duels">Дуэли</option>'+
  '<option value="net">Итог ±₽</option></select></div>'+
  '<div class="sub">Показано игроков: '+d.shown+' из '+d.total+' · гостей по поиску: '+((d.visitorTotals||{}).shown||0)+' · страна определяется по IP при заходе · источник: '+(d.source==='postgres'?'база Neon':'файл на сервере')+'</div>'+
  '<div id="msg"></div>'+
  '<div class="cards">'+(cards||'<div class="card muted">Никого не нашлось.</div>')+'</div></section>'+guestBlock+
  '<section class="member-panel" id="gameHistory"><div class="section-head" style="margin:0"><div><h2>♠ История игр</h2><div class="section-kicker">Одна дуэль — одна строка в общей ленте; подробные записи доступны в режиме «По игрокам»</div></div></div>'+
   '<div class="tools"><input id="gameHistoryQuery" placeholder="Поиск: игрок, соперник, стол, Telegram ID"></div>'+
   '<div class="tools"><button type="button" class="history-mode active" id="gameHistoryTables">По столам</button><button type="button" class="history-mode" id="gameHistoryPlayers">По игрокам</button></div>'+
   '<div class="sub" id="gameHistoryCount">Загрузка истории…</div><div id="gameHistoryRows" class="audit-list"></div></section>'+
  '<div class="sub" style="margin-top:12px">Кнопки «+500 / +1 000 / +2 000 ₽» прибавляют к балансу. '+
  '«Задать итог» ставит баланс ровно на введённую сумму, круглыми сотнями. Очки ранга — честный счёт за «Стуки». '+
  'Особый титул держит ранг независимо от очков (как «Легенда хаты» у RI_Osman). '+
  'Заблокированный высаживается из-за стола и больше не садится, пока не разблокируешь.</div>';
 startGameHistory();
 const guestSection=view.querySelector('.guest-fold');
 if(guestSection) view.insertBefore(roomsMount,guestSection);
 const notifyBtn=document.getElementById('notifyEnable');
 const notifyState=document.getElementById('notifyState');
 if(notifyBtn){
  if('Notification' in window&&Notification.permission==='granted'){notifyBtn.textContent='🔔 Уведомления включены';if(notifyState)notifyState.textContent='Браузер будет показывать уведомления, даже если вкладка свернута.';}
  notifyBtn.onclick=async()=>{
   if(!('Notification' in window)){if(notifyState)notifyState.textContent='Этот браузер не поддерживает системные уведомления.';return;}
   try{const permission=await Notification.requestPermission();
    if(permission==='granted'){notifyBtn.textContent='🔔 Уведомления включены';if(notifyState)notifyState.textContent='Системные уведомления разрешены.';announceNewRegistration({nick:'Проверка уведомлений',username:''});}
    else if(notifyState)notifyState.textContent='Разрешение не выдано. Оповещения внутри админки всё равно работают.';
   }catch(e){if(notifyState)notifyState.textContent='Не удалось включить системные уведомления.';}
  };
 }
 view.querySelectorAll('[data-scroll]').forEach(el=>{el.onclick=()=>{const t=document.getElementById(el.dataset.scroll);if(t)t.scrollIntoView({behavior:'smooth'});};});
 const sel=document.getElementById('sort');sel.value=sort;
 sel.onchange=()=>{sort=sel.value;load();};
 const act=async(id,action,value,confirmText)=>{
  if(!confirm(confirmText))return load();
  const r=await api('/admin/api/player',{method:'POST',
   headers:{'Content-Type':'application/json'},
   body:JSON.stringify({tgId:id,action:action,value:value})});
  await load();
  const m=document.getElementById('msg');
  if(m)m.textContent=r.status===200?('Готово: '+((r.data&&r.data.note)||'сохранено')+'.')
   :('Не вышло: '+((r.data&&r.data.error)||r.status));
  if(m&&r.status!==200)m.style.color='#ff9d8a';};
 view.querySelectorAll('button[data-act]').forEach(b=>{b.onclick=()=>{
  const id=b.dataset.id,nick=b.dataset.nick;
  if(b.dataset.act==='addBalance'){const v=Number(b.dataset.val),bal=Number(b.dataset.bal)||0;
   act(id,'addBalance',v,'Добавить +'+v.toLocaleString('ru-RU')+' ₽ игроку '+nick+
    '? Баланс станет '+(bal+v).toLocaleString('ru-RU')+' ₽.');}
  else if(b.dataset.act==='setBalance'){const v=document.getElementById('bal-'+id).value;
   act(id,'setBalance',Number(v),'Задать итог баланса '+nick+': ровно '+
    Number(v).toLocaleString('ru-RU')+' ₽? Это не прибавка, а новая сумма целиком.');}
  else if(b.dataset.act==='setAutoRefill'){
   const v=b.dataset.val==='0'?0:Number(document.getElementById('refill-'+id).value);
   const msg=v>0?('Включить для '+nick+' автопополнение до '+v.toLocaleString('ru-RU')+
    ' ₽, когда баланс упадёт до 1 000 ₽ или ниже?'):('Выключить автопополнение для '+nick+'?');
   act(id,'setAutoRefill',v,msg);}
  else if(b.dataset.act==='setPoints'){const v=document.getElementById('pts-'+id).value;
   act(id,'setPoints',Number(v),'Задать очки ранга '+nick+': '+v+'?');}
  else if(b.dataset.act==='setBlocked'){const v=b.dataset.val==='1';
   act(id,'setBlocked',v,v?('Заблокировать '+nick+'? Он будет высажен из-за стола и не сможет сесть.')
    :('Разблокировать '+nick+'?'));}};});
 view.querySelectorAll('select[id^="ttl-"]').forEach(sel=>{sel.onchange=()=>{
  const label=sel.value===''?'по списку хаты':sel.value==='none'?'нет (снять)':sel.value;
  act(sel.dataset.id,'setTitle',sel.value,
   'Особый титул '+sel.dataset.nick+': '+label+'?');};});
 let t;const inp=document.getElementById('q');
 inp.oninput=()=>{clearTimeout(t);t=setTimeout(()=>{query=inp.value;load().then(()=>{
   const n=document.getElementById('q');if(n){n.focus();n.setSelectionRange(n.value.length,n.value.length);}});},350);};
 }catch(e){showFatal(e);}}
document.getElementById('logout').onclick=async()=>{
 await api('/admin/logout',{method:'POST'});showLogin('Вышел из админки.');};
load().catch(showFatal);
</script></body></html>`;
function adminJson(res, code, obj, headers) {
  res.writeHead(code, Object.assign(
    { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }, headers || {}));
  res.end(JSON.stringify(obj));
}
function handleAdmin(req, res, urlObj) {
  const url = urlObj.pathname;
  if (url === '/admin' && req.method === 'GET') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
    return res.end(ADMIN_PAGE), true;
  }
  if (url === '/admin/api/rooms' && req.method === 'GET') {
    if (!adminPassword()) return adminJson(res,503,{error:'Админка закрыта.'}),true;
    if (!adminAuthed(req)) return adminJson(res,401,{error:'Нужен пароль владельца.'}),true;
    return adminJson(res,200,{rooms:adminRoomsData()}),true;
  }
  if (url === '/admin/api/room' && req.method === 'GET') {
    if (!adminPassword()) return adminJson(res,503,{error:'Админка закрыта.'}),true;
    if (!adminAuthed(req)) return adminJson(res,401,{error:'Нужен пароль владельца.'}),true;
    const d=adminRoomDetail(urlObj.searchParams.get('code'));
    return adminJson(res,d?200:404,d||{error:'Стол не найден.'}),true;
  }
  if (url === '/admin/api/overview' && req.method === 'GET') {
    if (!adminPassword()) return adminJson(res,503,{error:'Админка закрыта.'}),true;
    if (!adminAuthed(req)) return adminJson(res,401,{error:'Нужен пароль владельца.'}),true;
    return adminJson(res,200,adminOverviewData()),true;
  }
  if (url === '/admin/api/players' && req.method === 'GET') {
    if (!adminPassword()) return adminJson(res, 503,
      { error: 'Админка закрыта: задайте ADMIN_PASSWORD в Render Environment.' }), true;
    if (!adminAuthed(req)) return adminJson(res, 401, { error: 'Нужен пароль владельца.' }), true;
    return adminJson(res, 200,
      adminPlayersData(urlObj.searchParams.get('q'), urlObj.searchParams.get('sort'))), true;
  }
  if (url === '/admin/api/finance' && req.method === 'GET') {
    if (!adminPassword()) return adminJson(res,503,{error:'Админка закрыта.'}),true;
    if (!adminAuthed(req)) return adminJson(res,401,{error:'Нужен пароль владельца.'}),true;
    return adminJson(res,200,adminFinanceData(urlObj.searchParams.get('q'), urlObj.searchParams.get('limit'))),true;
  }
  if (url === '/admin/api/games' && req.method === 'GET') {
    if (!adminPassword()) return adminJson(res,503,{error:'Админка закрыта.'}),true;
    if (!adminAuthed(req)) return adminJson(res,401,{error:'Нужен пароль владельца.'}),true;
    return adminJson(res,200,adminGameHistoryData(urlObj.searchParams.get('q'),urlObj.searchParams.get('limit'))),true;
  }
  if (url === '/admin/api/audit' && req.method === 'GET') {
    if (!adminPassword()) return adminJson(res,503,{error:'Админка закрыта.'}),true;
    if (!adminAuthed(req)) return adminJson(res,401,{error:'Нужен пароль владельца.'}),true;
    return adminJson(res,200,adminAuditData()),true;
  }
  if (url === '/admin/api/player' && req.method === 'POST') {
    if (!adminPassword()) return adminJson(res, 503,
      { error: 'Админка закрыта: задайте ADMIN_PASSWORD в Render Environment.' }), true;
    if (!adminAuthed(req)) return adminJson(res, 401, { error: 'Нужен пароль владельца.' }), true;
    let body = '';
    req.on('data', c => { body += c; if (body.length > 4096) req.destroy(); });
    req.on('end', () => {
      let parsed = {};
      try { parsed = JSON.parse(body); } catch (e) {}
      const out = adminPlayerAction(parsed);
      adminJson(res, out.code, out.error ? { error: out.error } : out);
    });
    return true;
  }
  if (url === '/admin/login' && req.method === 'POST') {
    if (!adminPassword()) return adminJson(res, 503,
      { error: 'Админка закрыта: задайте ADMIN_PASSWORD в Render Environment.' }), true;
    const ip = req.headers['x-forwarded-for'] || req.socket.remoteAddress || '';
    if (!adminLoginAllowed(ip)) return adminJson(res, 429,
      { error: 'Слишком много попыток. Подожди 10 минут.' }), true;
    let body = '';
    req.on('data', c => { body += c; if (body.length > 4096) req.destroy(); });
    req.on('end', () => {
      let given = '';
      try { given = String(JSON.parse(body).password || ''); } catch (e) {}
      const a = crypto.createHash('sha256').update(given).digest();
      const b = crypto.createHash('sha256').update(adminPassword()).digest();
      if (!crypto.timingSafeEqual(a, b)) {
        const attempts = adminLoginAttempts.get(ip) || [];
        attempts.push(Date.now());
        adminLoginAttempts.set(ip, attempts);
        adminLoginFails.push(Date.now());
        return adminJson(res, 401, { error: 'Пароль не подошёл.' });
      }
      const exp = Date.now() + ADMIN_SESSION_MS;
      const secure = req.headers['x-forwarded-proto'] === 'https' ? '; Secure' : '';
      adminJson(res, 200, { ok: true }, { 'Set-Cookie':
        ADMIN_COOKIE + '=' + encodeURIComponent(adminSessionToken(exp)) +
        '; Path=/admin; HttpOnly; SameSite=Lax; Max-Age=' + (ADMIN_SESSION_MS / 1000) + secure });
    });
    return true;
  }
  if (url === '/admin/logout' && req.method === 'POST') {
    return adminJson(res, 200, { ok: true }, { 'Set-Cookie':
      ADMIN_COOKIE + '=; Path=/admin; HttpOnly; SameSite=Lax; Max-Age=0' }), true;
  }
  return false;
}

/* ---------- WebSocket протокол ---------- */
const PUBLIC_FILES = new Map([
  ['/', 'index.html'],
  ['/index.html', 'index.html'],
  ['/voice.js', 'voice.js'],
  ['/manifest.webmanifest', 'manifest.webmanifest'],
  ['/sw.js', 'sw.js'],
  ['/icon.svg', 'icon.svg'],
  ['/bots.svg', 'bots.svg'],
  ['/owner.svg', 'owner.svg'],
  ['/gerb.svg', 'gerb.svg'],
  ['/sfx.js', 'sfx.js'],
]);
const gzipCache = new Map();
const ICON_PNG = require('./icons.js'); // герб PNG base64, см. icons.js
const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/telegram/webhook' && req.method === 'POST') {
    // обновления бота: подтверждение и успешная оплата Telegram Stars.
    // Подлинность — secret_token, который Telegram шлёт заголовком.
    const given = String(req.headers['x-telegram-bot-api-secret-token'] || '');
    const expected = telegramWebhookSecret();
    const a = Buffer.from(given), b = Buffer.from(expected);
    if (!expected || a.length !== b.length || !crypto.timingSafeEqual(a, b)) {
      res.writeHead(403); return res.end('Forbidden');
    }
    let body = '';
    req.on('data', c => { body += c; if (body.length > 65536) req.destroy(); });
    req.on('end', async () => {
      let update = null;
      try { update = JSON.parse(body); } catch (e) {}
      if (dbLoading) { res.writeHead(503); return res.end('retry'); } // база ещё не прочитана — Telegram пришлёт позже
      try { await handleTelegramUpdate(update); }
      catch (e) { console.error('Telegram webhook:', e.message); }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end('{"ok":true}');
    });
    return;
  }
  if (url === '/admin' || url.startsWith('/admin/')) {
    let urlObj;
    try { urlObj = new URL(req.url, 'http://localhost'); } catch (e) { urlObj = { pathname: url, searchParams: new URLSearchParams() }; }
    if (handleAdmin(req, res, urlObj)) return;
    res.writeHead(404); return res.end('Not found');
  }
  if (url === '/api/rooms') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify({ rooms: listPublicRooms() }));
  }
  if (url === '/api/app-version') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify(APP_VERSION));
  }
  let visitorId = visitorFromRequest(req);
  const visitorIpHash = ipHashFromRequest(req);
  if ((url === '/' || url === '/index.html') && req.method === 'GET') {
    if (!visitorId) visitorId = crypto.randomBytes(18).toString('hex');
    const visitId = visitorId;
    const geo = geoFromRequest(req, resolved => {
      const v = visitors.get(visitId);
      if (v) applyVisitorGeo(v, resolved);
      const linked = v && v.linkedTgId && profiles[String(v.linkedTgId)];
      if (linked) touchProfilePresence(linked, resolved);
    });
    const visitor = trackVisitor(visitorId,'visit','',visitorIpHash,geo);
    if (visitor && visitor.linkedTgId && profiles[String(visitor.linkedTgId)])
      touchProfilePresence(profiles[String(visitor.linkedTgId)], geo);
    const secure = req.headers['x-forwarded-proto'] === 'https' ? '; Secure' : '';
    res.setHeader('Set-Cookie', VISITOR_COOKIE+'='+encodeURIComponent(visitorToken(visitorId))+
      '; Path=/; HttpOnly; SameSite=Lax; Max-Age=31536000'+secure);
  }
  if (ICON_PNG[url.slice(1)] && (req.method === 'GET' || req.method === 'HEAD')) {
    const isGiftSprite = url === '/gifts3d.webp';
    res.writeHead(200, { 'Content-Type': isGiftSprite ? 'image/webp' : 'image/png',
      'Cache-Control': isGiftSprite ? 'public, max-age=86400'
        : 'no-store, no-cache, must-revalidate' });
    return res.end(req.method === 'HEAD' ? undefined
      : Buffer.from(ICON_PNG[url.slice(1)], 'base64'));
  }
  const file = PUBLIC_FILES.get(url);
  if (!file) { res.writeHead(404); return res.end('Not found'); }
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    res.writeHead(405, { Allow: 'GET, HEAD' });
    return res.end('Method not allowed');
  }
  const root = fs.existsSync(path.join(__dirname, 'public')) ? path.join(__dirname, 'public') : __dirname;
  const fp = path.join(root, file);
  fs.readFile(fp, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    const types = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css', '.mp3': 'audio/mpeg', '.webmanifest': 'application/manifest+json; charset=utf-8', '.svg': 'image/svg+xml; charset=utf-8', '.webp': 'image/webp', '.jpg': 'image/jpeg', '.png': 'image/png' };
    const headers = { 'Content-Type': types[path.extname(fp)] || 'application/octet-stream',
      ...(['index.html','sw.js'].includes(path.basename(fp)) ? { 'Clear-Site-Data': '"cache"' } : {}),
      'Cache-Control': (['index.html','sw.js','manifest.webmanifest','icon.svg','icon-192.png','icon-512.png'].includes(path.basename(fp))) ? 'no-store, no-cache, must-revalidate'
        : (path.extname(fp) === '.mp3' || path.basename(fp) === 'bots.svg' || path.basename(fp) === 'owner.svg' || path.basename(fp) === 'gerb.svg' || path.basename(fp) === 'voice.js' || path.basename(fp) === 'sfx.js') ? 'public, max-age=86400' : 'no-cache' };
    // словари языков раздули index.html — отдаём gzip, телефон качает в разы меньше
    let body = data;
    if (data.length > 10240 && /gzip/.test(req.headers['accept-encoding'] || '') &&
        ['.html', '.js', '.svg', '.webmanifest'].includes(path.extname(fp))) {
      const key = fp + ':' + data.length;
      if (!gzipCache.has(key)) {
        if (gzipCache.size >= MAX_GZIP_CACHE_ENTRIES) {
          const firstKey = gzipCache.keys().next().value;
          if (firstKey !== undefined) gzipCache.delete(firstKey);
        }
        gzipCache.set(key, zlib.gzipSync(data));
      }
      body = gzipCache.get(key);
      headers['Content-Encoding'] = 'gzip';
      headers['Vary'] = 'Accept-Encoding';
    }
    res.writeHead(200, headers);
    res.end(req.method === 'HEAD' ? undefined : body);
  });
});

// Разрешаем браузерные WebSocket только с домена приложения или из
// явно заданного списка. Клиенты без Origin (нативные приложения) допускаются.
const WS_ALLOWED_ORIGINS = new Set();
try { WS_ALLOWED_ORIGINS.add(new URL(PUBLIC_BASE_URL).origin); } catch (e) {}
for (const value of String(process.env.WS_ALLOWED_ORIGINS || '').split(',')) {
  const origin = value.trim();
  if (!origin) continue;
  try { WS_ALLOWED_ORIGINS.add(new URL(origin).origin); } catch (e) {
    console.error('Пропущен некорректный WS_ALLOWED_ORIGINS origin:', origin);
  }
}
// Ограничиваем размер кадров, отключаем сжатие и проверяем Origin браузера.
const wss = new WebSocketServer({
  server,
  maxPayload: 64 * 1024,
  perMessageDeflate: false,
  verifyClient: (info, done) => {
    const origin = info.origin;
    if (!origin || WS_ALLOWED_ORIGINS.has(origin)) return done(true);
    return done(false, 403, 'Origin is not allowed');
  },
});

wss.on('connection', (ws, req) => {
  const visitorId = visitorFromRequest(req);
  const visitorIpHash = ipHashFromRequest(req);
  ws._visitorId = visitorId;
  registerVisitorSocket(ws);
  ws._geo = geoFromRequest(req, resolved => {
    ws._geo = resolved;
    if (visitorId) { const known = visitors.get(visitorId); if (known) applyVisitorGeo(known, resolved); }
    if (ws._prof) touchProfilePresence(ws._prof, resolved);
  });
  if (visitorId) {
    const known = visitors.get(visitorId) ||
      trackVisitor(visitorId, 'visit', '', visitorIpHash, ws._geo);
    if (known) { known.ipHash = visitorIpHash; known.lastSeen = Date.now(); applyVisitorGeo(known, ws._geo); saveVisitor(known); }
  }
  let room = null, me = null;
  // Защита от спама сообщениями на уровне соединения.
  // Игровые ходы остаются быстрыми; при превышении лимита соединение закрывается.
  let messageWindowStartedAt = Date.now();
  let messageWindowCount = 0;
  // у голосового сигналинга свой, щедрый лимит: ICE-кандидаты на пятерых
  // собеседников не должны закрывать соединение как спам игровых ходов
  let voiceWindowStartedAt = Date.now();
  let voiceWindowCount = 0;

  function bind(r, p) {
    room = r; me = p;
    r.lastLiveAt = Date.now();
    // переподключение к своему месту: прежний сокет места теряет управление
    if (p.ws && p.ws !== ws && p.ws.readyState === 1) {
      try { p.ws.close(4001, 'Место перехвачено новым подключением'); } catch (e) {}
    }
    p.ws = ws; p.connected = true; p.disconnectedAt = 0;
    if (p.profile) registerSocket(ws, p.profile);
    ws.send(JSON.stringify({ type: 'joined', code: r.code, playerId: p.id, token: p.token }));
    broadcast(r);
  }

  ws.on('message', async raw => {
    const now = Date.now();
    let msg;
    try { msg = JSON.parse(raw, cleanReviver); } catch { return; }
    if (!msg || typeof msg !== 'object') return;
    if (msg && msg.type === 'voiceSignal') {
      if (now - voiceWindowStartedAt >= 10000) {
        voiceWindowStartedAt = now;
        voiceWindowCount = 0;
      }
      voiceWindowCount += 1;
      if (voiceWindowCount > 600) {
        ws.close(1008, 'Слишком много сообщений');
        return;
      }
    } else {
      if (now - messageWindowStartedAt >= 10000) {
        messageWindowStartedAt = now;
        messageWindowCount = 0;
      }
      messageWindowCount += 1;
      if (messageWindowCount > 80) {
        ws.close(1008, 'Слишком много сообщений');
        return;
      }
    }
    if (dbLoading && msg.type !== 'ping' && msg.type !== 'voiceSignal')
      return sendError(ws, DB_LOADING_TEXT, 'db_loading');
    try {
      switch (msg.type) {
        case 'auth': {
          // вход через Telegram: initData (Mini App) или tgLogin (Login Widget
          // в браузере); сервер проверяет подпись и отдаёт профиль на экран входа
          const auth = resolveProfile(msg, ws);
          if (!auth) { ws.send(JSON.stringify({ type: 'profile', profile: null })); break; }
          if (auth.error) return sendError(ws, auth.error, auth.code);
          registerSocket(ws, auth.profile);
          ws.send(JSON.stringify({ type: 'profile',
            profile: publicProfile(auth.profile, auth.verified),
            sessionToken: issueSessionToken(auth.profile, auth.verified) }));
          break;
        }
        case 'logout': {
          // выход из Telegram-профиля: отвязываем профиль от соединения
          unregisterSocket(ws);
          ws._prof = null; ws._profVerified = false;
          ws.send(JSON.stringify({ type: 'profile', profile: null }));
          break;
        }
        case 'create': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (auth && isBlockedProfile(auth.profile))
            return sendError(ws, BLOCKED_TEXT, 'blocked');
          const seatedCreate = seatedRoomOf((auth && auth.profile) ||
            (visitorId ? profiles['guest:' + visitorId] : null));
          if (seatedCreate) return sendError(ws, ONE_TABLE_TEXT, 'one_table');
          if (rooms.size >= MAX_ACTIVE_ROOMS)
            return sendError(ws, 'Сервер перегружен, все столы заняты. Попробуйте через минуту.');
          const testDeck = ALLOW_TEST_DECK && Array.isArray(msg.testDeck) ? msg.testDeck : null;
          const guestExit = Number(msg.settings && msg.settings.exit);
          if (auth && auth.profile && !normalizeProfile(auth.profile).stats.nickChosen && msg.nick) {
            auth.profile.nick = clip(String(msg.nick).trim(), 20) || auth.profile.nick;
            auth.profile.stats.nickChosen = 1; saveProfiles(auth.profile);
          }
          const guest = auth && auth.profile ? null : ensureGuestProfile(visitorId, msg.nick,
            [200,500,1000,1500,2000,5000].includes(guestExit) ? guestExit * 4 : 2000);
          if ((!auth || !auth.profile) && !guest) return sendError(ws, 'Не удалось восстановить гостевой профиль. Обнови страницу.');
          const creatorProfile = (auth && auth.profile) || guest;
          const entryError = tableEntryBalanceError(creatorProfile);
          if (entryError) {
            if (ws.readyState === 1) ws.send(JSON.stringify({
              type: 'error', code: 'INSUFFICIENT_FUNDS', required: TABLE_ENTRY_MIN_BALANCE,
              text: entryError, message: entryError
            }));
            return;
          }
          const { room: r, player } = newRoom(msg.nick, msg.aiBanker, testDeck, msg.bots, msg.bankerMode, msg.open, msg.settings, (auth && auth.profile) || guest);
          if (!auth || !auth.profile) trackVisitor(visitorId,'create',player.nick,visitorIpHash,ws._geo);
          log(r, `Стол: выход Банкира ${money(exitOf(r))}, минимум ${money(minBetOf(r))}, «Стук» на ${money(stukOf(r))}` +
            (r.tournament.minutes ? `, турнир ${r.tournament.minutes} мин` : '') + '.');
          log(r, `Комната создана. ${r.duel ? 'Формат «один на один» — дуэль на двоих. ' : ''}${r.open ? 'Открытый стол — виден в списке.' : 'Закрытый стол — вход только по коду.'} Код: ${r.code}. ${r.bankerMode === 'ai' ? 'Банкир — ИИ.' : r.bankerMode === 'ace' ? 'Банкир — по тузу буби.' : 'Создатель — Банкир.'}` +
            (r.bots ? ` За столом боты: ${r.players.filter(p => p.bot).map(p => p.nick).join(', ')}.` : ''));
          bind(r, player);
          if (msg.autoStart && (r.bankerMode === 'ace' ? r.players.length >= 2 : opponentsOf(r).length > 0)) {
            startGame(r);
            broadcast(r);
          }
          // своим, кто сам включил напоминания, — «за катраном собираются»
          notifyGatherFriends(r, auth && auth.profile);
          break;
        }
        case 'join': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (auth && isBlockedProfile(auth.profile))
            return sendError(ws, BLOCKED_TEXT, 'blocked');
          const r = rooms.get(String(msg.code || '').toUpperCase().trim());
          if (!r) return sendError(ws, 'Комната с таким кодом не найдена.');
          // повторный вход того же игрока — без дублей: по токену или по тому же
          // Telegram ID; только по нику — лишь гостевое место без профиля, иначе
          // зная ник из открытого списка столов, можно перехватить чужое место
          // Авторизованный игрок возвращается под своим первым сохранённым ником.
          // Переданный клиентом msg.nick не может переименовать Telegram-профиль.
          if (auth && auth.profile && !normalizeProfile(auth.profile).stats.nickChosen && msg.nick) {
            auth.profile.nick = clip(String(msg.nick).trim(), 20) || auth.profile.nick;
            auth.profile.stats.nickChosen = 1; saveProfiles(auth.profile);
          }
          const nick = clip((auth && auth.profile && auth.profile.nick) || msg.nick || 'Игрок', 20);
          const authTgId = auth && auth.profile ? String(auth.profile.tgId) : null;
          const guest = auth && auth.profile ? null : ensureGuestProfile(visitorId, nick, startBalanceOf(r));
          if ((!auth || !auth.profile) && !guest) return sendError(ws, 'Гостевой профиль уже привязан к Telegram. Войди через Telegram.');
          if (!auth || !auth.profile) trackVisitor(visitorId,'join',nick,visitorIpHash,ws._geo);
          const existing = r.players.find(x => !x.bot && !x.ai && (
            (msg.token && x.token === msg.token) ||
            (authTgId && x.tgId && String(x.tgId) === authTgId)
          ));
          if (existing) {
            if (auth && auth.profile && !existing.profile) {
              existing.profile = auth.profile; existing.tgId = auth.profile.tgId;
            }
            log(r, `${existing.nick} вернулся за стол.`);
            bind(r, existing);
            break;
          }
          // Единый порог действует при входе в любой режим и на любую роль.
          // Возврат на уже занятое место выше разрешён даже после игровых потерь.
          const entryError = tableEntryBalanceError((auth && auth.profile) || guest);
          if (entryError) return sendError(ws, entryError, 'INSUFFICIENT_FUNDS');
          const seatedJoin = seatedRoomOf((auth && auth.profile) || guest);
          if (seatedJoin && seatedJoin !== r)
            return sendError(ws, ONE_TABLE_TEXT, 'one_table');
          const maxPlayers = r.maxPlayers || MAX_PLAYERS;
          const replaceBot = !r.duel ? replaceableBotOf(r) : null;
          if (r.players.length >= maxPlayers && !replaceBot)
            return sendError(ws, r.duel ? 'Дуэль уже идёт: за столом двое.' : 'Стол полон (6 участников).');
          // посадка за стол сама друзей не создаёт: дружба — только
          // запросом и принятием во вкладке «Друзья» / карточке игрока
          if (r.phase === 'lobby') {
            const bot = replaceBot;
            let seatIndex = -1;
            if (bot) {
              seatIndex = r.players.indexOf(bot);
              r.players.splice(seatIndex, 1);
              r.bots = r.players.filter(x => x.bot).length;
              log(r, `Бот ${bot.nick} уступил место живому игроку.`);
            }
            const p = addPlayer(r, nick, 'opponent', false, (auth && auth.profile) || guest);
            if (seatIndex >= 0) {
              r.players.splice(r.players.indexOf(p), 1);
              r.players.splice(Math.min(seatIndex, r.players.length), 0, p);
            }
            log(r, `${p.nick} сел за стол.`);
            bind(r, p);
          } else {
            // В активном круге бот доигрывает текущую руку; новый игрок ждёт
            // следующего круга. Если бот сам ожидал следующего круга, убираем его сразу.
            const bot = replaceBot;
            if (bot) {
              if (bot.waiting) {
                r.players = r.players.filter(x => x.id !== bot.id);
                r.bots = r.players.filter(x => x.bot).length;
                log(r, `Бот ${bot.nick} уступил место ${nick}.`);
              } else {
                bot.leaveAfterRound = true;
                log(r, `Бот ${bot.nick} доиграет текущий круг и уступит место живому игроку.`);
              }
            }
            const p = addPlayer(r, nick, 'opponent', true, (auth && auth.profile) || guest);
            log(r, bot
              ? `${p.nick} занял место бота и подключится к игре со следующего круга.`
              : `${p.nick} сел за стол, ждёт следующего круга.`);
            bind(r, p);
          }
          break;
        }
        case 'aceSkip': {
          // касание по сцене Банкира: показ сдачи ускоряется, порядок карт тот же
          if (room && room.phase === 'ace' && !room.aceWinner && room.aceStep) {
            room.aceFast = true;
            clearTimeout(room.aceTimer);
            room.aceTimer = setTimeout(room.aceStep, BOT_DELAY !== null ? BOT_DELAY : 30);
          }
          break;
        }
        case 'leave': {
          if (!room || !me) return;
          if (!room.players.includes(me)) { // уже высажен владельцем
            room = null; me = null;
            if (ws.readyState === 1) ws.send(JSON.stringify({ type: 'left', profile: null }));
            break;
          }
          const r = room, p = me;
          room = null; me = null;
          leavePlayer(r, p);
          syncProfile(p); // баланс/ник ушедшего — в профиль один раз, до подтверждения
          if (ws.readyState === 1) ws.send(JSON.stringify({ type: 'left',
            profile: publicProfile(p.profile, true) }));
          if (rooms.has(r.code)) broadcast(r);
          break;
        }
        case 'reconnect': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          const r = rooms.get(String(msg.code || '').toUpperCase().trim());
          if (!r) return sendError(ws, 'Комната не найдена.');
          const p = r.players.find(x => x.token && x.token === msg.token);
          if (!p) return sendError(ws, 'Не удалось вернуться в комнату.');
          if (p.tgId && auth && auth.profile &&
              String(p.tgId) !== String(auth.profile.tgId))
            return sendError(ws, 'Это место закреплено за другим Telegram-профилем.');
          if (isBlockedProfile(p.profile))
            return sendError(ws, BLOCKED_TEXT, 'blocked');
          const seatedReconnect = seatedRoomOf(p.profile);
          if (seatedReconnect && seatedReconnect !== r)
            return sendError(ws, ONE_TABLE_TEXT, 'one_table');
          if (!r.players.includes(p))
            return sendError(ws, 'Место уже освобождено. Займи свободное место за столом.');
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
          if (room.bankerMode === 'ace' ? room.players.length < 2 : !opponentsOf(room).length) {
            return sendError(ws, 'Нужен хотя бы один соперник: поделись кодом комнаты или добавь ботов при создании.');
          }
          startGame(room);
          broadcast(room);
          break;
        }
        case 'addBot': {
          if (!room || !me) return;
          const err = hostAddBot(room, me);
          if (err) sendError(ws, err);
          broadcast(room);
          break;
        }
        case 'removeBot': {
          if (!room || !me) return;
          const err = hostRemoveBot(room, me);
          if (err) sendError(ws, err);
          broadcast(room);
          break;
        }
        case 'bankerPeek': {
          if (!room || !me || bankerOf(room)?.id !== me.id)
            return sendError(ws, 'Подсмотреть карты может только действующий Банкир.');
          if (room.phase === 'lobby' || room.phase === 'ace' || room.phase === 'finished')
            return sendError(ws, 'Сейчас подсмотр недоступен.');
          const playedCards = (room.roundDuels || []).some(e =>
            (e.oppHand && e.oppHand.length) || (e.bankerHand && e.bankerHand.length));
          if (!playedCards)
            return sendError(ws, 'Пока нет отыгранных карт в этом круге. Подсмотр станет доступен после первой дуэли.');
          const access = consumeBankerPeek(me, room);
          if (access.error) return sendError(ws, access.error);
          // Банкир видит только фактически отыгранные карты обеих сторон.
          // Неотыгранная сохранённая карта Банкира в roundDuels не записывается.
          const cards = (room.roundDuels || []).flatMap(e => [
            ...(e.oppHand || []).map(c => ({ r: c.r, s: c.s, nick: e.oppNick, side: 'Соперник' })),
            ...(e.bankerHand || []).map(c => ({ r: c.r, s: c.s, nick: e.bankerNick, side: 'Банкир' })),
          ]);
          ws.send(JSON.stringify({ type: 'bankerPeek', round: room.round,
            cards, used: access.used, remaining: access.remaining, quota: access.quota }));
          broadcast(room); // обновить только счётчик квоты в обычном состоянии
          break;
        }
        case 'bet': {
          if (!room || room.phase !== 'bet') return;
          const cur = currentOpponent(room);
          if (!cur || cur.id !== me.id) return sendError(ws, 'Сейчас не твой ход.');
          const err = placeBet(room, me, msg.amount);
          if (err) sendError(ws, err);
          else markAfkManual(room, me);
          broadcast(room);
          break;
        }
        case 'primazAnswer': {
          if (!room || !me) return;
          const err = primazAnswer(room, me, !!msg.allow);
          if (err) sendError(ws, err);
          else markAfkManual(room, me);
          broadcast(room);
          break;
        }
        case 'primazAdd': {
          if (!room || !me) return;
          const err = primazAdd(room, me, msg.amount);
          if (err) sendError(ws, err);
          else markAfkManual(room, me);
          broadcast(room);
          break;
        }
        case 'bankerTakeExit': {
          if (!room || !me) return;
          const err = bankerTakeExit(room, me);
          if (err) sendError(ws, err);
          else markAfkManual(room, me);
          broadcast(room);
          break;
        }
        case 'primazPass': {
          if (!room || !me) return;
          const err = primazPass(room, me);
          if (err) sendError(ws, err);
          else markAfkManual(room, me);
          broadcast(room);
          break;
        }
        case 'primazDone': {
          // последняя рука закрывает примаз раньше срока; Банкир на своём
          // слове отказывается от выхода — играем за весь оставшийся банк
          if (!room || !me || room.phase !== 'primaz' || !room.primaz ||
              (room.primaz.oppId !== me.id &&
               !(room.primaz.stage === 'banker' && bankerOf(room) &&
                 bankerOf(room).id === me.id))) return;
          if (room.primaz.stage === 'ask' && room.primaz.oppId === me.id) {
            const err = primazAnswer(room, me, false);
            if (err) return sendError(ws, err);
          } else closePrimaz(room);
          markAfkManual(room, me);
          broadcast(room);
          break;
        }
        case 'skipRound': {
          if (!room || !me) return;
          const err = playerSkipRound(room, me);
          if (err) return sendError(ws, err);
          broadcast(room);
          break;
        }
        case 'passCard': {
          if (!room) return;
          if (room.phase === 'bet' && currentOpponent(room)?.id === me.id) {
            const err = playerPass(room, me);
            if (err) sendError(ws, err);
            else markAfkManual(room, me);
          } else return sendError(ws, 'Сейчас пас недоступен.');
          broadcast(room);
          break;
        }
        case 'dark': {
          if (!room || !me) return;
          const err = playerDark(room, me, false, msg.amount);
          if (err) return sendError(ws, err);
          broadcast(room);
          break;
        }
        case 'darkDone': {
          if (!room || !me) return;
          const err = playerDark(room, me, true);
          if (err) return sendError(ws, err);
          broadcast(room);
          break;
        }
        case 'darkLook': {
          if (!room || !me) return;
          const err = requestDarkLook(room, me);
          if (err) return sendError(ws, err);
          broadcast(room);
          break;
        }
        case 'hit': {
          if (!room) return;
          if (room.phase === 'playerDraw' && currentOpponent(room)?.id === me.id) {
            const err = playerHit(room, me);
            if (err) sendError(ws, err);
            else markAfkManual(room, me);
          } else if (room.phase === 'banker' && bankerOf(room)?.id === me.id && !me.ai) {
            const err = bankerHit(room);
            if (err) sendError(ws, err);
            else markAfkManual(room, me);
          } else return sendError(ws, 'Сейчас нельзя брать карту.');
          broadcast(room);
          break;
        }
        case 'stand': {
          if (!room) return;
          if (room.phase === 'playerDraw' && currentOpponent(room)?.id === me.id) {
            const err = playerStand(room, me);
            if (err) sendError(ws, err);
            else markAfkManual(room, me);
          } else if (room.phase === 'banker' && bankerOf(room)?.id === me.id && !me.ai) {
            const err = bankerStand(room);
            if (err) sendError(ws, err);
            else markAfkManual(room, me);
          } else return sendError(ws, 'Сейчас нельзя встать.');
          broadcast(room);
          break;
        }
        case 'seatSwapRequest': {
          if (!room || !me || !room.players.includes(me)) return;
          const targetId = String(msg.targetPlayerId || '');
          const target = room.players.find(p => p.id === targetId);
          if (!target || target.id === me.id || target.bot || target.ai || !target.connected)
            return sendError(ws, 'Обмен возможен только с подключённым игроком.');
          if (room.phase === 'finished' || room.phase === 'ace')
            return sendError(ws, 'Сейчас обмен местами недоступен.');
          if (room.seatSwapPending)
            return sendError(ws, 'Обмен уже согласован — ждём начала следующего круга.');
          if (room.seatSwapRequest && room.seatSwapRequest.expiresAt > now)
            return sendError(ws, 'За столом уже есть ожидающее предложение обмена.');
          room.seatSwapRequest = {
            fromId: me.id, toId: target.id, fromNick: me.nick, toNick: target.nick,
            expiresAt: now + 30000,
          };
          log(room, `${me.nick} предлагает ${target.nick} поменяться местами.`, 'shout');
          broadcast(room);
          break;
        }
        case 'seatSwapRespond': {
          if (!room || !me || !room.players.includes(me)) return;
          const request = room.seatSwapRequest;
          if (!request || request.toId !== me.id)
            return sendError(ws, 'Предложение обмена уже недействительно.');
          if (request.expiresAt < now) {
            room.seatSwapRequest = null;
            broadcast(room);
            return sendError(ws, 'Время предложения обмена истекло.');
          }
          if (msg.accept === true) {
            const fromIndex = room.players.findIndex(p => p.id === request.fromId);
            const toIndex = room.players.findIndex(p => p.id === request.toId);
            if (fromIndex < 0 || toIndex < 0) {
              room.seatSwapRequest = null;
              broadcast(room);
              return sendError(ws, 'Один из игроков уже покинул стол.');
            }
            if (room.phase === 'lobby') {
              [room.players[fromIndex], room.players[toIndex]] =
                [room.players[toIndex], room.players[fromIndex]];
              log(room, `${request.fromNick} и ${request.toNick} поменялись местами.`, 'shout');
            } else {
              room.seatSwapPending = { fromId: request.fromId, toId: request.toId,
                fromNick: request.fromNick, toNick: request.toNick };
              log(room, `${request.fromNick} и ${request.toNick} согласовали обмен. Пересадка будет после текущего круга.`, 'shout');
            }
          } else {
            log(room, `${me.nick} отказался от обмена местами.`, 'shout');
          }
          room.seatSwapRequest = null;
          broadcast(room);
          break;
        }
        case 'emote': {
          if (!room || !me) return;
          const text = String(msg.text || '');
          if (!isAllowedPlayerEmote(text)) return sendError(ws, 'Такая эмоция недоступна.');
          const targetId = String(msg.targetPlayerId || '');
          const target = targetId ? room.players.find(p => p.id === targetId) : null;
          if (targetId && (!target || target.id === me.id))
            return sendError(ws, 'Выбери другого игрока за столом.');
          if (target && text === '✨ Гляньте!')
            return sendError(ws, 'Эту эмоцию можно отправить только себе.');
          const now = Date.now();
          if (now - (room.emoteAt[me.id] || 0) < 2000) return; // антиспам: кулдаун 2 с
          if (text === '✨ Гляньте!') {
            // янтарная подсветка — добровольная, только на своих 19–20;
            // повторное нажатие выключает. Видят все за столом (flexId в состоянии).
            if (room.flexId === me.id) {
              room.flexId = null;
            } else {
              const sd = room.phase === 'result' ? room.lastShowdown : null;
              const myTotal = sd
                ? (sd.bankerId === me.id ? sd.bankerTotal
                  : sd.oppId === me.id ? sd.oppTotal : 0)
                : handTotal(me.hand);
              const myMove = (room.phase === 'playerDraw' && currentOpponent(room)?.id === me.id) ||
                (room.phase === 'banker' && bankerOf(room)?.id === me.id) ||
                !!(sd && (sd.oppId === me.id || sd.bankerId === me.id));
              if (!myMove || (myTotal !== 19 && myTotal !== 20))
                return sendError(ws, 'Повыпендриваться можно только на своих 19–20.');
              room.flexId = me.id;
              shout(room, me, text);
              botReact(room, 'flex', me);
            }
            room.emoteAt[me.id] = now;
            broadcast(room);
            break;
          }
          room.emoteAt[me.id] = now;
          if (target) {
            room.playerEmote = {
              id: ++playerEmoteSeq, playerId: target.id, fromNick: me.nick, text,
            };
            log(room, `💬 ${me.nick} → ${target.nick}: «${text}»`, 'shout');
          } else {
            shout(room, me, text);
            botReact(room, 'emote', me);
          }
          broadcast(room);
          break;
        }

        case 'voiceSignal': {
          // WebRTC-сигналинг только общего голосового канала стола.
          if (!room || !me) return;
          const kind = String(msg.kind || '');
          if (!VOICE_KINDS.has(kind)) return;
          const payload = msg.payload;
          if (payload !== undefined &&
              (typeof payload !== 'object' || payload === null ||
               JSON.stringify(payload).length > 30000)) return;
          const to = String(msg.to || '');
          const recipients = voiceRecipients(room, me, to);
          if (!recipients) return;
          const packet = JSON.stringify({
            type: 'voiceSignal', from: me.id, fromNick: me.nick,
            scope: to === 'table' ? 'table' : 'private', kind,
            payload: payload === undefined ? null : payload,
          });
          for (const p of recipients) {
            try { p.ws.send(packet); } catch (e) {}
          }
          break;
        }
        case 'chatSend': {
          if (!room || !me || !room.players.includes(me)) return;
          if (room.chatMuted[me.id]) return sendError(ws, 'Банкир ограничил тебе сообщения в чате.');
          const text = clip(String(msg.text || '').replace(/[\r\n\t]+/g, ' ').trim(), 300);
          if (!text) return;
          if (now - (room.chatRateAt[me.id] || 0) < 900) return;
          room.chatRateAt[me.id] = now;
          room.chat.push({ id: ++room.chatSeq, playerId: me.id, nick: me.nick, text, at: now, reactions: {}, system: false });
          if (room.chat.length > 100) room.chat.splice(0, room.chat.length - 100);
          broadcast(room);
          break;
        }
        case 'chatReact': {
          if (!room || !me || !room.players.includes(me)) return;
          const emoji = String(msg.emoji || '');
          if (!['👍', '😂', '🤝', '🎩', '🔥', '❤️'].includes(emoji)) return;
          const item = room.chat.find(x => x.id === Number(msg.messageId));
          if (!item) return;
          if (!item.reactions || typeof item.reactions !== 'object') item.reactions = {};
          const ids = item.reactions[emoji] || [];
          const at = ids.indexOf(me.id);
          if (at >= 0) ids.splice(at, 1); else ids.push(me.id);
          if (ids.length) item.reactions[emoji] = ids; else delete item.reactions[emoji];
          broadcast(room);
          break;
        }
        case 'chatModerate': {
          if (!room || !me || !room.players.includes(me)) return;
          const banker = bankerOf(room);
          if (!banker || banker.id !== me.id) return sendError(ws, 'Управлять чатом может только действующий Банкир.');
          const targetId = String(msg.playerId || '');
          const target = room.players.find(p => p.id === targetId);
          if (!target || target.id === me.id || target.bot || target.ai) return sendError(ws, 'Нельзя ограничить этого участника.');
          const muted = msg.mute === true;
          if (muted) room.chatMuted[target.id] = true; else delete room.chatMuted[target.id];
          room.chat.push({ id: ++room.chatSeq, playerId: null, nick: 'Система',
            text: muted ? (target.nick + ' ограничен в чате банкиром.') : (target.nick + ' снова может писать в чат.'),
            at: now, reactions: {}, system: true });
          if (room.chat.length > 100) room.chat.splice(0, room.chat.length - 100);
          broadcast(room);
          break;
        }
        case 'tasks': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (!auth || !isTelegramProfile(auth.profile)) {
            ws.send(JSON.stringify({ type: 'tasks', tasks: { guest: true } }));
            break;
          }
          registerSocket(ws, auth.profile);
          ws.send(JSON.stringify({ type: 'tasks', tasks: tasksState(auth.profile) }));
          break;
        }
        case 'taskClaim': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (!auth || !isTelegramProfile(auth.profile))
            return sendError(ws, 'Задания доступны только Telegram-профилям — войди через Telegram.');
          const res = claimTask(auth.profile, String(msg.id || ''));
          if (res.error) return sendError(ws, res.error);
          registerSocket(ws, auth.profile);
          ws.send(JSON.stringify({ type: 'taskReward',
            text: '🎯 Задание оплачено: +' + res.reward.toLocaleString('ru-RU') + ' ₽' }));
          ws.send(JSON.stringify({ type: 'tasks', tasks: tasksState(auth.profile) }));
          ws.send(JSON.stringify({ type: 'profile',
            profile: publicProfile(auth.profile, auth.verified),
            sessionToken: issueSessionToken(auth.profile, auth.verified) }));
          if (room && me) broadcast(room);
          break;
        }
        case 'buyChips': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (!auth || !isTelegramProfile(auth.profile))
            return sendError(ws, 'Покупка фишек — только для Telegram-профилей. Войди через Telegram.');
          registerSocket(ws, auth.profile);
          const inv = await createStarsInvoice(auth.profile, String(msg.packId || ''));
          if (inv.error) return sendError(ws, inv.error);
          ws.send(JSON.stringify({ type: 'invoice', url: inv.url,
            packId: inv.pack.id, chips: inv.pack.chips, stars: inv.pack.stars }));
          break;
        }
        case 'social': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (!auth) { // гость: рейтинг виден, личное — после входа через Telegram
            ws.send(JSON.stringify({ type: 'social', guest: true, me: null, friends: [],
              friendRequestsIn: [], friendRequestsOut: [], friendUnreadTotal: 0,
              giftCatalog: GIFT_CATALOG,
              achievements: ACHIEVEMENTS.map(a => ({ id: a.id, icon: a.icon, title: a.title,
                text: a.text, unlockedAt: null })),
              history: [], tables: [], bankerWeek: bankerOfWeek(null),
              leaderboardWeek: leaderboard('week', null),
              leaderboardAll: leaderboard('all', null),
              collection: { selected: { back: 'carved', felt: 'green' },
                backs: COLLECTION.backs.map(x => ({ id: x.id, title: x.title, hint: x.hint, unlocked: x.id === 'carved' })),
                felts: COLLECTION.felts.map(x => ({ id: x.id, title: x.title, hint: x.hint, unlocked: x.id === 'green' })) } }));
            break;
          }
          registerSocket(ws, auth.profile);
          ws.send(JSON.stringify(socialData(auth.profile)));
          break;
        }
        case 'playerCard': {
          // карточка игрока по нажатию на его место: профиль живого,
          // короткая карточка бота. Чужие карты сюда не попадают.
          if (!room || !me) return;
          const target = room.players.find(x => x.id === String(msg.playerId || ''));
          if (!target) return sendError(ws, 'Игрок уже вышел из-за стола.');
          let card;
          if (target.bot || target.ai) {
            card = { bot: true, nick: target.nick, role: target.role,
              balance: target.balance,
              desc: BOT_DESCS[target.nick] || 'Свой человек за катраном. Играет честно.' };
          } else if (target.profile && isTelegramProfile(target.profile)) {
            card = publicPlayerProfile(me.profile, target.profile);
            card.role = target.role;
          } else if (target.profile) {
            card = { bot: false, guest: true, nick: target.nick, role: target.role,
              honoraryRank: (honoraryTitleOfNick(target.nick) || {}).rank || null };
          } else {
            card = { bot: false, guest: true, nick: target.nick, role: target.role,
              honoraryRank: (honoraryTitleOfNick(target.nick) || {}).rank || null };
          }
          ws.send(JSON.stringify({ type: 'playerCard', card }));
          break;
        }
        case 'playerProfile': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (auth) registerSocket(ws, auth.profile);
          const target = profiles[String(msg.tgId || '')];
          const card = publicPlayerProfile(auth && auth.profile, target);
          if (!card) return sendError(ws, 'Такого зарегистрированного игрока не нашлось.');
          ws.send(JSON.stringify({ type: 'playerCard', card }));
          break;
        }
        case 'friendAdd':
        case 'friendRequest': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (!auth || !isTelegramProfile(auth.profile))
            return sendError(ws, 'Друзья доступны только Telegram-профилям — войди через Telegram.');
          registerSocket(ws, auth.profile);
          const target = msg.tgId ? profiles[String(msg.tgId)] : findProfileByQuery(msg.query);
          const res = sendFriendRequest(auth.profile, target);
          if (res.error) return sendError(ws, res.error);
          ws.send(JSON.stringify(socialData(auth.profile)));
          ws.send(JSON.stringify({ type: 'friendNotice', ok: true,
            text: res.kind === 'accepted'
              ? '🤝 ' + res.target.nick + ' теперь в друзьях.'
              : res.kind === 'already'
              ? '🤝 ' + res.target.nick + ' уже в друзьях.'
              : res.kind === 'alreadySent'
              ? '👥 Запрос ' + res.target.nick + ' уже отправлен — ждём принятия.'
              : '👥 Запрос в друзья отправлен: ' + res.target.nick + '.' }));
          if (res.kind === 'sent')
            pushFriendEvent(res.target, { kind: 'request',
              fromId: String(auth.profile.tgId), fromNick: auth.profile.nick });
          if (res.kind === 'accepted')
            pushFriendEvent(res.target, { kind: 'accepted',
              fromId: String(auth.profile.tgId), fromNick: auth.profile.nick });
          break;
        }
        case 'friendRespond': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (!auth || !isTelegramProfile(auth.profile))
            return sendError(ws, 'Друзья доступны только Telegram-профилям — войди через Telegram.');
          registerSocket(ws, auth.profile);
          const res = respondFriendRequest(auth.profile, msg.tgId, msg.accept === true);
          if (res.error) return sendError(ws, res.error);
          ws.send(JSON.stringify(socialData(auth.profile)));
          ws.send(JSON.stringify({ type: 'friendNotice', ok: true,
            text: res.kind === 'accepted'
              ? '🤝 ' + res.target.nick + ' теперь в друзьях.'
              : 'Запрос ' + res.target.nick + ' отклонён.' }));
          pushFriendEvent(res.target, { kind: res.kind,
            fromId: String(auth.profile.tgId), fromNick: auth.profile.nick });
          break;
        }
        case 'friendCancel': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (!auth || !isTelegramProfile(auth.profile))
            return sendError(ws, 'Друзья доступны только Telegram-профилям — войди через Telegram.');
          registerSocket(ws, auth.profile);
          const res = cancelFriendRequest(auth.profile, msg.tgId);
          if (res.error) return sendError(ws, res.error);
          ws.send(JSON.stringify(socialData(auth.profile)));
          ws.send(JSON.stringify({ type: 'friendNotice', ok: true,
            text: 'Запрос ' + res.target.nick + ' отменён.' }));
          pushFriendEvent(res.target, { kind: 'cancelled',
            fromId: String(auth.profile.tgId), fromNick: auth.profile.nick });
          break;
        }
        case 'friendRemove': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (!auth || !isTelegramProfile(auth.profile))
            return sendError(ws, 'Друзья доступны только Telegram-профилям — войди через Telegram.');
          registerSocket(ws, auth.profile);
          const res = removeFriend(auth.profile, msg.tgId);
          if (res.error) return sendError(ws, res.error);
          ws.send(JSON.stringify(socialData(auth.profile)));
          ws.send(JSON.stringify({ type: 'friendNotice', ok: true,
            text: res.target.nick + ' убран из друзей.' }));
          pushFriendEvent(res.target, { kind: 'removed',
            fromId: String(auth.profile.tgId), fromNick: auth.profile.nick });
          break;
        }
        case 'friendThread': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (!auth || !isTelegramProfile(auth.profile))
            return sendError(ws, 'Личные сообщения доступны только Telegram-профилям — войди через Telegram.');
          registerSocket(ws, auth.profile);
          const target = profiles[String(msg.tgId || '')];
          const res = directThreadData(auth.profile, target, true);
          if (res.error) return sendError(ws, res.error);
          ws.send(JSON.stringify(res));
          ws.send(JSON.stringify(socialData(auth.profile)));
          // отправитель сразу видит галочки «прочитано», не переоткрывая чат
          if (res.readMarked > 0)
            pushFriendEvent(target, { kind: 'read',
              fromId: String(auth.profile.tgId), fromNick: auth.profile.nick });
          break;
        }
        case 'friendMessage': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (!auth || !isTelegramProfile(auth.profile))
            return sendError(ws, 'Личные сообщения доступны только Telegram-профилям — войди через Telegram.');
          registerSocket(ws, auth.profile);
          const target = profiles[String(msg.tgId || '')];
          const res = sendDirectMessage(auth.profile, target, msg.text);
          if (res.error) return sendError(ws, res.error);
          const thread = directThreadData(auth.profile, target, false);
          if (!thread.error) ws.send(JSON.stringify(thread));
          ws.send(JSON.stringify(socialData(auth.profile)));
          pushFriendEvent(target, { kind: 'message',
            fromId: String(auth.profile.tgId), fromNick: auth.profile.nick,
            message: { ...res.message, mine: false } });
          notifyDirectMessage(auth.profile, target, res.message);
          break;
        }
        case 'giftSeen': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (!auth || !isTelegramProfile(auth.profile)) break;
          registerSocket(ws, auth.profile);
          normalizeProfile(auth.profile);
          auth.profile.stats.giftsSeenAt = Date.now();
          auth.profile.updatedAt = Date.now();
          saveProfiles(auth.profile);
          ws.send(JSON.stringify(socialData(auth.profile)));
          break;
        }
        case 'giftSend': {
          const auth = resolveProfile(msg, ws);
          if (auth && auth.error) return sendError(ws, auth.error, auth.code);
          if (!auth || !isTelegramProfile(auth.profile))
            return sendError(ws, 'Подарки доступны только Telegram-профилям — войди через Telegram.');
          registerSocket(ws, auth.profile);
          const target = profiles[String(msg.tgId || '')];
          const res = sendGift(auth.profile, target, msg.giftId);
          if (res.error) {
            ws.send(JSON.stringify({ type: 'giftNotice', ok: false,
              text: res.error }));
            break;
          }
          ws.send(JSON.stringify(socialData(auth.profile)));
          ws.send(JSON.stringify({ type: 'profile',
            profile: publicProfile(auth.profile, auth.verified),
            sessionToken: issueSessionToken(auth.profile, auth.verified) }));
          ws.send(JSON.stringify({ type: 'giftNotice', ok: true,
            giftId: res.gift.id, title: res.gift.title, price: res.gift.price,
            toNick: res.target.nick, toTgId: String(res.target.tgId),
            balance: res.balance,
            text: 'Подарок отправлен: «' + res.gift.title + '» для ' +
              res.target.nick + '. Списано ' +
              res.gift.price.toLocaleString('ru-RU') + ' ₽, баланс ' +
              res.balance.toLocaleString('ru-RU') + ' ₽.' }));
          pushFriendEvent(res.target, { kind: 'gift',
            fromId: String(auth.profile.tgId), fromNick: auth.profile.nick,
            gift: { id: res.gift.id, icon: res.gift.icon, title: res.gift.title,
              price: res.gift.price, itemId: res.item.id } });
          notifyGift(auth.profile, res.target, res.gift, undefined, res.item.id);
          if (room && me) broadcast(room);
          break;
        }
        case 'collectionSet': {
          const auth = resolveProfile(msg, ws);
          if (!auth || auth.error) return sendError(ws, 'Оформление сохраняется после входа через Telegram.', auth && auth.code);
          const prof = normalizeProfile(auth.profile);
          const kind = msg.kind === 'felt' ? 'felt' : 'back';
          const list = kind === 'felt' ? COLLECTION.felts : COLLECTION.backs;
          const item = list.find(x => x.id === msg.id);
          if (!item) return sendError(ws, 'Такого оформления нет.');
          if (rankOfProfile(prof) !== OWNER_RANK && !item.unlocked(prof.stats, prof))
            return sendError(ws, 'Ещё закрыто: ' + item.hint + '.');
          prof.stats.collection[kind] = item.id;
          prof.updatedAt = Date.now(); saveProfiles(prof);
          ws.send(JSON.stringify(socialData(prof)));
          ws.send(JSON.stringify({ type: 'profile',
            profile: publicProfile(prof, auth.verified),
            sessionToken: issueSessionToken(prof, auth.verified) }));
          break;
        }
        case 'setAvatar': {
          // Аватар хранится в stats JSONB профиля Neon и не влияет на игру.
          const auth = resolveProfile(msg, ws);
          if (!auth || auth.error || !isTelegramProfile(auth.profile))
            return sendError(ws, 'Смена аватара доступна после входа через Telegram.', auth && auth.code);
          const prof = normalizeProfile(auth.profile);
          const data = String(msg.avatar || '');
          const match = data.match(/^data:image[/](jpeg|png|webp);base64,([A-Za-z0-9+/]+={0,2})$/);
          if (!match || data.length > 60000)
            return sendError(ws, 'Не удалось принять фото. Выбери изображение JPG, PNG или WebP.');
          const bytes = Buffer.from(match[2], 'base64');
          if (!bytes.length || bytes.length > 45 * 1024 || bytes.toString('base64') !== match[2])
            return sendError(ws, 'Фото слишком большое или повреждено. Попробуй другое изображение.');
          prof.stats.avatarDataUrl = data;
          prof.updatedAt = Date.now();
          saveProfiles(prof);
          // Обновляем аватар во всех активных столах этого Telegram-профиля.
          for (const r of rooms.values()) {
            if (r.players.some(p => p.profile && String(p.profile.tgId) === String(prof.tgId)))
              broadcast(r);
          }
          ws.send(JSON.stringify(socialData(prof)));
          ws.send(JSON.stringify({ type: 'profile',
            profile: publicProfile(prof, auth.verified),
            sessionToken: issueSessionToken(prof, auth.verified) }));
          break;
        }
        case 'setNick': {
          // смена ника в настройках профиля; личность — Telegram ID,
          // ник её не определяет и привилегий не даёт
          const auth = resolveProfile(msg, ws);
          if (!auth || auth.error) return sendError(ws, 'Ник меняется после входа через Telegram.', auth && auth.code);
          const prof = normalizeProfile(auth.profile);
          const nick = clip(String(msg.nick || '').trim(), 20);
          if (!nick) return sendError(ws, 'Напиши ник.');
          prof.nick = nick; prof.stats.nickChosen = 1;
          prof.updatedAt = Date.now(); saveProfiles(prof);
          for (const r of rooms.values()) {
            let changed = false;
            for (const p of r.players) {
              if (p.tgId && String(p.tgId) === String(prof.tgId) && p.nick !== nick) {
                p.nick = nick; changed = true;
              }
            }
            if (changed) broadcast(r);
          }
          if (me && me.profile && String(me.profile.tgId) === String(prof.tgId)) {
            me.nick = nick; if (room) broadcast(room);
          }
          ws.send(JSON.stringify(socialData(prof)));
          ws.send(JSON.stringify({ type: 'profile',
            profile: publicProfile(prof, auth.verified),
            sessionToken: issueSessionToken(prof, auth.verified) }));
          break;
        }
        case 'notifySet': {
          const auth = resolveProfile(msg, ws);
          if (!auth || auth.error) return sendError(ws, 'Напоминания включаются после входа через Telegram.', auth && auth.code);
          const prof = normalizeProfile(auth.profile);
          prof.stats.notifyGather = msg.on ? 1 : 0;
          prof.updatedAt = Date.now(); saveProfiles(prof);
          ws.send(JSON.stringify(socialData(prof)));
          break;
        }
        case 'inviteFriend': {
          // всегда явный ответ inviteSent: клиент показывает «Позвал ✓»
          // или честную причину, кнопка не остаётся без реакции
          const reply = (sent, via, reason) => ws.send(JSON.stringify(
            { type: 'inviteSent', tgId: String(msg.tgId || ''), sent, via, reason: reason || null }));
          const auth = resolveProfile(msg, ws);
          if (!auth || auth.error || !isTelegramProfile(auth.profile)) { reply(0, 'none', 'Сначала войди через Telegram — звать могут только свои.'); break; }
          const code = String(msg.code || (room && room.code) || '').toUpperCase().trim();
          if (!code || !rooms.has(code)) { reply(0, 'none', 'Сначала сядь за катран — звать некуда.'); break; }
          const friendId = String(msg.tgId || '');
          const friendProf = profiles[friendId];
          if (!friendProf || !isTelegramProfile(friendProf)) { reply(0, 'none', 'Такого зарегистрированного игрока в игре ещё нет — отправь ему ссылку-приглашение.'); break; }
          if (!areFriends(auth.profile, friendProf)) { reply(0, 'none', 'За стол можно позвать только друга. Сначала отправь запрос во вкладке «Друзья».'); break; }
          // антиспам: одного друга зовём не чаще раза в минуту
          const now = Date.now();
          const key = String(auth.profile.tgId) + '>' + friendId;
          if (now - (inviteCooldown.get(key) || 0) < 60e3) {
            reply(0, 'none', 'Ты уже звал его только что — дай ему минуту.'); break;
          }
          inviteCooldown.set(key, now);
          const set = onlineSockets.get(friendId);
          let sent = 0;
          if (set) for (const w of set) if (w.readyState === 1) {
            w.send(JSON.stringify({ type: 'invite', code,
              fromNick: auth.profile.nick })); sent++;
          }
          if (sent) { reply(sent, 'game'); break; }
          // друг офлайн — приглашение реально уходит через бота со ссылкой
          tgSendMessage(friendId, `👥 ${auth.profile.nick} зовёт тебя за катран «21 — Очко». ` +
            `Заходи: ${PUBLIC_BASE_URL}/?room=${code}`).then(ok => {
            if (ok) reply(1, 'bot');
            else reply(0, 'none', 'Друг офлайн, а бот ему написать не смог — ' +
              'приглашение уйдёт через бота, если он писал /start. Или отправь ему ссылку.');
          });
          break;
        }
        case 'rematch': {
          if (!room || me.id !== room.creatorId) return sendError(ws, 'Реванш запускает создатель стола.');
          if (room.phase !== 'finished') return;
          room.stats = { biggestBank: 0, stukCount: 0, cycles: 0, players: {} };
          room.lastSummary = null;
          if (room.bankerMode === 'ace') for (const p of room.players) if (!p.ai) p.role = 'opponent';
          log(room, 'Реванш! Балансы и статистика с нуля.', 'stuk');
          startGame(room);
          broadcast(room);
          break;
        }
        case 'ping': {
          if (ws.readyState === 1) ws.send(JSON.stringify({ type: 'pong', t: msg.t || 0 }));
          if (room) broadcast(room); // живой клиент — свежее состояние, стол не застывает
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
    unregisterSocket(ws);
    unregisterVisitorSocket(ws);
    if (ws._visitorId) { const known = visitors.get(ws._visitorId);
      if (known) { known.lastSeen = Date.now(); saveVisitor(known); } }
    if (ws._prof) touchProfilePresence(ws._prof, ws._geo);
    if (room && me && me.ws === ws) {
      room.lastLiveAt = Date.now();
      syncProfile(me); // фиксируем текущий остаток и гостя, и Telegram-игрока при обрыве связи
      me.connected = false;
      me.ws = null;
      me.disconnectedAt = Date.now();
      if (!humanPlayers(room).some(p => p.connected)) {
        clearTimeout(room.botTimer); room.botTimer = null;
        clearTimeout(room.aiTimer); room.aiTimer = null;
      }
      broadcast(room);
    }
  });
});

/* Render Free усыпляет/пересобирает инстанс SIGTERM-ом: дебаунс сохранения
   профилей может не успеть — перед выходом принудительно сбрасываем
   dirty-профили в базу и файл, и только потом закрываемся. */
let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log('Получен ' + signal + ': сохраняю профили перед выходом…');
  try {
    await Promise.race([
      flushProfiles(),
      new Promise(r => setTimeout(r, 5000)), // не висим вечно, если база молчит
    ]);
  } catch (e) {
    console.error('Не удалось сохранить профили перед выходом:', e.message);
  }
  try { wss.close(); } catch (e) {}
  try { server.close(); } catch (e) {}
  if (pgPool) { try { await pgPool.end(); } catch (e) {} }
  process.exit(0);
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

if (require.main === module) {
  server.listen(PORT, () => {
    console.log(`«21 — Очко» сервер слушает порт ${PORT}`);
    setupTelegramWebhook();
  });
}
module.exports = { verifyTelegramInitData, verifyTelegramLogin, shuffled, freshDeck, pickPhrase, primazBotAllows,
  profileFromInitData, profileFromTelegramLogin, resolveProfile,
  issueSessionToken, profileFromSessionToken, SESSION_TTL_MS,
  _social: { tablesHistory, bankerOfWeek, COLLECTION, notifyGatherFriends,
    socialData, areFriends, friendRelation, sendFriendRequest,
    respondFriendRequest, cancelFriendRequest, removeFriend,
    directThreadData, sendDirectMessage, directMessageBotText,
    notifyDirectMessage, GIFT_CATALOG, giftById, giftShowcase,
    sendGift, giftBotText, notifyGift, giftUnreadCount, featuredGift, publicPlayerProfile,
    GIFT_GLOW_MIN_PRICE, GIFT_GLOW_MS },
  _profileDb: { ensureProfileTable, loadProfilesFromDb, upsertProfilesToDb,
    profileFromRow, emptyStats, PROFILE_TABLE_SQL, PROFILE_UPSERT_SQL,
    markProfilesDirty, saveProfiles, flushProfiles, dirtyProfileIds,
    getProfiles: () => profiles },
  _guest: { ensureGuestProfile, mergeGuestProfileIntoTelegram },
  _admin: { maybeAutoRefill, adminPlayerAction, rankUpMessage, notifyRankUp, adminPlayersData,
    countryFromHeaders, isPublicIp, countryNameOf, touchProfilePresence, trackVisitor, adminAuditData, adminFinanceData, adminOverviewData,
    visitors, activeVisitorSockets, onlineSockets },
  _shop: { CHIP_PACKS, chipPackById, starsPayload, parseStarsPayload,
    createStarsInvoice, validateStarsPayment, creditStarsPurchase,
    handleTelegramUpdate, telegramWebhookSecret,
    purchaseOwnerMessage, notifyOwnerPurchase, newPlayerOwnerMessage, notifyOwnerNewPlayer },
  _tasks: { tasksState, claimTask, recordTaskProgress, attachReferral, payReferralIfFirstHand, taskDayKey, TASK_STREAK_REWARDS, TASK_DAILY, TASK_DAILY_CAP, TASK_REFERRAL_REWARD },
  _test: { bankerRoundOf, newRound, newCycle, stateFor, seatedRoomOf, syncProfile, newRoom, voiceRecipients, turnIceServersFromEnv, resetBankerCycleNet, recordBankerCycleNet, bankerCycleNetFor, primazQueue, isAllowedPlayerEmote, planPrimazExit, handTotal, isGolden, canAfford, minBetOf, tableEntryBalanceError, TABLE_ENTRY_MIN_BALANCE, endRoundWithoutEligibleOpponents, leavePlayer, applyPendingBotRemovals, bankerTakeExit, bankerPeekQuotaForRank, bankerPeekStatus, consumeBankerPeek, collectionState, playerDark, playerPass, playerSkipRound, markAfkAuto, markAfkManual,
    showdownFor, roundBoardFor, bankerStand, cleanupStaleSeats,
    broadcastClubNews, sendLatestClubNewsOnStart, ensureOwnerMoney, ownerMoneyAtRisk, rooms, payTo, addPlayer, placeBet, settleDuel, broadcast } };
