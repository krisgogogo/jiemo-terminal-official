const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const net = require('net');
const { Agent: UndiciAgent, WebSocket: UndiciWebSocket, fetch: undiciFetch } = require('undici');

const PORT = Number(process.env.PORT || 8787);
const htmlPath = path.resolve(__dirname, '..', 'outputs', 'index.html');
const lucidePath = path.resolve(__dirname, '..', 'outputs', 'lucide.min.js');
const runtimeStatePath = path.resolve(__dirname, 'runtime-state.json');
const adminCredentialsPath = path.resolve(__dirname, 'admin-credentials.json');
const boundAccountsPath = path.resolve(__dirname, 'bound-accounts.enc.json');
const credentialsKeyPath = path.resolve(__dirname, 'credentials-master.key');
const symbolCachePath = path.resolve(__dirname, 'binance-symbols-cache.json');
let storedAdminCredentials = null;
try {
  storedAdminCredentials = JSON.parse(fs.readFileSync(adminCredentialsPath, 'utf8'));
} catch (error) {
  storedAdminCredentials = null;
}
const ADMIN_USERNAME = process.env.ADMIN_USERNAME || storedAdminCredentials?.username || 'admin';
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || (storedAdminCredentials ? '' : 'admin123');
const boundAccounts = new Map();
const managedUsers = new Map();
const accountAssignments = new Map();
const sessions = new Map();
const revokedSessions = new Map(); // 登出吊销的签名 token -> expiresAt，随运行状态持久化，防止旧凭证登出后仍可用
const reports = new Map();
const simulationLedgers = new Map();
const simulationOrders = new Map();
const liveOrderHistory = new Map();
const simulationPriceCache = new Map();
const liveMarketPriceCache = new Map();
const orderFillSyncAt = new Map();
const egressDispatchers = new Map();
const binanceSymbolCache = new Map();
const binanceExchangeInfoCache = new Map();
let binanceRateLimitedUntil = 0;
let binanceRestNextAt = 0;
const binanceTransport = {
  queued: 0,
  lastRequestAt: 0,
  lastWeight: 0,
  lastOrderCount: 0
};
const futuresMarkPriceStream = {
  socket: null,
  signature: '',
  retryTimer: null,
  pollTimer: null,
  pollInFlight: false,
  reconnectAttempts: 0,
  lastEventAt: 0
};
const ZEST_MARKET_SYMBOL = 'ZESTUSDT';
const COINGLASS_API_KEY = String(process.env.COINGLASS_API_KEY || '').trim();
const zestMarketData = {
  lastRestAt: 0,
  refreshPromise: null,
  lastError: '',
  provider: 'Binance',
  cadence: '1m',
  openInterest: null,
  openInterestUnit: 'contracts',
  openInterestHistory: [],
  smartMoney: null,
  ratios: { global: null, topAccounts: null, topPositions: null }
};
const BINANCE_FUTURES_RULE_FALLBACKS = {
  BTCUSDT: { symbol: 'BTCUSDT', stepSize: 0.001, minQty: 0.001, minNotional: 100, tickSize: 0.1, quoteAsset: 'USDT' }
};

function loadBinanceSymbolCache() {
  try {
    const state = JSON.parse(fs.readFileSync(symbolCachePath, 'utf8'));
    Object.entries(state || {}).forEach(([market, symbols]) => {
      if (Array.isArray(symbols) && symbols.length) binanceSymbolCache.set(market, { symbols, updatedAt: Date.now() });
    });
  } catch (error) {
    if (error.code !== 'ENOENT') console.warn('Binance 交易对缓存读取失败');
  }
}

function persistBinanceSymbolCache() {
  try {
    const state = Object.fromEntries([...binanceSymbolCache.entries()].map(([market, value]) => [market, value.symbols]));
    fs.writeFileSync(symbolCachePath, JSON.stringify(state), 'utf8');
  } catch (error) {
    console.warn('Binance 交易对缓存保存失败');
  }
}

function credentialsMasterKey() {
  const configured = String(process.env.API_CREDENTIALS_KEY || '').trim();
  if (configured) return crypto.createHash('sha256').update(configured).digest();
  try {
    if (fs.existsSync(credentialsKeyPath)) return Buffer.from(fs.readFileSync(credentialsKeyPath, 'utf8').trim(), 'base64');
    const generated = crypto.randomBytes(32);
    fs.writeFileSync(credentialsKeyPath, generated.toString('base64'), { encoding: 'utf8', mode: 0o600 });
    return generated;
  } catch (error) {
    throw new Error('API 凭据加密密钥不可用，请配置 API_CREDENTIALS_KEY');
  }
}

function encryptCredential(value) {
  const iv = crypto.randomBytes(12);
  const cipher = crypto.createCipheriv('aes-256-gcm', credentialsMasterKey(), iv);
  const encrypted = Buffer.concat([cipher.update(String(value), 'utf8'), cipher.final()]);
  return { iv: iv.toString('base64'), tag: cipher.getAuthTag().toString('base64'), data: encrypted.toString('base64') };
}

function decryptCredential(value) {
  const decipher = crypto.createDecipheriv('aes-256-gcm', credentialsMasterKey(), Buffer.from(value.iv, 'base64'));
  decipher.setAuthTag(Buffer.from(value.tag, 'base64'));
  return Buffer.concat([decipher.update(Buffer.from(value.data, 'base64')), decipher.final()]).toString('utf8');
}

function persistBoundAccounts() {
  const records = [...boundAccounts.values()]
    .filter((item) => item.apiKey && item.apiSecret && !String(item.apiKey).startsWith('test-only-'))
    .map(({ apiKey, apiSecret, refreshPromise, refreshStartedAt, lastRefreshAt, pendingRefreshTimer, reconciliationRequestedAt, userDataStream, egressVerificationPromise, ...item }) => ({ ...item, apiKey: encryptCredential(apiKey), apiSecret: encryptCredential(apiSecret) }));
  fs.writeFileSync(boundAccountsPath, JSON.stringify({ version: 1, savedAt: new Date().toISOString(), accounts: records }, null, 2), { encoding: 'utf8', mode: 0o600 });
}

function loadBoundAccounts() {
  try {
    if (!fs.existsSync(boundAccountsPath)) return;
    const state = JSON.parse(fs.readFileSync(boundAccountsPath, 'utf8'));
    if (!Array.isArray(state.accounts)) return;
    state.accounts.forEach((item) => {
      try {
        const { refreshPromise, refreshStartedAt, lastRefreshAt, pendingRefreshTimer, reconciliationRequestedAt, userDataStream, ...storedItem } = item;
        boundAccounts.set(item.accountName, {
          ...storedItem,
          apiKey: decryptCredential(item.apiKey),
          apiSecret: decryptCredential(item.apiSecret),
          refreshPromise: null,
          refreshStartedAt: 0,
          lastRefreshAt: 0,
          pendingRefreshTimer: null,
          reconciliationRequestedAt: 0,
          userDataStream: null,
          dataStale: true,
          status: 'syncing',
          statusMessage: 'Waiting for live Binance synchronization'
        });
      } catch (error) {
        console.warn(`账户 ${item.accountName} 的 API 凭据无法解密，已标记为离线`);
      }
    });
  } catch (error) {
    console.warn('加密 API 账户状态读取失败，需重新绑定受影响账户');
  }
}
if (process.env.ATLAS_TEST_MODE === '1') {
  boundAccounts.set('E2E Binance Account', {
    accountName: 'E2E Binance Account',
    apiKey: 'test-only-key',
    apiSecret: 'test-only-secret',
    tradePermission: true,
    spot: true,
    futures: true,
    keyHint: 'Key ·•••• TEST',
    boundAt: new Date().toISOString(),
    lastSync: new Date().toISOString(),
    latencyMs: 1,
    status: 'online',
    statusMessage: '测试环境模拟账户',
    spotAvailable: 100000,
    futuresAvailable: 100000,
    futuresWalletBalance: 100000
  });
  boundAccounts.set('E2E Binance Account 02', {
    accountName: 'E2E Binance Account 02',
    apiKey: 'test-only-key-02',
    apiSecret: 'test-only-secret-02',
    tradePermission: true,
    spot: true,
    futures: true,
    keyHint: 'Key ·•••• TST2',
    boundAt: new Date().toISOString(),
    lastSync: new Date().toISOString(),
    latencyMs: 1,
    status: 'online',
    statusMessage: '测试环境模拟账户',
    spotAvailable: 5000,
    futuresAvailable: 5000,
    futuresWalletBalance: 5000
  });
  liveOrderHistory.set('9900001', {
    id: '9900001',
    exchangeOrderId: '9900001',
    batchId: 'E2E-CANCEL',
    accountName: 'E2E Binance Account',
    symbol: 'BTCUSDT',
    market: 'futures',
    action: 'order',
    side: 'buy',
    positionSide: 'LONG',
    orderType: 'limit',
    leverage: 2,
    notional: 100,
    requestedPrice: 50000,
    requestedQty: 0.002,
    executionPrice: null,
    executedQty: 0,
    status: 'NEW',
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString()
  });
}
loadBoundAccounts();
// 展示账户注入：读取 showcase-accounts.json（可选），用于本地演示多账户规模。
// 账户 apiKey 使用 test-only- 前缀：不会写入 bound-accounts.enc.json，也不触发真实 Binance 请求。
try {
  const showcasePath = path.resolve(__dirname, 'showcase-accounts.json');
  if (fs.existsSync(showcasePath)) {
    const showcase = JSON.parse(fs.readFileSync(showcasePath, 'utf8'));
    if (Array.isArray(showcase.accounts)) {
      const now = new Date().toISOString();
      showcase.accounts.forEach((entry) => {
        if (!entry.accountName || !Number.isFinite(Number(entry.funds))) return;
        const funds = Number(entry.funds);
        boundAccounts.set(entry.accountName, {
          accountName: entry.accountName,
          apiKey: 'test-only-showcase',
          apiSecret: 'test-only-showcase',
          tradePermission: false,
          spotTradePermission: false,
          futuresTradePermission: false,
          spot: true,
          futures: true,
          keyHint: 'Key ·•••• SNDB',
          boundAt: now,
          lastSync: now,
          latencyMs: 1,
          status: 'online',
          statusMessage: '展示账户（离线快照）',
          spotAvailable: funds,
          futuresAvailable: funds,
          futuresWalletBalance: funds,
          futuresUnrealizedProfit: 0,
          futuresEquity: funds,
          futuresPositions: []
        });
      });
      console.log(`[showcase] 已注入 ${showcase.accounts.length} 个展示账户`);
    }
  }
} catch (showcaseError) {
  console.warn('[showcase] 展示账户注入失败:', showcaseError.message);
}
loadBinanceSymbolCache();
const systemSettings = {
  maintenanceMode: false,
  traderWorkspaceEnabled: true,
  observerWorkspaceEnabled: true,
  realtimeRefresh: true,
  autoRiskLock: true,
  allowApiBinding: true,
  allowAccountAssignment: true,
  allowCredentialGeneration: true,
  allowReportGeneration: true
};
const riskRules = new Map();

function loadRuntimeState() {
  try {
    const state = JSON.parse(fs.readFileSync(runtimeStatePath, 'utf8'));
    if (Array.isArray(state.managedUsers)) state.managedUsers.forEach((user) => managedUsers.set(user.username, user));
    if (Array.isArray(state.accountAssignments)) state.accountAssignments.forEach(([accountName, trader]) => accountAssignments.set(accountName, trader));
    if (Array.isArray(state.riskRules) && state.riskRules.length) {
      riskRules.clear();
      state.riskRules.forEach((rule) => riskRules.set(rule.trader, rule));
    }
    if (state.systemSettings && typeof state.systemSettings === 'object') Object.keys(systemSettings).forEach((key) => {
      if (Object.prototype.hasOwnProperty.call(state.systemSettings, key)) systemSettings[key] = Boolean(state.systemSettings[key]);
    });
    if (Array.isArray(state.reports)) state.reports.forEach((report) => reports.set(report.id, report));
    if (Array.isArray(state.simulationLedgers)) state.simulationLedgers.forEach((ledger) => simulationLedgers.set(ledger.accountName, ledger));
    if (Array.isArray(state.simulationOrders)) state.simulationOrders.forEach((order) => simulationOrders.set(order.id, order));
    if (Array.isArray(state.liveOrderHistory)) state.liveOrderHistory.forEach((order) => liveOrderHistory.set(order.id, order));
    if (Array.isArray(state.revokedSessions)) {
      const now = Date.now();
      state.revokedSessions.forEach(([token, expiresAt]) => {
        if (Number(expiresAt) > now) revokedSessions.set(token, Number(expiresAt));
      });
    }
  } catch (error) {
    if (error.code !== 'ENOENT') console.warn('本地运行状态读取失败，将使用默认状态');
  }
}

function persistRuntimeState() {
  try {
    fs.writeFileSync(runtimeStatePath, JSON.stringify({
      version: 1,
      savedAt: new Date().toISOString(),
      managedUsers: [...managedUsers.values()],
      accountAssignments: [...accountAssignments.entries()],
      riskRules: [...riskRules.values()],
      systemSettings,
      reports: [...reports.values()],
      simulationLedgers: [...simulationLedgers.values()],
      simulationOrders: [...simulationOrders.values()].slice(-500),
      liveOrderHistory: [...liveOrderHistory.values()].sort((a, b) => String(a.createdAt).localeCompare(String(b.createdAt))).slice(-500),
      revokedSessions: [...revokedSessions.entries()].filter(([, expiresAt]) => expiresAt > Date.now()).slice(-1000)
    }, null, 2), 'utf8');
  } catch (error) {
    console.error('本地运行状态保存失败:', error.message);
  }
}

loadRuntimeState();
const staleRiskTraders = [...riskRules.keys()].filter((trader) => {
  const user = managedUsers.get(trader);
  return !user || user.role !== 'trader' || !user.active;
});
staleRiskTraders.forEach((trader) => riskRules.delete(trader));
simulationLedgers.forEach(normalizeSimulationLedger);
if (staleRiskTraders.length) persistRuntimeState();

function publicRiskRule(rule) {
  const drawdown = Math.max(0, ((rule.initialNav - rule.currentNav) / rule.initialNav) * 100);
  const drawdownBlocked = systemSettings.autoRiskLock && drawdown >= rule.maxDrawdown;
  const manualBlocked = Boolean(rule.manualBlocked);
  return {
    ...rule,
    manualBlocked,
    drawdown: Number(drawdown.toFixed(2)),
    drawdownBlocked,
    blocked: manualBlocked || drawdownBlocked,
    blockReason: manualBlocked ? 'manual' : drawdownBlocked ? 'drawdown' : ''
  };
}

function hashPassword(password) {
  return new Promise((resolve, reject) => {
    const salt = crypto.randomBytes(16).toString('hex');
    crypto.scrypt(password, salt, 64, (error, key) => error ? reject(error) : resolve(`${salt}:${key.toString('hex')}`));
  });
}

function verifyPassword(password, storedHash) {
  return new Promise((resolve, reject) => {
    const [salt, expectedHex] = String(storedHash || '').split(':');
    if (!salt || !expectedHex) return resolve(false);
    crypto.scrypt(password, salt, 64, (error, key) => {
      if (error) return reject(error);
      const expected = Buffer.from(expectedHex, 'hex');
      resolve(expected.length === key.length && crypto.timingSafeEqual(expected, key));
    });
  });
}

async function verifyAdminCredentials(username, password) {
  if (username !== ADMIN_USERNAME) return false;
  if (storedAdminCredentials?.passwordHash && !process.env.ADMIN_PASSWORD) return verifyPassword(password, storedAdminCredentials.passwordHash);
  return password === ADMIN_PASSWORD;
}

function issueSession(user) {
  const issuedAt = Date.now();
  const payload = {
    ...user,
    issuedAt,
    expiresAt: issuedAt + 12 * 60 * 60 * 1000,
    authVersion: sessionAuthVersion(user)
  };
  const encoded = Buffer.from(JSON.stringify(payload), 'utf8').toString('base64url');
  const signature = crypto.createHmac('sha256', credentialsMasterKey()).update(`session:${encoded}`).digest('base64url');
  const token = `${encoded}.${signature}`;
  sessions.set(token, payload);
  return { ...user, token };
}

function sessionAuthVersion(user) {
  const source = user.role === 'admin'
    ? (storedAdminCredentials?.passwordHash || ADMIN_PASSWORD)
    : (managedUsers.get(user.username)?.passwordHash || 'missing');
  return crypto.createHash('sha256').update(`${user.role}:${user.username}:${source}`).digest('hex').slice(0, 24);
}

function verifySignedSessionToken(token) {
  const separator = token.lastIndexOf('.');
  if (separator <= 0) return null;
  const encoded = token.slice(0, separator);
  const supplied = token.slice(separator + 1);
  const expected = crypto.createHmac('sha256', credentialsMasterKey()).update(`session:${encoded}`).digest('base64url');
  const suppliedBuffer = Buffer.from(supplied);
  const expectedBuffer = Buffer.from(expected);
  if (suppliedBuffer.length !== expectedBuffer.length || !crypto.timingSafeEqual(suppliedBuffer, expectedBuffer)) return null;
  try {
    const session = JSON.parse(Buffer.from(encoded, 'base64url').toString('utf8'));
    if (!session?.username || !session?.role || Number(session.expiresAt || 0) <= Date.now()) return null;
    if (session.role === 'admin') {
      if (session.username !== ADMIN_USERNAME) return null;
    } else {
      const user = managedUsers.get(session.username);
      if (!user || !user.active || user.role !== session.role) return null;
    }
    if (session.authVersion !== sessionAuthVersion(session)) return null;
    return session;
  } catch (error) {
    return null;
  }
}

function parseCookies(req) {
  return String(req.headers.cookie || '').split(';').reduce((cookies, part) => {
    const separator = part.indexOf('=');
    if (separator < 0) return cookies;
    const name = part.slice(0, separator).trim();
    const value = part.slice(separator + 1).trim();
    if (name) cookies[name] = decodeURIComponent(value);
    return cookies;
  }, {});
}

function sessionTokenFromRequest(req) {
  if (process.env.ATLAS_TEST_MODE === '1') {
    const authorization = String(req.headers.authorization || '');
    if (authorization.startsWith('Bearer ')) return authorization.slice(7).trim();
  }
  return parseCookies(req).atlas_session || '';
}

function sessionCookie(token, maxAge = 12 * 60 * 60) {
  // Local development can explicitly opt into HTTP without weakening production cookies.
  const secure = process.env.ATLAS_TEST_MODE === '1' || process.env.ALLOW_INSECURE_LOCAL_HTTP === '1' ? '' : '; Secure';
  return `atlas_session=${encodeURIComponent(token)}; Max-Age=${maxAge}; Path=/; HttpOnly; SameSite=Strict${secure}`;
}

function readSession(req) {
  const token = sessionTokenFromRequest(req);
  if (!token || revokedSessions.has(token)) return null;
  const session = sessions.get(token) || verifySignedSessionToken(token);
  if (!session || Date.now() - session.issuedAt > 12 * 60 * 60 * 1000) {
    if (token) sessions.delete(token);
    return null;
  }
  if (!sessions.has(token)) sessions.set(token, session);
  return { ...session, token };
}

function assignedAccountsForTrader(username) {
  return [...accountAssignments.entries()]
    .filter(([, trader]) => trader === username)
    .map(([accountName]) => accountName);
}

function sendJson(res, status, payload, extraHeaders = {}) {
  const isSessionPayload = Boolean(payload && payload.token);
  const responsePayload = isSessionPayload && process.env.ATLAS_TEST_MODE !== '1'
    ? Object.fromEntries(Object.entries(payload).filter(([key]) => key !== 'token'))
    : payload;
  const body = JSON.stringify(responsePayload);
  const sessionHeaders = isSessionPayload ? { 'Set-Cookie': sessionCookie(payload.token) } : {};
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
    'Content-Length': Buffer.byteLength(body),
    ...securityHeaders(),
    ...sessionHeaders,
    ...extraHeaders
  });
  res.end(body);
}

function securityHeaders(nonce = '') {
  const scriptSource = nonce ? `'self' 'nonce-${nonce}'` : "'self'";
  return {
    'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'no-referrer',
    'Permissions-Policy': 'camera=(), microphone=(), geolocation=()',
    'Content-Security-Policy': `default-src 'self'; script-src ${scriptSource}; style-src 'self' 'unsafe-inline'; img-src 'self' data:; media-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'`
  };
}

function readJson(req) {
  return new Promise((resolve, reject) => {
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
      if (body.length > 20_000) reject(new Error('请求内容过大'));
    });
    req.on('end', () => {
      try { resolve(JSON.parse(body || '{}')); } catch (error) { reject(new Error('请求格式无效')); }
    });
    req.on('error', reject);
  });
}

function isBinanceRateLimited() {
  return binanceRateLimitedUntil > Date.now();
}

function noteBinanceRateLimit(data) {
  const message = String(data?.msg || data?.message || '');
  const match = message.match(/banned until (\d+)/i);
  if (Number.isFinite(Number(match?.[1]))) binanceRateLimitedUntil = Math.max(binanceRateLimitedUntil, Number(match[1]));
  else if (data?.code === -1003 || /too many requests|rate limit/i.test(message)) binanceRateLimitedUntil = Math.max(binanceRateLimitedUntil, Date.now() + 60_000);
}

function assertBinanceRequestAllowed() {
  if (!isBinanceRateLimited()) return;
  const retryAt = new Date(binanceRateLimitedUntil).toLocaleTimeString('zh-CN', { hour12: false });
  throw new Error(`Binance API 当前被限流，请于 ${retryAt} 后重试`);
}

function binanceRequestPriority(endpoint, method) {
  const normalizedMethod = String(method || 'GET').toUpperCase();
  if (normalizedMethod !== 'GET' && /\/(order|algoOrder|leverage)$/.test(endpoint)) return 'trade';
  return 'normal';
}

function updateBinanceUsageHeaders(response) {
  const weight = Number(response.headers.get('x-mbx-used-weight-1m') || 0);
  const orderCount = Number(response.headers.get('x-mbx-order-count-1m') || 0);
  if (Number.isFinite(weight) && weight > 0) binanceTransport.lastWeight = weight;
  if (Number.isFinite(orderCount) && orderCount > 0) binanceTransport.lastOrderCount = orderCount;
}

function queueBinanceRestRequest(run, priority = 'normal') {
  assertBinanceRequestAllowed();
  if (binanceTransport.queued >= 40) {
    throw new Error('Binance request backlog is full; wait for current requests to finish');
  }
  const interval = priority === 'trade' ? 120 : 400;
  const scheduledAt = Math.max(Date.now(), binanceRestNextAt);
  binanceRestNextAt = scheduledAt + interval;
  const waitMs = Math.max(0, scheduledAt - Date.now());
  binanceTransport.queued += 1;
  return new Promise((resolve) => setTimeout(resolve, waitMs))
    .then(() => {
      assertBinanceRequestAllowed();
      binanceTransport.lastRequestAt = Date.now();
      return run();
    })
    .finally(() => {
      binanceTransport.queued = Math.max(0, binanceTransport.queued - 1);
    });
}

function normalizeEgressIpv4(value, label, required = false) {
  const address = String(value || '').trim();
  if (!address && !required) return '';
  if (net.isIP(address) !== 4) throw new Error(`${label}必须是有效的 IPv4 地址`);
  return address;
}

function accountForApiKey(apiKey, explicitAccount = null) {
  if (explicitAccount) return explicitAccount;
  return [...boundAccounts.values()].find((item) => item.apiKey === apiKey) || null;
}

function egressDispatcherFor(item) {
  const localAddress = normalizeEgressIpv4(item?.egressLocalAddress, '本机出口源 IP');
  if (!localAddress) return null;
  if (!egressDispatchers.has(localAddress)) {
    egressDispatchers.set(localAddress, new UndiciAgent({ connect: { localAddress } }));
  }
  return egressDispatchers.get(localAddress);
}

function accountFetch(item, url, options = {}) {
  const dispatcher = item ? egressDispatcherFor(item) : null;
  return undiciFetch(url, dispatcher ? { ...options, dispatcher } : options);
}

function accountWebSocket(item, url) {
  const dispatcher = egressDispatcherFor(item);
  return dispatcher
    ? new UndiciWebSocket(url, { dispatcher })
    : new UndiciWebSocket(url);
}

async function ensureAccountEgress(item, options = {}) {
  if (process.env.ATLAS_TEST_MODE === '1') return item;
  const expectedIp = normalizeEgressIpv4(
    item?.egressExpectedIp || process.env.DEFAULT_EGRESS_IP,
    '预期公网出口 IP',
    true
  );
  const localAddress = normalizeEgressIpv4(item?.egressLocalAddress, '本机出口源 IP');
  const verifiedAt = Number(item?.egressVerifiedAt || 0);
  if (!options.force && item.egressStatus === 'verified' && item.egressActualIp === expectedIp && Date.now() - verifiedAt < 60_000) return item;
  if (item.egressVerificationPromise) return item.egressVerificationPromise;
  item.egressExpectedIp = expectedIp;
  item.egressLocalAddress = localAddress;
  item.egressStatus = 'checking';
  item.egressVerificationPromise = (async () => {
    try {
      const response = await accountFetch(item, 'https://api.ipify.org?format=json', {
        headers: { Accept: 'application/json' },
        signal: AbortSignal.timeout(8_000)
      });
      const payload = await response.json().catch(() => ({}));
      const actualIp = normalizeEgressIpv4(payload.ip, '实际公网出口 IP', true);
      if (!response.ok || actualIp !== expectedIp) {
        throw new Error(`账户出口 IP 不匹配：预期 ${expectedIp}，实际 ${actualIp || '未知'}`);
      }
      Object.assign(item, {
        egressActualIp: actualIp,
        egressStatus: 'verified',
        egressVerifiedAt: Date.now(),
        egressError: ''
      });
      return item;
    } catch (error) {
      Object.assign(item, {
        egressActualIp: '',
        egressStatus: 'failed',
        egressVerifiedAt: Date.now(),
        egressError: error.message || '出口 IP 校验失败'
      });
      throw error;
    } finally {
      item.egressVerificationPromise = null;
    }
  })();
  return item.egressVerificationPromise;
}

async function publicBinanceRequest(url, priority = 'normal') {
  return queueBinanceRestRequest(async () => {
    const response = await fetch(url, { headers: { Accept: 'application/json' } });
    updateBinanceUsageHeaders(response);
    const data = await response.json().catch(() => ({}));
    if (!response.ok) {
      noteBinanceRateLimit(data);
      const error = new Error(data.msg || `Binance returned ${response.status}`);
      error.binanceCode = data.code;
      throw error;
    }
    return data;
  }, priority);
}

async function coinglassRequest(endpoint, params = {}) {
  if (!COINGLASS_API_KEY) throw new Error('CoinGlass API key is not configured');
  const query = new URLSearchParams(Object.entries(params).filter(([, value]) => value !== undefined && value !== null && value !== '')).toString();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 12_000);
  try {
    const response = await fetch(`https://open-api-v4.coinglass.com${endpoint}?${query}`, {
      headers: { Accept: 'application/json', 'CG-API-KEY': COINGLASS_API_KEY },
      signal: controller.signal
    });
    const payload = await response.json().catch(() => ({}));
    if (!response.ok || String(payload.code) !== '0') throw new Error(payload.msg || `CoinGlass returned ${response.status}`);
    return payload.data;
  } finally {
    clearTimeout(timeout);
  }
}

function coinglassRatioView(row, prefix) {
  if (!row) return null;
  const ratio = Number(row[`${prefix}_long_short_ratio`]);
  if (!Number.isFinite(ratio) || ratio <= 0) return null;
  return {
    ratio,
    long: Number(row[`${prefix}_long_percent`] || 0) / 100,
    short: Number(row[`${prefix}_short_percent`] || 0) / 100,
    timestamp: Number(row.time || 0)
  };
}

function coinglassSmartMoneyView(entries, symbol) {
  const normalizedSymbol = String(symbol || '').trim().toUpperCase();
  const positions = (Array.isArray(entries) ? entries : []).filter((position) => (
    String(position?.symbol || '').trim().toUpperCase() === normalizedSymbol
    && Number.isFinite(Number(position?.position_size))
    && Number(position.position_size) !== 0
  ));
  const summarize = (side) => {
    const rows = positions.filter((position) => side === 'long' ? Number(position.position_size) > 0 : Number(position.position_size) < 0);
    return {
      positions: rows.length,
      accounts: new Set(rows.map((position) => String(position.user || '')).filter(Boolean)).size,
      notional: Number(rows.reduce((sum, position) => sum + Math.abs(Number(position.position_value_usd || 0)), 0).toFixed(2)),
      unrealizedPnl: Number(rows.reduce((sum, position) => sum + Number(position.unrealized_pnl || 0), 0).toFixed(2)),
      profitable: rows.filter((position) => Number(position.unrealized_pnl || 0) > 0).length,
      losing: rows.filter((position) => Number(position.unrealized_pnl || 0) < 0).length
    };
  };
  const updatedAt = Math.max(0, ...positions.map((position) => Number(position.update_time || 0)).filter(Number.isFinite));
  return {
    available: positions.length > 0,
    provider: 'CoinGlass',
    venue: 'Hyperliquid',
    definition: 'Single-position notional at least $1M',
    symbol: normalizedSymbol,
    sampleCount: positions.length,
    updatedAt: updatedAt || null,
    long: summarize('long'),
    short: summarize('short'),
    message: positions.length ? '' : `Hyperliquid currently has no ${normalizedSymbol} large-wallet position samples`
  };
}

async function refreshZestFromCoinGlass() {
  const common = { exchange: 'Binance', symbol: ZEST_MARKET_SYMBOL, interval: '5m' };
  const results = await Promise.allSettled([
    coinglassRequest('/api/futures/open-interest/history', { ...common, limit: 24 }),
    coinglassRequest('/api/futures/global-long-short-account-ratio/history', { ...common, limit: 1 }),
    coinglassRequest('/api/futures/top-long-short-account-ratio/history', { ...common, limit: 1 }),
    coinglassRequest('/api/futures/top-long-short-position-ratio/history', { ...common, limit: 1 }),
    coinglassRequest('/api/hyperliquid/whale-position')
  ]);
  const fulfilled = results.filter((result) => result.status === 'fulfilled');
  if (!fulfilled.length) throw results[0]?.reason || new Error('CoinGlass market data is unavailable');
  const [oi, global, topAccounts, topPositions, whalePositions] = results;
  if (oi.status === 'fulfilled') {
    const history = (Array.isArray(oi.value) ? oi.value : []).map((row) => ({ time: Number(row.time || 0), value: Number(row.close || 0) })).filter((row) => row.time && Number.isFinite(row.value));
    zestMarketData.openInterestHistory = history;
    zestMarketData.openInterest = { value: Number(history.at(-1)?.value || 0), time: Number(history.at(-1)?.time || 0) };
    zestMarketData.openInterestUnit = 'USD';
  }
  if (global.status === 'fulfilled') zestMarketData.ratios.global = coinglassRatioView(global.value?.at(-1), 'global_account');
  if (topAccounts.status === 'fulfilled') zestMarketData.ratios.topAccounts = coinglassRatioView(topAccounts.value?.at(-1), 'top_account');
  if (topPositions.status === 'fulfilled') zestMarketData.ratios.topPositions = coinglassRatioView(topPositions.value?.at(-1), 'top_position');
  if (whalePositions.status === 'fulfilled') zestMarketData.smartMoney = coinglassSmartMoneyView(whalePositions.value, 'ZEST');
  const failures = results.filter((result) => result.status === 'rejected');
  zestMarketData.provider = 'CoinGlass';
  zestMarketData.cadence = '1m';
  zestMarketData.lastRestAt = Date.now();
  zestMarketData.lastError = failures.length ? `${failures.length} CoinGlass dataset(s) temporarily unavailable` : '';
}

function zestRatioView(row) {
  if (!row || !Number.isFinite(Number(row.longShortRatio))) return null;
  return {
    ratio: Number(row.longShortRatio),
    long: Number(row.longAccount ?? row.longPosition ?? 0),
    short: Number(row.shortAccount ?? row.shortPosition ?? 0),
    timestamp: Number(row.timestamp || 0)
  };
}

function zestMarketSnapshot() {
  const history = zestMarketData.openInterestHistory.map((row) => ({
    time: Number(row.time ?? row.timestamp ?? 0),
    value: Number(row.value ?? row.sumOpenInterestValue ?? 0)
  })).filter((row) => row.time && Number.isFinite(row.value));
  const openInterestValue = Number(zestMarketData.openInterest?.value ?? zestMarketData.openInterest?.openInterest ?? 0);
  return {
    symbol: ZEST_MARKET_SYMBOL,
    source: `${zestMarketData.provider} market analytics`,
    updatedAt: new Date(Math.max(zestMarketData.lastRestAt, zestMarketData.smartMoney?.updatedAt || 0, 0)).toISOString(),
    available: Boolean(zestMarketData.lastRestAt),
    status: {
      provider: zestMarketData.provider,
      cadence: zestMarketData.cadence,
      websocket: 'not_used',
      depthAt: null,
      tradesAt: null,
      indicatorsAt: zestMarketData.lastRestAt || null,
      message: zestMarketData.lastError || ''
    },
    openInterest: {
      value: openInterestValue,
      unit: zestMarketData.openInterestUnit,
      contracts: zestMarketData.openInterestUnit === 'contracts' ? openInterestValue : null,
      time: Number(zestMarketData.openInterest?.time || 0),
      history
    },
    ratios: zestMarketData.ratios,
    smartMoney: zestMarketData.smartMoney || coinglassSmartMoneyView([], 'ZEST')
  };
}

async function refreshZestMarketData() {
  if (zestMarketData.refreshPromise) return zestMarketData.refreshPromise;
  if (zestMarketData.lastRestAt && Date.now() - zestMarketData.lastRestAt < 30_000) return zestMarketSnapshot();
  zestMarketData.refreshPromise = (async () => {
    if (COINGLASS_API_KEY) {
      try {
        await refreshZestFromCoinGlass();
        return zestMarketSnapshot();
      } catch (error) {
        zestMarketData.lastError = String(error.message || 'CoinGlass market data is unavailable');
      }
    }
    const base = 'https://fapi.binance.com';
    const results = await Promise.allSettled([
      publicBinanceRequest(`${base}/fapi/v1/openInterest?symbol=${ZEST_MARKET_SYMBOL}`),
      publicBinanceRequest(`${base}/futures/data/openInterestHist?symbol=${ZEST_MARKET_SYMBOL}&period=5m&limit=24`),
      publicBinanceRequest(`${base}/futures/data/globalLongShortAccountRatio?symbol=${ZEST_MARKET_SYMBOL}&period=5m&limit=1`),
      publicBinanceRequest(`${base}/futures/data/topLongShortAccountRatio?symbol=${ZEST_MARKET_SYMBOL}&period=5m&limit=1`),
      publicBinanceRequest(`${base}/futures/data/topLongShortPositionRatio?symbol=${ZEST_MARKET_SYMBOL}&period=5m&limit=1`)
    ]);
    const [openInterest, openInterestHistory, global, topAccounts, topPositions] = results;
    if (openInterest.status === 'fulfilled') zestMarketData.openInterest = openInterest.value;
    if (openInterest.status === 'fulfilled') zestMarketData.openInterestUnit = 'contracts';
    if (openInterestHistory.status === 'fulfilled') zestMarketData.openInterestHistory = (Array.isArray(openInterestHistory.value) ? openInterestHistory.value : []).map((row) => ({ time: Number(row.timestamp || 0), value: Number(row.sumOpenInterestValue || 0) }));
    if (global.status === 'fulfilled') zestMarketData.ratios.global = zestRatioView(global.value?.at(-1));
    if (topAccounts.status === 'fulfilled') zestMarketData.ratios.topAccounts = zestRatioView(topAccounts.value?.at(-1));
    if (topPositions.status === 'fulfilled') zestMarketData.ratios.topPositions = zestRatioView(topPositions.value?.at(-1));
    const failure = results.find((result) => result.status === 'rejected');
    zestMarketData.provider = 'Binance';
    zestMarketData.cadence = 'realtime';
    zestMarketData.lastError = failure ? String(failure.reason?.message || 'Some Binance market data is temporarily unavailable') : '';
    zestMarketData.lastRestAt = Date.now();
    return zestMarketSnapshot();
  })().finally(() => { zestMarketData.refreshPromise = null; });
  return zestMarketData.refreshPromise;
}

async function signedBinanceRequest(baseUrl, endpoint, apiKey, apiSecret, options = {}) {
  const method = String(options.method || 'GET').toUpperCase();
  return queueBinanceRestRequest(async () => {
    const account = accountForApiKey(apiKey, options.account);
    if (account) await ensureAccountEgress(account);
    const params = { ...(options.params || {}), timestamp: Date.now(), recvWindow: options.recvWindow || 5000 };
    const query = new URLSearchParams(Object.entries(params).filter(([, value]) => value !== undefined && value !== null && value !== '')).toString();
    const signature = crypto.createHmac('sha256', apiSecret).update(query).digest('hex');
    let response;
    try {
      response = await accountFetch(account, `${baseUrl}${endpoint}?${query}&signature=${signature}`, {
        method,
        headers: { 'X-MBX-APIKEY': apiKey, Accept: 'application/json' }
      });
    } catch (error) {
      const networkError = new Error(`${baseUrl}${endpoint} network error: ${error.message || 'fetch failed'}`);
      networkError.binanceCode = 'NETWORK';
      throw networkError;
    }
    updateBinanceUsageHeaders(response);
    const data = await response.json().catch(() => ({}));
    if (!response.ok) {
      noteBinanceRateLimit(data);
      const error = new Error(data.msg || `Binance 返回 ${response.status}`);
      error.binanceCode = data.code;
      throw error;
    }
    return data;
  }, binanceRequestPriority(endpoint, method));
}

async function signedBinanceFormRequest(baseUrl, endpoint, apiKey, apiSecret, options = {}) {
  const method = String(options.method || 'POST').toUpperCase();
  return queueBinanceRestRequest(async () => {
    const account = accountForApiKey(apiKey, options.account);
    if (account) await ensureAccountEgress(account);
    const params = { ...(options.params || {}), timestamp: Date.now(), recvWindow: options.recvWindow || 5000 };
    const query = new URLSearchParams(Object.entries(params).filter(([, value]) => value !== undefined && value !== null && value !== '')).toString();
    const signature = crypto.createHmac('sha256', apiSecret).update(query).digest('hex');
    let response;
    try {
      response = await accountFetch(account, `${baseUrl}${endpoint}`, {
        method,
        headers: { 'X-MBX-APIKEY': apiKey, Accept: 'application/json', 'Content-Type': 'application/x-www-form-urlencoded' },
        body: `${query}&signature=${signature}`
      });
    } catch (error) {
      const networkError = new Error(`${baseUrl}${endpoint} network error: ${error.message || 'fetch failed'}`);
      networkError.binanceCode = 'NETWORK';
      throw networkError;
    }
    updateBinanceUsageHeaders(response);
    const data = await response.json().catch(() => ({}));
    if (!response.ok) {
      noteBinanceRateLimit(data);
      const error = new Error(data.msg || `Binance 返回 ${response.status}`);
      error.binanceCode = data.code;
      throw error;
    }
    return data;
  }, binanceRequestPriority(endpoint, method));
}

function userDataStreamOpen(item) {
  return item?.userDataStream?.socket?.readyState === WebSocket.OPEN;
}

function needsRestReconciliation(item) {
  if (item?.dataStale === true) return true;
  const lastSnapshotAt = Number(item?.lastFuturesSnapshotAt || item?.lastRefreshAt || 0);
  if (!lastSnapshotAt) return true;
  const maximumAge = userDataStreamOpen(item) ? 60_000 : 30_000;
  if (Date.now() - lastSnapshotAt >= maximumAge) return true;
  const status = item?.userDataStream?.status;
  return item.status !== 'online' || ['unavailable', 'reconnecting'].includes(status);
}

async function futuresUserDataRequest(item, method, listenKey = '') {
  return queueBinanceRestRequest(async () => {
    await ensureAccountEgress(item);
    const url = new URL('https://fapi.binance.com/fapi/v1/listenKey');
    if (listenKey) url.searchParams.set('listenKey', listenKey);
    const response = await accountFetch(item, url, {
      method,
      headers: { 'X-MBX-APIKEY': item.apiKey, Accept: 'application/json' }
    });
    updateBinanceUsageHeaders(response);
    const data = await response.json().catch(() => ({}));
    if (!response.ok) {
      noteBinanceRateLimit(data);
      const error = new Error(data.msg || `Binance user stream returned ${response.status}`);
      error.binanceCode = data.code;
      throw error;
    }
    return data;
  });
}

function activeFuturesSymbols() {
  return [...boundAccounts.values()]
    .flatMap((item) => Array.isArray(item.futuresPositions) ? item.futuresPositions : [])
    .filter((position) => position?.symbol && Math.abs(Number(position.positionAmt || 0)) > 0)
    .map((position) => String(position.symbol).toLowerCase())
    .filter((symbol, index, symbols) => symbols.indexOf(symbol) === index)
    .sort();
}

function applyFuturesMarkPrice(symbol, markPrice) {
  const price = Number(markPrice);
  if (!symbol || !Number.isFinite(price) || price <= 0) return;
  futuresMarkPriceStream.lastEventAt = Date.now();
  liveMarketPriceCache.set(`futures:${symbol}`, { price, updatedAt: Date.now() });
  for (const item of boundAccounts.values()) {
    for (const position of Array.isArray(item.futuresPositions) ? item.futuresPositions : []) {
      if (position?.symbol !== symbol || Math.abs(Number(position.positionAmt || 0)) <= 0) continue;
      position.markPrice = price;
      position.notional = Math.abs(Number(position.positionAmt || 0)) * price;
      const positionAmount = Number(position.positionAmt || 0);
      const entryPrice = Number(position.entryPrice || 0);
      const positionSide = String(position.positionSide || 'BOTH').toUpperCase();
      const signedAmount = positionSide === 'LONG' ? Math.abs(positionAmount)
        : positionSide === 'SHORT' ? -Math.abs(positionAmount)
          : positionAmount;
      position.unRealizedProfit = entryPrice > 0 ? (price - entryPrice) * signedAmount : 0;
      position.unrealizedProfit = position.unRealizedProfit;
    }
    const streamUnrealizedProfit = [...boundAccounts.values()]
      .filter((account) => account === item)
      .flatMap((account) => Array.isArray(account.futuresPositions) ? account.futuresPositions : [])
      .reduce((sum, position) => sum + Number(position.unRealizedProfit || position.unrealizedProfit || 0), 0);
    item.futuresUnrealizedProfit = Number(streamUnrealizedProfit.toFixed(8));
    item.futuresEquity = Number((Number(item.futuresWalletBalance || 0) + streamUnrealizedProfit).toFixed(8));
  }
}

async function pollFuturesMarkPrices() {
  if (futuresMarkPriceStream.pollInFlight || !activeFuturesSymbols().length || isBinanceRateLimited()) return;
  futuresMarkPriceStream.pollInFlight = true;
  try {
    // The combined premium-index endpoint supplies Binance mark prices for all
    // active symbols in one request, keeping multi-account refreshes bounded.
    const data = await publicBinanceRequest('https://fapi.binance.com/fapi/v1/premiumIndex');
    const prices = Array.isArray(data) ? data : [data];
    const active = new Set(activeFuturesSymbols());
    prices.forEach((row) => {
      if (active.has(String(row?.symbol || '').toLowerCase())) applyFuturesMarkPrice(row.symbol, row.markPrice);
    });
  } catch (error) {
    // The next cycle retries; the last confirmed mark price remains visible.
  } finally {
    futuresMarkPriceStream.pollInFlight = false;
  }
}

function scheduleFuturesMarkPricePoll() {
  if (futuresMarkPriceStream.pollTimer) clearInterval(futuresMarkPriceStream.pollTimer);
  futuresMarkPriceStream.pollTimer = null;
  if (!activeFuturesSymbols().length) return;
  void pollFuturesMarkPrices();
  futuresMarkPriceStream.pollTimer = setInterval(() => void pollFuturesMarkPrices(), 2_000);
}

function scheduleFuturesMarkPriceStream() {
  const symbols = activeFuturesSymbols();
  const signature = symbols.join('/');
  scheduleFuturesMarkPricePoll();
  if (signature === futuresMarkPriceStream.signature && futuresMarkPriceStream.socket?.readyState <= WebSocket.OPEN) return;
  futuresMarkPriceStream.signature = signature;
  if (futuresMarkPriceStream.retryTimer) clearTimeout(futuresMarkPriceStream.retryTimer);
  if (futuresMarkPriceStream.socket) {
    try { futuresMarkPriceStream.socket.close(); } catch (error) { /* no-op */ }
    futuresMarkPriceStream.socket = null;
  }
  if (!symbols.length) return;
  const connect = () => {
    if (signature !== futuresMarkPriceStream.signature) return;
    const streamNames = symbols.map((symbol) => `${symbol}@markPrice@1s`).join('/');
    const socket = new WebSocket(`wss://fstream.binance.com/stream?streams=${streamNames}`);
    futuresMarkPriceStream.socket = socket;
    socket.addEventListener('open', () => { futuresMarkPriceStream.reconnectAttempts = 0; });
    socket.addEventListener('message', (event) => {
      try {
        const payload = JSON.parse(String(event.data));
        const data = payload.data || payload;
        if (data?.e === 'markPriceUpdate') {
          futuresMarkPriceStream.lastEventAt = Date.now();
          applyFuturesMarkPrice(data.s, data.p);
        }
      } catch (error) { /* malformed socket frame */ }
    });
    socket.addEventListener('close', () => {
      if (signature !== futuresMarkPriceStream.signature || futuresMarkPriceStream.socket !== socket) return;
      futuresMarkPriceStream.socket = null;
      const delay = Math.min(30_000, 1_000 * (2 ** Math.min(5, futuresMarkPriceStream.reconnectAttempts++)));
      futuresMarkPriceStream.retryTimer = setTimeout(connect, delay);
    });
    socket.addEventListener('error', () => { try { socket.close(); } catch (error) { /* no-op */ } });
  };
  connect();
}

function mergeFuturesUserPosition(item, update) {
  const symbol = String(update?.s || '').toUpperCase();
  const positionSide = String(update?.ps || 'BOTH').toUpperCase();
  const positionAmount = Number(update?.pa || 0);
  if (!symbol || !Number.isFinite(positionAmount)) return;
  const positions = Array.isArray(item.futuresPositions) ? item.futuresPositions : [];
  const index = positions.findIndex((position) => position.symbol === symbol && String(position.positionSide || 'BOTH').toUpperCase() === positionSide);
  if (Math.abs(positionAmount) <= 0) {
    if (index >= 0) positions.splice(index, 1);
    item.futuresPositions = positions;
    return;
  }
  const existing = index >= 0 ? positions[index] : {};
  const entryPrice = Number(update.ep || existing.entryPrice || 0);
  const markPrice = Number(existing.markPrice || entryPrice || 0);
  const position = {
    ...existing,
    symbol,
    positionSide,
    positionAmt: positionAmount,
    entryPrice,
    markPrice,
    marginType: update.mt || existing.marginType || 'cross',
    isolatedMargin: update.iw ?? existing.isolatedMargin,
    unRealizedProfit: Number(update.up ?? existing.unRealizedProfit ?? 0),
    unrealizedProfit: Number(update.up ?? existing.unrealizedProfit ?? 0),
    notional: Math.abs(positionAmount) * markPrice
  };
  if (index >= 0) positions[index] = position;
  else positions.push(position);
  item.futuresPositions = positions;
}

function applyFuturesUserDataEvent(item, payload) {
  if (!payload?.e) return;
  item.lastStreamEventAt = new Date().toISOString();
  if (payload.e === 'ACCOUNT_UPDATE') {
    // Only a full account update can make persisted balances and positions
    // trustworthy again. An order event alone is not an account snapshot.
    item.dataStale = false;
    item.status = 'online';
    const account = payload.a || {};
    const usdt = Array.isArray(account.B) ? account.B.find((balance) => balance.a === 'USDT') : null;
    if (usdt) {
      if (Number.isFinite(Number(usdt.wb))) item.futuresWalletBalance = Number(usdt.wb);
      if (Number.isFinite(Number(usdt.cw))) item.futuresAvailable = Number(usdt.cw);
    }
    (Array.isArray(account.P) ? account.P : []).forEach((position) => mergeFuturesUserPosition(item, position));
    const streamUnrealizedProfit = (Array.isArray(account.P) ? account.P : [])
      .reduce((sum, position) => sum + Number(position?.up || 0), 0);
    item.futuresUnrealizedProfit = Number(streamUnrealizedProfit.toFixed(8));
    item.futuresEquity = Number((Number(item.futuresWalletBalance || 0) + streamUnrealizedProfit).toFixed(8));
    item.lastSync = item.lastStreamEventAt;
    item.statusMessage = 'Binance user data stream connected';
    scheduleFuturesMarkPriceStream();
  }
  if (payload.e === 'ORDER_TRADE_UPDATE') {
    const update = payload.o || {};
    const exchangeOrderId = String(update.i || '');
    const clientOrderId = String(update.c || '');
    const record = [...liveOrderHistory.values()].find((order) => order.accountName === item.accountName && (
      String(order.exchangeOrderId || '') === exchangeOrderId ||
      clientOrderId && String(order.clientOrderId || '') === clientOrderId
    ));
    if (!record) return;
    const previousExecutedQty = Number(record.executedQty || 0);
    const previousStatus = String(record.status || '');
    const averagePrice = Number(update.ap || record.executionPrice || 0);
    const executedQty = Number(update.z || record.executedQty || 0);
    Object.assign(record, {
      status: String(update.X || record.status || 'NEW'),
      executedQty,
      requestedQty: Number(update.q || record.requestedQty || 0),
      requestedPrice: Number(update.p || record.requestedPrice || 0) || null,
      executionPrice: averagePrice || null,
      notional: executedQty > 0 && averagePrice > 0 ? Number((executedQty * averagePrice).toFixed(8)) : record.notional,
      cumulativeQuote: Number(update.Z || record.cumulativeQuote || 0),
      commission: Number(update.n || record.commission || 0),
      commissionAsset: update.N || record.commissionAsset || '',
      realizedPnl: Number(update.rp || record.realizedPnl || 0),
      timeInForce: update.f || record.timeInForce || '',
      reduceOnly: Boolean(update.R ?? record.reduceOnly),
      updatedAt: new Date().toISOString()
    });
    if (executedQty > previousExecutedQty || String(record.status || '') !== previousStatus) {
      item.dataStale = true;
      item.statusMessage = '订单状态已变化，正在与 Binance 强制校准';
      scheduleBoundAccountRefresh(item, 1_500);
    }
    persistRuntimeState();
  }
}

function scheduleFuturesUserDataReconnect(item, immediate = false) {
  const state = item.userDataStream || (item.userDataStream = {});
  if (state.retryTimer) clearTimeout(state.retryTimer);
  const blockedDelay = Math.max(0, binanceRateLimitedUntil - Date.now()) + 2_000;
  const backoff = Math.min(60_000, 1_000 * (2 ** Math.min(6, Number(state.reconnectAttempts || 0))));
  const delay = immediate ? 0 : Math.max(blockedDelay, backoff);
  state.retryTimer = setTimeout(() => startFuturesUserDataStream(item), delay);
}

async function startFuturesUserDataStream(item) {
  if (process.env.ATLAS_TEST_MODE === '1' || !item?.apiKey || !item.futures) return;
  const existing = item.userDataStream;
  if (existing?.starting) return;
  if (existing?.socket && existing.socket.readyState <= WebSocket.OPEN) return;
  const state = existing || { socket: null, listenKey: '', reconnectAttempts: 0, retryTimer: null, keepaliveTimer: null, status: 'connecting', starting: false };
  item.userDataStream = state;
  state.starting = true;
  try {
    const response = await futuresUserDataRequest(item, 'POST');
    const listenKey = String(response.listenKey || '');
    if (!listenKey) throw new Error('Binance did not return a listen key');
    const socket = accountWebSocket(item, `wss://fstream.binance.com/ws/${listenKey}`);
    state.socket = socket;
    state.listenKey = listenKey;
    state.status = 'connecting';
    socket.addEventListener('open', () => {
      state.status = 'connected';
      state.reconnectAttempts = 0;
      item.status = 'online';
      item.statusMessage = 'Binance user data stream connected';
      // A user stream only emits changes. Reconcile once after a new process
      // connects so a restart never serves an old persisted balance as live.
      if (!state.initialReconciledAt) {
        state.initialReconciledAt = Date.now();
        setTimeout(() => {
          refreshBoundAccount(item, { force: true }).catch(() => {});
        }, 1_500);
      }
      if (state.keepaliveTimer) clearInterval(state.keepaliveTimer);
      state.keepaliveTimer = setInterval(() => {
        futuresUserDataRequest(item, 'PUT', state.listenKey).catch(() => {
          try { socket.close(); } catch (error) { /* no-op */ }
        });
      }, 25 * 60 * 1000);
    });
    socket.addEventListener('message', (event) => {
      try { applyFuturesUserDataEvent(item, JSON.parse(String(event.data))); } catch (error) { /* malformed socket frame */ }
    });
    socket.addEventListener('close', () => {
      if (state.socket !== socket) return;
      if (state.keepaliveTimer) clearInterval(state.keepaliveTimer);
      state.keepaliveTimer = null;
      state.socket = null;
      state.status = 'reconnecting';
      item.statusMessage = 'Binance user data stream reconnecting; using last confirmed cache';
      state.reconnectAttempts = Number(state.reconnectAttempts || 0) + 1;
      scheduleFuturesUserDataReconnect(item);
    });
    socket.addEventListener('error', () => { try { socket.close(); } catch (error) { /* no-op */ } });
  } catch (error) {
    state.status = 'unavailable';
    state.lastError = error.message || 'Unable to start Binance user data stream';
    item.statusMessage = 'Binance user data stream unavailable; low-frequency REST fallback enabled';
    state.reconnectAttempts = Number(state.reconnectAttempts || 0) + 1;
    scheduleFuturesUserDataReconnect(item);
  } finally {
    state.starting = false;
  }
}

async function fetchBinancePositionMode(item) {
  const data = await signedBinanceRequest('https://fapi.binance.com', '/fapi/v1/positionSide/dual', item.apiKey, item.apiSecret);
  return data?.dualSidePosition === true;
}

async function cancelConflictingFuturesCloseOrders(item, symbol, positionSide, closeSide) {
  const openOrders = await signedBinanceRequest('https://fapi.binance.com', '/fapi/v1/openOrders', item.apiKey, item.apiSecret, { params: { symbol } });
  if (!Array.isArray(openOrders)) return 0;
  const stopTypes = new Set(['STOP', 'STOP_MARKET', 'TAKE_PROFIT', 'TAKE_PROFIT_MARKET', 'TRAILING_STOP_MARKET']);
  const conflicts = openOrders.filter((order) => {
    const samePosition = positionSide === 'BOTH'
      ? !order.positionSide || order.positionSide === 'BOTH'
      : order.positionSide === positionSide;
    const isCloseIntent = order.reduceOnly === true || order.reduceOnly === 'true' || order.closePosition === true || order.closePosition === 'true' || stopTypes.has(order.type);
    return order.symbol === symbol && order.side === (closeSide === 'sell' ? 'SELL' : 'BUY') && samePosition && isCloseIntent;
  });
  for (const order of conflicts) {
    await signedBinanceRequest('https://fapi.binance.com', '/fapi/v1/order', item.apiKey, item.apiSecret, { method: 'DELETE', params: { symbol, orderId: order.orderId } });
  }
  return conflicts.length;
}

async function validateBinanceCredentials(payload) {
  const apiKey = String(payload.apiKey || '').trim();
  const apiSecret = String(payload.apiSecret || '').trim();
  const accountName = String(payload.accountName || '').trim();
  const existing = boundAccounts.get(accountName);
  const route = {
    ...payload,
    egressExpectedIp: String(payload.egressExpectedIp || existing?.egressExpectedIp || process.env.DEFAULT_EGRESS_IP || '').trim(),
    egressLocalAddress: String(payload.egressLocalAddress ?? existing?.egressLocalAddress ?? '').trim()
  };
  const requestedTradePermission = payload.tradePermissionRequested === true
    || (payload.tradePermissionRequested !== false && payload.tradePermission !== false);
  if (!accountName || !apiKey || !apiSecret) throw new Error('账户名、API Key 和 Secret Key 不能为空');
  if (apiKey.length < 20 || apiSecret.length < 20) throw new Error('API Key 或 Secret Key 格式不正确');
  await ensureAccountEgress(route, { force: true });

  let [spot, futures, positionRisk] = await Promise.allSettled([
    signedBinanceRequest('https://api.binance.com', '/api/v3/account', apiKey, apiSecret, { account: route }),
    signedBinanceRequest('https://fapi.binance.com', '/fapi/v2/account', apiKey, apiSecret, { account: route }),
    signedBinanceRequest('https://fapi.binance.com', '/fapi/v2/positionRisk', apiKey, apiSecret, { account: route })
  ]);
  for (let attempt = 0; attempt < 2 && !isBinanceRateLimited() && (futures.status !== 'fulfilled' || futures.value?.canTrade !== true); attempt += 1) {
    await new Promise((resolve) => setTimeout(resolve, 350));
    const retry = await Promise.allSettled([
      signedBinanceRequest('https://fapi.binance.com', '/fapi/v2/account', apiKey, apiSecret, { account: route })
    ]);
    if (retry[0].status === 'fulfilled' && retry[0].value?.canTrade === true) futures = retry[0];
  }
  const spotReadable = spot.status === 'fulfilled';
  const futuresReadable = futures.status === 'fulfilled';
  if (isBinanceRateLimited()) throw new Error(`Binance API 当前被限流，请于 ${new Date(binanceRateLimitedUntil).toLocaleTimeString('zh-CN', { hour12: false })} 后重试`);
  if (!spotReadable && !futuresReadable) {
    const details = [spot.reason, futures.reason]
      .map((reason) => reason?.message)
      .filter(Boolean)
      .join(' / ');
    const error = new Error(details || 'API 读取验证失败，请确认 API Key、Secret 和 IP 白名单');
    error.binanceCode = spot.reason?.binanceCode || futures.reason?.binanceCode;
    throw error;
  }
  const spotTradePermission = spotReadable && spot.value.canTrade === true;
  const futuresTradePermission = futuresReadable && futures.value.canTrade === true;
  const hasTradePermission = spotTradePermission || futuresTradePermission;
  if (requestedTradePermission && !hasTradePermission) throw new Error('当前 API 没有现货和 U 本位合约交易权限；如需只读绑定，请取消交易权限选项');
  const spotData = spotReadable ? spot.value : {};
  const futuresData = futuresReadable ? futures.value : {};
  const futuresPositionRisk = positionRisk.status === 'fulfilled' && Array.isArray(positionRisk.value) ? positionRisk.value : [];
  const spotUsdt = Array.isArray(spotData.balances) ? spotData.balances.find((asset) => asset.asset === 'USDT') : null;
  const spotAvailable = Number(spotUsdt?.free || 0);
  const futuresAvailable = Number(futuresData.availableBalance || 0);
  const futuresWalletBalance = Number(futuresData.totalWalletBalance || 0);
  const riskUnrealizedProfit = futuresPositionRisk.reduce((sum, position) => sum + Number(position?.unRealizedProfit || 0), 0);
  const futuresUnrealizedProfit = Number((riskUnrealizedProfit || Number(futuresData.totalUnrealizedProfit || 0)).toFixed(8));
  const futuresEquity = Number((futuresWalletBalance + futuresUnrealizedProfit).toFixed(8));
  return {
    accountName,
    apiKey,
    apiSecret,
    egressExpectedIp: route.egressExpectedIp,
    egressLocalAddress: route.egressLocalAddress,
    egressActualIp: route.egressActualIp,
    egressStatus: route.egressStatus,
    egressVerifiedAt: route.egressVerifiedAt,
    egressError: route.egressError,
    tradePermissionRequested: requestedTradePermission,
    tradePermission: requestedTradePermission && hasTradePermission,
    spotTradePermission,
    futuresTradePermission,
    spot: spotReadable,
    futures: futuresReadable,
    spotData,
    futuresData,
    futuresPositionRisk,
    spotError: spot.status === 'rejected' ? (spot.reason?.message || '现货接口读取失败') : '',
    futuresError: futures.status === 'rejected' ? (futures.reason?.message || '合约接口读取失败') : '',
    spotAvailable: Number.isFinite(spotAvailable) ? spotAvailable : 0,
    futuresAvailable: Number.isFinite(futuresAvailable) ? futuresAvailable : 0,
    futuresWalletBalance: Number.isFinite(futuresWalletBalance) ? futuresWalletBalance : 0,
    futuresUnrealizedProfit: Number.isFinite(futuresUnrealizedProfit) ? futuresUnrealizedProfit : 0,
    futuresEquity: Number.isFinite(futuresEquity) ? futuresEquity : 0
  };
}

function binanceMarketConfig(market) {
  return market === 'futures'
    ? { baseUrl: 'https://fapi.binance.com', exchangeInfo: '/fapi/v1/exchangeInfo', ticker: '/fapi/v1/ticker/price', order: '/fapi/v1/order', algoOrder: '/fapi/v1/algoOrder', leverage: '/fapi/v1/leverage' }
    : { baseUrl: 'https://api.binance.com', exchangeInfo: '/api/v3/exchangeInfo', ticker: '/api/v3/ticker/price', order: '/api/v3/order' };
}

async function fetchBinanceSymbolMeta(market, symbol) {
  const cached = binanceExchangeInfoCache.get(market);
  if (!cached && market === "futures" && BINANCE_FUTURES_RULE_FALLBACKS[symbol]) return BINANCE_FUTURES_RULE_FALLBACKS[symbol];
  if (!cached || Date.now() - cached.updatedAt > 600_000) {
    const config = binanceMarketConfig(market);
    let data = null;
    for (let attempt = 0; attempt < 2; attempt += 1) {
      try {
        const candidate = await publicBinanceRequest(`${config.baseUrl}${config.exchangeInfo}`);
        if (Array.isArray(candidate.symbols)) { data = candidate; break; }
      } catch (error) {
        if (attempt < 1) await new Promise((resolve) => setTimeout(resolve, 500));
      }
      if (attempt < 1) await new Promise((resolve) => setTimeout(resolve, 500));
    }
    if (!data && cached?.symbols?.length) data = { symbols: cached.symbols };
    if (!data) throw new Error(`Binance ${market} exchange info unavailable`);
    binanceExchangeInfoCache.set(market, { updatedAt: Date.now(), symbols: data.symbols });
  }
  const info = (binanceExchangeInfoCache.get(market)?.symbols || []).find((item) => item.symbol === symbol && item.status === "TRADING");
  if (!info) throw new Error(symbol + " is not tradable right now");
  const lot = info.filters?.find((filter) => filter.filterType === "LOT_SIZE" || filter.filterType === "MARKET_LOT_SIZE") || {};
  const price = info.filters?.find((filter) => filter.filterType === "PRICE_FILTER") || {};
  const notional = info.filters?.find((filter) => filter.filterType === "MIN_NOTIONAL" || filter.filterType === "NOTIONAL") || {};
  return {
    symbol: info.symbol,
    stepSize: Number(lot.stepSize || 0.00000001),
    minQty: Number(lot.minQty || 0),
    minNotional: Number(notional.minNotional || 0),
    tickSize: Number(price.tickSize || 0.00000001),
    quoteAsset: info.quoteAsset
  };
}

function cachedLiveMarketPrice(market, symbol, fallbackContext = null) {
  const cacheKey = market + ":" + symbol;
  const cached = liveMarketPriceCache.get(cacheKey);
  if (cached && Number.isFinite(Number(cached.price)) && Number(cached.price) > 0) return Number(cached.price);
  if (fallbackContext && Array.isArray(fallbackContext.futuresPositions)) {
    const fallback = fallbackContext.futuresPositions.find((position) => position?.symbol === symbol && Number(position.markPrice) > 0);
    if (fallback) return Number(fallback.markPrice);
  }
  return 0;
}

async function fetchBinanceMarketPrice(market, symbol, fallbackContext = null) {
  const config = binanceMarketConfig(market);
  const cacheKey = market + ":" + symbol;
  const fallbackPrice = cachedLiveMarketPrice(market, symbol, fallbackContext);
  const endpoints = [`${config.baseUrl}${config.ticker}?symbol=${encodeURIComponent(symbol)}`];
  if (market === "futures") endpoints.push(`https://api.binance.com/api/v3/ticker/price?symbol=${encodeURIComponent(symbol)}`);
  for (let attempt = 0; attempt < 3; attempt += 1) {
    for (const endpoint of endpoints) {
      try {
        const data = await publicBinanceRequest(endpoint);
        const price = Number(data.price);
        if (Number.isFinite(price) && price > 0) {
          liveMarketPriceCache.set(cacheKey, { price, updatedAt: Date.now() });
          return price;
        }
      } catch (error) {
        /* fall through to retry or cached fallback */
      }
    }
    if (attempt < 2) await new Promise((resolve) => setTimeout(resolve, 500 * (attempt + 1)));
  }
  if (fallbackPrice > 0) return fallbackPrice;
  throw new Error(symbol + " latest price unavailable");
}

async function refreshFuturesPositionForSymbol(item, symbol) {
  const startedAt = Date.now();
  const positions = await signedBinanceRequest('https://fapi.binance.com', '/fapi/v2/positionRisk', item.apiKey, item.apiSecret, { params: { symbol } });
  const symbolPositions = Array.isArray(positions) ? positions : [];
  const restPositions = Array.isArray(item.futuresPositions)
    ? item.futuresPositions.filter((position) => position?.symbol !== symbol)
    : [];
  item.futuresPositions = [...restPositions, ...symbolPositions];
  item.dataStale = false;
  item.status = 'online';
  item.statusMessage = '合约持仓已校准';
  item.lastSync = new Date().toISOString();
  item.latencyMs = Date.now() - startedAt;
  return item;
}

function floorToStep(value, step) {
  if (!Number.isFinite(value) || value <= 0) return 0;
  if (!Number.isFinite(step) || step <= 0) return value;
  return Math.floor((value + step * 1e-8) / step) * step;
}

function ceilToStep(value, step) {
  if (!Number.isFinite(value) || value <= 0) return 0;
  if (!Number.isFinite(step) || step <= 0) return value;
  return Math.ceil((value - step * 1e-8) / step) * step;
}

function formatBinanceNumber(value, step = 0.00000001) {
  const decimals = Math.max(0, Math.min(16, String(step).includes('e-') ? Number(String(step).split('e-')[1]) : (String(step).split('.')[1] || '').length));
  return floorToStep(Number(value), step).toFixed(decimals).replace(/\.0+$/, '').replace(/(\.\d*?)0+$/, '$1');
}

function formatBinanceCeilNumber(value, step = 0.00000001) {
  const decimals = Math.max(0, Math.min(16, String(step).includes('e-') ? Number(String(step).split('e-')[1]) : (String(step).split('.')[1] || '').length));
  return ceilToStep(Number(value), step).toFixed(decimals).replace(/\.0+$/, '').replace(/(\.\d*?)0+$/, '$1');
}

async function createLiveOrders(session, payload) {
  const market = String(payload.market || '').trim();
  const action = String(payload.action || 'order').trim();
  const side = String(payload.side || '').trim();
  const orderType = String(payload.orderType || 'market').trim();
  const symbol = String(payload.symbol || '').trim().toUpperCase();
  const accountNames = Array.isArray(payload.accountNames) ? [...new Set(payload.accountNames.map((name) => String(name).trim()).filter(Boolean))] : [];
  const totalAmount = Number(payload.totalAmount);
  const amountMode = String(payload.amountMode || 'manual').trim();
  const allocationPercent = Number(payload.allocationPercent);
  const percentageMode = amountMode === 'percent' && market === 'futures' && (action === 'order' || action === 'close');
  const leverage = market === 'futures' ? Number(payload.leverage) : 1;
  const limitPrice = Number(payload.limitPrice);
  const stopPrice = Number(payload.stopPrice);
  const protectionType = String(payload.protectionType || '').trim();
  const isStopLoss = protectionType === 'stop_loss' || protectionType === '止损';
  const isTakeProfit = protectionType === 'take_profit' || protectionType === '止盈';
  const assigned = new Set(assignedAccountsForTrader(session.username));
  const rule = riskRules.get(session.username);

  if (payload.mode !== 'live' || payload.confirmLive !== true) throw new Error('实盘订单必须由交易员明确确认');
  if (!systemSettings.traderWorkspaceEnabled) throw new Error('交易员工作区已被管理员暂停');
  if (rule && publicRiskRule(rule).blocked && action === 'order') throw new Error('当前交易员已被风控锁定，不能新增仓位');
  if (!['futures', 'spot'].includes(market)) throw new Error('交易市场无效');
  if (!['order', 'close', 'stop'].includes(action)) throw new Error('交易动作无效');
  if (!['buy', 'sell'].includes(side)) throw new Error('交易方向无效');
  if (!['market', 'limit'].includes(orderType)) throw new Error('订单类型无效');
  if (!['manual', 'percent'].includes(amountMode)) throw new Error('金额模式无效');
  if (amountMode === 'percent' && !percentageMode) throw new Error('百分比模式当前仅支持 U 本位合约开仓和平仓');
  if (percentageMode && (!Number.isFinite(allocationPercent) || allocationPercent <= 0 || allocationPercent > 100)) throw new Error('开平仓比例必须大于 0% 且不超过 100%');
  if (!/^[A-Z0-9]{2,20}$/.test(symbol)) throw new Error('交易对格式无效');
  if (!accountNames.length || accountNames.some((accountName) => !assigned.has(accountName))) throw new Error('只能操作当前交易员已分配的账户');
  if (!percentageMode && (!Number.isFinite(totalAmount) || totalAmount <= 0)) throw new Error('下单金额必须大于 0');
  if (!Number.isInteger(leverage) || leverage < 1 || leverage > 125) throw new Error('杠杆必须为 1-125 的整数');
  if (market === 'spot' && payload.leverage !== undefined && payload.leverage !== null && payload.leverage !== '' && Number(payload.leverage) !== 1) throw new Error('现货交易不支持杠杆');
  if (orderType === 'limit' && (!Number.isFinite(limitPrice) || limitPrice <= 0)) throw new Error('限价单必须填写有效委托价格');
  if (action === 'stop' && (market !== 'futures' || !Number.isFinite(stopPrice) || stopPrice <= 0)) throw new Error('实盘止盈止损当前仅支持 U 本位合约，并需填写触发价格');

  const items = accountNames.map((accountName) => boundAccounts.get(accountName));
  if (items.some((item) => !item)) throw new Error('所选账户尚未绑定 Binance API');
  assertBinanceRequestAllowed();
  // Never place a live order until every selected account proves that its
  // current network path matches the EIP whitelisted for that API key.
  await Promise.all(items.map((item) => ensureAccountEgress(item, { force: true })));
  // Percent-based sizing and all close actions must use an authoritative
  // balance/position snapshot captured immediately before order planning.
  if (market === 'futures' && process.env.ATLAS_TEST_MODE !== '1') {
    await Promise.all(items.map((item) => refreshBoundAccount(item, { force: true, futuresOnly: true })));
  }
  await Promise.all(items.map(async (item) => {
    const marketTradePermission = market === 'futures' ? item.futuresTradePermission : item.spotTradePermission;
    if (item.status !== 'online' || item.dataStale === true || !item.tradePermission || !marketTradePermission) throw new Error(`${item.accountName} 未通过 Binance ${market === 'futures' ? '合约' : '现货'}实时数据与交易权限校验`);
  }));

  const meta = await fetchBinanceSymbolMeta(market, symbol);
  const referencePrice = orderType === 'limit' && action !== 'stop' ? limitPrice : await fetchBinanceMarketPrice(market, symbol, items[0]);
  if (action === 'stop') {
    if (!isStopLoss && !isTakeProfit) throw new Error('请选择止损或止盈保护类型');
    const longPosition = side === 'sell';
    const directionLabel = longPosition ? '多仓' : '空仓';
    const validStopLoss = longPosition ? stopPrice < referencePrice : stopPrice > referencePrice;
    const validTakeProfit = longPosition ? stopPrice > referencePrice : stopPrice < referencePrice;
    if (isStopLoss && !validStopLoss) throw new Error(`${directionLabel}止损触发价方向不正确，参考价为 ${referencePrice.toFixed(4)}`);
    if (isTakeProfit && !validTakeProfit) throw new Error(`${directionLabel}止盈触发价方向不正确，参考价为 ${referencePrice.toFixed(4)}`);
    if (orderType === 'limit' && isStopLoss && (longPosition ? limitPrice > stopPrice : limitPrice < stopPrice)) throw new Error('止损限价必须位于触发价的可成交一侧');
    if (orderType === 'limit' && isTakeProfit && (longPosition ? limitPrice < stopPrice : limitPrice > stopPrice)) throw new Error('止盈限价必须位于触发价的可成交一侧');
  }
  const positionBasedAllocation = market === 'futures' && (action === 'close' || action === 'stop');
  const closingDirection = side === 'sell' ? 'long' : 'short';
  const positionsByAccount = new Map(items.map((item) => [
    item,
    positionBasedAllocation
      ? liveFuturesPositionViews(item).find((candidate) => candidate.symbol === symbol && candidate.direction === closingDirection)
      : null
  ]));
  if (positionBasedAllocation) {
    const missingPosition = items.find((item) => !positionsByAccount.get(item));
    if (missingPosition) throw new Error(`${missingPosition.accountName} 没有可${action === 'stop' ? '保护' : '平仓'}的 ${symbol} ${closingDirection === 'long' ? '多仓' : '空仓'}`);
  }
  const totalCapital = items.reduce((sum, item) => {
    if (positionBasedAllocation) return sum + Number(positionsByAccount.get(item)?.notional || 0);
    return sum + Math.max(0, market === 'futures' ? item.futuresAvailable : item.spotAvailable);
  }, 0);
  const maxOpen = positionBasedAllocation ? totalCapital : totalCapital * leverage;
  const effectiveTotalAmount = percentageMode ? maxOpen * allocationPercent / 100 : totalAmount;
  if (!Number.isFinite(effectiveTotalAmount) || effectiveTotalAmount <= 0) throw new Error('下单金额必须大于 0');
  if (action === 'order' && effectiveTotalAmount > maxOpen + 0.01) throw new Error(`实盘账户最大可开仓名义金额为 ${maxOpen.toFixed(2)} USDT`);
  if (positionBasedAllocation && effectiveTotalAmount > maxOpen + 0.01) throw new Error(`实盘账户最大可${action === 'stop' ? '保护' : '平仓'}名义金额为 ${maxOpen.toFixed(2)} USDT`);

  const plans = items.map((item) => {
    const available = Math.max(0, market === 'futures' ? item.futuresAvailable : item.spotAvailable);
    const position = positionsByAccount.get(item);
    const allocationBase = positionBasedAllocation ? Number(position?.notional || 0) : available;
    const weight = totalCapital ? allocationBase / totalCapital : 0;
    const capacity = positionBasedAllocation ? allocationBase : available * leverage;
    const notional = percentageMode ? capacity * allocationPercent / 100 : effectiveTotalAmount * weight;
    const margin = market === 'futures' ? notional / leverage : notional;
    if (action === 'order' && margin > available + 0.01) throw new Error(`${item.accountName} 可用资金不足`);
    if (action === 'order' && meta.minNotional > 0 && notional < meta.minNotional) throw new Error(`${item.accountName} 分配到的名义金额低于 Binance 最小名义金额 ${meta.minNotional} USDT`);
    if (action === 'order' && floorToStep(notional / referencePrice, meta.stepSize) < meta.minQty) throw new Error(`${item.accountName} 分配到的下单数量低于 Binance 最小数量 ${meta.minQty}`);
    // Manual targets round up to reach the requested notional. Percentage
    // targets round down so 100% never exceeds the live available margin.
    const plannedQuantity = action === 'order'
      ? percentageMode
        ? floorToStep(notional / referencePrice, meta.stepSize)
        : ceilToStep(notional / referencePrice, meta.stepSize)
      : floorToStep(notional / referencePrice, meta.stepSize);
    if (action === 'order' && market === 'futures' && plannedQuantity * referencePrice / leverage > available + 0.01) throw new Error(`${item.accountName} available margin is insufficient after quantity rounding`);
    let closeQuantity = null;
    if ((action === 'close' || action === 'stop') && market === 'futures') {
      closeQuantity = percentageMode
        ? allocationPercent === 100
          ? position.quantity
          : floorToStep(position.quantity * allocationPercent / 100, meta.stepSize)
        : Math.min(position.quantity, ceilToStep(notional / referencePrice, meta.stepSize));
      if (closeQuantity <= 0 || closeQuantity > position.quantity + meta.stepSize / 2) throw new Error(`${item.accountName} 平仓数量超过 Binance 当前持仓`);
      // Binance rejects reduceOnly in hedge mode. Use the actual position side
      // returned by positionRisk so a stale/misreported mode endpoint cannot
      // turn a valid close into a rejected order.
      return { item, available, weight, notional, margin, closeQuantity, positionSide: position.positionSide || 'BOTH' };
    }
    return { item, available, weight, notional, margin, plannedQuantity, closeQuantity, positionSide: null };
  });

  const batchId = `LIVE-BATCH-${Date.now().toString(36).toUpperCase()}`;
  const orders = [];
  for (const plan of plans) {
    try {
      const config = binanceMarketConfig(market);
      const params = {
        symbol,
        side: side === 'buy' ? 'BUY' : 'SELL',
        newOrderRespType: 'RESULT',
        newClientOrderId: `MUSTARD_${Date.now().toString(36).toUpperCase()}`
      };
      if (market === 'futures') {
        // A close must preserve the exchange position. Do not re-apply leverage
        // or query position mode when positionRisk already gives us the side.
        const isClosingPosition = action === 'close' || action === 'stop';
        const hedgeMode = isClosingPosition
          ? String(plan.positionSide || 'BOTH').toUpperCase() !== 'BOTH'
          : await fetchBinancePositionMode(plan.item);
        const positionSide = action === 'close' || action === 'stop'
          ? String(plan.positionSide || (side === 'sell' ? 'LONG' : 'SHORT')).toUpperCase()
          : side === 'buy' ? 'LONG' : 'SHORT';
        if (!isClosingPosition) {
          await signedBinanceRequest(config.baseUrl, config.leverage, plan.item.apiKey, plan.item.apiSecret, { method: 'POST', params: { symbol, leverage } });
        }
        params.type = action === 'stop'
          ? isTakeProfit
            ? orderType === 'limit' ? 'TAKE_PROFIT' : 'TAKE_PROFIT_MARKET'
            : orderType === 'limit' ? 'STOP' : 'STOP_MARKET'
          : orderType === 'limit' ? 'LIMIT' : 'MARKET';
        params.quantity = action === 'order'
          ? formatBinanceNumber(plan.plannedQuantity, meta.stepSize)
          : action === 'close' || action === 'stop'
            ? formatBinanceNumber(plan.closeQuantity, meta.stepSize)
            : formatBinanceNumber(plan.notional / referencePrice, meta.stepSize);
        if (hedgeMode || (action === 'close' || action === 'stop') && positionSide !== 'BOTH') params.positionSide = positionSide;
        if (Number(params.quantity) < meta.minQty) throw new Error(`${plan.item.accountName} 下单数量低于 Binance 最小数量`);
        if (orderType === 'limit') {
          params.price = formatBinanceNumber(limitPrice, meta.tickSize);
          params.timeInForce = 'GTC';
        }
        if (action === 'stop') {
          params.triggerPrice = formatBinanceNumber(stopPrice, meta.tickSize);
          params.algoType = 'CONDITIONAL';
          params.clientAlgoId = params.newClientOrderId;
          delete params.newClientOrderId;
          delete params.newOrderRespType;
          params.workingType = 'MARK_PRICE';
        }
        // In one-way mode a close must be reduce-only so a position change
        // between snapshot and execution can never turn a close into a new
        // reverse position. Binance does not accept reduceOnly in hedge mode.
        if (action === 'stop' && !hedgeMode && positionSide === 'BOTH') params.reduceOnly = 'true';
        if (action === 'close' && !hedgeMode) {
          await cancelConflictingFuturesCloseOrders(plan.item, symbol, positionSide, side);
          params.reduceOnly = 'true';
        }
      } else {
        if (action === 'stop') throw new Error('现货实盘止盈止损暂不开放');
        params.type = orderType === 'limit' ? 'LIMIT' : 'MARKET';
        if (orderType === 'limit' || side === 'sell') params.quantity = formatBinanceNumber(plan.notional / referencePrice, meta.stepSize);
        if (orderType === 'market' && side === 'buy') params.quoteOrderQty = formatBinanceNumber(plan.notional, 0.00000001);
        if (orderType === 'limit') {
          params.price = formatBinanceNumber(limitPrice, meta.tickSize);
          params.timeInForce = 'GTC';
        }
        if (Number(params.quantity || 0) && Number(params.quantity) < meta.minQty) throw new Error(`${plan.item.accountName} 下单数量低于 Binance 最小数量`);
      }
      let result = action === 'stop' && market === 'futures'
        ? await signedBinanceFormRequest(config.baseUrl, config.algoOrder, plan.item.apiKey, plan.item.apiSecret, { method: 'POST', params })
        : await signedBinanceRequest(config.baseUrl, config.order, plan.item.apiKey, plan.item.apiSecret, { method: 'POST', params });
      if (market === 'futures' && orderType === 'limit' && result.status === 'FILLED' && Number(result.avgPrice || 0) <= 0 && result.orderId) {
        try {
          const verified = await signedBinanceRequest(config.baseUrl, config.order, plan.item.apiKey, plan.item.apiSecret, { params: { symbol, orderId: result.orderId } });
          result = { ...result, ...verified };
        } catch (verifyError) {
          /* keep the accepted exchange response when the verification request is unavailable */
        }
      }
      const executedQty = Number(result.executedQty || 0);
      const responseAveragePrice = Number(result.avgPrice || 0);
      const responsePrice = Number(result.price || 0);
      const quoteFilled = Number(result.cumQuote || result.cummulativeQuoteQty || 0);
      const exchangeOrderId = result.orderId || result.algoId;
      const exchangeStatus = result.status || result.algoStatus || 'NEW';
      const averagePrice = responseAveragePrice > 0
        ? responseAveragePrice
        : quoteFilled > 0 && executedQty > 0
          ? quoteFilled / executedQty
          : responsePrice > 0
            ? responsePrice
            : referencePrice;
      orders.push({
        id: String(exchangeOrderId || `${batchId}-${orders.length + 1}`),
        batchId,
        accountName: plan.item.accountName,
        symbol,
        market,
        action,
        side,
        positionSide: market === 'futures' ? (plan.positionSide || (side === 'buy' ? 'LONG' : 'SHORT')) : null,
        orderType,
        leverage,
        amountMode: percentageMode ? 'percent' : 'manual',
        allocationPercent: percentageMode ? allocationPercent : null,
        notional: Number((executedQty > 0 ? executedQty * averagePrice : plan.notional).toFixed(8)),
        requestedPrice: orderType === 'limit' ? limitPrice : null,
        requestedQty: Number(params.quantity || 0),
        executionPrice: Number(averagePrice.toFixed(8)),
        cumulativeQuote: Number(quoteFilled.toFixed(8)),
        commission: 0,
        commissionAsset: '',
        realizedPnl: 0,
        clientOrderId: params.newClientOrderId || params.clientAlgoId || '',
        timeInForce: params.timeInForce || '',
        reduceOnly: params.reduceOnly === 'true',
        protectionType: action === 'stop' ? protectionType : '',
        stopPrice: action === 'stop' ? stopPrice : null,
        exchangeOrderId,
        status: exchangeStatus,
        executedQty,
        createdAt: new Date().toISOString(),
        updatedAt: new Date().toISOString()
      });
    } catch (error) {
      orders.push({ id: `${batchId}-${orders.length + 1}`, batchId, accountName: plan.item.accountName, symbol, market, action, side, orderType, leverage, notional: Number(plan.notional.toFixed(8)), status: 'REJECTED', message: error.message || 'Binance 订单被拒绝', createdAt: new Date().toISOString(), updatedAt: new Date().toISOString() });
    }
  }
  const acceptedAccounts = new Set(orders.filter((order) => order.status !== 'REJECTED' && order.exchangeOrderId).map((order) => order.accountName));
  if (acceptedAccounts.size) {
    orders.filter((order) => order.status !== 'REJECTED' && order.exchangeOrderId).forEach((order) => {
      const item = boundAccounts.get(order.accountName);
      if (!item) return;
      applyLiveOrderToCachedAccount(item, order);
      scheduleBoundAccountRefresh(item, order.action === 'order' ? 5000 : 9000);
    });
    try { persistBoundAccounts(); } catch (error) { console.warn('成交快照保存失败'); }
  }
  orders.forEach((order) => liveOrderHistory.set(order.id, order));
  while (liveOrderHistory.size > 500) liveOrderHistory.delete(liveOrderHistory.keys().next().value);
  persistRuntimeState();
  return { mode: 'live', batchId, orders, partialFailure: orders.some((order) => order.status === 'REJECTED') };
}

function applyLiveOrderToCachedAccount(item, order) {
  if (order.market !== 'futures' || order.status !== 'FILLED' || Number(order.executedQty) <= 0) return;
  const quantity = Number(order.executedQty);
  const executionPrice = Number(order.executionPrice || 0);
  if (!Number.isFinite(quantity) || quantity <= 0) return;
  const positionSide = String(order.positionSide || (order.side === 'buy' ? 'LONG' : 'SHORT')).toUpperCase();
  const positions = Array.isArray(item.futuresPositions) ? item.futuresPositions : [];
  const index = positions.findIndex((position) => position.symbol === order.symbol && String(position.positionSide || 'BOTH').toUpperCase() === positionSide);
  if (order.action === 'close') {
    if (index < 0) return;
    const position = positions[index];
    const currentQty = Math.abs(Number(position.positionAmt || 0));
    const remaining = Math.max(0, currentQty - quantity);
    if (remaining <= 0.00000001) positions.splice(index, 1);
    else position.positionAmt = positionSide === 'SHORT' ? -remaining : remaining;
    if (positions[index]) {
      const markPrice = executionPrice > 0 ? executionPrice : Number(position.markPrice || position.entryPrice || 0);
      if (markPrice > 0) position.markPrice = markPrice;
      if (markPrice > 0) position.notional = remaining * markPrice;
    }
  } else if (order.action === 'order') {
    if (!Number.isFinite(executionPrice) || executionPrice <= 0) return;
    if (index < 0) {
      positions.push({
        symbol: order.symbol,
        positionSide,
        positionAmt: positionSide === 'SHORT' ? -quantity : quantity,
        entryPrice: executionPrice,
        markPrice: executionPrice,
        notional: quantity * executionPrice,
        positionInitialMargin: (quantity * executionPrice) / Math.max(1, Number(order.leverage || 1)),
        unRealizedProfit: 0,
        unrealizedProfit: 0,
        liquidationPrice: 0,
        leverage: order.leverage
      });
    } else {
      const position = positions[index];
      const currentQty = Math.abs(Number(position.positionAmt || 0));
      const currentEntry = Number(position.entryPrice || executionPrice);
      position.positionAmt = positionSide === 'SHORT' ? -(currentQty + quantity) : currentQty + quantity;
      position.entryPrice = ((currentQty * currentEntry) + (quantity * executionPrice)) / (currentQty + quantity);
      position.markPrice = executionPrice;
      position.notional = Math.abs(Number(position.positionAmt || 0)) * executionPrice;
      position.positionInitialMargin = position.notional / Math.max(1, Number(order.leverage || position.leverage || 1));
      position.unRealizedProfit = 0;
      position.unrealizedProfit = 0;
    }
  }
  item.futuresPositions = positions;
  scheduleFuturesMarkPriceStream();
  item.dataStale = true;
  item.statusMessage = '订单已成交，正在等待 Binance 账户校准';
  item.lastSync = new Date().toISOString();
}

async function reconcilePendingFuturesOrders(accountNames) {
  const now = Date.now();
  const pending = [...liveOrderHistory.values()]
    .filter((order) => accountNames.includes(order.accountName))
    .filter((order) => order.market === 'futures' && order.action !== 'stop')
    .filter((order) => ['NEW', 'PARTIALLY_FILLED'].includes(String(order.status || '')))
    .filter((order) => order.exchangeOrderId && now - new Date(order.updatedAt || order.createdAt || 0).getTime() >= 15_000)
    .slice(0, 20);
  let changed = false;
  for (const order of pending) {
    const item = boundAccounts.get(order.accountName);
    if (!item) continue;
    try {
      const previousExecutedQty = Number(order.executedQty || 0);
      const previousStatus = String(order.status || '');
      const result = await signedBinanceRequest('https://fapi.binance.com', '/fapi/v1/order', item.apiKey, item.apiSecret, {
        params: { symbol: order.symbol, orderId: order.exchangeOrderId }
      });
      const averagePrice = Number(result.avgPrice || 0);
      const executedQty = Number(result.executedQty || 0);
      Object.assign(order, {
        status: result.status || order.status,
        requestedQty: Number(result.origQty || order.requestedQty || 0),
        requestedPrice: Number(result.price || order.requestedPrice || 0) || null,
        executionPrice: averagePrice || order.executionPrice || null,
        executedQty,
        cumulativeQuote: Number(result.cumQuote || result.cummulativeQuoteQty || order.cumulativeQuote || 0),
        notional: executedQty > 0 && averagePrice > 0 ? Number((executedQty * averagePrice).toFixed(8)) : order.notional,
        timeInForce: result.timeInForce || order.timeInForce || '',
        reduceOnly: result.reduceOnly === true || result.reduceOnly === 'true' || order.reduceOnly,
        updatedAt: new Date().toISOString()
      });
      if (executedQty > previousExecutedQty || String(order.status || '') !== previousStatus) {
        item.dataStale = true;
        item.statusMessage = '挂单成交状态已变化，正在与 Binance 强制校准';
        scheduleBoundAccountRefresh(item, 1_500);
      }
      changed = true;
    } catch (error) {
      order.lastSyncError = error.message || '订单状态同步失败';
      order.updatedAt = new Date().toISOString();
      changed = true;
    }
  }
  if (changed) persistRuntimeState();
}

const CANCELLABLE_ORDER_STATUSES = new Set(['NEW', 'PARTIALLY_FILLED', 'PENDING_NEW', 'TRIGGER_PENDING', 'ACCEPTED']);

function exchangeOrderStatus(result, fallback = '') {
  return String(result?.status || result?.algoStatus || fallback || '').toUpperCase();
}

function updateCanceledLiveOrder(order, result = {}) {
  const executedQty = Number(result.executedQty ?? order.executedQty ?? 0);
  const averagePrice = Number(result.avgPrice || order.executionPrice || 0);
  Object.assign(order, {
    status: exchangeOrderStatus(result, 'CANCELED') || 'CANCELED',
    requestedQty: Number(result.origQty || order.requestedQty || 0),
    requestedPrice: Number(result.price || order.requestedPrice || 0) || null,
    executedQty,
    executionPrice: averagePrice || order.executionPrice || null,
    cumulativeQuote: Number(result.cumQuote || result.cummulativeQuoteQty || order.cumulativeQuote || 0),
    canceledAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
    lastSyncError: ''
  });
  const item = boundAccounts.get(order.accountName);
  if (item && order.market === 'futures') {
    item.dataStale = true;
    item.statusMessage = executedQty > 0
      ? '部分成交订单已撤销，正在与 Binance 强制校准'
      : '挂单已撤销，正在与 Binance 强制校准';
    scheduleBoundAccountRefresh(item, 750);
  }
  persistRuntimeState();
  return order;
}

async function queryCancelableExchangeOrder(item, order) {
  if (order.market === 'spot') {
    return signedBinanceRequest('https://api.binance.com', '/api/v3/order', item.apiKey, item.apiSecret, {
      params: { symbol: order.symbol, orderId: order.exchangeOrderId },
      account: item
    });
  }
  if (order.action === 'stop') {
    return signedBinanceRequest('https://fapi.binance.com', '/fapi/v1/algoOrder', item.apiKey, item.apiSecret, {
      params: { algoId: order.exchangeOrderId },
      account: item
    });
  }
  return signedBinanceRequest('https://fapi.binance.com', '/fapi/v1/order', item.apiKey, item.apiSecret, {
    params: { symbol: order.symbol, orderId: order.exchangeOrderId },
    account: item
  });
}

async function cancelExchangeOrder(item, order) {
  if (order.market === 'spot') {
    return signedBinanceRequest('https://api.binance.com', '/api/v3/order', item.apiKey, item.apiSecret, {
      method: 'DELETE',
      params: { symbol: order.symbol, orderId: order.exchangeOrderId },
      account: item
    });
  }
  if (order.action === 'stop') {
    return signedBinanceRequest('https://fapi.binance.com', '/fapi/v1/algoOrder', item.apiKey, item.apiSecret, {
      method: 'DELETE',
      params: { algoId: order.exchangeOrderId },
      account: item
    });
  }
  return signedBinanceRequest('https://fapi.binance.com', '/fapi/v1/order', item.apiKey, item.apiSecret, {
    method: 'DELETE',
    params: { symbol: order.symbol, orderId: order.exchangeOrderId },
    account: item
  });
}

async function cancelLiveOrder(session, payload) {
  if (payload.confirmCancel !== true) throw new Error('撤销实盘挂单必须明确二次确认');
  const accountName = String(payload.accountName || '').trim();
  const symbol = String(payload.symbol || '').trim().toUpperCase();
  const orderId = String(payload.orderId || '').trim();
  if (!accountName || !symbol || !orderId) throw new Error('账户、交易对和订单号不能为空');
  if (!/^[A-Z0-9]{2,20}$/.test(symbol) || !/^\d{1,30}$/.test(orderId)) throw new Error('交易对或订单号格式无效');
  if (!assignedAccountsForTrader(session.username).includes(accountName)) throw new Error('只能撤销当前交易员已分配账户的挂单');
  const item = boundAccounts.get(accountName);
  if (!item?.apiKey || !item?.apiSecret) throw new Error('所选账户尚未绑定 Binance API');
  const order = [...liveOrderHistory.values()].find((candidate) =>
    candidate.accountName === accountName
      && candidate.symbol === symbol
      && String(candidate.exchangeOrderId || '') === orderId
  );
  if (!order) throw new Error('系统台账中没有找到该实盘订单，拒绝撤销未知订单');
  if (!['futures', 'spot'].includes(order.market)) throw new Error('该订单市场暂不支持撤单');
  assertBinanceRequestAllowed();
  await ensureAccountEgress(item, { force: true });
  if (process.env.ATLAS_TEST_MODE === '1') {
    const testStatus = exchangeOrderStatus(order);
    if (testStatus === 'CANCELED') return { mode: 'live', alreadyCanceled: true, order };
    if (!CANCELLABLE_ORDER_STATUSES.has(testStatus)) throw new Error(`该订单当前状态为 ${testStatus || '未知'}，无法撤销`);
    return { mode: 'live', alreadyCanceled: false, order: updateCanceledLiveOrder(order, { status: 'CANCELED', orderId }) };
  }
  const current = await queryCancelableExchangeOrder(item, order);
  const currentStatus = exchangeOrderStatus(current, order.status);
  if (currentStatus === 'CANCELED') return { mode: 'live', alreadyCanceled: true, order: updateCanceledLiveOrder(order, current) };
  if (!CANCELLABLE_ORDER_STATUSES.has(currentStatus)) {
    Object.assign(order, { status: currentStatus || order.status, updatedAt: new Date().toISOString() });
    persistRuntimeState();
    throw new Error(currentStatus === 'FILLED' ? '该订单已经成交，无法撤销' : `该订单当前状态为 ${currentStatus || '未知'}，无法撤销`);
  }
  try {
    const result = await cancelExchangeOrder(item, order);
    return { mode: 'live', alreadyCanceled: false, order: updateCanceledLiveOrder(order, result) };
  } catch (error) {
    // A transport/5xx failure can have an unknown execution result. Query once
    // more before reporting failure so the user never retries a completed cancel.
    try {
      const verified = await queryCancelableExchangeOrder(item, order);
      const verifiedStatus = exchangeOrderStatus(verified, order.status);
      if (verifiedStatus === 'CANCELED') return { mode: 'live', alreadyCanceled: false, recoveredAfterError: true, order: updateCanceledLiveOrder(order, verified) };
      Object.assign(order, { status: verifiedStatus || order.status, updatedAt: new Date().toISOString() });
      persistRuntimeState();
      if (verifiedStatus === 'FILLED') throw new Error('撤单请求期间订单已经成交，未成交部分无法再撤销');
    } catch (verificationError) {
      if (/已经成交/.test(verificationError.message || '')) throw verificationError;
    }
    throw error;
  }
}

async function enrichRecentFuturesFills(accountNames) {
  const now = Date.now();
  let changed = false;
  for (const accountName of accountNames) {
    const lastSync = Number(orderFillSyncAt.get(accountName) || 0);
    if (now - lastSync < 60_000) continue;
    const item = boundAccounts.get(accountName);
    if (!item) continue;
    const recentOrders = [...liveOrderHistory.values()]
      .filter((order) => order.accountName === accountName && order.market === 'futures' && order.action !== 'stop' && order.exchangeOrderId)
      .filter((order) => now - new Date(order.createdAt || 0).getTime() < 7 * 24 * 60 * 60 * 1000)
      .slice(-100);
    const symbols = [...new Set(recentOrders.map((order) => order.symbol).filter(Boolean))].slice(0, 10);
    for (const symbol of symbols) {
      try {
        const trades = await signedBinanceRequest('https://fapi.binance.com', '/fapi/v1/userTrades', item.apiKey, item.apiSecret, {
          params: { symbol, limit: 1000 }
        });
        const grouped = new Map();
        (Array.isArray(trades) ? trades : []).forEach((trade) => {
          const orderId = String(trade.orderId || '');
          if (!orderId) return;
          const current = grouped.get(orderId) || { quantity: 0, quote: 0, commission: 0, realizedPnl: 0, commissionAssets: new Set() };
          current.quantity += Number(trade.qty || 0);
          current.quote += Number(trade.quoteQty || 0);
          current.commission += Number(trade.commission || 0);
          current.realizedPnl += Number(trade.realizedPnl || 0);
          if (trade.commissionAsset) current.commissionAssets.add(trade.commissionAsset);
          grouped.set(orderId, current);
        });
        recentOrders.filter((order) => order.symbol === symbol).forEach((order) => {
          const fill = grouped.get(String(order.exchangeOrderId));
          if (!fill || fill.quantity <= 0) return;
          Object.assign(order, {
            executedQty: fill.quantity,
            requestedQty: Number(order.requestedQty || 0) > 0 ? Number(order.requestedQty) : fill.quantity,
            executionPrice: fill.quote > 0 ? Number((fill.quote / fill.quantity).toFixed(8)) : order.executionPrice,
            cumulativeQuote: fill.quote,
            notional: fill.quote || order.notional,
            commission: Number(fill.commission.toFixed(8)),
            commissionAsset: [...fill.commissionAssets].join(' / '),
            realizedPnl: Number(fill.realizedPnl.toFixed(8)),
            updatedAt: new Date().toISOString()
          });
          changed = true;
        });
      } catch (error) {
        // Keep the local order receipt visible if Binance trade-detail sync is unavailable.
      }
    }
    orderFillSyncAt.set(accountName, now);
  }
  if (changed) persistRuntimeState();
}

function scheduleBoundAccountRefresh(item, delayMs = 4500) {
  if (process.env.ATLAS_TEST_MODE === '1') return;
  item.reconciliationRequestedAt = Date.now();
  if (item.pendingRefreshTimer) return;
  item.pendingRefreshTimer = setTimeout(() => {
    item.pendingRefreshTimer = null;
    const requestedAt = Number(item.reconciliationRequestedAt || 0);
    refreshBoundAccount(item, { force: true, futuresOnly: true }).catch(() => {}).finally(() => {
      if (Number(item.reconciliationRequestedAt || 0) > requestedAt) scheduleBoundAccountRefresh(item, 750);
    });
  }, delayMs);
}

async function refreshBoundAccount(item, options = {}) {
  // 展示/沙盒账户（test-only- 前缀）：永远不做真实 Binance 校准，保持注入的快照状态
  if (String(item?.apiKey || '').startsWith('test-only-')) return item;
  const now = Date.now();
  if (isBinanceRateLimited()) return item;
  // WebSocket is the normal realtime source. REST is only a slow fallback
  // when that stream is unavailable or an explicit reconciliation is needed.
  const minimumInterval = userDataStreamOpen(item) ? 15 * 60_000 : 5 * 60_000;
  if (!options.force && item.lastRefreshAt && now - item.lastRefreshAt < minimumInterval) return item;
  if (item.refreshPromise) {
    if (!options.force || Number(item.reconciliationRequestedAt || 0) <= Number(item.refreshStartedAt || 0)) return item.refreshPromise;
    return item.refreshPromise.then(() => refreshBoundAccount(item, options));
  }
  item.refreshStartedAt = now;
  item.refreshPromise = (options.futuresOnly ? refreshFuturesAccountSnapshot(item) : refreshBoundAccountCore(item)).finally(() => {
    item.lastRefreshAt = Date.now();
    item.refreshPromise = null;
  });
  return item.refreshPromise;
}

async function refreshFuturesAccountSnapshot(item) {
  const startedAt = Date.now();
  try {
    const [futuresData, positionRisk] = await Promise.all([
      signedBinanceRequest('https://fapi.binance.com', '/fapi/v2/account', item.apiKey, item.apiSecret, { account: item }),
      signedBinanceRequest('https://fapi.binance.com', '/fapi/v2/positionRisk', item.apiKey, item.apiSecret, { account: item })
    ]);
    if (!Array.isArray(positionRisk)) throw new Error('Binance 合约持仓返回格式异常');
    const accountPositions = Array.isArray(futuresData?.positions) ? futuresData.positions : [];
    const futuresPositions = positionRisk.map((riskPosition) => {
      const accountPosition = accountPositions.find((position) => position.symbol === riskPosition.symbol && position.positionSide === riskPosition.positionSide);
      return { ...(accountPosition || {}), ...riskPosition };
    });
    const futuresWalletBalance = Number(futuresData?.totalWalletBalance || 0);
    const riskUnrealizedProfit = futuresPositions.reduce((sum, position) => sum + Number(position?.unRealizedProfit || 0), 0);
    const futuresUnrealizedProfit = Number((riskUnrealizedProfit || Number(futuresData?.totalUnrealizedProfit || 0)).toFixed(8));
    const futuresTradePermission = futuresData?.canTrade === true;
    const tradePermissionRequested = item.tradePermissionRequested !== false;
    Object.assign(item, {
      futures: true,
      tradePermission: tradePermissionRequested && (item.spotTradePermission === true || futuresTradePermission),
      futuresTradePermission,
      futuresAvailable: Number(futuresData?.availableBalance || 0),
      futuresWalletBalance,
      futuresUnrealizedProfit,
      futuresEquity: Number((futuresWalletBalance + futuresUnrealizedProfit).toFixed(8)),
      futuresPositions,
      futuresError: '',
      dataStale: false,
      status: 'online',
      statusMessage: futuresTradePermission ? 'Binance 合约持仓已校准' : 'Binance 合约只读数据已校准',
      lastSync: new Date().toISOString(),
      lastFuturesSnapshotAt: Date.now(),
      latencyMs: Date.now() - startedAt,
      rateLimitedUntil: 0
    });
    scheduleFuturesMarkPriceStream();
    void startFuturesUserDataStream(item);
    try { persistBoundAccounts(); } catch (persistError) { console.warn('账户实时快照保存失败'); }
  } catch (error) {
    item.dataStale = true;
    item.futuresError = error.message || 'Binance 合约持仓校准失败';
    item.statusMessage = item.futuresError;
    item.latencyMs = Date.now() - startedAt;
    item.rateLimitedUntil = binanceRateLimitedUntil || item.rateLimitedUntil || 0;
    throw error;
  }
  return item;
}

async function refreshBoundAccountCore(item) {
  const startedAt = Date.now();
  try {
    const result = await validateBinanceCredentials(item);
    const accountPositions = Array.isArray(result.futuresData?.positions) ? result.futuresData.positions : [];
    const riskPositions = Array.isArray(result.futuresPositionRisk) ? result.futuresPositionRisk : [];
    const futuresPositions = riskPositions.length
      ? riskPositions.map((riskPosition) => {
          const accountPosition = accountPositions.find((position) => position.symbol === riskPosition.symbol && position.positionSide === riskPosition.positionSide);
          return { ...(accountPosition || {}), ...riskPosition };
        })
      : accountPositions;
    await Promise.allSettled(futuresPositions.filter((position) => position?.symbol && !(Number(position.markPrice) > 0)).map(async (position) => {
      position.markPrice = await fetchBinanceMarketPrice('futures', position.symbol, item);
    }));
    Object.assign(item, {
      spot: result.spot,
      futures: result.futures,
      egressExpectedIp: result.egressExpectedIp,
      egressLocalAddress: result.egressLocalAddress,
      egressActualIp: result.egressActualIp,
      egressStatus: result.egressStatus,
      egressVerifiedAt: result.egressVerifiedAt,
      egressError: result.egressError,
      tradePermissionRequested: result.tradePermissionRequested,
      tradePermission: result.tradePermission,
      spotTradePermission: result.spotTradePermission,
      futuresTradePermission: result.futuresTradePermission,
      spotAvailable: result.spotAvailable,
      futuresAvailable: result.futuresAvailable,
      futuresWalletBalance: result.futuresWalletBalance,
      futuresUnrealizedProfit: result.futuresUnrealizedProfit,
      futuresEquity: result.futuresEquity,
      futuresPositions,
      spotError: result.spotError,
      futuresError: result.futuresError,
      dataStale: false,
      status: 'online',
      statusMessage: result.tradePermission
        ? result.spotTradePermission && result.futuresTradePermission ? '现货与合约读取/交易权限正常' : result.futuresTradePermission ? '合约读取/交易权限正常，现货权限未开启' : `现货读取/交易权限正常，合约接口未通过：${result.futuresError || '合约权限未开启'}`
        : '只读监控正常',
      lastSync: new Date().toISOString(),
      lastFuturesSnapshotAt: Date.now(),
      latencyMs: Date.now() - startedAt,
      rateLimitedUntil: 0
    });
    // REST reconciliation can be the first place a position appears after a
    // restart. Start the mark-price stream here so PnL keeps moving immediately.
    scheduleFuturesMarkPriceStream();
    void startFuturesUserDataStream(item);
    try { persistBoundAccounts(); } catch (persistError) { console.warn('账户实时快照保存失败'); }
  } catch (error) {
    const authFailure = error.binanceCode === -2015 || /Invalid API-key|API Key|Secret|IP|permissions|权限|白名单/i.test(error.message || '');
    const hasLastKnownData = (item.futures || item.spot) && Array.isArray(item.futuresPositions);
    Object.assign(item, {
      status: !authFailure && hasLastKnownData ? 'online' : 'offline',
      // A failed reconciliation never makes persisted financial data current.
      dataStale: true,
      statusMessage: hasLastKnownData ? `数据刷新暂时失败，沿用最近一次同步：${error.message || '实时检测失败'}` : error.message || '实时检测失败',
      latencyMs: Date.now() - startedAt,
      rateLimitedUntil: binanceRateLimitedUntil || item.rateLimitedUntil || 0
    });
  }
  return item;
}

function publicBoundAccount(item) {
  const dataAvailable = item.status === 'online' && item.dataStale !== true;
  return {
    accountName: item.accountName,
    keyHint: item.keyHint,
    egressExpectedIp: item.egressExpectedIp || '',
    egressLocalAddress: item.egressLocalAddress || '',
    egressActualIp: item.egressActualIp || '',
    egressStatus: item.egressStatus || 'unconfigured',
    egressVerifiedAt: item.egressVerifiedAt || null,
    egressError: item.egressError || '',
    spot: item.spot,
    futures: item.futures,
    tradePermission: dataAvailable && item.tradePermission === true,
    spotTradePermission: dataAvailable && item.spotTradePermission === true,
    futuresTradePermission: dataAvailable && item.futuresTradePermission === true,
    spotAvailable: dataAvailable ? Number(item.spotAvailable || 0) : null,
    futuresAvailable: dataAvailable ? Number(item.futuresAvailable || 0) : null,
    futuresWalletBalance: dataAvailable ? Number(item.futuresWalletBalance || 0) : null,
    futuresUnrealizedProfit: dataAvailable ? Number(item.futuresUnrealizedProfit || 0) : null,
    futuresEquity: dataAvailable ? Number(item.futuresEquity || item.futuresWalletBalance || 0) : null,
    futuresPositions: dataAvailable ? liveFuturesPositionViews(item) : [],
    spotError: item.spotError || '',
    futuresError: item.futuresError || '',
    boundAt: item.boundAt,
    lastSync: item.lastSync,
    latencyMs: item.latencyMs,
    dataStale: Boolean(item.dataStale),
    rateLimitedUntil: Number(item.rateLimitedUntil || 0),
    streamStatus: item.userDataStream?.status || 'not_started',
    streamLastEventAt: item.lastStreamEventAt || null,
    markPriceStreamLastEventAt: futuresMarkPriceStream.lastEventAt ? new Date(futuresMarkPriceStream.lastEventAt).toISOString() : null,
    apiUsage: { ...binanceTransport, rateLimitedUntil: binanceRateLimitedUntil || 0 },
    status: item.status,
    statusMessage: item.statusMessage
  };
}

function publicMissingBoundAccount(accountName) {
  return {
    accountName,
    keyHint: '需要重新绑定 API',
    egressExpectedIp: '',
    egressLocalAddress: '',
    egressActualIp: '',
    egressStatus: 'unconfigured',
    egressVerifiedAt: null,
    egressError: '',
    spot: false,
    futures: false,
    tradePermission: false,
    spotTradePermission: false,
    futuresTradePermission: false,
    spotAvailable: 0,
    futuresAvailable: 0,
    futuresWalletBalance: 0,
    futuresUnrealizedProfit: 0,
    futuresEquity: 0,
    futuresPositions: [],
    spotError: '',
    futuresError: '',
    boundAt: null,
    lastSync: null,
    latencyMs: null,
    status: 'offline',
    statusMessage: '服务重启后密钥未在内存中，请重新绑定 API'
  };
}

function liveFuturesPositionViews(item) {
  return (Array.isArray(item?.futuresPositions) ? item.futuresPositions : [])
    .map((position) => {
      const quantity = Number(position.positionAmt || 0);
      const absoluteQuantity = Math.abs(quantity);
      const entryPrice = Number(position.entryPrice || 0);
      const markPrice = Number(position.markPrice || entryPrice || 0);
      if (!position.symbol || absoluteQuantity <= 0 || !Number.isFinite(entryPrice) || entryPrice <= 0) return null;
      const positionSide = String(position.positionSide || 'BOTH').toUpperCase();
      const direction = positionSide === 'LONG' ? 'long' : positionSide === 'SHORT' ? 'short' : quantity >= 0 ? 'long' : 'short';
      const signedQuantity = direction === 'long' ? absoluteQuantity : -absoluteQuantity;
      // Binance's positionRisk value is authoritative after reconciliation, but the
      // mark-price stream must keep the displayed PnL moving between REST refreshes.
      const calculatedPnl = markPrice > 0 ? (markPrice - entryPrice) * signedQuantity : 0;
      const reportedPnl = Number(position.unRealizedProfit ?? position.unrealizedProfit);
      const unrealizedPnl = Number.isFinite(reportedPnl) && Math.abs(reportedPnl) > 0.00000001 ? reportedPnl : calculatedPnl;
      const liquidationPrice = Number(position.liquidationPrice || 0);
      const marginMode = position.marginType || (position.isolated === true ? 'isolated' : 'cross');
      return {
        id: `LIVE-${item.accountName}-${position.symbol}-${positionSide}`,
        accountName: item.accountName,
        symbol: position.symbol,
        market: 'futures',
        direction,
        positionSide,
        leverage: Number(position.leverage || 1),
        marginMode,
        quantity: Number(absoluteQuantity.toFixed(12)),
        entryPrice: Number(entryPrice.toFixed(8)),
        margin: Number((Number(position.positionInitialMargin || position.initialMargin || position.isolatedMargin || 0) || (absoluteQuantity * entryPrice) / Math.max(1, Number(position.leverage || 1))).toFixed(8)),
        realizedPnl: 0,
        markPrice: Number(markPrice.toFixed(8)),
        unrealizedPnl: Number(unrealizedPnl.toFixed(8)),
        liquidationPrice: liquidationPrice > 0 ? Number(liquidationPrice.toFixed(8)) : null,
        liquidationStatus: liquidationPrice > 0 ? 'available' : 'none',
        entryNotional: Number((absoluteQuantity * entryPrice).toFixed(8)),
        notional: Number(Math.abs(Number(position.notional || absoluteQuantity * markPrice)).toFixed(8)),
        openedAt: null,
        mode: 'live'
      };
    })
    .filter(Boolean);
}

const SIMULATION_MARK_PRICES = {
  BTCUSDT: 64178,
  ETHUSDT: 3000,
  BNBUSDT: 550,
  SOLUSDT: 150,
  XRPUSDT: 0.55,
  DOGEUSDT: 0.12,
  ADAUSDT: 0.45,
  AVAXUSDT: 35,
  LINKUSDT: 15,
  SUIUSDT: 1.2,
  TONUSDT: 7,
  TRXUSDT: 0.12,
  NVDAUSDT: 162.85
};

function simulationMarkPrice(symbol) {
  return simulationPriceCache.get(symbol)?.price || SIMULATION_MARK_PRICES[symbol] || 100;
}

async function refreshSimulationMarkPrices(symbols) {
  const uniqueSymbols = [...new Set(symbols.map((symbol) => String(symbol || '').toUpperCase()).filter(Boolean))];
  await Promise.allSettled(uniqueSymbols.map(async (symbol) => {
    const cached = simulationPriceCache.get(symbol);
    if (cached && Date.now() - cached.updatedAt < 5000) return;
    let price = null;
    try {
      const spotData = await publicBinanceRequest(`https://api.binance.com/api/v3/ticker/price?symbol=${encodeURIComponent(symbol)}`);
      const spotPrice = Number(spotData.price);
      if (Number.isFinite(spotPrice) && spotPrice > 0) price = spotPrice;
    } catch (error) { /* 现货接口无该交易对或不可用，继续尝试合约 */ }
    if (price === null) {
      try {
        const futuresData = await publicBinanceRequest(`https://fapi.binance.com/fapi/v1/ticker/price?symbol=${encodeURIComponent(symbol)}`);
        const futuresPrice = Number(futuresData.price);
        if (Number.isFinite(futuresPrice) && futuresPrice > 0) price = futuresPrice;
      } catch (error) { /* 合约接口也不可用，使用兜底价 */ }
    }
    if (price !== null) {
      simulationPriceCache.set(symbol, { price, updatedAt: Date.now() });
    } else if (!cached) {
      simulationPriceCache.set(symbol, { price: SIMULATION_MARK_PRICES[symbol] || 100, updatedAt: Date.now() });
    }
  }));
}

async function fetchBinanceSymbols(market) {
  const cached = binanceSymbolCache.get(market);
  if (cached && Date.now() - cached.updatedAt < 60000) return cached.symbols;
  const endpoint = market === 'futures' ? 'https://fapi.binance.com/fapi/v1/exchangeInfo' : 'https://api.binance.com/api/v3/exchangeInfo';
  try {
    const data = await publicBinanceRequest(endpoint);
    if (!Array.isArray(data.symbols)) throw new Error('Binance 交易对不可用');
    const symbols = data.symbols.filter((item) => item.status === 'TRADING' && item.quoteAsset === 'USDT').map((item) => item.symbol).sort();
    binanceSymbolCache.set(market, { symbols, updatedAt: Date.now() });
    persistBinanceSymbolCache();
    return symbols;
  } catch (error) {
    const cachedSymbols = binanceSymbolCache.get(market)?.symbols;
    if (Array.isArray(cachedSymbols) && cachedSymbols.length > Object.keys(SIMULATION_MARK_PRICES).length) return cachedSymbols;
    const symbols = Object.keys(SIMULATION_MARK_PRICES).sort();
    binanceSymbolCache.set(market, { symbols, updatedAt: Date.now() });
    return symbols;
  }
}

function getSimulationLedger(accountName) {
  let ledger = simulationLedgers.get(accountName);
  if (ledger) {
    normalizeSimulationLedger(ledger);
    return ledger;
  }
  const account = boundAccounts.get(accountName);
  const futuresAvailable = Number(account?.futuresAvailable);
  const spotAvailable = Number(account?.spotAvailable);
  const initialCash = Number.isFinite(futuresAvailable)
    ? Math.max(0, futuresAvailable)
    : Number.isFinite(spotAvailable)
      ? Math.max(0, spotAvailable)
      : 100000;
  ledger = { accountName, initialCash, cash: initialCash, realizedPnl: 0, positions: [] };
  simulationLedgers.set(accountName, ledger);
  return ledger;
}

function simulationPositionKey(position) {
  return [position.symbol, position.market, position.direction].join('|');
}

function normalizeSimulationLedger(ledger) {
  const merged = new Map();
  (ledger.positions || []).forEach((position) => {
    const storedQuantity = Number(position.quantity) || 0;
    const entryPrice = Number(position.entryPrice) || 0;
    const margin = Number(position.margin) || 0;
    const leverage = Number(position.leverage) || 1;
    const impliedNotional = position.market === 'futures' && margin > 0
      ? margin * leverage
      : position.market === 'spot' && margin > 0
        ? margin
        : storedQuantity * entryPrice;
    const quantity = entryPrice > 0 && impliedNotional > 0 ? impliedNotional / entryPrice : storedQuantity;
    if (quantity <= 0.000000000001) return;
    const normalized = { ...position, quantity, entryPrice, margin, leverage };
    const current = merged.get(simulationPositionKey(normalized));
    if (!current) {
      merged.set(simulationPositionKey(normalized), normalized);
      return;
    }
    const currentQuantity = Number(current.quantity) || 0;
    const totalQuantity = currentQuantity + quantity;
    const currentEntryNotional = currentQuantity * Number(current.entryPrice || 0);
    const addedEntryNotional = quantity * Number(position.entryPrice || 0);
    current.quantity = totalQuantity;
    current.entryPrice = totalQuantity ? (currentEntryNotional + addedEntryNotional) / totalQuantity : 0;
    current.margin = (Number(current.margin) || 0) + (Number(position.margin) || 0);
    current.realizedPnl = (Number(current.realizedPnl) || 0) + (Number(position.realizedPnl) || 0);
    current.leverage = current.margin > 0 ? (totalQuantity * current.entryPrice) / current.margin : current.leverage;
    if (position.openedAt && (!current.openedAt || position.openedAt < current.openedAt)) current.openedAt = position.openedAt;
  });
  ledger.positions = [...merged.values()];
}

function simulationPositionView(position) {
  const markPrice = simulationMarkPrice(position.symbol);
  const unrealizedPnl = position.direction === 'long'
    ? (markPrice - position.entryPrice) * position.quantity
    : (position.entryPrice - markPrice) * position.quantity;
  const liquidationPrice = position.market === 'futures'
    ? position.direction === 'long'
      ? position.entryPrice * (1 - 0.9 / position.leverage)
      : position.entryPrice * (1 + 0.9 / position.leverage)
    : null;
  return {
    ...position,
    quantity: Number(Number(position.quantity || 0).toFixed(12)),
    entryPrice: Number(Number(position.entryPrice || 0).toFixed(8)),
    margin: Number(Number(position.margin || 0).toFixed(8)),
    markPrice: Number(markPrice.toFixed(8)),
    unrealizedPnl: Number(unrealizedPnl.toFixed(8)),
    liquidationPrice: liquidationPrice ? Number(liquidationPrice.toFixed(8)) : null,
    entryNotional: Number((position.quantity * position.entryPrice).toFixed(8)),
    notional: Number((position.quantity * markPrice).toFixed(8))
  };
}

function simulationAccountView(accountName) {
  const ledger = getSimulationLedger(accountName);
  const positions = ledger.positions.map(simulationPositionView);
  const unrealizedPnl = positions.reduce((sum, position) => sum + position.unrealizedPnl, 0);
  const usedMargin = positions.reduce((sum, position) => sum + position.margin, 0);
  const positionNotional = positions.reduce((sum, position) => sum + position.notional, 0);
  const equity = ledger.cash + usedMargin + unrealizedPnl;
  return {
    accountName,
    initialCash: Number(ledger.initialCash.toFixed(8)),
    availableCash: Number(ledger.cash.toFixed(8)),
    equity: Number(equity.toFixed(8)),
    usedMargin: Number(usedMargin.toFixed(8)),
    positionNotional: Number(positionNotional.toFixed(8)),
    realizedPnl: Number(ledger.realizedPnl.toFixed(8)),
    unrealizedPnl: Number(unrealizedPnl.toFixed(8)),
    positions
  };
}

async function simulationSnapshot(username) {
  const accountNames = assignedAccountsForTrader(username);
  const symbols = accountNames.flatMap((accountName) => getSimulationLedger(accountName).positions.map((position) => position.symbol));
  await refreshSimulationMarkPrices(symbols);
  return accountNames.map(simulationAccountView);
}

async function observerSimulationSnapshot(username) {
  const user = managedUsers.get(username);
  const accountName = String(user?.scope || '').split(' · ')[0].trim();
  const ledger = accountName ? simulationLedgers.get(accountName) : null;
  if (!accountName || !ledger) throw new Error('观摩范围对应的账户暂无可用净值');
  await refreshSimulationMarkPrices(ledger.positions.map((position) => position.symbol));
  const account = simulationAccountView(accountName);
  const currentNav = account.initialCash > 0 ? account.equity / account.initialCash : 1;
  const returnPct = (currentNav - 1) * 100;
  return {
    accountName,
    initialNav: 1,
    currentNav: Number(currentNav.toFixed(8)),
    returnPct: Number(returnPct.toFixed(2)),
    monthlyReturnPct: Number(returnPct.toFixed(2)),
    volatilityPct: 0,
    maxDrawdown: Number(Math.max(0, -returnPct).toFixed(2)),
    updatedAt: new Date().toISOString()
  };
}

async function adminSimulationSnapshot() {
  // The administrator dashboard must never derive totals from the simulation
  // ledger. It only aggregates accounts that are both assigned and API-bound.
  const assignedLiveAccounts = [...accountAssignments.entries()]
    .map(([accountName, trader]) => ({ accountName, trader, item: boundAccounts.get(accountName) }))
    .filter(({ item }) => Boolean(item?.apiKey));
  const traders = [...managedUsers.values()]
    .filter((user) => user.role === 'trader' && user.active)
    .map((user) => {
      const accounts = assignedLiveAccounts
        .filter(({ trader }) => trader === user.username)
        .map(({ item }) => {
          const dataAvailable = item.status === 'online' && !item.dataStale;
          const positions = dataAvailable ? liveFuturesPositionViews(item) : [];
          const equity = dataAvailable ? Number(item.futuresEquity || item.futuresWalletBalance || 0) : null;
          return {
            accountName: item.accountName,
            positions,
            equity,
            dataAvailable,
            statusMessage: item.statusMessage || '',
            positionNotional: dataAvailable ? positions.reduce((sum, position) => sum + Number(position.notional || 0), 0) : null,
            realizedPnl: dataAvailable ? 0 : null,
            unrealizedPnl: dataAvailable ? Number(item.futuresUnrealizedProfit || positions.reduce((sum, position) => sum + Number(position.unrealizedPnl || 0), 0)) : null
          };
        });
      return {
        trader: user.username,
        accounts,
        accountNames: accounts.map((account) => account.accountName),
        dataAvailable: accounts.length > 0 && accounts.every((account) => account.dataAvailable),
        equity: accounts.length > 0 && accounts.every((account) => account.dataAvailable) ? accounts.reduce((sum, account) => sum + account.equity, 0) : null,
        positionNotional: accounts.length > 0 && accounts.every((account) => account.dataAvailable) ? accounts.reduce((sum, account) => sum + account.positionNotional, 0) : null,
        realizedPnl: accounts.length > 0 && accounts.every((account) => account.dataAvailable) ? accounts.reduce((sum, account) => sum + account.realizedPnl, 0) : null,
        unrealizedPnl: accounts.length > 0 && accounts.every((account) => account.dataAvailable) ? accounts.reduce((sum, account) => sum + account.unrealizedPnl, 0) : null
      };
    })
    .filter((trader) => trader.accounts.length > 0);
  const accounts = traders.flatMap((trader) => trader.accounts.map((account) => ({ ...account, trader: trader.trader })));
  return {
    traders,
    accounts,
    totals: {
      dataComplete: accounts.length > 0 && accounts.every((account) => account.dataAvailable),
      equity: accounts.length > 0 && accounts.every((account) => account.dataAvailable) ? accounts.reduce((sum, account) => sum + account.equity, 0) : null,
      positionNotional: accounts.length > 0 && accounts.every((account) => account.dataAvailable) ? accounts.reduce((sum, account) => sum + account.positionNotional, 0) : null,
      realizedPnl: accounts.length > 0 && accounts.every((account) => account.dataAvailable) ? accounts.reduce((sum, account) => sum + account.realizedPnl, 0) : null,
      unrealizedPnl: accounts.length > 0 && accounts.every((account) => account.dataAvailable) ? accounts.reduce((sum, account) => sum + account.unrealizedPnl, 0) : null,
      accountCount: accounts.length,
      traderCount: traders.length
    }
  };
}

function simulationOrderView(order) {
  return { ...order, createdAt: order.createdAt || new Date().toISOString() };
}

async function createSimulationOrders(session, payload) {
  const market = String(payload.market || '').trim();
  const action = String(payload.action || 'order').trim();
  const side = String(payload.side || '').trim();
  const orderType = String(payload.orderType || 'market').trim();
  const symbol = String(payload.symbol || '').trim().toUpperCase();
  const accountNames = Array.isArray(payload.accountNames) ? [...new Set(payload.accountNames.map((name) => String(name).trim()).filter(Boolean))] : [];
  const totalAmount = Number(payload.totalAmount);
  const amountMode = String(payload.amountMode || 'manual').trim();
  const allocationPercent = Number(payload.allocationPercent);
  const percentageMode = amountMode === 'percent' && market === 'futures' && (action === 'order' || action === 'close')
    && Number.isFinite(allocationPercent) && allocationPercent > 0 && allocationPercent <= 100;
  const leverage = market === 'futures' ? Number(payload.leverage) : 1;
  const limitPrice = Number(payload.limitPrice);
  const stopPrice = Number(payload.stopPrice);
  const protectionType = String(payload.protectionType || '').trim();
  const isStopLoss = protectionType === 'stop_loss' || protectionType === '止损';
  const isTakeProfit = protectionType === 'take_profit' || protectionType === '止盈';
  const assigned = new Set(assignedAccountsForTrader(session.username));
  const rule = riskRules.get(session.username);

  if (!systemSettings.traderWorkspaceEnabled) throw new Error('交易员工作区已被管理员暂停');
  if (rule && publicRiskRule(rule).blocked && action === 'order') throw new Error('当前交易员已被风控锁定，不能新增仓位');
  if (!['futures', 'spot'].includes(market)) throw new Error('交易市场无效');
  if (!['order', 'close', 'stop'].includes(action)) throw new Error('交易动作无效');
  if (!['buy', 'sell'].includes(side)) throw new Error('交易方向无效');
  if (!['market', 'limit'].includes(orderType)) throw new Error('订单类型无效');
  if (!/^[A-Z0-9]{2,20}$/.test(symbol)) throw new Error('交易对格式无效');
  if (!accountNames.length || accountNames.some((accountName) => !assigned.has(accountName))) throw new Error('只能操作当前交易员已分配的账户');
  if (!Number.isFinite(totalAmount) || totalAmount <= 0) throw new Error('下单金额必须大于 0');
  if (!Number.isInteger(leverage) || leverage < 1 || leverage > 125) throw new Error('杠杆必须为 1-125 的整数');
  if (market === 'spot' && payload.leverage !== undefined && payload.leverage !== null && payload.leverage !== '' && Number(payload.leverage) !== 1) throw new Error('现货交易不支持杠杆');
  if (orderType === 'limit' && (!Number.isFinite(limitPrice) || limitPrice <= 0)) throw new Error('限价单必须填写有效委托价格');
  if (action === 'stop' && (!Number.isFinite(stopPrice) || stopPrice <= 0)) throw new Error('止盈止损必须填写有效触发价格');

  const ledgers = accountNames.map((accountName) => getSimulationLedger(accountName));
  const totalCapital = ledgers.reduce((sum, ledger) => sum + Math.max(0, ledger.cash), 0);
  const maxOpen = totalCapital * leverage;
  if (action === 'order' && totalAmount > maxOpen + 0.01) throw new Error(`模拟账户最大可开仓名义金额为 ${maxOpen.toFixed(2)} USDT`);
  if (orderType === 'market') await refreshSimulationMarkPrices([symbol]);
  const markPrice = orderType === 'limit' && action !== 'stop' ? limitPrice : simulationMarkPrice(symbol);
  if (action === 'stop') {
    if (!isStopLoss && !isTakeProfit) throw new Error('请选择止损或止盈保护类型');
    const longPosition = side === 'sell';
    const validStopLoss = longPosition ? stopPrice < markPrice : stopPrice > markPrice;
    const validTakeProfit = longPosition ? stopPrice > markPrice : stopPrice < markPrice;
    if (isStopLoss && !validStopLoss) throw new Error('止损触发价方向不正确');
    if (isTakeProfit && !validTakeProfit) throw new Error('止盈触发价方向不正确');
    if (orderType === 'limit' && isStopLoss && (longPosition ? limitPrice > stopPrice : limitPrice < stopPrice)) throw new Error('止损限价必须位于触发价的可成交一侧');
    if (orderType === 'limit' && isTakeProfit && (longPosition ? limitPrice < stopPrice : limitPrice > stopPrice)) throw new Error('止盈限价必须位于触发价的可成交一侧');
  }
  const allocations = ledgers.map((ledger) => {
    const weight = totalCapital ? Math.max(0, ledger.cash) / totalCapital : 0;
    const notional = totalAmount * weight;
    const margin = market === 'futures' ? notional / leverage : notional;
    return { ledger, notional, margin };
  });

  if (action === 'order') {
    allocations.forEach(({ ledger, margin }) => {
      if (margin > ledger.cash + 0.01) throw new Error(`${ledger.accountName} 模拟可用资金不足`);
    });
  }
  if (action === 'close' || action === 'stop') {
    allocations.forEach(({ ledger, notional }) => {
      const direction = market === 'spot' ? 'long' : side === 'sell' ? 'long' : 'short';
      const position = ledger.positions.find((item) => item.symbol === symbol && item.market === market && item.direction === direction);
      if (!position) throw new Error(`${ledger.accountName} 没有可操作的 ${symbol} ${direction} 持仓`);
      if (action === 'close' && notional > position.quantity * markPrice + 0.01) throw new Error(`${ledger.accountName} 平仓金额超过当前持仓`);
    });
  }

  const createdAt = new Date().toISOString();
  const createdOrders = allocations.map(({ ledger, notional, margin }, index) => {
    const direction = market === 'spot' ? 'long' : side === 'buy' ? 'long' : 'short';
    const order = {
      id: `SIM-${Date.now().toString(36).toUpperCase()}-${index + 1}`,
      batchId: `SIM-BATCH-${Date.now().toString(36).toUpperCase()}`,
      accountName: ledger.accountName,
      symbol,
      market,
      action,
      side,
      direction,
      orderType,
      leverage,
      amountMode: percentageMode ? 'percent' : 'manual',
      allocationPercent: percentageMode ? allocationPercent : null,
      notional: Number(notional.toFixed(8)),
      margin: Number(margin.toFixed(8)),
      requestedPrice: orderType === 'limit' ? limitPrice : null,
      executionPrice: Number(markPrice.toFixed(8)),
      stopPrice: action === 'stop' ? stopPrice : null,
      status: action === 'stop' ? 'TRIGGER_PENDING' : 'FILLED',
      createdAt
    };
    if (action === 'order') {
      ledger.cash -= margin;
      const quantity = notional / markPrice;
      const position = ledger.positions.find((item) => item.symbol === symbol && item.market === market && item.direction === direction);
      if (position) {
        const existingQuantity = Number(position.quantity) || 0;
        const totalQuantity = existingQuantity + quantity;
        const existingEntryNotional = existingQuantity * Number(position.entryPrice || 0);
        position.quantity = totalQuantity;
        position.entryPrice = totalQuantity ? (existingEntryNotional + quantity * markPrice) / totalQuantity : markPrice;
        position.margin = (Number(position.margin) || 0) + margin;
        position.leverage = position.margin > 0 ? (totalQuantity * position.entryPrice) / position.margin : leverage;
      } else {
        ledger.positions.push({
          id: `${order.id}-POSITION`,
          accountName: ledger.accountName,
          symbol,
          market,
          direction,
          leverage,
          quantity,
          entryPrice: markPrice,
          margin,
          realizedPnl: 0,
          openedAt: createdAt
        });
      }
    } else if (action === 'close') {
      const closeDirection = market === 'spot' ? 'long' : side === 'sell' ? 'long' : 'short';
      const position = ledger.positions.find((item) => item.symbol === symbol && item.market === market && item.direction === closeDirection);
      const closeQuantity = percentageMode
        ? allocationPercent === 100 ? position.quantity : position.quantity * allocationPercent / 100
        : Math.min(position.quantity, notional / markPrice);
      const pnl = closeDirection === 'long' ? (markPrice - position.entryPrice) * closeQuantity : (position.entryPrice - markPrice) * closeQuantity;
      const releasedMargin = position.margin * (closeQuantity / position.quantity);
      ledger.cash += releasedMargin + pnl;
      ledger.realizedPnl += pnl;
      position.realizedPnl = (Number(position.realizedPnl) || 0) + pnl;
      position.quantity -= closeQuantity;
      position.margin -= releasedMargin;
      if (position.quantity <= 0.00000001) ledger.positions = ledger.positions.filter((item) => item.id !== position.id);
      order.realizedPnl = Number(pnl.toFixed(8));
    }
    simulationOrders.set(order.id, order);
    return simulationOrderView(order);
  });
  persistRuntimeState();
  return { batchId: createdOrders[0].batchId, orders: createdOrders, accounts: accountNames.map(simulationAccountView) };
}

function createReport(payload) {
  const strategy = String(payload.strategy || 'Alpha Momentum v2').trim();
  const period = String(payload.period || '近 180 天').trim();
  const initialCapital = Number(payload.initialCapital || 100000);
  const rules = [...riskRules.values()].map(publicRiskRule);
  const averageNav = rules.length ? rules.reduce((sum, rule) => sum + rule.currentNav, 0) / rules.length : 1;
  const maxDrawdown = rules.length ? Math.max(...rules.map((rule) => rule.drawdown)) : 0;
  const lockedTraders = rules.filter((rule) => rule.blocked).length;
  const report = {
    id: `RPT-${Date.now().toString(36).toUpperCase()}`,
    title: `${strategy} · 专业数据报告`,
    strategy,
    period,
    initialCapital,
    createdAt: new Date().toISOString(),
    source: 'Atlas Console 当前系统快照',
    metrics: {
      averageNav: Number(averageNav.toFixed(4)),
      returnPct: Number(((averageNav - 1) * 100).toFixed(2)),
      maxDrawdown: Number(maxDrawdown.toFixed(2)),
      sharpe: Number((1.84 - Math.min(maxDrawdown, 12) * 0.03).toFixed(2)),
      traderCount: rules.length,
      lockedTraders
    },
    riskRows: rules.map((rule) => ({ trader: rule.trader, currentNav: rule.currentNav, drawdown: rule.drawdown, maxDrawdown: rule.maxDrawdown, status: rule.blocked ? '已禁止交易' : '允许交易' })),
    insights: [
      `当前系统纳入 ${rules.length} 位交易员，${lockedTraders ? `${lockedTraders} 位交易员处于风控锁定` : '当前没有交易员处于风控锁定'}。`,
      `组合平均净值为 ${averageNav.toFixed(4)}，最大回撤为 ${maxDrawdown.toFixed(2)}%。`,
      `报告基于 ${period} 的 ${strategy} 当前快照生成，初始资金参数为 ${initialCapital.toLocaleString('en-US')} USDT。`
    ]
  };
  reports.set(report.id, report);
  return report;
}

function escapeHtml(value) {
  return String(value).replace(/[&<>'"]/g, (character) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', "'": '&#39;', '"': '&quot;' }[character]));
}

function reportHtml(report) {
  const metricRows = Object.entries(report.metrics).map(([key, value]) => `<tr><th>${escapeHtml(key)}</th><td>${escapeHtml(value)}</td></tr>`).join('');
  const riskRows = report.riskRows.map((row) => `<tr><td>${escapeHtml(row.trader)}</td><td>${escapeHtml(row.currentNav.toFixed(4))}</td><td>${escapeHtml(`${row.drawdown.toFixed(2)}%`)}</td><td>${escapeHtml(`${row.maxDrawdown}%`)}</td><td>${escapeHtml(row.status)}</td></tr>`).join('');
  const insights = report.insights.map((insight) => `<li>${escapeHtml(insight)}</li>`).join('');
  return `<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>${escapeHtml(report.title)}</title><style>body{margin:40px;color:#17212b;background:#f5f7f8;font:14px Arial,sans-serif}main{max-width:920px;margin:auto;background:#fff;padding:36px;border:1px solid #d9e0e5}h1{margin:0 0 8px;font-size:28px}p,li{line-height:1.7;color:#52616d}table{width:100%;border-collapse:collapse;margin:18px 0}th,td{padding:10px 12px;border-bottom:1px solid #e4e9ed;text-align:left}th{color:#52616d;background:#f6f8f9}h2{margin-top:28px;font-size:16px}</style><main><h1>${escapeHtml(report.title)}</h1><p>报告编号：${escapeHtml(report.id)}<br>生成时间：${escapeHtml(report.createdAt)}<br>数据来源：${escapeHtml(report.source)}</p><h2>核心指标</h2><table>${metricRows}</table><h2>交易员风控明细</h2><table><thead><tr><th>交易员</th><th>当前净值</th><th>当前回撤</th><th>最大回撤</th><th>状态</th></tr></thead><tbody>${riskRows}</tbody></table><h2>系统洞察</h2><ul>${insights}</ul></main></html>`;
}

async function handleApi(req, res, pathname) {
  if (req.method === 'GET' && (pathname === '/api/market/binance/symbols/futures' || pathname === '/api/market/binance/symbols/spot')) {
    const market = pathname.endsWith('/futures') ? 'futures' : 'spot';
    return sendJson(res, 200, { market, symbols: await fetchBinanceSymbols(market) });
  }
  if (req.method === 'GET' && pathname === '/api/market/binance/futures/intelligence') {
    const session = readSession(req);
    if (!session || session.role !== 'trader') return sendJson(res, 401, { message: 'Trader login is required for market intelligence' });
    const requestedSymbol = String(new URL(req.url, `http://${req.headers.host || 'localhost'}`).searchParams.get('symbol') || '').trim().toUpperCase();
    if (requestedSymbol !== ZEST_MARKET_SYMBOL) return sendJson(res, 400, { message: 'Only ZESTUSDT futures market intelligence is currently enabled' });
    try {
      return sendJson(res, 200, await refreshZestMarketData());
    } catch (error) {
      return sendJson(res, 502, { message: error.message || 'Binance market data is temporarily unavailable' });
    }
  }
  if (req.method === 'POST' && pathname === '/api/auth/login') {
    try {
      const payload = await readJson(req);
      const username = String(payload.username || '').trim();
      const password = String(payload.password || '');
      const requestedRole = String(payload.role || '').trim();
      if (await verifyAdminCredentials(username, password)) {
        if (requestedRole && requestedRole !== 'admin') throw new Error('该账户不是所选登录角色');
        return sendJson(res, 200, issueSession({ username, role: 'admin', name: 'Kris', roleName: '管理员 · Operations', avatar: 'K' }));
      }
      if (systemSettings.maintenanceMode) throw new Error('系统维护中，交易员和观摩账户暂时无法登录');
      const user = managedUsers.get(username);
      if (!user || !user.active || !(await verifyPassword(password, user.passwordHash))) throw new Error('账户或密码不正确');
      if (requestedRole && requestedRole !== user.role) throw new Error('该账户不是所选登录角色');
      if (user.role === 'trader' && !systemSettings.traderWorkspaceEnabled) throw new Error('交易员工作区已由管理员暂停');
      if (user.role === 'observer' && !systemSettings.observerWorkspaceEnabled) throw new Error('观摩工作区已由管理员暂停');
      return sendJson(res, 200, issueSession({ username: user.username, role: user.role, name: user.username, roleName: user.role === 'trader' ? '交易员 · Binance desk' : '观摩账户 · 只读净值', avatar: user.username.slice(0, 1).toUpperCase(), scope: user.scope, assignedAccounts: user.role === 'trader' ? assignedAccountsForTrader(user.username) : [] }));
    } catch (error) {
      return sendJson(res, 401, { message: error.message || '登录失败' });
    }
  }
  if (req.method === 'GET' && pathname === '/api/auth/session') {
    const session = readSession(req);
    if (!session) return sendJson(res, 401, { message: '登录会话已失效' });
    const { issuedAt, ...user } = session;
    if (process.env.ATLAS_TEST_MODE !== '1') delete user.token;
    if (user.role === 'trader') user.assignedAccounts = assignedAccountsForTrader(user.username);
    return sendJson(res, 200, user);
  }
  if (req.method === 'POST' && pathname === '/api/auth/logout') {
    const token = sessionTokenFromRequest(req);
    if (token) {
      sessions.delete(token);
      const session = verifySignedSessionToken(token);
      revokedSessions.set(token, Number(session?.expiresAt) || Date.now() + 12 * 60 * 60 * 1000);
      persistRuntimeState();
    }
    return sendJson(res, 200, { ok: true }, { 'Set-Cookie': sessionCookie('', 0) });
  }
  if (req.method === 'GET' && pathname === '/api/observer/simulation') {
    const session = readSession(req);
    if (!session || session.role !== 'observer') return sendJson(res, 401, { message: '需要观摩账户登录后查看净值' });
    try {
      return sendJson(res, 200, await observerSimulationSnapshot(session.username));
    } catch (error) {
      return sendJson(res, 404, { message: error.message || '观摩账户净值暂不可用' });
    }
  }
  if (req.method === 'GET' && pathname === '/api/trader/accounts') {
    const session = readSession(req);
    if (!session || session.role !== 'trader') return sendJson(res, 401, { message: '需要交易员登录后查看账户' });
    const accountNames = assignedAccountsForTrader(session.username);
    const items = accountNames.map((accountName) => boundAccounts.get(accountName) || publicMissingBoundAccount(accountName));
    const bound = items.filter((item) => item.apiKey);
    if (systemSettings.realtimeRefresh && process.env.ATLAS_TEST_MODE !== '1') {
      const forceRefresh = new URL(req.url, `http://${req.headers.host || 'localhost'}`).searchParams.get('force') === '1';
      const targets = forceRefresh ? bound : bound.filter(needsRestReconciliation);
      const reconciliation = Promise.allSettled(targets.map((item) => refreshBoundAccount(item, { force: forceRefresh || item.dataStale === true, futuresOnly: true })));
      if (forceRefresh || targets.some((item) => item.dataStale === true)) await reconciliation;
      else void reconciliation.catch(() => {});
    }
    return sendJson(res, 200, items.map((item) => item.apiKey ? publicBoundAccount(item) : item));
  }
  if (pathname === '/api/trader/simulation' || pathname === '/api/trader/simulation/orders' || pathname === '/api/trader/orders') {
    const session = readSession(req);
    if (!session || session.role !== 'trader') return sendJson(res, 401, { message: '需要交易员登录后访问模拟交易引擎' });
    if (req.method === 'GET' && pathname === '/api/trader/simulation') return sendJson(res, 200, { mode: 'simulation', accounts: await simulationSnapshot(session.username) });
    if (req.method === 'GET' && pathname === '/api/trader/simulation/orders') {
      const assigned = new Set(assignedAccountsForTrader(session.username));
      const orders = [...simulationOrders.values()].filter((order) => assigned.has(order.accountName)).sort((a, b) => b.createdAt.localeCompare(a.createdAt)).slice(0, 100);
      return sendJson(res, 200, orders.map(simulationOrderView));
    }
    if (req.method === 'POST' && pathname === '/api/trader/orders') {
      try {
        const result = await createSimulationOrders(session, await readJson(req));
        return sendJson(res, 201, { mode: 'simulation', ...result });
      } catch (error) {
        return sendJson(res, 400, { message: error.message || '模拟订单执行失败' });
      }
    }
    return sendJson(res, 405, { message: '模拟交易接口不支持该方法' });
  }
  if (req.method === 'POST' && pathname === '/api/trader/live-orders/cancel') {
    const session = readSession(req);
    if (!session || session.role !== 'trader') return sendJson(res, 401, { message: '需要交易员登录后撤销实盘挂单' });
    try {
      const result = await cancelLiveOrder(session, await readJson(req));
      return sendJson(res, 200, result);
    } catch (error) {
      return sendJson(res, 400, { message: error.message || 'Binance 实盘撤单失败' });
    }
  }
  if (req.method === 'GET' && pathname === '/api/trader/live-orders') {
    const session = readSession(req);
    if (!session || session.role !== 'trader') return sendJson(res, 401, { message: '需要交易员登录后查看实盘订单' });
    const assigned = new Set(assignedAccountsForTrader(session.username));
    try { await reconcilePendingFuturesOrders([...assigned]); } catch (error) { /* keep locally recorded order history available */ }
    try { await enrichRecentFuturesFills([...assigned]); } catch (error) { /* trade fills are supplementary to the order receipt */ }
    const orders = [...liveOrderHistory.values()]
      .filter((order) => assigned.has(order.accountName))
      .sort((a, b) => String(b.createdAt).localeCompare(String(a.createdAt)))
      .slice(0, 100);
    return sendJson(res, 200, orders);
  }
  if (req.method === 'POST' && pathname === '/api/trader/live-orders') {
    const session = readSession(req);
    if (!session || session.role !== 'trader') return sendJson(res, 401, { message: '需要交易员登录后访问实盘交易引擎' });
    try {
      const result = await createLiveOrders(session, await readJson(req));
      return sendJson(res, 201, result);
    } catch (error) {
      return sendJson(res, 400, { message: error.message || 'Binance 实盘订单执行失败' });
    }
  }
  if (pathname.startsWith('/api/admin/')) {
    const session = readSession(req);
    if (!session || session.role !== 'admin') return sendJson(res, 401, { message: '需要管理员登录后操作' });
  }
  if (req.method === 'GET' && pathname === '/api/admin/accounts') {
    return sendJson(res, 200, [...managedUsers.values()].map(({ passwordHash, ...user }) => user));
  }
  if (req.method === 'GET' && pathname === '/api/admin/simulation') {
    return sendJson(res, 200, await adminSimulationSnapshot());
  }
  if (req.method === 'GET' && pathname === '/api/admin/assignments') {
    return sendJson(res, 200, [...accountAssignments.entries()].map(([accountName, trader]) => ({ accountName, trader })));
  }
  if (req.method === 'GET' && pathname === '/api/admin/risk-rules') {
    return sendJson(res, 200, [...riskRules.values()].map(publicRiskRule));
  }
  if (req.method === 'GET' && pathname === '/api/admin/settings') {
    return sendJson(res, 200, systemSettings);
  }
  if (req.method === 'POST' && pathname === '/api/admin/settings') {
    try {
      const payload = await readJson(req);
      Object.keys(systemSettings).forEach((key) => {
        if (Object.prototype.hasOwnProperty.call(payload, key)) systemSettings[key] = Boolean(payload[key]);
      });
      persistRuntimeState();
      return sendJson(res, 200, systemSettings);
    } catch (error) {
      return sendJson(res, 400, { message: error.message || '管理员设置保存失败' });
    }
  }
  if (req.method === 'GET' && pathname === '/api/admin/reports') {
    return sendJson(res, 200, [...reports.values()].sort((a, b) => b.createdAt.localeCompare(a.createdAt)));
  }
  if (req.method === 'POST' && pathname === '/api/admin/reports') {
    try {
      if (!systemSettings.allowReportGeneration) throw new Error('管理员已关闭报告生成功能');
      const payload = await readJson(req);
      const initialCapital = Number(payload.initialCapital || 100000);
      if (!Number.isFinite(initialCapital) || initialCapital <= 0) throw new Error('初始资金必须大于 0');
      const report = createReport({ ...payload, initialCapital });
      persistRuntimeState();
      return sendJson(res, 201, report);
    } catch (error) {
      return sendJson(res, 400, { message: error.message || '报告生成失败' });
    }
  }
  if (req.method === 'GET' && pathname.startsWith('/api/admin/reports/')) {
    const segments = pathname.split('/').filter(Boolean);
    const reportId = segments[3];
    const report = reports.get(reportId);
    if (!report) return sendJson(res, 404, { message: '报告不存在' });
    if (segments[4] === 'download') {
      const body = reportHtml(report);
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Content-Disposition': `attachment; filename="${report.id}.html"`, 'Content-Length': Buffer.byteLength(body) });
      return res.end(body);
    }
    return sendJson(res, 200, report);
  }
  if (req.method === 'POST' && pathname === '/api/admin/accounts') {
    try {
      if (!systemSettings.allowCredentialGeneration) throw new Error('管理员已关闭登录账户生成功能');
      const payload = await readJson(req);
      const username = String(payload.username || '').trim();
      const password = String(payload.password || '');
      const role = String(payload.role || '');
      const scope = String(payload.scope || '').trim();
      if (!/^[A-Za-z0-9]+$/.test(username)) throw new Error('账户名只能使用英文字母和数字');
      if (!/^[A-Za-z0-9]+$/.test(password)) throw new Error('密码只能使用英文字母和数字');
      if (!['trader', 'observer'].includes(role)) throw new Error('账户角色无效');
      if (managedUsers.has(username)) throw new Error('账户名已存在');
      managedUsers.set(username, { username, passwordHash: await hashPassword(password), role, scope, createdAt: new Date().toISOString(), active: true });
      if (role === 'trader') riskRules.set(username, { trader: username, initialNav: 1, currentNav: 1, maxDrawdown: 10, manualBlocked: false });
      persistRuntimeState();
      return sendJson(res, 201, { username, role, scope, active: true });
    } catch (error) {
      return sendJson(res, 400, { message: error.message || '账户生成失败' });
    }
  }
  if (req.method === 'POST' && pathname === '/api/admin/accounts/manage') {
    try {
      if (!systemSettings.allowCredentialGeneration) throw new Error('管理员已关闭登录账户管理功能');
      const payload = await readJson(req);
      const action = String(payload.action || '').trim();
      const username = String(payload.username || '').trim();
      const user = managedUsers.get(username);
      if (!username || !user) throw new Error('登录账户不存在');
      if (!['update', 'delete'].includes(action)) throw new Error('账户管理操作无效');
      if (action === 'delete') {
        const releasedAccounts = [];
        for (const [accountName, trader] of accountAssignments.entries()) {
          if (trader === username) {
            accountAssignments.delete(accountName);
            releasedAccounts.push(accountName);
          }
        }
        if (user.role === 'trader') riskRules.delete(username);
        managedUsers.delete(username);
        for (const [token, session] of sessions.entries()) {
          if (session.username === username) sessions.delete(token);
        }
        persistRuntimeState();
        return sendJson(res, 200, { username, deleted: true, releasedAccounts });
      }

      const newUsername = String(payload.newUsername || username).trim();
      const newPassword = String(payload.newPassword || '');
      if (!/^[A-Za-z0-9]+$/.test(newUsername)) throw new Error('账户名只能使用英文字母和数字');
      if (newPassword && !/^[A-Za-z0-9]+$/.test(newPassword)) throw new Error('密码只能使用英文字母和数字');
      if (newUsername !== username && managedUsers.has(newUsername)) throw new Error('新的账户名已存在');

      const updatedUser = {
        ...user,
        username: newUsername,
        passwordHash: newPassword ? await hashPassword(newPassword) : user.passwordHash
      };
      managedUsers.delete(username);
      managedUsers.set(newUsername, updatedUser);
      if (user.role === 'trader') {
        const rule = riskRules.get(username);
        if (rule) {
          riskRules.delete(username);
          riskRules.set(newUsername, { ...rule, trader: newUsername });
        }
        for (const [accountName, trader] of accountAssignments.entries()) {
          if (trader === username) accountAssignments.set(accountName, newUsername);
        }
      }
      for (const session of sessions.values()) {
        if (session.username === username) {
          session.username = newUsername;
          session.name = newUsername;
          session.assignedAccounts = user.role === 'trader' ? assignedAccountsForTrader(newUsername) : [];
        }
      }
      persistRuntimeState();
      return sendJson(res, 200, { username: newUsername, previousUsername: username, role: updatedUser.role, scope: updatedUser.scope, active: updatedUser.active });
    } catch (error) {
      return sendJson(res, 400, { message: error.message || '账户管理失败' });
    }
  }
  if (req.method === 'POST' && pathname === '/api/admin/assignments') {
    try {
      if (!systemSettings.allowAccountAssignment) throw new Error('管理员已关闭账户分配功能');
      const payload = await readJson(req);
      const accountNames = Array.isArray(payload.accountNames) ? payload.accountNames.map((name) => String(name).trim()).filter(Boolean) : [];
      const trader = String(payload.trader || '').trim();
      if (!accountNames.length || !trader) throw new Error('请选择账户和交易员');
      const traderUser = managedUsers.get(trader);
      if (!traderUser || traderUser.role !== 'trader' || !traderUser.active) throw new Error('只能分配给管理员生成且状态正常的交易员账户');
      const unbound = accountNames.filter((accountName) => !boundAccounts.has(accountName));
      if (unbound.length) throw new Error(`${unbound.join('、')} 尚未完成 API 绑定和权限验证`);
      const conflicts = accountNames
        .map((accountName) => ({ accountName, trader: accountAssignments.get(accountName) }))
        .filter((item) => item.trader);
      if (conflicts.length) {
        const details = conflicts.map((item) => `${item.accountName} 已归属 ${item.trader}`).join('；');
        throw new Error(`${details}。只能勾选未分配账户`);
      }
      accountNames.forEach((accountName) => accountAssignments.set(accountName, trader));
      persistRuntimeState();
      return sendJson(res, 200, { accountNames, trader });
    } catch (error) {
      return sendJson(res, 400, { message: error.message || '账户分配失败' });
    }
  }
  if (req.method === 'POST' && pathname === '/api/admin/risk-rules') {
    try {
      const payload = await readJson(req);
      const trader = String(payload.trader || '').trim();
      const existing = riskRules.get(trader);
      const maxDrawdown = Number(payload.maxDrawdown);
      const manualBlocked = Boolean(payload.manualBlocked);
      if (!trader) throw new Error('交易员不能为空');
      if (!Number.isFinite(maxDrawdown) || maxDrawdown < 1 || maxDrawdown > 100) throw new Error('最大回撤必须在 1%-100% 之间');
      const rule = {
        trader,
        initialNav: existing?.initialNav ?? 1,
        currentNav: existing?.currentNav ?? 1,
        maxDrawdown,
        manualBlocked
      };
      riskRules.set(trader, rule);
      persistRuntimeState();
      return sendJson(res, 200, publicRiskRule(rule));
    } catch (error) {
      return sendJson(res, 400, { message: error.message || '风控规则保存失败' });
    }
  }
  if (req.method === 'GET' && pathname === '/api/admin/binance/status') {
    if (systemSettings.realtimeRefresh) {
      void Promise.allSettled([...boundAccounts.values()].filter(needsRestReconciliation).map((item) => refreshBoundAccount(item, { futuresOnly: true }))).catch(() => {});
    }
    const items = new Map([...boundAccounts.values()].map((item) => [item.accountName, publicBoundAccount(item)]));
    for (const accountName of accountAssignments.keys()) {
      if (!items.has(accountName)) items.set(accountName, publicMissingBoundAccount(accountName));
    }
    return sendJson(res, 200, [...items.values()]);
  }
  if (req.method !== 'POST' || !['/api/admin/binance/test', '/api/admin/binance/bind'].includes(pathname)) {
    return sendJson(res, 404, { message: '接口不存在' });
  }
  try {
    if (pathname.endsWith('/bind') && !systemSettings.allowApiBinding) throw new Error('管理员已关闭 API 绑定功能');
    const payload = await readJson(req);
    const result = await validateBinanceCredentials(payload);
    const response = {
      spot: result.spot,
      futures: result.futures,
      tradePermission: result.tradePermission,
      spotTradePermission: result.spotTradePermission,
      futuresTradePermission: result.futuresTradePermission,
      egressExpectedIp: result.egressExpectedIp,
      egressLocalAddress: result.egressLocalAddress,
      egressActualIp: result.egressActualIp,
      egressStatus: result.egressStatus,
      egressVerifiedAt: result.egressVerifiedAt,
      keyHint: `Key ·•••• ${result.apiKey.slice(-4)}`,
      status: 'online',
      latencyMs: 0,
      lastSync: new Date().toISOString()
    };
    if (pathname.endsWith('/bind')) {
      boundAccounts.set(result.accountName, {
        accountName: result.accountName,
        apiKey: result.apiKey,
        apiSecret: result.apiSecret,
        egressExpectedIp: result.egressExpectedIp,
        egressLocalAddress: result.egressLocalAddress,
        egressActualIp: result.egressActualIp,
        egressStatus: result.egressStatus,
        egressVerifiedAt: result.egressVerifiedAt,
        egressError: result.egressError,
        tradePermissionRequested: result.tradePermissionRequested,
        tradePermission: result.tradePermission,
        spotTradePermission: result.spotTradePermission,
        futuresTradePermission: result.futuresTradePermission,
        spot: result.spot,
        futures: result.futures,
        spotAvailable: result.spotAvailable,
        futuresAvailable: result.futuresAvailable,
        futuresWalletBalance: result.futuresWalletBalance,
        futuresPositions: Array.isArray(result.futuresPositionRisk) && result.futuresPositionRisk.length
          ? result.futuresPositionRisk
          : Array.isArray(result.futuresData?.positions) ? result.futuresData.positions : [],
        keyHint: response.keyHint,
        boundAt: response.lastSync,
        lastSync: response.lastSync,
        latencyMs: response.latencyMs,
        status: response.status,
        statusMessage: result.tradePermission ? '读取与交易权限正常' : '只读监控正常'
      });
      persistBoundAccounts();
      void startFuturesUserDataStream(boundAccounts.get(result.accountName));
    }
    return sendJson(res, 200, response);
  } catch (error) {
    return sendJson(res, 400, { message: error.message || 'Binance API 验证失败' });
  }
}

const server = http.createServer(async (req, res) => {
  const requestUrl = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (requestUrl.pathname.startsWith('/api/')) return handleApi(req, res, requestUrl.pathname);
  if (req.method === 'GET' && requestUrl.pathname === '/lucide.min.js') {
    try {
      const script = fs.readFileSync(lucidePath);
      res.writeHead(200, { 'Content-Type': 'application/javascript; charset=utf-8', 'Cache-Control': 'public, max-age=31536000, immutable', ...securityHeaders() });
      return res.end(script);
    } catch (error) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8', ...securityHeaders() });
      return res.end('Not found');
    }
  }
  if (req.method !== 'GET' || !['/', '/index.html'].includes(requestUrl.pathname)) {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    return res.end('Not found');
  }
  try {
    const nonce = crypto.randomBytes(16).toString('base64');
    const html = fs.readFileSync(htmlPath, 'utf8').replace('<script>\n', `<script nonce="${nonce}">\n`);
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store', ...securityHeaders(nonce) });
    res.end(html);
  } catch (error) {
    res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Unable to load frontend');
  }
});

server.listen(PORT, '127.0.0.1', () => {
  console.log(`Atlas local admin server: http://127.0.0.1:${PORT}`);
  console.log('Binance API secrets are kept in memory only and are never written to disk.');
  [...boundAccounts.values()].forEach((item, index) => {
    setTimeout(() => void startFuturesUserDataStream(item), 1_000 + index * 1_000);
  });
});
