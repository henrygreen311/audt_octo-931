#!/usr/bin/env node
'use strict';

const fs = require('fs');
const path = require('path');
const { createClient } = require('@supabase/supabase-js');

// ============ CRASH PREVENTION (SDK BACKGROUND ERRORS) ============
// The @audius/sdk runs a background task to ping storage nodes. If the network
// drops, it throws an unhandled rejection. We catch and ignore it here.
process.on('unhandledRejection', (reason) => {
  const code = reason && ((reason.cause && reason.cause.code) || reason.code);
  const msg = String((reason && reason.message) || reason).toLowerCase();
  
  if (
    code === 'ETIMEDOUT' || 
    code === 'ENETUNREACH' || 
    code === 'ECONNREFUSED' || 
    code === 'ECONNRESET' || 
    code === 'EAI_AGAIN' ||
    msg.includes('fetch failed') || 
    msg.includes('network') ||
    msg.includes('timeout')
  ) {
    return; // Silently ignore background network drops
  }
  
  console.error('[!] Unhandled Rejection:', reason);
});

process.on('uncaughtException', (err) => {
  const code = err && err.code;
  const msg = String((err && err.message) || err).toLowerCase();
  if (code === 'ETIMEDOUT' || msg.includes('fetch failed') || msg.includes('network')) {
    return; // Silently ignore
  }
  console.error('[!] Uncaught Exception:', err);
});

// ============ CLEAN LOGGING ============
for (const level of ['log', 'info', 'debug', 'warn']) {
  const orig = console[level].bind(console);
  console[level] = (...args) => {
    if (typeof args[0] === 'string' && args[0].startsWith('[audius-sdk]')) return;
    orig(...args);
  };
}

const log = console.log.bind(console);
const VERBOSE = /^(1|true|yes)$/i.test(process.env.VERBOSE || '') ||
  process.argv.includes('--verbose') || process.argv.includes('-v');

const ROOT_DIR = path.resolve(__dirname, '..');
const DB_FILE = path.join(ROOT_DIR, 'db.txt');
const LOCK_FILE = path.join(__dirname, '.social_con.lock');
const API_BASE = process.env.AUDIUS_API_BASE || 'https://api.audius.co';

// BUILT-IN X HANDLE POOL

const X_HANDLES = [
  'MUSICORACLE0',
  'Faas94322438889',
  '16yushin',
  'iverson_guitar',
  'Ta_Longz',
  'YoungstaMusiq_',
  'IndieMusicians_',
  'kombat_music',
  'OurIndieMusic',
  'hibiscusmojito',
  'Jayflows1',
  'kan3kuro',
  'cathyollete',
  'gauravtmusic',
  'GenreSuprColide',
  'abbeyescudero',
  'Steffiiofficial',
  'jelonsuggs',
  'ArielJadeLive',
  'DeezyDiabloAtl',
  'musician_indie',
  'IndieMusicID',
];

const CFG = {
  time: process.env.TREND_TIME || 'week',
  topMin: 1,
  topMax: 10,
  retries: Number(process.env.RETRY_ATTEMPTS || 3),
  retryBaseMs: Number(process.env.RETRY_BASE_MS || 2000),
  timeoutMs: Number(process.env.SOCIAL_TIMEOUT_SECONDS || 30) * 1000,
  verifyTries: Number(process.env.VERIFY_TRIES || 3),
  verifyDelayMs: Number(process.env.VERIFY_DELAY_MS || 500),
  lockStaleMs: Number(process.env.LOCK_STALE_MINUTES || 10) * 60000,
};

const sleep = ms => new Promise(r => setTimeout(r, ms));
const isObj = v => !!v && typeof v === 'object' && !Array.isArray(v);
const statusOf = e => e && ((e.response && e.response.status) || e.status);
const errMsg = e => `${statusOf(e) ? `HTTP ${statusOf(e)} ` : ''}${(e && e.message) || e}`;
const clean = h => String(h || '').trim().replace(/^@/, '');

// ============ SDK ============
let sdkPkg;
try {
  sdkPkg = require('@audius/sdk');
} catch (e) {
  console.error('[!] Failed to require @audius/sdk:', e.message);
  process.exit(1);
}
let sdkFactory;
if (typeof sdkPkg === 'function') sdkFactory = sdkPkg;
else if (typeof sdkPkg.sdk === 'function') sdkFactory = sdkPkg.sdk;
else if (typeof sdkPkg.default === 'function') sdkFactory = sdkPkg.default;
else if (sdkPkg.default && typeof sdkPkg.default.sdk === 'function') sdkFactory = sdkPkg.default.sdk;
else sdkFactory = Object.values(sdkPkg).find(v => typeof v === 'function' && v.name.toLowerCase().includes('sdk'));
if (!sdkFactory) {
  console.error('[!] Could not find SDK factory function in @audius/sdk exports.');
  process.exit(1);
}

function makeSdk(acct) {
  return sdkFactory({
    apiKey: acct.app_data.api_key,
    apiSecret: acct.app_data.api_secret,
    bearerToken: acct.app_data.bearer_token,
  });
}

// ============ SAFE FILE LOCK (PID-AWARE) ============
function isProcessAlive(pid) {
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return e.code === 'EPERM';
  }
}

function acquireFileLock() {
  try {
    if (fs.existsSync(LOCK_FILE)) {
      const lockData = fs.readFileSync(LOCK_FILE, 'utf8').trim().split('\n');
      const pid = parseInt(lockData[0], 10);
      const age = Date.now() - fs.statSync(LOCK_FILE).mtimeMs;
      
      let isStale = false;

      if (pid && !isProcessAlive(pid)) {
        isStale = true;
      } else if (age > CFG.lockStaleMs) {
        isStale = true;
      }

      if (!isStale) {
        throw new Error(
          `another social_con.js appears to be running (PID: ${pid || 'unknown'}). ` +
          `If you are sure no other run is active, delete: ${LOCK_FILE}`
        );
      }
      
      log(`[*] Cleaned up crashed previous run.`);
      fs.unlinkSync(LOCK_FILE);
    }
    fs.writeFileSync(LOCK_FILE, `${process.pid}\n${new Date().toISOString()}\n`);
  } catch (e) {
    throw new Error(`could not acquire lock: ${e.message}`);
  }
  
  return () => { 
    try { 
      if (fs.existsSync(LOCK_FILE)) {
        const pid = parseInt(fs.readFileSync(LOCK_FILE, 'utf8').trim().split('\n')[0], 10);
        if (pid === process.pid) fs.unlinkSync(LOCK_FILE);
      }
    } catch (_) { /* ignore */ } 
  };
}

// ============ SUPABASE ============
function connectSupabase() {
  if (!fs.existsSync(DB_FILE)) throw new Error(`db.txt not found at: ${DB_FILE}`);
  const dbText = fs.readFileSync(DB_FILE, 'utf8');
  const urlMatch = dbText.match(/SUPABASE_URL\s*=\s*["']([^"']+)["']/);
  const keyMatch = dbText.match(/SUPABASE_KEY\s*=\s*["']([^"']+)["']/);
  if (!urlMatch || !keyMatch) throw new Error('Could not read SUPABASE_URL / SUPABASE_KEY from db.txt');
  return createClient(urlMatch[1], keyMatch[1]);
}

async function fetchAccounts(sb) {
  const out = [];
  const page = 1000;
  for (let from = 0; ; from += page) {
    let data;
    for (let i = 1; ; i++) {
      const res = await sb.from('audius')
        .select('address, handle, user_id, app_data, social_con')
        .order('address', { ascending: true })
        .range(from, from + page - 1);
      if (!res.error) { data = res.data || []; break; }
      if (i >= CFG.retries) {
        const msg = /social_con/i.test(res.error.message) && /column|exist|schema/i.test(res.error.message)
          ? 'audius.social_con column is missing - run the SQL migration first'
          : res.error.message;
        throw new Error(msg);
      }
      await sleep(CFG.retryBaseMs * i);
    }
    out.push(...data);
    if (data.length < page) break;
  }
  return out;
}

const hasCreds = r =>
  !!(r && r.user_id && r.app_data &&
     r.app_data.api_key && r.app_data.api_secret && r.app_data.bearer_token);

// ============ TRENDING ============
async function fetchTrendingTop(limit) {
  const qs = new URLSearchParams({
    time: CFG.time,
    limit: String(limit),
    offset: '0',
    app_name: 'social_con',
  }).toString();
  const url = `${API_BASE}/v1/tracks/trending?${qs}`;
  let lastErr;
  for (let i = 1; i <= CFG.retries; i++) {
    try {
      const res = await fetch(url, {
        headers: { Accept: 'application/json' },
        signal: AbortSignal.timeout(CFG.timeoutMs),
      });
      if (!res.ok) {
        lastErr = Object.assign(new Error(`HTTP ${res.status}`), { status: res.status });
        if (res.status === 429 || res.status >= 500) { await sleep(CFG.retryBaseMs * i); continue; }
        throw lastErr;
      }
      const data = await res.json();
      return (data && data.data) || [];
    } catch (e) {
      lastErr = e;
      if (i < CFG.retries) await sleep(CFG.retryBaseMs * i);
    }
  }
  throw lastErr || new Error('trending fetch failed');
}

// ============ X HANDLE READ ============
async function getLinkedXHandle(sdk, userId) {
  try {
    const res = await Promise.race([
      sdk.users.getUser({ id: userId }),
      new Promise((_, rej) => setTimeout(() => rej(new Error('timeout: getUser')), CFG.timeoutMs)),
    ]);
    const d = res && res.data;
    if (!d) return null;
    
    const handle = d.twitterHandle || d.twitter_handle;
    return handle ? clean(handle) : null;
  } catch (e) {
    if (VERBOSE) log(`[!] getUser(${userId}) failed: ${errMsg(e).slice(0, 60)}`);
    return null;
  }
}

// ============ X HANDLE WRITE (WITH RETRIES) ============
async function tryLinkX(sdk, userId, xHandle) {
  const h = clean(xHandle);
  
  for (let attempt = 1; attempt <= 3; attempt++) {
    try {
      await Promise.race([
        sdk.users.updateUser({
          id: userId,
          userId: userId,
          metadata: {
            twitterHandle: h,
          },
        }),
        new Promise((_, rej) => setTimeout(() => rej(new Error('timeout: updateUser')), CFG.timeoutMs)),
      ]);
      return { ok: true, via: 'sdk.updateUser(twitterHandle)' };
    } catch (e) {
      const isTransient = /timeout|fetch failed|network|ETIMEDOUT|ENETUNREACH/i.test(String(e.message || e));
      
      if (isTransient && attempt < 3) {
        if (VERBOSE) log(`[!] Network hiccup linking ${h}, retrying (${attempt}/3)...`);
        await sleep(2000 * attempt);
        continue;
      }
      
      return { ok: false, via: null, reason: errMsg(e).slice(0, 100) };
    }
  }
}

// ============ DB SAVE ============
async function saveXHandle(sb, acct, xHandle, meta = {}) {
  const current = isObj(acct.social_con) ? acct.social_con : {};
  const prevV = Number.isInteger(current.v) ? current.v : null;

  const next = {
    ...current,
    x: {
      handle: clean(xHandle),
      linked_at: new Date().toISOString(),
      network: meta.network || 'twitter',
      verified: !!meta.verified,
      source: meta.source || 'unknown',
    },
    v: (prevV || 0) + 1,
  };

  let q = sb.from('audius').update({ social_con: next }).eq('address', acct.address);
  q = prevV === null
    ? q.is('social_con->>v', null)
    : q.eq('social_con->>v', String(prevV));
  const res = await q.select('address, social_con');
  if (res.error) throw new Error(`save failed for ${acct.address}: ${res.error.message}`);
  if (!res.data || res.data.length !== 1) {
    throw new Error(`save conflict for ${acct.address} (social_con.v changed)`);
  }

  acct.social_con = next;
}

// ============ MAIN ============
async function runSocialCon() {
  const release = acquireFileLock();
  
  process.once('SIGINT', () => { release(); log('\n[*] Stopped.'); process.exit(0); });
  process.once('SIGTERM', () => { release(); log('\n[*] Stopped.'); process.exit(0); });

  try {
    const sb = connectSupabase();

    const seen = new Set();
    const xList = [];
    for (const h of X_HANDLES) {
      const c = clean(h);
      if (!c) continue;
      const k = c.toLowerCase();
      if (seen.has(k)) continue;
      seen.add(k);
      xList.push(c);
    }

    if (!xList.length) {
      log('[!] X_HANDLES list is empty. Add handles to the script and re-run.');
      return { status: 'NO_HANDLES', linked: 0, skipped: 0 };
    }

    const accounts = await fetchAccounts(sb);
    
    const byUserId = new Map();
    const byHandle = new Map();
    const used = new Set();
    for (const a of accounts) {
      if (a.user_id) byUserId.set(String(a.user_id), a);
      if (typeof a.handle === 'string') byHandle.set(clean(a.handle).toLowerCase(), a);
      const linked = a.social_con && a.social_con.x && a.social_con.x.handle;
      if (linked) used.add(clean(linked).toLowerCase());
    }
    const available = xList.filter(h => !used.has(h.toLowerCase()));
    
    log(`[*] Loaded ${accounts.length} accounts. (X Handles: ${used.size} used, ${available.length} available)`);

    if (!available.length) {
      log('[!] All X handles are already in use. Add more to X_HANDLES and re-run.');
      return { status: 'NO_HANDLES', linked: 0, skipped: 0 };
    }

    const trending = await fetchTrendingTop(CFG.topMax);
    if (!trending.length) {
      log('[!] Trending fetch returned no tracks. Nothing to do.');
      return { status: 'NO_TRENDING', linked: 0, skipped: 0 };
    }

    const matches = [];
    const matchedAddresses = new Set();
    for (let i = 0; i < trending.length; i++) {
      const rank = i + 1;
      if (rank < CFG.topMin || rank > CFG.topMax) continue;
      const t = trending[i] || {};
      const u = t.user || {};
      const userId = u.id;
      const handle = typeof u.handle === 'string' ? clean(u.handle).toLowerCase() : null;
      const acct = (userId && byUserId.get(String(userId))) || (handle && byHandle.get(handle));
      if (!acct) continue;
      if (matchedAddresses.has(acct.address)) continue;
      if (!hasCreds(acct)) continue;
      
      matchedAddresses.add(acct.address);
      matches.push({ rank, track: t, acct });
    }

    if (!matches.length) {
      log(`[*] None of your accounts are in the Top ${CFG.topMax}.`);
      return { status: 'NO_MATCHES', linked: 0, skipped: 0 };
    }
    
    log(`[*] Found ${matches.length} of your accounts in the Top ${CFG.topMax}. Processing...`);

    let linked = 0;
    let skipped = 0;
    let poolExhausted = false;

    for (const m of matches) {
      if (poolExhausted) break;

      const acct = m.acct;
      const who = `@${acct.handle || acct.address}`;
      const rankStr = `#${m.rank}`;

      const dbLinked = acct.social_con && acct.social_con.x && acct.social_con.x.handle;
      if (dbLinked) {
        log(`[-] ${rankStr} ${who}: Already linked to @${clean(dbLinked)}.`);
        skipped++;
        continue;
      }

      const sdk = makeSdk(acct);

      const apiLinked = await getLinkedXHandle(sdk, acct.user_id);
      if (apiLinked) {
        log(`[-] ${rankStr} ${who}: Already linked on Audius to @${apiLinked}.`);
        try {
          await saveXHandle(sb, acct, apiLinked, { verified: true, source: 'audius-profile-readback' });
          used.add(apiLinked.toLowerCase());
        } catch (e) {
          log(`[!] ${rankStr} ${who}: Failed to save existing handle to DB.`);
        }
        skipped++;
        continue;
      }

      const nextIdx = available.findIndex(h => !used.has(h.toLowerCase()));
      if (nextIdx < 0) {
        log('[!] Ran out of available X handles mid-run. Please add more to the script.');
        poolExhausted = true;
        break;
      }
      const xHandle = available[nextIdx];
      used.add(xHandle.toLowerCase());

      log(`[*] ${rankStr} ${who}: Linking @${xHandle}...`);
      const result = await tryLinkX(sdk, acct.user_id, xHandle);
      
      if (!result.ok) {
        log(`[!] ${rankStr} ${who}: Failed to link. (${result.reason || 'Unknown error'})`);
        used.delete(xHandle.toLowerCase());
        continue;
      }

      let verified = false;
      for (let i = 1; i <= CFG.verifyTries; i++) {
        await sleep(CFG.verifyDelayMs * i);
        const check = await getLinkedXHandle(sdk, acct.user_id);
        if (check && check.toLowerCase() === xHandle.toLowerCase()) { verified = true; break; }
      }

      try {
        await saveXHandle(sb, acct, xHandle, { verified, source: result.via });
        if (verified) {
          log(`[✓] ${rankStr} ${who}: Successfully linked @${xHandle}.`);
        } else {
          log(`[✓] ${rankStr} ${who}: Linked @${xHandle} (Pending Audius profile visibility).`);
        }
        linked++;
      } catch (e) {
        log(`[!] ${rankStr} ${who}: Linked on Audius, but failed to save to DB.`);
        used.delete(xHandle.toLowerCase());
      }
    }

    log(`\n[*] Done. ${linked} linked, ${skipped} skipped.`);
    
    if (poolExhausted) {
      log('[!] Add more handles to X_HANDLES in the script and re-run.');
    }
    
    return { status: 'OK', linked, skipped };
  } finally {
    release();
  }
}

if (require.main === module) {
  runSocialCon()
    .then(() => process.exit(0))
    .catch(err => {
      console.error('[!] Fatal error:', err.message || err);
      process.exit(1);
    });
}

module.exports = { runSocialCon, X_HANDLES };