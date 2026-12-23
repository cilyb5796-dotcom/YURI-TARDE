#!/usr/bin/env node
'use strict';

/**
 * Portable Zero-Dependency Trading Journal Sync Server (Node.js)
 * - Binds to 0.0.0.0 by default (localhost, LAN 192.168.x.x, Cloudflare/ngrok tunnels)
 * - Auto-creates ./data, ./data/backups, and ./data/journal-data.json on first run
 * - Full CORS + Chrome Private Network Access preflight support
 * - Atomic writes, rolling backups, corruption auto-recovery, and live SSE sync
 *
 * Usage:
 *   node server.js
 *   node server.js 9000
 *   HOST=0.0.0.0 PORT=8787 node server.js
 */

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const crypto = require('node:crypto');
const { spawn } = require('node:child_process');

const ROOT_DIR = __dirname;
const DATA_DIR = path.join(ROOT_DIR, 'data');
const BACKUP_DIR = path.join(DATA_DIR, 'backups');
const DATA_FILE = path.join(ROOT_DIR, 'data.json');
const LEGACY_DATA_FILE = path.join(DATA_DIR, 'journal-data.json');
const BLOCKED_STATIC_FILES = new Set(['data.json', 'server.js', 'server.py', 'package.json', 'start.bat', 'start.sh']);
const MAX_BODY_BYTES = 25 * 1024 * 1024; // 25 MB
const MAX_BACKUPS = 25;
const BACKUP_COOLDOWN_MS = 30 * 1000;
const UNSAFE_KEYS = new Set(['__proto__', 'constructor', 'prototype']);

const ARGS = process.argv.slice(2);
const OPEN_BROWSER = ARGS.includes('--open');
const cliPortArg = ARGS.find(a => /^\d+$/.test(a)) || '';
const cliPort = Number.parseInt(cliPortArg, 10);
const HOST = process.env.HOST || '0.0.0.0';
const PREFERRED_PORT = Number.isInteger(cliPort) && cliPort > 0 && cliPort < 65536
  ? cliPort
  : (Number.parseInt(process.env.PORT || '8787', 10) || 8787);

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.htm': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.webp': 'image/webp',
  '.ico': 'image/x-icon',
  '.txt': 'text/plain; charset=utf-8',
  '.csv': 'text/csv; charset=utf-8',
  '.woff2': 'font/woff2'
};

function makeInitialState() {
  return {
    version: 7,
    revision: 1,
    updatedAt: 0,
    hasUserEdits: false,
    lastClientId: 'server-init',
    settings: {
      traderName: 'YURI TRADER',
      pairName: 'XAUUSDc',
      title: 'XAUUSDc Trading Summary',
      accountType: 'CENT ACCOUNT',
      currencySymbol: '$',
      startBalanceUsd: 1000.00,
      dateRangeOverride: '',
      winRateOverride: '',
      slTpSubtitle: 'SL: 8-15 pts · TP: 1:1.5',
      beSubtitleOverride: '',
      autoSignOutcomes: true,
      countOffsets: { tp: 0, sl: 0, be: 0, wrWins: 0, wrTotal: 0 }
    },
    entries: [
      { id: 'seed-1', date: '2026-12-08', pnl: -63.91, outcome: 'SL', detail: 'SL Hit (8-15 pts) - Trade 1', lot: '', entry: '', sl: '', tp: '', note: '' },
      { id: 'seed-2', date: '2026-12-09', pnl: 295.06, outcome: 'TP', detail: 'TP Hit (1:1.5) - Trade 2', lot: '', entry: '', sl: '', tp: '', note: '' },
      { id: 'seed-3', date: '2026-12-11', pnl: -163.33, outcome: 'SL', detail: 'SL Hit (8-15 pts) - Trade 3', lot: '', entry: '', sl: '', tp: '', note: '' },
      { id: 'seed-4', date: '2026-12-14', pnl: 152.52, outcome: 'TP', detail: 'TP Hit (1:1.5) - Trade 4', lot: '', entry: '', sl: '', tp: '', note: '' },
      { id: 'seed-5', date: '2026-12-15', pnl: 3.07, outcome: 'BE', detail: 'BE (+5.00 pts) - Trade 5', pts: 5.00, lot: '', entry: '', sl: '', tp: '', note: '' },
      { id: 'seed-6', date: '2026-12-17', pnl: -145.98, outcome: 'SL', detail: 'SL Hit (8-15 pts) - Trade 6', lot: '', entry: '', sl: '', tp: '', note: '' },
      { id: 'seed-7', date: '2026-12-18', pnl: 196.17, outcome: 'TP', detail: 'TP Hit (1:1.5) - Trade 7', lot: '', entry: '', sl: '', tp: '', note: '' },
      { id: 'seed-8', date: '2026-12-22', pnl: 224.24, outcome: 'TP', detail: 'TP Hit (1:1.5) - Trade 8', lot: '', entry: '', sl: '', tp: '', note: '' },
      { id: 'seed-9', date: '2026-12-23', pnl: 142.15, outcome: 'TP', detail: 'TP Hit (+$8.40 & +$133.75) - Today', legs: [8.40, 133.75], lot: '', entry: '', sl: '', tp: '', note: '' }
    ],
    dailyNotes: {},
    journal: {
      tabs: [
        { id: 'tradingPlan', title: 'Trading Plan', body: '', updatedAt: '' },
        { id: 'marketObservations', title: 'Market Observations', body: '', updatedAt: '' },
        { id: 'dailyReflections', title: 'Daily Reflections', body: '', updatedAt: '' }
      ],
      tradingPlan: '',
      marketObservations: '',
      dailyReflections: '',
      customNotes: []
    }
  };
}

function ensureDirs() {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  fs.mkdirSync(BACKUP_DIR, { recursive: true });
}

function atomicWriteJson(filePath, dataObj) {
  const dir = path.dirname(filePath);
  fs.mkdirSync(dir, { recursive: true });
  const tmpPath = path.join(dir, `.tmp-${process.pid}-${Date.now()}-${crypto.randomBytes(4).toString('hex')}.json`);
  const content = JSON.stringify(dataObj, null, 2);
  const fd = fs.openSync(tmpPath, 'w', 0o644);
  try {
    fs.writeFileSync(fd, content, 'utf8');
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
  let lastErr = null;
  for (let attempt = 0; attempt < 4; attempt++) {
    try {
      fs.renameSync(tmpPath, filePath);
      return;
    } catch (err) {
      lastErr = err;
      if (err.code !== 'EPERM' && err.code !== 'EBUSY' && err.code !== 'EACCES') break;
      const until = Date.now() + 35 * (attempt + 1);
      while (Date.now() < until) { /* brief wait for OneDrive / AV lock */ }
    }
  }
  try { fs.copyFileSync(tmpPath, filePath); fs.unlinkSync(tmpPath); return; } catch {}
  try { fs.unlinkSync(tmpPath); } catch {}
  if (lastErr) throw lastErr;
}

function listBackupFiles() {
  try {
    return fs.readdirSync(BACKUP_DIR)
      .filter(f => f.endsWith('.json') && /^journal-\d{8}-\d{6}.*\.json$/.test(f))
      .sort()
      .reverse();
  } catch {
    return [];
  }
}

let lastBackupAt = 0;

function createBackup(dataObj, force = false) {
  try {
    const now = Date.now();
    if (!force && now - lastBackupAt < BACKUP_COOLDOWN_MS) return;
    lastBackupAt = now;
    const d = new Date(now);
    const pad = (n) => String(n).padStart(2, '0');
    const stamp = `${d.getFullYear()}${pad(d.getMonth() + 1)}${pad(d.getDate())}-${pad(d.getHours())}${pad(d.getMinutes())}${pad(d.getSeconds())}`;
    const name = `journal-${stamp}-rev${dataObj.revision || 1}.json`;
    atomicWriteJson(path.join(BACKUP_DIR, name), dataObj);
    const files = listBackupFiles();
    for (const old of files.slice(MAX_BACKUPS)) {
      try { fs.unlinkSync(path.join(BACKUP_DIR, old)); } catch {}
    }
  } catch (err) {
    console.warn('[WARN] Backup skipped:', err.message);
  }
}

function sanitizeDailyNotes(raw) {
  const out = {};
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return out;
  for (const [k, v] of Object.entries(raw)) {
    if (UNSAFE_KEYS.has(k) || !/^\d{4}-\d{2}-\d{2}$/.test(k)) continue;
    if (typeof v === 'string' && v.trim()) out[k] = v;
  }
  return out;
}

function sanitizeJournal(raw) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return makeInitialState().journal;
  let tabs;
  if (Array.isArray(raw.tabs)) {
    tabs = raw.tabs
      .filter(t => t && typeof t === 'object')
      .map(t => ({
        id: String(t.id || `tab-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`),
        title: String(t.title ?? 'Untitled Note'),
        body: String(t.body ?? ''),
        updatedAt: String(t.updatedAt || '')
      }));
  } else {
    tabs = [
      { id: 'tradingPlan', title: 'Trading Plan', body: String(raw.tradingPlan || ''), updatedAt: '' },
      { id: 'marketObservations', title: 'Market Observations', body: String(raw.marketObservations || ''), updatedAt: '' },
      { id: 'dailyReflections', title: 'Daily Reflections', body: String(raw.dailyReflections || ''), updatedAt: '' }
    ];
    if (Array.isArray(raw.customNotes)) {
      for (const n of raw.customNotes) {
        if (!n || typeof n !== 'object') continue;
        tabs.push({
          id: String(n.id || `note-${Date.now()}-${Math.random().toString(36).slice(2, 5)}`),
          title: String(n.title ?? 'Untitled Note'),
          body: String(n.body ?? ''),
          updatedAt: String(n.updatedAt || '')
        });
      }
    }
  }
  const byId = (id) => tabs.find(t => t.id === id)?.body || '';
  const customNotes = tabs
    .filter(t => !['tradingPlan', 'marketObservations', 'dailyReflections'].includes(t.id))
    .map(t => ({ id: t.id, title: t.title, body: t.body, updatedAt: t.updatedAt || '' }));
  return {
    tabs,
    tradingPlan: byId('tradingPlan'),
    marketObservations: byId('marketObservations'),
    dailyReflections: byId('dailyReflections'),
    customNotes
  };
}

function sanitizeSettings(raw, fallback) {
  const base = fallback || makeInitialState().settings;
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return base;
  const offRaw = raw.countOffsets && typeof raw.countOffsets === 'object' ? raw.countOffsets : {};
  const toInt = (v) => Number.isFinite(Number(v)) ? Math.trunc(Number(v)) : 0;
  const startBal = raw.startBalanceUsd !== undefined && raw.startBalanceUsd !== '' && Number.isFinite(Number(raw.startBalanceUsd))
    ? Math.round((Number(raw.startBalanceUsd) + Number.EPSILON) * 100) / 100
    : base.startBalanceUsd;
  return {
    traderName: raw.traderName !== undefined ? String(raw.traderName) : base.traderName,
    pairName: raw.pairName !== undefined ? String(raw.pairName) : base.pairName,
    title: raw.title !== undefined ? String(raw.title) : base.title,
    accountType: raw.accountType !== undefined && String(raw.accountType).trim() ? String(raw.accountType) : base.accountType,
    currencySymbol: raw.currencySymbol !== undefined ? String(raw.currencySymbol) : '$',
    startBalanceUsd: startBal,
    dateRangeOverride: raw.dateRangeOverride !== undefined ? String(raw.dateRangeOverride) : '',
    winRateOverride: raw.winRateOverride !== undefined ? String(raw.winRateOverride) : '',
    slTpSubtitle: raw.slTpSubtitle !== undefined ? String(raw.slTpSubtitle) : base.slTpSubtitle,
    beSubtitleOverride: raw.beSubtitleOverride !== undefined ? String(raw.beSubtitleOverride) : '',
    autoSignOutcomes: typeof raw.autoSignOutcomes === 'boolean' ? raw.autoSignOutcomes : true,
    countOffsets: {
      tp: toInt(offRaw.tp),
      sl: toInt(offRaw.sl),
      be: toInt(offRaw.be),
      wrWins: toInt(offRaw.wrWins),
      wrTotal: toInt(offRaw.wrTotal)
    }
  };
}

function sanitizeEntries(rawList) {
  if (!Array.isArray(rawList)) return [];
  const out = [];
  for (const e of rawList) {
    if (!e || typeof e !== 'object') continue;
    if (typeof e.date !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(e.date)) continue;
    const pnl = Number(e.pnl);
    if (!Number.isFinite(pnl)) continue;
    const rounded = Math.round((pnl + Number.EPSILON) * 100) / 100;
    const outUpper = String(e.outcome || '').trim().toUpperCase();
    const outcome = ['TP', 'SL', 'BE'].includes(outUpper) ? outUpper : (rounded < 0 ? 'SL' : (rounded === 0 ? 'BE' : 'TP'));
    const entry = {
      id: String(e.id || `entry-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`),
      date: e.date,
      pnl: rounded,
      outcome,
      detail: String(e.detail ?? ''),
      lot: String(e.lot ?? ''),
      entry: String(e.entry ?? ''),
      sl: String(e.sl ?? ''),
      tp: String(e.tp ?? ''),
      note: String(e.note ?? '')
    };
    if (e.pts !== undefined && e.pts !== null && e.pts !== '' && Number.isFinite(Number(e.pts))) {
      entry.pts = Math.round((Number(e.pts) + Number.EPSILON) * 100) / 100;
    }
    if (Array.isArray(e.legs)) {
      const legs = e.legs.map(Number).filter(Number.isFinite).map(v => Math.round((v + Number.EPSILON) * 100) / 100);
      if (legs.length) entry.legs = legs;
    }
    out.push(entry);
  }
  return out;
}

function loadOrInitData() {
  ensureDirs();
  if (fs.existsSync(DATA_FILE)) {
    try {
      const parsed = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
      if (parsed && typeof parsed === 'object') {
        return {
          version: 7,
          revision: Math.max(1, Number.parseInt(parsed.revision, 10) || 1),
          updatedAt: Number(parsed.updatedAt) || 0,
          hasUserEdits: Boolean(parsed.hasUserEdits),
          lastClientId: String(parsed.lastClientId || 'server'),
          settings: sanitizeSettings(parsed.settings),
          entries: sanitizeEntries(parsed.entries),
          dailyNotes: sanitizeDailyNotes(parsed.dailyNotes),
          journal: sanitizeJournal(parsed.journal)
        };
      }
    } catch (err) {
      const badName = `journal-data.corrupted-${Date.now()}.json`;
      try { fs.renameSync(DATA_FILE, path.join(DATA_DIR, badName)); } catch {}
      console.warn(`[WARN] Corrupted journal-data.json moved to data/${badName}. Checking backups...`);
      for (const bf of listBackupFiles()) {
        try {
          const recovered = JSON.parse(fs.readFileSync(path.join(BACKUP_DIR, bf), 'utf8'));
          if (recovered && typeof recovered === 'object') {
            console.log(`[OK] Recovered workspace from data/backups/${bf}`);
            atomicWriteJson(DATA_FILE, recovered);
            return recovered;
          }
        } catch {}
      }
    }
  }
  if (!fs.existsSync(DATA_FILE) && fs.existsSync(LEGACY_DATA_FILE)) {
    try {
      const legacy = JSON.parse(fs.readFileSync(LEGACY_DATA_FILE, 'utf8'));
      if (legacy && typeof legacy === 'object') {
        const imported = {
          version: 7,
          revision: Math.max(1, Number.parseInt(legacy.revision, 10) || 1),
          updatedAt: Number(legacy.updatedAt) || Date.now(),
          hasUserEdits: Boolean(legacy.hasUserEdits),
          lastClientId: String(legacy.lastClientId || 'migrated'),
          settings: sanitizeSettings(legacy.settings),
          entries: sanitizeEntries(Array.isArray(legacy.entries) ? legacy.entries : []),
          dailyNotes: sanitizeDailyNotes(legacy.dailyNotes),
          journal: sanitizeJournal(legacy.journal)
        };
        atomicWriteJson(DATA_FILE, imported);
        createBackup(imported, true);
        console.log('[OK] Migrated data/journal-data.json -> ./data.json');
        return imported;
      }
    } catch {}
  }
  const fresh = makeInitialState();
  atomicWriteJson(DATA_FILE, fresh);
  createBackup(fresh, true);
  console.log('[OK] Auto-created ./data.json');
  return fresh;
}

let currentData = loadOrInitData();

/* ================= SSE LIVE CLIENTS ================= */
const sseClients = new Map(); // id -> res

function broadcastSSE(payload) {
  const frame = `data: ${JSON.stringify(payload)}\n\n`;
  for (const [id, res] of sseClients.entries()) {
    try {
      res.write(frame);
    } catch {
      sseClients.delete(id);
    }
  }
}

setInterval(() => {
  for (const [id, res] of sseClients.entries()) {
    try { res.write(': keepalive\n\n'); } catch { sseClients.delete(id); }
  }
}, 15000).unref();

/* ================= NETWORK / CORS HELPERS ================= */
function getLanUrls(port) {
  const ips = new Set();
  const ifaces = os.networkInterfaces();
  for (const list of Object.values(ifaces)) {
    for (const info of list || []) {
      const isV4 = info.family === 'IPv4' || info.family === 4;
      if (isV4 && !info.internal && info.address && !info.address.startsWith('169.254.')) {
        ips.add(info.address);
      }
    }
  }
  const rank = (ip) => ip.startsWith('192.168.') ? 0 : (ip.startsWith('10.') ? 1 : (ip.startsWith('172.') ? 2 : 3));
  return [...ips].sort((a, b) => rank(a) - rank(b) || a.localeCompare(b)).map(ip => `http://${ip}:${port}`);
}

function openBrowserSafe(port) {
  const url = `http://localhost:${Number(port)}`;
  try {
    let child;
    if (process.platform === 'win32') child = spawn('cmd', ['/c', 'start', '', url], { detached: true, stdio: 'ignore' });
    else if (process.platform === 'darwin') child = spawn('open', [url], { detached: true, stdio: 'ignore' });
    else child = spawn('xdg-open', [url], { detached: true, stdio: 'ignore' });
    child.unref();
  } catch {}
}

function entryFingerprint(e) {
  const pnl = (Math.round(((Number(e.pnl) || 0) + Number.EPSILON) * 100) / 100).toFixed(2);
  return [
    e.date, e.outcome, pnl,
    String(e.detail || '').trim().toLowerCase(),
    String(e.lot || '').trim().toLowerCase(),
    String(e.entry || '').trim().toLowerCase(),
    String(e.sl || '').trim().toLowerCase(),
    String(e.tp || '').trim().toLowerCase(),
    String(e.note || '').trim().toLowerCase()
  ].join('|');
}

function commitNextState(next, clientId) {
  atomicWriteJson(DATA_FILE, next);
  currentData = next;
  broadcastSSE({
    type: 'update',
    revision: currentData.revision,
    updatedAt: currentData.updatedAt,
    lastClientId: clientId,
    clients: Math.max(1, sseClients.size)
  });
}

function makeBlankState(clientId) {
  const base = makeInitialState();
  return {
    version: 7,
    revision: currentData.revision + 1,
    updatedAt: Date.now(),
    hasUserEdits: true,
    lastClientId: clientId,
    settings: {
      ...base.settings,
      startBalanceUsd: 0,
      slTpSubtitle: 'SL: 0 pts · TP: 0',
      winRateOverride: '',
      dateRangeOverride: '',
      beSubtitleOverride: ''
    },
    entries: [],
    dailyNotes: {},
    journal: sanitizeJournal({
      tabs: [
        { id: 'tradingPlan', title: 'Trading Plan', body: '', updatedAt: '' },
        { id: 'marketObservations', title: 'Market Observations', body: '', updatedAt: '' },
        { id: 'dailyReflections', title: 'Daily Reflections', body: '', updatedAt: '' }
      ]
    })
  };
}

function handleMergeData(body, req, res) {
  if (!body || typeof body !== 'object' || Array.isArray(body)) {
    return sendJson(req, res, 400, { ok: false, error: 'Expected JSON object' });
  }
  const skipExactDupes = body.skipExactDupes !== false;
  const applySettings = Boolean(body.applyIncomingSettings);
  const preferIncomingIds = Boolean(body.preferIncomingIds);
  const clientId = String(body.lastClientId || req.headers['x-client-id'] || 'merge');

  createBackup(currentData, true);

  const entryMap = new Map();
  const fpSet = new Set();
  for (const clean of currentData.entries) {
    entryMap.set(clean.id, clean);
    fpSet.add(entryFingerprint(clean));
  }

  let addedEntries = 0;
  let skippedDupes = 0;
  for (const clean of sanitizeEntries(body.entries || [])) {
    if (entryMap.has(clean.id)) {
      if (preferIncomingIds) entryMap.set(clean.id, clean);
      skippedDupes += 1;
      continue;
    }
    const fp = entryFingerprint(clean);
    if (skipExactDupes && fpSet.has(fp)) {
      skippedDupes += 1;
      continue;
    }
    entryMap.set(clean.id, clean);
    fpSet.add(fp);
    addedEntries += 1;
  }

  const dailyNotes = { ...currentData.dailyNotes };
  let addedNotes = 0;
  for (const [date, text] of Object.entries(sanitizeDailyNotes(body.dailyNotes || {}))) {
    if (!dailyNotes[date] || !dailyNotes[date].trim()) {
      dailyNotes[date] = text;
      addedNotes += 1;
    } else if (dailyNotes[date].trim() !== text.trim() && !dailyNotes[date].includes(text.trim())) {
      dailyNotes[date] = `${dailyNotes[date].trim()}\n\n--- Merged ---\n${text.trim()}`;
      addedNotes += 1;
    }
  }

  const curJ = sanitizeJournal(currentData.journal);
  const incJ = body.journal ? sanitizeJournal(body.journal) : { tabs: [] };
  const tabs = curJ.tabs.map(t => ({ ...t }));
  const tabMap = new Map(tabs.map(t => [t.id, t]));
  let mergedTabs = 0;
  for (const rt of incJ.tabs) {
    const existing = tabMap.get(rt.id);
    if (!existing) {
      const isDefaultEmpty = ['tradingPlan', 'marketObservations', 'dailyReflections'].includes(rt.id) && !rt.body.trim();
      if (isDefaultEmpty) continue;
      const copy = { ...rt };
      tabs.push(copy);
      tabMap.set(copy.id, copy);
      mergedTabs += 1;
    } else if (rt.body.trim()) {
      if (!existing.body.trim()) {
        existing.body = rt.body;
        existing.updatedAt = rt.updatedAt || new Date().toISOString();
        mergedTabs += 1;
      } else if (existing.body.trim() !== rt.body.trim() && !existing.body.includes(rt.body.trim())) {
        existing.body = `${existing.body.trim()}\n\n--- Merged ---\n${rt.body.trim()}`;
        existing.updatedAt = new Date().toISOString();
        mergedTabs += 1;
      }
    }
  }

  const nextSettings = (applySettings && body.settings)
    ? sanitizeSettings(body.settings, currentData.settings)
    : currentData.settings;

  const next = {
    version: 7,
    revision: currentData.revision + 1,
    updatedAt: Date.now(),
    hasUserEdits: true,
    lastClientId: clientId,
    settings: nextSettings,
    entries: [...entryMap.values()],
    dailyNotes,
    journal: sanitizeJournal({ tabs })
  };

  commitNextState(next, clientId);
  return sendJson(req, res, 200, {
    ok: true,
    revision: currentData.revision,
    updatedAt: currentData.updatedAt,
    stats: { addedEntries, skippedDupes, addedNotes, mergedTabs },
    data: currentData
  });
}

function handlePatchData(body, req, res) {
  if (!body || typeof body !== 'object' || Array.isArray(body)) {
    return sendJson(req, res, 400, { ok: false, error: 'Expected JSON object' });
  }
  const clientId = String(body.lastClientId || req.headers['x-client-id'] || 'patch');
  createBackup(currentData, false);
  const nextSettings = body.settings ? sanitizeSettings({ ...currentData.settings, ...body.settings }, currentData.settings) : currentData.settings;
  const nextNotes = body.dailyNotes ? { ...currentData.dailyNotes, ...sanitizeDailyNotes(body.dailyNotes) } : currentData.dailyNotes;
  const nextEntries = Array.isArray(body.entries) ? sanitizeEntries(body.entries) : currentData.entries;
  const nextJournal = body.journal ? sanitizeJournal(body.journal) : currentData.journal;

  const next = {
    version: 7,
    revision: currentData.revision + 1,
    updatedAt: Number(body.updatedAt) || Date.now(),
    hasUserEdits: true,
    lastClientId: clientId,
    settings: nextSettings,
    entries: nextEntries,
    dailyNotes: nextNotes,
    journal: nextJournal
  };
  commitNextState(next, clientId);
  return sendJson(req, res, 200, { ok: true, revision: currentData.revision, updatedAt: currentData.updatedAt, data: currentData });
}

function buildCsvExport(data) {
  const esc = (v) => `"${String(v ?? '').replace(/"/g, '""')}"`;
  const lines = ['Date,Outcome,Result,BE_Points,Lot,Entry,SL,TP,Legs,Label,Notes'];
  const sorted = [...data.entries].sort((a, b) => a.date !== b.date ? a.date.localeCompare(b.date) : a.id.localeCompare(b.id));
  for (const e of sorted) {
    lines.push([
      e.date,
      e.outcome,
      Number(e.pnl).toFixed(2),
      e.pts !== undefined ? Number(e.pts).toFixed(2) : '',
      esc(e.lot), esc(e.entry), esc(e.sl), esc(e.tp),
      esc(Array.isArray(e.legs) ? e.legs.join('; ') : ''),
      esc(e.detail),
      esc(e.note || data.dailyNotes[e.date] || '')
    ].join(','));
  }
  return '\uFEFF' + lines.join('\n');
}

function setCorsHeaders(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, PUT, PATCH, DELETE, OPTIONS, HEAD');
  const reqHeaders = req.headers['access-control-request-headers'];
  res.setHeader('Access-Control-Allow-Headers', reqHeaders || 'Content-Type, X-Client-Id, ngrok-skip-browser-warning, Cache-Control');
  res.setHeader('Access-Control-Max-Age', '86400');
  if (String(req.headers['access-control-request-private-network'] || '').toLowerCase() === 'true') {
    res.setHeader('Access-Control-Allow-Private-Network', 'true');
  }
}

function sendJson(req, res, status, obj) {
  setCorsHeaders(req, res);
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
    'Content-Length': Buffer.byteLength(body)
  });
  if (req.method === 'HEAD') res.end();
  else res.end(body);
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    let total = 0;
    const chunks = [];
    req.on('data', (chunk) => {
      total += chunk.length;
      if (total > MAX_BODY_BYTES) {
        reject(Object.assign(new Error('Payload too large'), { status: 413 }));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      try {
        const text = Buffer.concat(chunks).toString('utf8');
        resolve(text ? JSON.parse(text) : {});
      } catch {
        reject(Object.assign(new Error('Invalid JSON body'), { status: 400 }));
      }
    });
    req.on('error', reject);
  });
}

function handleSaveData(body, req, res) {
  if (!body || typeof body !== 'object' || Array.isArray(body)) {
    return sendJson(req, res, 400, { ok: false, error: 'Expected JSON object' });
  }
  const force = Boolean(body.force);
  const expectedRev = Number.parseInt(body.expectedRevision, 10);
  if (!force && Number.isInteger(expectedRev) && expectedRev !== currentData.revision) {
    return sendJson(req, res, 409, { ok: false, error: 'conflict', data: currentData });
  }

  const prevCount = currentData.entries.length;
  const isShrinkOrReset = Array.isArray(body.entries) && body.entries.length < prevCount;
  createBackup(currentData, force || isShrinkOrReset);

  const clientId = String(body.lastClientId || req.headers['x-client-id'] || 'unknown');
  const next = {
    version: 7,
    revision: currentData.revision + 1,
    updatedAt: Number(body.updatedAt) || Date.now(),
    hasUserEdits: body.hasUserEdits !== undefined ? Boolean(body.hasUserEdits) : true,
    lastClientId: clientId,
    settings: body.settings ? sanitizeSettings(body.settings, currentData.settings) : currentData.settings,
    entries: Array.isArray(body.entries) ? sanitizeEntries(body.entries) : currentData.entries,
    dailyNotes: body.dailyNotes ? sanitizeDailyNotes(body.dailyNotes) : currentData.dailyNotes,
    journal: body.journal ? sanitizeJournal(body.journal) : currentData.journal
  };

  atomicWriteJson(DATA_FILE, next);
  currentData = next;

  broadcastSSE({
    type: 'update',
    revision: currentData.revision,
    updatedAt: currentData.updatedAt,
    lastClientId: clientId,
    clients: Math.max(1, sseClients.size)
  });

  return sendJson(req, res, 200, {
    ok: true,
    revision: currentData.revision,
    updatedAt: currentData.updatedAt,
    backups: listBackupFiles().length
  });
}

function serveStatic(req, res, pathname) {
  let rel = pathname === '/' ? '/index.html' : pathname;
  try { rel = decodeURIComponent(rel); } catch { return sendJson(req, res, 400, { ok: false, error: 'Bad path' }); }
  rel = rel.replace(/\\/g, '/');

  // Block hidden files, traversal, direct access to ./data, and server/data.json internals
  const segments = rel.split('/').filter(Boolean);
  if (
    segments.some(s => s === '..' || s.startsWith('.')) ||
    (segments[0] && segments[0].toLowerCase() === 'data') ||
    (segments.length === 1 && BLOCKED_STATIC_FILES.has(segments[0].toLowerCase()))
  ) {
    res.writeHead(403, { 'Content-Type': 'text/plain; charset=utf-8' });
    return res.end('Forbidden');
  }

  let filePath = path.resolve(ROOT_DIR, '.' + path.posix.join('/', rel));
  if (!filePath.startsWith(path.resolve(ROOT_DIR))) {
    res.writeHead(403, { 'Content-Type': 'text/plain; charset=utf-8' });
    return res.end('Forbidden');
  }

  if (fs.existsSync(filePath) && fs.statSync(filePath).isDirectory()) {
    filePath = path.join(filePath, 'index.html');
  }
  if (!fs.existsSync(filePath) || !fs.statSync(filePath).isFile()) {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    return res.end('Not found');
  }

  const ext = path.extname(filePath).toLowerCase();
  const mime = MIME_TYPES[ext] || 'application/octet-stream';
  const buf = fs.readFileSync(filePath);
  setCorsHeaders(req, res);
  res.writeHead(200, {
    'Content-Type': mime,
    'Cache-Control': ext === '.html' ? 'no-cache' : 'public, max-age=300',
    'Content-Length': buf.length
  });
  if (req.method === 'HEAD') res.end();
  else res.end(buf);
}

/* ================= HTTP SERVER ================= */
let activePort = PREFERRED_PORT;

const server = http.createServer(async (req, res) => {
  try {
    const parsedUrl = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
    const pathname = parsedUrl.pathname.replace(/\/{2,}/g, '/');

    if (req.method === 'OPTIONS') {
      setCorsHeaders(req, res);
      res.writeHead(204);
      return res.end();
    }

    if (pathname === '/api/health' && (req.method === 'GET' || req.method === 'HEAD')) {
      return sendJson(req, res, 200, {
        ok: true,
        app: 'yuri-trader-journal',
        engine: 'node',
        storage: 'data.json',
        revision: currentData.revision,
        clients: Math.max(1, sseClients.size),
        backups: listBackupFiles().length,
        lanUrls: getLanUrls(activePort),
        host: HOST,
        port: activePort,
        time: new Date().toISOString()
      });
    }

    if (pathname === '/api/data' && (req.method === 'GET' || req.method === 'HEAD')) {
      return sendJson(req, res, 200, currentData);
    }

    if (pathname === '/api/data' && (req.method === 'PUT' || req.method === 'POST')) {
      const body = await readJsonBody(req);
      return handleSaveData(body, req, res);
    }

    if (pathname === '/api/data' && req.method === 'PATCH') {
      const body = await readJsonBody(req);
      return handlePatchData(body, req, res);
    }

    if (pathname === '/api/data' && req.method === 'DELETE') {
      createBackup(currentData, true);
      const clientId = String(req.headers['x-client-id'] || 'reset');
      commitNextState(makeBlankState(clientId), clientId);
      return sendJson(req, res, 200, { ok: true, revision: currentData.revision, updatedAt: currentData.updatedAt, data: currentData });
    }

    if (pathname === '/api/data/merge' && req.method === 'POST') {
      const body = await readJsonBody(req);
      return handleMergeData(body, req, res);
    }

    if (pathname === '/api/entries' && (req.method === 'GET' || req.method === 'HEAD')) {
      return sendJson(req, res, 200, { ok: true, revision: currentData.revision, entries: currentData.entries });
    }

    if (pathname === '/api/entries' && req.method === 'POST') {
      const body = await readJsonBody(req);
      const clean = sanitizeEntries([body])[0];
      if (!clean) return sendJson(req, res, 400, { ok: false, error: 'Entry requires valid YYYY-MM-DD date and numeric pnl' });
      const clientId = String(req.headers['x-client-id'] || 'api-create');
      createBackup(currentData, false);
      const next = { ...currentData, revision: currentData.revision + 1, updatedAt: Date.now(), hasUserEdits: true, lastClientId: clientId, entries: [...currentData.entries, clean] };
      commitNextState(next, clientId);
      return sendJson(req, res, 201, { ok: true, revision: currentData.revision, entry: clean });
    }

    if (pathname.startsWith('/api/entries/')) {
      const id = decodeURIComponent(pathname.slice('/api/entries/'.length));
      if (!id || id.includes('/')) return sendJson(req, res, 400, { ok: false, error: 'Invalid entry id' });
      const idx = currentData.entries.findIndex(e => e.id === id);
      if (req.method === 'PUT' || req.method === 'PATCH') {
        if (idx < 0) return sendJson(req, res, 404, { ok: false, error: 'Entry not found' });
        const body = await readJsonBody(req);
        const mergedRaw = { ...currentData.entries[idx], ...body, id };
        const clean = sanitizeEntries([mergedRaw])[0];
        if (!clean) return sendJson(req, res, 400, { ok: false, error: 'Invalid entry fields' });
        const clientId = String(req.headers['x-client-id'] || 'api-update');
        const entries = [...currentData.entries];
        entries[idx] = clean;
        createBackup(currentData, false);
        const next = { ...currentData, revision: currentData.revision + 1, updatedAt: Date.now(), hasUserEdits: true, lastClientId: clientId, entries };
        commitNextState(next, clientId);
        return sendJson(req, res, 200, { ok: true, revision: currentData.revision, entry: clean });
      }
      if (req.method === 'DELETE') {
        if (idx < 0) return sendJson(req, res, 404, { ok: false, error: 'Entry not found' });
        const clientId = String(req.headers['x-client-id'] || 'api-delete');
        const entries = currentData.entries.filter(e => e.id !== id);
        createBackup(currentData, true);
        const next = { ...currentData, revision: currentData.revision + 1, updatedAt: Date.now(), hasUserEdits: true, lastClientId: clientId, entries };
        commitNextState(next, clientId);
        return sendJson(req, res, 200, { ok: true, revision: currentData.revision, deletedId: id });
      }
    }

    if (pathname.startsWith('/api/daily-notes/')) {
      const date = decodeURIComponent(pathname.slice('/api/daily-notes/'.length));
      if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) return sendJson(req, res, 400, { ok: false, error: 'Invalid date (use YYYY-MM-DD)' });
      const clientId = String(req.headers['x-client-id'] || 'api-note');
      if (req.method === 'PUT' || req.method === 'POST') {
        const body = await readJsonBody(req);
        const text = String(body.note ?? body.text ?? '');
        const dailyNotes = { ...currentData.dailyNotes };
        if (text.trim()) dailyNotes[date] = text;
        else delete dailyNotes[date];
        createBackup(currentData, false);
        const next = { ...currentData, revision: currentData.revision + 1, updatedAt: Date.now(), hasUserEdits: true, lastClientId: clientId, dailyNotes };
        commitNextState(next, clientId);
        return sendJson(req, res, 200, { ok: true, revision: currentData.revision, date, note: dailyNotes[date] || '' });
      }
      if (req.method === 'DELETE') {
        const dailyNotes = { ...currentData.dailyNotes };
        delete dailyNotes[date];
        createBackup(currentData, false);
        const next = { ...currentData, revision: currentData.revision + 1, updatedAt: Date.now(), hasUserEdits: true, lastClientId: clientId, dailyNotes };
        commitNextState(next, clientId);
        return sendJson(req, res, 200, { ok: true, revision: currentData.revision, date });
      }
    }

    if (pathname === '/api/export/json' && req.method === 'GET') {
      setCorsHeaders(req, res);
      const body = JSON.stringify({ ...currentData, exportedAt: new Date().toISOString() }, null, 2);
      res.writeHead(200, {
        'Content-Type': 'application/json; charset=utf-8',
        'Content-Disposition': 'attachment; filename="trading-journal-export.json"',
        'Cache-Control': 'no-store',
        'Content-Length': Buffer.byteLength(body)
      });
      return res.end(body);
    }

    if (pathname === '/api/export/csv' && req.method === 'GET') {
      setCorsHeaders(req, res);
      const csv = buildCsvExport(currentData);
      res.writeHead(200, {
        'Content-Type': 'text/csv; charset=utf-8',
        'Content-Disposition': 'attachment; filename="trading-journal-export.csv"',
        'Cache-Control': 'no-store',
        'Content-Length': Buffer.byteLength(csv)
      });
      return res.end(csv);
    }

    if (pathname === '/api/events' && req.method === 'GET') {
      setCorsHeaders(req, res);
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache, no-transform',
        'Connection': 'keep-alive',
        'X-Accel-Buffering': 'no'
      });
      const cid = parsedUrl.searchParams.get('clientId') || crypto.randomBytes(6).toString('hex');
      sseClients.set(cid, res);
      res.write(`data: ${JSON.stringify({ type: 'hello', revision: currentData.revision, clients: sseClients.size })}\n\n`);
      broadcastSSE({ type: 'clients', clients: sseClients.size });
      req.on('close', () => {
        sseClients.delete(cid);
        broadcastSSE({ type: 'clients', clients: Math.max(1, sseClients.size) });
      });
      return;
    }

    if (pathname === '/api/backups' && req.method === 'GET') {
      const files = listBackupFiles().map(name => {
        const st = fs.statSync(path.join(BACKUP_DIR, name));
        return { name, size: st.size, modifiedAt: st.mtime.toISOString() };
      });
      return sendJson(req, res, 200, { ok: true, backups: files });
    }

    if (pathname === '/api/backup/download' && req.method === 'GET') {
      setCorsHeaders(req, res);
      const body = JSON.stringify(currentData, null, 2);
      res.writeHead(200, {
        'Content-Type': 'application/json; charset=utf-8',
        'Content-Disposition': 'attachment; filename="trading-journal-server-backup.json"',
        'Cache-Control': 'no-store',
        'Content-Length': Buffer.byteLength(body)
      });
      return res.end(body);
    }

    if (pathname === '/api/backups/restore' && req.method === 'POST') {
      const body = await readJsonBody(req);
      const name = path.basename(String(body.name || ''));
      if (!name || !listBackupFiles().includes(name)) {
        return sendJson(req, res, 404, { ok: false, error: 'Backup not found' });
      }
      const restored = JSON.parse(fs.readFileSync(path.join(BACKUP_DIR, name), 'utf8'));
      return handleSaveData({ ...restored, force: true, hasUserEdits: true }, req, res);
    }

    if (pathname.startsWith('/api/')) {
      return sendJson(req, res, 404, { ok: false, error: 'API route not found' });
    }

    if (req.method === 'GET' || req.method === 'HEAD') {
      return serveStatic(req, res, pathname);
    }

    return sendJson(req, res, 405, { ok: false, error: 'Method not allowed' });
  } catch (err) {
    const code = err?.status || 500;
    if (!res.headersSent) sendJson(req, res, code, { ok: false, error: err?.message || 'Server error' });
  }
});

function listenWithFallback(port, attemptsLeft = 20) {
  server.once('error', (err) => {
    if (err.code === 'EADDRINUSE' && attemptsLeft > 0) {
      listenWithFallback(port + 1, attemptsLeft - 1);
      return;
    }
    console.error('[ERROR] Failed to start server:', err.message);
    process.exit(1);
  });
  server.listen(port, HOST, () => {
    activePort = server.address().port;
    const lanUrls = getLanUrls(activePort);
    console.log('');
    console.log('===============================================================');
    console.log('  Trading Journal Sync Server (Node.js · Zero Dependencies)');
    console.log('===============================================================');
    console.log(`  Bind Address : ${HOST}:${activePort}`);
    console.log(`  Local URL    : http://localhost:${activePort}`);
    if (lanUrls.length) {
      lanUrls.forEach((u, i) => console.log(`  LAN / Wi-Fi  : ${u}${i === 0 ? '  (share on same network)' : ''}`));
    }
    console.log(`  Data File    : ./data.json (auto-created)`);
    console.log(`  Backups Dir  : data/backups/ (${listBackupFiles().length} snapshots)`);
    console.log('  CORS / PNA   : Enabled (works with LAN, Cloudflare, ngrok)');
    console.log('  Tunnel Tip   : cloudflared tunnel --url http://localhost:' + activePort);
    console.log('  Press Ctrl+C to stop.');
    console.log('===============================================================');
    console.log('');
    if (OPEN_BROWSER) openBrowserSafe(activePort);
  });
}

process.on('SIGINT', () => {
  console.log('\n[OK] Server stopped cleanly. Your data is saved in ./data.json');
  process.exit(0);
});

listenWithFallback(PREFERRED_PORT);
