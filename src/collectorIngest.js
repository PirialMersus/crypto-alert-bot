// src/collectorIngest.js
import express from 'express';
import { validVersion2 } from './marketPayload.js';
import { createHash, timingSafeEqual } from 'node:crypto';

const HOUR = 3600000;
const SLOT = 55 * 60000;
const SYMBOLS = ['BTC', 'ETH', 'PAXG'];
const KEYS = ['snapshots', 'oiCvd', 'capTop', 'oiCvdPeriod', 'oiCvdLimit', 'btcDominancePct', 'btcDominanceDelta', 'btcDominanceDeltaRelativePct', 'btcDominanceDeltaPp', 'spx', 'totals', 'macro', 'meta', 'cryptoquant', 'gemini'];
const digest = value => createHash('sha256').update(value).digest();
const plain = value => value !== null && typeof value === 'object' && !Array.isArray(value);
const finite = value => typeof value === 'number' && Number.isFinite(value);
const safe = (value, depth = 0) => {
  if (depth > 12) return false;
  if (value === null || typeof value === 'boolean') return true;
  if (typeof value === 'number') return Number.isFinite(value);
  if (typeof value === 'string') return value.length <= 20000;
  if (Array.isArray(value)) return value.length <= 150 && value.every(item => safe(item, depth + 1));
  return plain(value) && Object.entries(value).every(([key, val]) =>
    !key.startsWith('$') && !key.includes('.') && !['__proto__', 'prototype', 'constructor'].includes(key) && safe(val, depth + 1));
};

export function createCollectorRouter({ secret, mode = 'test', getCollection, now = Date.now } = {}) {
  const router = express.Router();
  router.use((req, res, next) => {
    if (typeof secret !== 'string' || secret.length < 32 || !['test', 'live'].includes(mode)) return res.status(503).json({ ok: false, error: 'disabled' });
    const token = req.get('authorization')?.match(/^Bearer (.+)$/)?.[1] || '';
    if (!token || !timingSafeEqual(digest(token), digest(secret))) return res.status(401).json({ ok: false, error: 'unauthorized' });
    res.set('Cache-Control', 'no-store');
    next();
  });
  router.get('/history', async (_req, res) => {
    try {
      const collection = getCollection('history');
      if (!collection) return res.status(503).json({ ok: false, error: 'db_unavailable' });
      const docs = await collection.find({ at: { $gte: now() - 48 * HOUR } }, { projection: { at: 1, snapshots: 1, spx: 1, btcDominancePct: 1, meta: 1, totals: 1, oiCvd: 1 } }).sort({ at: -1 }).limit(100).toArray();
      res.json({ ok: true, mode, docs });
    } catch {
      res.status(503).json({ ok: false, error: 'db_unavailable' });
    }
  });
  router.post('/snapshot', express.json({ limit: '128kb', strict: true }), async (req, res) => {
    const input = req.body;
    const at = input?.at;
    const current = now();
    if (!plain(input) || !safe(input) || !finite(at) || at < current - 15 * 60000 || at > current + 60000 ||
      (input.meta?.schemaVersion === 2 && !validVersion2(input)) ||
      !plain(input.snapshots) || !SYMBOLS.every(s => finite(input.snapshots[s]?.price) && input.snapshots[s].price > 0) ||
      !plain(input.oiCvd) || !plain(input.capTop) || !Array.isArray(input.capTop.absTop10) ||
      ((input.btcDominancePct !== null || input.meta?.schemaVersion !== 2) && (!finite(input.btcDominancePct) || input.btcDominancePct <= 0 || input.btcDominancePct > 100)) ||
      !plain(input.totals) || !['total', 'total2', 'total3'].every(k => finite(input.totals[k]) && input.totals[k] > 0) ||
      !(input.totals.total >= input.totals.total2 && input.totals.total2 >= input.totals.total3)) {
      return res.status(400).json({ ok: false, error: 'invalid_snapshot' });
    }
    const id = mode === 'test' ? 'dot-test:' + at : 'dot:' + Math.floor(at / SLOT);
    const doc = Object.fromEntries(KEYS.filter(k => Object.hasOwn(input, k)).map(k => [k, input[k]]));
    doc._id = id;
    doc.at = at;
    doc.atIsoKyiv = new Intl.DateTimeFormat('ru-RU', { timeZone: 'Europe/Kyiv', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' }).format(new Date(at));
    doc.expireAt = new Date(at + 48 * HOUR);
    doc.source = 'dot';
    if (mode === 'test') doc.test = true;
    try {
      const collection = getCollection(mode);
      if (!collection) return res.status(503).json({ ok: false, error: 'db_unavailable' });
      const result = await collection.updateOne({ _id: id }, { $setOnInsert: doc }, { upsert: true });
      const saved = await collection.findOne({ _id: id }, { projection: { _id: 1, at: 1, source: 1 } });
      if (!saved || saved.source !== 'dot') return res.status(503).json({ ok: false, error: 'write_unverified' });
      res.status(result.upsertedCount ? 201 : 200).json({ ok: true, id: saved._id, at: saved.at, duplicate: !result.upsertedCount, mode });
    } catch {
      res.status(503).json({ ok: false, error: 'db_unavailable' });
    }
  });
  router.use((err, _req, res, _next) => {
    res.status(err?.type === 'entity.too.large' ? 413 : 400).json({ ok: false, error: 'invalid_body' });
  });
  return router;
}
