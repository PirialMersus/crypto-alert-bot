// test/marketReportTime.test.js
import test from 'node:test';
import assert from 'node:assert/strict';
import { bot } from '../src/bot.js';
import { client } from '../src/db/db.js';
import { buildMorningReportParts, buildShortReportParts } from '../src/utils/marketMonitor.js';

const at = Date.UTC(2026, 11, 22, 8, 11);
const ruFooter = '\n📊 Данные на: <b>22.12.2026, 10:11 по Киеву</b> (данные обновляются каждые 55 минут)';
const enFooter = '\n📊 As of: <b>22/12/2026, 10:11 Kyiv time</b> (data is updated every 55 minutes)';

test('short and full reports use the snapshot timestamp and the same localized cadence', async () => {
  for (const [lang, expected] of [['ru', ruFooter], ['en', enFooter]]) {
    const args = [{}, lang, '01.01.2000, 01:00', at];
    assert.equal(buildShortReportParts(...args).footerHtml, expected);
    const full = await buildMorningReportParts(...args);
    assert.equal(full.footerHtml, expected);
    assert.ok(full.fullHtml.endsWith(expected));
  }
});

test('legacy Kyiv and offset ISO timestamps keep the same summer time across midnight', () => {
  for (const saved of ['02.07.2026, 00:05', '2026-07-01T22:05:00+01:00']) {
    const { footerHtml } = buildShortReportParts({}, 'en', saved);
    assert.equal(footerHtml, enFooter.replace('22/12/2026, 10:11', '02/07/2026, 00:05'));
  }
});

test('missing or invalid timestamps are not reported as the current time', () => {
  for (const saved of ['', 'invalid', '31.02.2026, 10:11', '2026-12-22']) {
    const { footerHtml } = buildShortReportParts({}, 'ru', saved);
    assert.equal(footerHtml, ruFooter.replace('22.12.2026, 10:11 по Киеву', '—'));
  }
});

test('the Telegram short-report button and callback both return the stored snapshot time', async t => {
  const snapshot = { _id:'dot:time', at, snapshots: { BTC: { price: 100 } }, gemini: {} };
  const cursor = {
    sort() { return this; },
    limit() { return this; },
    async next() { return snapshot; },
    async hasNext() { return false; }
  };
  t.mock.method(client, 'db', () => ({ collection: () => ({ find: () => cursor }) }));
  const reports = [];
  t.mock.method(Object.getPrototypeOf(bot.telegram), 'callApi', async (method, body) => {
    if (method === 'getMe') return { id: 9, is_bot: true, first_name: 'Bot', username: 'report_test_bot' };
    if (method === 'sendMessage' || method === 'editMessageText') reports.push([method, body.text]);
    return true;
  });
  const from = { id: 42, first_name: 'Test', is_bot: false, language_code: 'ru' };
  const message = { message_id: 1, chat: { id: 42, type: 'private' }, from, text: '📈 Краткий отчёт' };
  await bot.handleUpdate({ update_id: 1, message });
  await bot.handleUpdate({
    update_id: 2,
    callback_query: { id: 'click', chat_instance: '1', from, message, data: 'market_short|sdot:time' }
  });
  assert.deepEqual(reports.map(([method]) => method), ['sendMessage', 'editMessageText']);
  for (const [, text] of reports) {
    assert.ok(text.includes('КРАТКИЙ ОТЧЕТ'));
    assert.ok(text.endsWith(ruFooter));
  }
});
