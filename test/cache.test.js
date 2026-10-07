import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  alertsCache,
  invalidateUserAlertsCache,
  resolveUserLang,
  getUserAlertLimit,
  DEFAULT_ALERT_LIMIT
} from '../src/cache.js';

describe('cache and user settings', () => {
  it('invalidateUserAlertsCache removes cached user alerts', () => {
    const testUserId = 777123;
    alertsCache.set(testUserId, { alerts: [{ symbol: 'BTC-USDT' }], time: Date.now() });
    assert.ok(alertsCache.has(testUserId));

    invalidateUserAlertsCache(testUserId);
    assert.equal(alertsCache.has(testUserId), false);
  });

  it('resolveUserLang resolves language from fallback arguments when db is absent', async () => {
    const langFromContext = await resolveUserLang(999999, 'en-US', null);
    assert.equal(langFromContext, 'en');

    const langFromUserCode = await resolveUserLang(999999, null, 'en-GB');
    assert.equal(langFromUserCode, 'en');

    const defaultLang = await resolveUserLang(999999, null, null);
    assert.equal(defaultLang, 'ru');
  });

  it('getUserAlertLimit returns default limit when no custom limit is set', async () => {
    const limit = await getUserAlertLimit(999999999);
    assert.equal(limit, DEFAULT_ALERT_LIMIT);
  });
});
