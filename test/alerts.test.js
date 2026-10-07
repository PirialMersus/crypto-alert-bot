import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  formatAlertEntry,
  formatConditionShort,
  renderAlertsList
} from '../src/alerts.js';

describe('formatAlertEntry function', () => {
  it('formats regular alert without note', () => {
    const alert = {
      _id: '507f1f77bcf86cd799439011',
      symbol: 'BTC-USDT',
      price: 100000,
      condition: '>',
      type: 'alert'
    };

    const formatted = formatAlertEntry(alert, 0, 95000, null, 'ru');
    assert.ok(formatted.includes('1. BTC-USDT'));
    assert.ok(formatted.includes('Тип: 🔔 Уведомление'));
    assert.ok(formatted.includes('Условие: ⬆️ выше *100000*'));
    assert.ok(formatted.includes('Текущая: *95000*'));
    assert.ok(!formatted.includes('Заметка'));
  });

  it('formats stop-loss alert with proper label and icon', () => {
    const stopLossAlert = {
      _id: '507f1f77bcf86cd799439012',
      symbol: 'ETH-USDT',
      price: 3000,
      condition: '<',
      type: 'sl'
    };

    const formatted = formatAlertEntry(stopLossAlert, 1, 3100, null, 'ru');
    assert.ok(formatted.includes('2. ETH-USDT — 🛑 SL'));
    assert.ok(formatted.includes('Тип: 🛑 Стоп-лосс'));
    assert.ok(formatted.includes('Условие: ⬇️ ниже *3000*'));
  });

  it('formats alert with note and includes localized note header', () => {
    const alertWithNote = {
      _id: '507f1f77bcf86cd799439013',
      symbol: 'SOL-USDT',
      price: 250,
      condition: '>',
      type: 'alert',
      note: 'сильный уровень сопротивления'
    };

    const formattedRu = formatAlertEntry(alertWithNote, 0, 240, null, 'ru');
    assert.ok(formattedRu.includes('💬 Заметка: _сильный уровень сопротивления_'));

    const formattedEn = formatAlertEntry(alertWithNote, 0, 240, null, 'en');
    assert.ok(formattedEn.includes('💬 Note: _сильный уровень сопротивления_'));
  });

  it('cleans markdown special characters from note to prevent telegram parsing error', () => {
    const alertWithSpecialChars = {
      _id: '507f1f77bcf86cd799439014',
      symbol: 'TON-USDT',
      price: 8,
      condition: '>',
      type: 'alert',
      note: 'продавать *сейчас* _срочно_ `тест` [ссылка]'
    };

    const formatted = formatAlertEntry(alertWithSpecialChars, 0, 7.5, null, 'ru');
    assert.ok(!formatted.includes('*сейчас*'));
    assert.ok(!formatted.includes('_срочно_'));
    assert.ok(!formatted.includes('`тест`'));
    assert.ok(formatted.includes('продавать сейчас срочно тест ссылка'));
  });

  it('calculates remaining distance percentage when current price is available', () => {
    const alert = {
      _id: '507f1f77bcf86cd799439015',
      symbol: 'BTC-USDT',
      price: 100000,
      condition: '>',
      type: 'alert'
    };

    const formatted = formatAlertEntry(alert, 0, 90000, null, 'ru');
    assert.ok(formatted.includes('осталось 10.00%'));
  });
});

describe('formatConditionShort function', () => {
  it('formats above condition with formatted number', () => {
    const alert = { condition: '>', price: 95500 };
    assert.equal(formatConditionShort(alert, 'ru'), '⬆️ выше 95500');
    assert.equal(formatConditionShort(alert, 'en'), '⬆️ when above 95500');
  });

  it('formats below condition with formatted number', () => {
    const alert = { condition: '<', price: 82000 };
    assert.equal(formatConditionShort(alert, 'ru'), '⬇️ ниже 82000');
    assert.equal(formatConditionShort(alert, 'en'), '⬇️ when below 82000');
  });
});

describe('renderAlertsList empty list behavior', () => {
  it('returns valid two-dimensional inline keyboard buttons when alerts are empty', async () => {
    const nonExistentUserId = 999999999999;
    const result = await renderAlertsList(nonExistentUserId, { fast: true, lang: 'ru' });

    assert.equal(result.pageCount, 1);
    assert.ok(Array.isArray(result.pages));
    assert.equal(result.pages.length, 1);

    const firstPage = result.pages[0];
    assert.equal(firstPage.text, 'У тебя нет активных алертов.');
    assert.ok(Array.isArray(firstPage.buttons));
    assert.ok(Array.isArray(firstPage.buttons[0]));
    assert.equal(firstPage.buttons[0][0].callback_data, 'alerts_history');
    assert.equal(firstPage.buttons[0][0].text, '📜 История уведомлений');
  });
});
