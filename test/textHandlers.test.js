import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { registerTextHandlers } from '../src/utils/textHandlers.js';

function createMockBot() {
  const textHandlers = [];
  return {
    on: (event, handler) => {
      if (event === 'text') textHandlers.push(handler);
    },
    textHandlers
  };
}

describe('textHandlers alert creation flow', () => {
  it('ask_sl step transitions to alert_note step with ask note keyboard when user skips SL', async () => {
    const mockBot = createMockBot();
    registerTextHandlers(mockBot);
    const mainHandler = mockBot.textHandlers[1];

    let lastReplyMessage = '';
    let lastReplyMarkup = null;

    const mockContext = {
      from: { id: 112233 },
      message: { text: '⏭️ Без SL' },
      session: {
        step: 'ask_sl',
        symbol: 'BTC-USDT',
        alertCondition: '>',
        alertPrice: 100000
      },
      reply: async (message, markup) => {
        lastReplyMessage = message;
        lastReplyMarkup = markup;
      }
    };

    await mainHandler(mockContext);

    assert.equal(mockContext.session.step, 'alert_note');
    assert.equal(mockContext.session.hasSl, false);
    assert.ok(lastReplyMessage.includes('Добавить заметку к уведомлению?'));
    assert.ok(lastReplyMarkup?.reply_markup);
    assert.deepEqual(lastReplyMarkup.reply_markup.keyboard[0], [{ text: '⏭️ Без заметки' }]);
  });

  it('ask_sl step transitions to sl_price step when user requests stop-loss', async () => {
    const mockBot = createMockBot();
    registerTextHandlers(mockBot);
    const mainHandler = mockBot.textHandlers[1];

    let lastReplyMessage = '';

    const mockContext = {
      from: { id: 112233 },
      message: { text: '🛑 Добавить SL' },
      session: {
        step: 'ask_sl',
        symbol: 'BTC-USDT',
        alertCondition: '>',
        alertPrice: 100000
      },
      reply: async (message) => {
        lastReplyMessage = message;
      }
    };

    await mainHandler(mockContext);

    assert.equal(mockContext.session.step, 'sl_price');
    assert.ok(lastReplyMessage.includes('Введи цену стоп-лосса:'));
  });

  it('sl_price step validates number and transitions to alert_note step', async () => {
    const mockBot = createMockBot();
    registerTextHandlers(mockBot);
    const mainHandler = mockBot.textHandlers[1];

    let lastReplyMessage = '';
    let lastReplyMarkup = null;

    const mockContext = {
      from: { id: 112233 },
      message: { text: '95000' },
      session: {
        step: 'sl_price',
        symbol: 'BTC-USDT',
        alertCondition: '>',
        alertPrice: 100000
      },
      reply: async (message, markup) => {
        lastReplyMessage = message;
        lastReplyMarkup = markup;
      }
    };

    await mainHandler(mockContext);

    assert.equal(mockContext.session.step, 'alert_note');
    assert.equal(mockContext.session.hasSl, true);
    assert.equal(mockContext.session.slPrice, 95000);
    assert.ok(lastReplyMessage.includes('Добавить заметку к уведомлению?'));
    assert.ok(lastReplyMarkup);
  });

  it('sl_price rejects invalid number', async () => {
    const mockBot = createMockBot();
    registerTextHandlers(mockBot);
    const mainHandler = mockBot.textHandlers[1];

    let lastReplyMessage = '';

    const mockContext = {
      from: { id: 112233 },
      message: { text: 'not_a_number' },
      session: {
        step: 'sl_price',
        symbol: 'BTC-USDT',
        alertCondition: '>',
        alertPrice: 100000
      },
      reply: async (message) => {
        lastReplyMessage = message;
      }
    };

    await mainHandler(mockContext);

    assert.equal(mockContext.session.step, 'sl_price');
    assert.ok(lastReplyMessage.includes('Введите корректное число'));
  });

  it('alert_note step cancels alert creation upon cancel text', async () => {
    const mockBot = createMockBot();
    registerTextHandlers(mockBot);
    const mainHandler = mockBot.textHandlers[1];

    let lastReplyMessage = '';

    const mockContext = {
      from: { id: 112233 },
      message: { text: '↩️ Отмена' },
      session: {
        step: 'alert_note',
        symbol: 'BTC-USDT',
        alertCondition: '>',
        alertPrice: 100000,
        hasSl: false
      },
      reply: async (message) => {
        lastReplyMessage = message;
      }
    };

    await mainHandler(mockContext);

    assert.deepEqual(mockContext.session, {});
    assert.ok(lastReplyMessage.includes('Отмена ✅'));
  });
});
