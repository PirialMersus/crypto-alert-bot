import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  fmtNum,
  formatChangeWithIcons,
  padLabel,
  splitMessage,
  geminiToHtml,
  mdBoldToHtml,
  buildCancelButton,
  buildDirectionKeyboard,
  buildAskSlKeyboard,
  buildAskNoteKeyboard,
  getMainMenuSync,
  formatSurpriseMessage
} from '../src/utils/utils.js';

describe('fmtNum function', () => {
  it('formats large numbers without decimal digits', () => {
    assert.equal(fmtNum(12345), '12345');
    assert.equal(fmtNum(1000), '1000');
  });

  it('formats whole numbers as integer string', () => {
    assert.equal(fmtNum(42), '42');
    assert.equal(fmtNum(0), '0');
  });

  it('formats floating point numbers between 1 and 1000 with up to 4 decimal places', () => {
    assert.equal(fmtNum(12.3456), '12.3456');
    assert.equal(fmtNum(12.3000), '12.3');
  });

  it('formats small numbers below 1 with up to 6 significant digits', () => {
    assert.equal(fmtNum(0.001234), '0.001234');
    assert.equal(fmtNum(0.0000567), '0.0000567');
  });

  it('returns placeholder for non-finite values', () => {
    assert.equal(fmtNum(NaN), '—');
    assert.equal(fmtNum(Infinity), '—');
    assert.equal(fmtNum(-Infinity), '—');
    assert.equal(fmtNum(null), '—');
    assert.equal(fmtNum(undefined), '—');
  });
});

describe('formatChangeWithIcons function', () => {
  it('formats positive percentage with plus and growth chart emoji', () => {
    assert.equal(formatChangeWithIcons(5.25), '+5.25% 📈');
  });

  it('formats negative percentage with minus and down chart emoji', () => {
    assert.equal(formatChangeWithIcons(-3.8), '-3.80% 📉');
  });

  it('formats zero percentage without emoji', () => {
    assert.equal(formatChangeWithIcons(0), '+0.00%');
  });
});

describe('padLabel function', () => {
  it('appends non-breaking spaces if string is shorter than target length', () => {
    const result = padLabel('short', 10);
    assert.equal(result.length, 10);
    assert.ok(result.startsWith('short'));
  });

  it('returns original string if already equal or longer than target length', () => {
    const longString = 'this_is_a_very_long_string';
    assert.equal(padLabel(longString, 10), longString);
  });
});

describe('splitMessage function', () => {
  it('returns single item for short message', () => {
    const chunks = splitMessage('Hello world', 50);
    assert.deepEqual(chunks, ['Hello world']);
  });

  it('splits long message by newline boundary when possible', () => {
    const message = 'first line\nsecond line\nthird line';
    const chunks = splitMessage(message, 15);
    assert.ok(chunks.length > 1);
    assert.equal(chunks.join(''), message);
  });
});

describe('markdown and html conversion utilities', () => {
  it('mdBoldToHtml converts double asterisks to bold tag', () => {
    assert.equal(mdBoldToHtml('**important**'), '<b>important</b>');
  });

  it('geminiToHtml escapes html special characters and converts markdown', () => {
    const input = '<b>test & verify</b>\n# Header\n**bold**';
    const output = geminiToHtml(input);
    assert.ok(output.includes('&lt;b&gt;test &amp; verify&lt;/b&gt;'));
    assert.ok(output.includes('<b>Header</b>'));
    assert.ok(output.includes('<b>bold</b>'));
  });
});

describe('keyboard builders', () => {
  it('buildCancelButton creates localized cancel buttons', () => {
    assert.deepEqual(buildCancelButton('ru'), { text: '↩️ Отмена' });
    assert.deepEqual(buildCancelButton('en'), { text: '↩️ Cancel' });
    assert.deepEqual(buildCancelButton('en-US'), { text: '↩️ Cancel' });
  });

  it('buildDirectionKeyboard creates 2x1 grid plus cancel button', () => {
    const ruKeyboard = buildDirectionKeyboard('ru');
    assert.ok(ruKeyboard.resize_keyboard);
    assert.equal(ruKeyboard.keyboard.length, 2);
    assert.deepEqual(ruKeyboard.keyboard[0], [
      { text: '⬆️ Когда выше' },
      { text: '⬇️ Когда ниже' }
    ]);
    assert.deepEqual(ruKeyboard.keyboard[1], [{ text: '↩️ Отмена' }]);

    const enKeyboard = buildDirectionKeyboard('en');
    assert.deepEqual(enKeyboard.keyboard[0], [
      { text: '⬆️ When above' },
      { text: '⬇️ When below' }
    ]);
  });

  it('buildAskSlKeyboard creates add/skip stop-loss buttons and cancel button', () => {
    const ruKeyboard = buildAskSlKeyboard('ru');
    assert.ok(ruKeyboard.resize_keyboard);
    assert.deepEqual(ruKeyboard.keyboard[0], [
      { text: '🛑 Добавить SL' },
      { text: '⏭️ Без SL' }
    ]);
    assert.deepEqual(ruKeyboard.keyboard[1], [{ text: '↩️ Отмена' }]);

    const enKeyboard = buildAskSlKeyboard('en');
    assert.deepEqual(enKeyboard.keyboard[0], [
      { text: '🛑 Add SL' },
      { text: '⏭️ Skip SL' }
    ]);
  });

  it('buildAskNoteKeyboard creates skip note button and cancel button', () => {
    const ruKeyboard = buildAskNoteKeyboard('ru');
    assert.ok(ruKeyboard.resize_keyboard);
    assert.deepEqual(ruKeyboard.keyboard[0], [{ text: '⏭️ Без заметки' }]);
    assert.deepEqual(ruKeyboard.keyboard[1], [{ text: '↩️ Отмена' }]);

    const enKeyboard = buildAskNoteKeyboard('en');
    assert.deepEqual(enKeyboard.keyboard[0], [{ text: '⏭️ Skip note' }]);
    assert.deepEqual(enKeyboard.keyboard[1], [{ text: '↩️ Cancel' }]);
  });

  it('getMainMenuSync generates appropriate menu buttons', () => {
    const menuRu = getMainMenuSync(12345, 'ru');
    assert.ok(menuRu.reply_markup);
    assert.ok(Array.isArray(menuRu.reply_markup.keyboard));
    const flatRuButtons = menuRu.reply_markup.keyboard.flat().map(button => button.text);
    assert.ok(flatRuButtons.includes('➕ Создать'));
    assert.ok(flatRuButtons.includes('📋 Мои уведомления'));

    const menuEn = getMainMenuSync(12345, 'en');
    const flatEnButtons = menuEn.reply_markup.keyboard.flat().map(button => button.text);
    assert.ok(flatEnButtons.includes('➕ Create alert'));
    assert.ok(flatEnButtons.includes('📋 My alerts'));
  });
});

describe('formatSurpriseMessage', () => {
  it('formats surprise message with localized title and remaining minutes', () => {
    const mockSurprise = {
      content: {
        ru: { title: 'Сюрприз дня', text: 'Интересный факт о крипте' },
        en: { title: 'Surprise of the day', text: 'Crypto fact' }
      }
    };

    const ruFormatted = formatSurpriseMessage(mockSurprise, 'ru', 15);
    assert.ok(ruFormatted.includes('<b>Сюрприз дня</b>'));
    assert.ok(ruFormatted.includes('Интересный факт о крипте'));
    assert.ok(ruFormatted.includes('15 минут'));

    const enFormatted = formatSurpriseMessage(mockSurprise, 'en', 20);
    assert.ok(enFormatted.includes('<b>Surprise of the day</b>'));
    assert.ok(enFormatted.includes('Crypto fact'));
    assert.ok(enFormatted.includes('20 minutes'));
  });
});
