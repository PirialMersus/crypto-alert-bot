// src/utils/reportSnapshot.js
import { ObjectId } from 'mongodb'
const actions = new Set(['market_ai','market_help','market_full','market_short'])
export function keyFor(doc) {
  if (doc?._id instanceof ObjectId) return 'o'+doc._id.toHexString()
  if (typeof doc?._id === 'string' && /^[a-z0-9:_-]{1,42}$/i.test(doc._id)) return 's'+doc._id
  return null
}
export function filterFor(key) {
  if (typeof key !== 'string') return null
  if (/^o[0-9a-f]{24}$/.test(key)) return {_id:new ObjectId(key.slice(1))}
  if (/^s[a-z0-9:_-]{1,42}$/i.test(key)) return {_id:key.slice(1)}
  return null
}
export function parseAction(data) {
  if (typeof data !== 'string') return null
  const [action,key] = data.split('|')
  return actions.has(action) ? {action,key:filterFor(key) && data === action+'|'+key ? key : null} : null
}
export const actionId = (name,snap) => name+'|'+(snap.key || '')
export const gone = en => en ? 'This snapshot is unavailable. Open a new report from the menu.' : 'Этот снимок недоступен. Открой новый отчёт из меню.'
export function freshness(at,en,now=Date.now()) {
  if (!Number.isFinite(at) || at <= 0) return ''
  const minutes = Math.max(0,Math.floor((now-at)/60000))
  const age = en ? minutes+' min ago' : minutes+' мин назад'
  if (minutes <= 65) return '🕒 '+age
  return en ? '⚠️ Stale snapshot: '+age : '⚠️ Снимок устарел: '+age
}

export function reportKeys(en,snap,page) {
  const button = (action,ru,text) => ({text:en?text:ru,callback_data:actionId(action,snap)})
  const navigation = page === 'short' ? button('market_full','Полный отчёт','Full report') : button('market_short','Краткий отчёт','Short report')
  return {inline_keyboard:[[navigation,button('market_ai','Рекомендации ИИ','AI analysis')],[page === 'guide' ? button('market_full','Полный отчёт','Full report') : button('market_help','Справка','Guide')]]}
}
