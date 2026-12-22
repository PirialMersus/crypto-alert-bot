// test/reportQuality.test.js
import test from 'node:test'
import assert from 'node:assert/strict'
import { ObjectId } from 'mongodb'
import { bot } from '../src/bot.js'
import { client } from '../src/db/db.js'
import { keyFor,filterFor,parseAction,actionId,freshness,reportKeys } from '../src/utils/reportSnapshot.js'
import { buildShortReportParts,buildMorningReportParts,getMarketSnapshot } from '../src/utils/marketMonitor.js'
const now=Date.now()
const old={_id:'dot:100',at:now-7*3600000,meta:{schemaVersion:2,fgiDeltaPoints:3},snapshots:{BTC:{price:100,fgiValue:12}},btcDominancePct:52,btcDominanceDeltaPp:2,spx:{price:102,pct:2,src:'^GSPC',session:'2026-12-21'},gemini:{ru:{text:'OLD_FIXTURE'}}}
const latest={...old,_id:'dot:101',at:now,snapshots:{BTC:{price:500,fgiValue:0}},gemini:{ru:{text:'NEW_FIXTURE'}}}
const fakeDb=(t,docs)=>{const calls=[]
 t.mock.method(client,'db',()=>({collection:()=>({find(query){calls.push(query);const selected=query._id ? docs.find(d=>d._id===query._id) : docs.at(-1);return {sort(){return this},limit(){return this},async next(){return selected}}}})}))
 return calls
}
test('RU/EN details label sentiment in points and real instrument; distinguish no data from zero and warn on stale',async()=>{
 for(const lang of ['ru','en']){
 const missing=buildShortReportParts({BTC:{fgiValue:null}},lang,'',old.at,{}).shortHtml
 assert.doesNotMatch(missing,/Экстремальный|Extreme fear|0\.00%|→ —/)
 assert.match(missing,lang==='ru'?/устарел/:/Stale/);assert.match(missing,/PAXG/)
 const real=buildShortReportParts({},lang,'',now,{fgiNow:0,fgiDelta:0,btcDominancePct:52,btcDominanceDeltaPp:2}).shortHtml
 assert.match(real,/0\/100/);assert.match(real,/\+2\.00 (п\.п\.|pp)/)
 const full=await buildMorningReportParts({BTC:{price:100,rsi14:null,fgiValue:null}},lang,'',old.at,{spx:old.spx})
 assert.match(full.headHtml,/2026-12-21/);assert.match(full.headHtml,lang==='ru'?/предыдущему закрытию/:/previous close/)
 assert.match(full.fullHtml,lang==='ru'?/недостаточно данных/:/insufficient data/)
 }
})
test('dot string IDs and Mongo OIDs round trip, legacy callbacks do not silently select latest',()=>{
 const o=new ObjectId()
 assert.equal(filterFor(keyFor({_id:o}))._id.toHexString(),o.toHexString())
 assert.deepEqual(filterFor(keyFor(old)),{_id:'dot:100'})
 for (const page of ['short','full','guide']) {
  const kb=reportKeys(false,{key:keyFor(old)},page).inline_keyboard.flat()
  assert.ok(kb.every(b=>b.callback_data.endsWith('|sdot:100')&&!/обновить|refresh/i.test(b.text)))
 }
 assert.deepEqual(parseAction('market_ai'),{action:'market_ai',key:null})
 assert.equal(filterFor('o123'),null);assert.equal(freshness(now,false,now+66*60000),'⚠️ Снимок устарел: 66 мин назад')
})
test('pinned query never borrows latest or legacy AI, no fallback DB walk',async t=>{
 const legacy={...old,_id:'dot:99',meta:{},spx:{src:'SPY',price:999,pct:0},oiCvd:{BTC:{oiChangePct:0}},gemini:latest.gemini}
 const calls=fakeDb(t,[legacy,old,latest])
 const read=key=>getMarketSnapshot(['BTC'],key)
 assert.equal((await read(keyFor(old))).gemini.ru.text,'OLD_FIXTURE')
 assert.equal((await read('sdot:missing')).ok,false)
 const snap=await read(keyFor(legacy))
 assert.deepEqual([snap.spx,snap.oiCvdBTC,snap.gemini,snap.btcDominanceDeltaPp],[null,null,null,null])
 assert.deepEqual(calls.map(q=>q._id),['dot:100','dot:missing','dot:99'])
})
test('Telegram AI button on older message, expired button and unpinned old buttons',async t=>{
 fakeDb(t,[old,latest]);const sends=[],alerts=[]
 t.mock.method(Object.getPrototypeOf(bot.telegram),'callApi',async(method,body)=>{
 if(method==='getMe')return {id:9,is_bot:true,first_name:'Bot',username:'fixture_bot'}
 if(method==='sendMessage')sends.push(body.text)
 if(method==='answerCallbackQuery')alerts.push(body.text || '')
 return true})
 const from={id:531,is_bot:false,first_name:'Test'},message={message_id:1,date:Math.floor(now/1000),from,chat:{id:531,type:'private'},text:'fixture'}
 const hit=(data,id)=>bot.handleUpdate({update_id:id,callback_query:{id:String(id),chat_instance:'1',from,message,data}})
 await hit(actionId('market_ai',{key:keyFor(old)}),1)
 assert.ok(sends.some(x=>x.includes('OLD_FIXTURE')));assert.ok(sends.every(x=>!x.includes('NEW_FIXTURE')))
 await hit('market_ai|sdot:missing',2);await hit('market_ai',3)
 assert.equal(alerts.filter(x=>/недоступен|unavailable/i.test(x)).length,2)
})
