// test/collectorIngest.test.js
import test from 'node:test';
import assert from 'node:assert/strict';
import express from 'express';
import { createCollectorRouter } from '../src/collectorIngest.js';

const now = 1797926000000;
const secret = 'a'.repeat(64);
const snapshot = { at: now, snapshots: { BTC:{price:44000}, ETH:{price:1400}, PAXG:{price:3500} }, oiCvd:{}, capTop:{absTop10:[]}, btcDominancePct:54, totals:{total:100,total2:40,total3:25} };

async function withRouter(options, run) {
  const saved = new Map();
  const calls = [];
  const collection = {
    updateOne: async (filter, update) => { calls.push('write'); if (saved.has(filter._id)) return {upsertedCount:0}; saved.set(filter._id,update.$setOnInsert);return {upsertedCount:1} },
    findOne: async filter => saved.get(filter._id),
    find: () => ({ sort: () => ({limit: () => ({toArray: async () => [{at:now}]})}) })
  };
  const app=express();
  app.use('/internal/collector',createCollectorRouter({secret,now:()=>now,getCollection:key=>{calls.push(key);return collection},...options}));
  const s=app.listen(0,'127.0.0.1');
  await new Promise(resolve=>s.once('listening',resolve));
  const url='http://127.0.0.1:'+s.address().port+'/internal/collector';
  const send=(body,token=secret)=>fetch(url+'/snapshot',{method:'POST',headers:{authorization:'Bearer '+token,'content-type':'application/json'},body:JSON.stringify(body)});
  try { await run({send,saved,calls,url}) } finally {await new Promise(resolve=>s.close(resolve))}
}
test('route is disabled without an ingest secret',()=>withRouter({secret:undefined},async({send,calls})=>{assert.equal((await send(snapshot)).status,503);assert.equal(calls.length,0)}));
test('wrong credentials cannot write',()=>withRouter({},async({send,calls})=>{assert.equal((await send(snapshot,'wrong')).status,401);assert.equal(calls.length,0)}));
test('malformed and stale snapshots cannot write',()=>withRouter({},async({send,calls})=>{assert.equal((await send({...snapshot,at:now-3600000})).status,400);assert.equal((await send({...snapshot,snapshots:{BTC:{price:1}}})).status,400);assert.equal((await send({...snapshot,meta:{'$set':1}})).status,400);assert.equal(calls.length,0)}));
test('test mode writes once and confirms readback',()=>withRouter({},async({send,saved,calls})=>{const a=await send(snapshot);assert.equal(a.status,201);const j=await a.json();assert.equal(j.mode,'test');assert.equal(j.duplicate,false);const b=await send(snapshot);assert.equal(b.status,200);assert.equal((await b.json()).duplicate,true);assert.equal(saved.size,1);assert.equal(saved.get(j.id).test,true);assert.ok(saved.get(j.id).expireAt instanceof Date);assert.deepEqual(calls,['test','write','test','write'])}));
test('live mode must be explicitly enabled',()=>withRouter({mode:'live'},async({send,saved,calls})=>{const a=await send(snapshot);assert.equal(a.status,201);const j=await a.json();assert.equal(j.mode,'live');assert.equal(saved.get(j.id).test,undefined);assert.equal(calls[0],'live')}));
test('history access is protected but available for authenticated client',()=>withRouter({},async({url,calls})=>{assert.equal((await fetch(url+'/history')).status,401);const r=await fetch(url+'/history',{headers:{authorization:'Bearer '+secret}});assert.equal(r.status,200);assert.deepEqual((await r.json()).docs,[{at:now}]);assert.deepEqual(calls,['history'])}));

test('test snapshots within the same slot stay distinct',()=>withRouter({},async({send,saved})=>{const a=await send(snapshot);const b=await send({...snapshot,at:now-1000});assert.equal(a.status,201);assert.equal(b.status,201);assert.equal(saved.size,2)}));

test('v2 persists explicit pp and relative units, allows missing dominance, and rejects malformed windows/leader rows',()=>withRouter({},async({send,saved})=>{
 const end=Math.floor(now/300000)*300000,window={windowStart:end-1800000,windowEnd:end}
 const v2={...snapshot,meta:{schemaVersion:2},btcDominancePct:52,btcDominanceDeltaPp:2,btcDominanceDeltaRelativePct:4,oiCvd:{BTC:{...window,oiChangePct:0,cvd:0},ETH:{...window,oiChangePct:0,cvd:0}},
 capTop:{scanned:2,complete:1,skipped:1,absTop10:[{...window,sym:'BTC',oiPct:0,cvdUsd:0,price:100}]}}
 assert.equal((await send(v2)).status,201)
 const stored=[...saved.values()][0];assert.equal(stored.btcDominanceDeltaPp,2);assert.equal(stored.btcDominanceDeltaRelativePct,4)
 assert.equal(stored.expireAt.getTime()-now,48*3600000)
 assert.equal((await send({...v2,btcDominancePct:null,btcDominanceDeltaPp:null,btcDominanceDeltaRelativePct:null})).status,200)
 for(const patch of [{spx:{src:'SPY',price:500,pct:0}},{capTop:{...v2.capTop,complete:2}},{btcDominancePct:null},{oiCvd:{...v2.oiCvd,BTC:{...v2.oiCvd.BTC,windowStart:end-1500000}}}])assert.equal((await send({...v2,...patch})).status,400)
}))
