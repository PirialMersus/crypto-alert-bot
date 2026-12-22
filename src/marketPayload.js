// src/marketPayload.js
const finite=Number.isFinite
const step=300000
const percentage=v=>v===null||finite(v)
const aligned=(w,at)=>w&&Number.isSafeInteger(w.windowEnd)&&w.windowEnd%step===0&&w.windowStart===w.windowEnd-6*step&&w.windowEnd<=at&&at-w.windowEnd<=3*step
export function validVersion2(doc) {
  const cap=doc.capTop,rows=cap?.absTop10
  if (!Array.isArray(rows)||!Number.isInteger(cap.scanned)||!Number.isInteger(cap.complete)||cap.complete<1||cap.complete>cap.scanned||cap.skipped!==cap.scanned-cap.complete||rows.length!==Math.min(10,cap.complete)) return false
  if(!rows.every(r=>aligned(r,doc.at)&&typeof r.sym==='string'&&r.sym.length>0&&finite(r.oiPct)&&finite(r.cvdUsd)&&finite(r.price)&&r.price>0)||new Set(rows.map(r=>r.sym)).size!==rows.length) return false
  if (!['BTC','ETH'].every(s=>aligned(doc.oiCvd?.[s],doc.at)&&finite(doc.oiCvd[s].oiChangePct)&&finite(doc.oiCvd[s].cvd))) return false
  if(![doc.btcDominanceDeltaPp,doc.btcDominanceDeltaRelativePct].every(percentage))return false
  if(doc.btcDominancePct===null&&(doc.btcDominanceDeltaPp!==null||doc.btcDominanceDeltaRelativePct!==null))return false
  if (doc.spx?.price!=null) {
    if (!['^GSPC','STOOQ_^SPX'].includes(doc.spx.src)||!finite(doc.spx.price)||doc.spx.price<=0||!/^\d{4}-\d{2}-\d{2}$/.test(doc.spx.session)) return false
    if(doc.spx.pct!==null&&(!finite(doc.spx.pct)||!/^\d{4}-\d{2}-\d{2}$/.test(doc.spx.previousSession)||doc.spx.previousSession>=doc.spx.session))return false
  }
  return true
}
