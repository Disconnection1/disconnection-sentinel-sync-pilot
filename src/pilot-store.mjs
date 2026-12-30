import {initStore,execute} from './store.mjs';
import {PILOT_LIMITS,PILOT_REVISION} from './pilot-policy.mjs';
export function initPilot(sql){
  initStore(sql);
  sql.exec('CREATE TABLE IF NOT EXISTS pilot_rpc(id INTEGER PRIMARY KEY CHECK(id=1),count INTEGER NOT NULL)');
}
export function executePilot(storage,node,action,input,now=Date.now,{internal=false}={}){
  // Each authenticated DO invocation consumes a persistent pilot operation.
  // Persist before external R2 I/O, never reset from an HTTP endpoint.
  const remaining=storage.transactionSync(()=>{
    const n=storage.sql.exec('SELECT count FROM pilot_rpc WHERE id=1').toArray()[0]?.count??0;
    if(n>=PILOT_LIMITS.maxRpc)return null;
    storage.sql.exec('INSERT INTO pilot_rpc VALUES(1,?) ON CONFLICT(id) DO UPDATE SET count=excluded.count',n+1);
    return PILOT_LIMITS.maxRpc-n-1;
  });
  if(remaining===null)return {status:429,body:{ok:false,error:'PILOT_RPC_LIMIT'}};
  const r=execute(storage,node,action,input,now,{internal,enabled:internal,limits:PILOT_LIMITS});
  if(internal&&action==='budget'&&r.status===200)
    r.body={...r.body,maxFrameBytes:PILOT_LIMITS.maxFrameBytes,maxRpc:PILOT_LIMITS.maxRpc,rpcRemaining:remaining,fixRevision:PILOT_REVISION};
  return r;
}
