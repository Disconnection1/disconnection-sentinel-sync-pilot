// Internal commands only. Budget charges precede every external R2 operation.
import {replicaCommand} from './replica.mjs';
export const MAX_RESERVED_BYTES=128*1024*1024, MAX_OBJECTS=98, MAX_UPLOAD_ATTEMPTS=512, MAX_READS=2048;
const ok=body=>({status:200,body:{ok:true,...body}});
const fail=(status,error)=>({status,body:{ok:false,error}});
const hash=x=>typeof x==='string'&&/^[a-f0-9]{64}$/.test(x);
const first=(sql,q,...a)=>sql.exec(q,...a).toArray()[0];
export function initUploads(sql){
  sql.exec('CREATE TABLE IF NOT EXISTS upload_reservations(id TEXT PRIMARY KEY, node TEXT NOT NULL, metadata TEXT NOT NULL, bytes INTEGER NOT NULL, confirmed INTEGER NOT NULL DEFAULT 0)');
  sql.exec('CREATE TABLE IF NOT EXISTS upload_budget(id INTEGER PRIMARY KEY CHECK(id=1), attempts INTEGER NOT NULL, reads INTEGER NOT NULL)');
  // No automatic GC, resets, overwrites or deletion API in this phase.
}
const budget=sql=>first(sql,'SELECT attempts,reads FROM upload_budget WHERE id=1')??{attempts:0,reads:0};
const count=sql=>first(sql,'SELECT count(*) AS objects,coalesce(sum(bytes),0) AS bytes FROM upload_reservations');
const fields=['instance','epoch','generation','stream','seq','id','parent','expectedHead','bytes'];
const metadata=x=>JSON.stringify(fields.map(k=>k==='instance'?x[k].toLowerCase():x[k]));
function charge(sql,kind){
  const b=budget(sql);
  sql.exec('INSERT INTO upload_budget VALUES(1,?,?) ON CONFLICT(id) DO UPDATE SET attempts=excluded.attempts,reads=excluded.reads',b.attempts+(kind==='upload'?1:0),b.reads+(kind==='read'?1:0));
}
export function uploadCommand(sql,lease,node,action,input,now,{enabled=false,limits={maxBytes:MAX_RESERVED_BYTES,maxObjects:MAX_OBJECTS,maxAttempts:MAX_UPLOAD_ATTEMPTS,maxReads:MAX_READS,maxFrameBytes:34*1024*1024}}={}){
  if(!enabled)return fail(503,'REPLICA_DISABLED');
  if(!['oracle','termux'].includes(node))return fail(401,'UNAUTHORIZED');
  const state=replicaCommand(sql,lease,node,'replica-status',{},now);
  if(state.status!==200)return state;
  if(action==='budget')return ok({...count(sql),...budget(sql),maxBytes:limits.maxBytes,maxObjects:limits.maxObjects,maxAttempts:limits.maxAttempts,maxReads:limits.maxReads});
  if(action==='read'){
    if(!hash(input?.id)||Object.keys(input).length!==1)return fail(400,'INVALID_FIELDS');
    // Only objects in one of the two retained manifests AND actually verified at commit.
    const r=first(sql,'SELECT bytes,id FROM replica_frames WHERE id=?',input.id);
    const u=first(sql,'SELECT confirmed FROM upload_reservations WHERE id=?',input.id);
    if(!r||u?.confirmed!==1)return fail(404,'OBJECT_NOT_CONFIRMED');
    if(budget(sql).reads>=limits.maxReads)return fail(429,'READ_BUDGET');
    charge(sql,'read');return ok({id:r.id,bytes:r.bytes});
  }
  if(action!=='reserve'&&action!=='confirm')return fail(400,'INVALID_REQUEST');
  const checked=replicaCommand(sql,lease,node,'replica-commit',input,now,{enabled:true,dryRun:true});
  if(checked.status!==200)return checked;
  if(input.bytes>limits.maxFrameBytes)return fail(413,'FRAME_LIMIT');
  const head=state.body.head;
  if(head&&first(sql,'SELECT confirmed FROM upload_reservations WHERE id=?',head.id)?.confirmed!==1)
    return fail(409,'UNVERIFIED_LEGACY_HEAD');
  if(!checked.body.duplicate&&input.seq>0){
    const total=first(sql,'SELECT coalesce(sum(bytes),0) AS bytes FROM replica_frames WHERE generation=?',input.generation);
    if(total.bytes+input.bytes>64*1024*1024)return fail(507,'CHAIN_BUDGET');
  }
  const old=first(sql,'SELECT * FROM upload_reservations WHERE id=?',input.id);
  const m=metadata(input);
  if(old&&(old.node!==node||old.metadata!==m||old.bytes!==input.bytes))return fail(409,'RESERVATION_CONFLICT');
  if(action==='reserve'){
    if(budget(sql).attempts>=limits.maxAttempts)return fail(429,'UPLOAD_BUDGET');
    if(!old){
      // No claiming a legacy metadata-only commit as if its object had been verified.
      if(checked.body.duplicate)return fail(409,'UNVERIFIED_LEGACY_HEAD');
      const c=count(sql);
      if(c.objects>=limits.maxObjects||c.bytes+input.bytes>limits.maxBytes)return fail(507,'STORAGE_BUDGET');
      sql.exec('INSERT INTO upload_reservations(id,node,metadata,bytes) VALUES(?,?,?,?)',input.id,node,m,input.bytes);
    }
    charge(sql,'upload');return ok({reserved:true});
  }
  if(!old)return fail(409,'RESERVATION_REQUIRED');
  // Same transaction fences lease, epoch and CAS after R2 I/O. Any SQL failure rolls back everything.
  const result=replicaCommand(sql,lease,node,'replica-commit',input,now,{enabled:true});
  if(result.status===200){
    sql.exec('UPDATE upload_reservations SET confirmed=1 WHERE id=?',input.id);
    return ok({...result.body,storageVerified:true});
  }
  return result;
}
