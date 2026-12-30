// Replication metadata only. Never receives SQLite bytes, keys or R2 tokens.
// In 4D.1 commits are disabled in the production entrypoint; only disposable test code opts in.
import {LEASE_MS} from './lease.mjs';
export const MAX_SEQ=48,MAX_BYTES=34*1024*1024,MAX_STREAMS=4096;
const hash=x=>typeof x==='string'&&/^[a-f0-9]{64}$/.test(x);
const stream=x=>typeof x==='string'&&/^[a-f0-9]{32}$/.test(x);
const uuid=x=>typeof x==='string'&&/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(x);
const pos=x=>Number.isSafeInteger(x)&&x>0;
const fields=(x,keys)=>x&&typeof x==='object'&&!Array.isArray(x)&&Object.keys(x).length===keys.length&&keys.every(k=>Object.hasOwn(x,k));
const ok=body=>({status:200,body:{ok:true,...body}});
const fail=(status,error)=>({status,body:{ok:false,error}});
const clockOk=(lease,head,now)=>Number.isSafeInteger(now)&&now>=0&&now<=Number.MAX_SAFE_INTEGER-LEASE_MS&&now>=lease.updatedAt&&(!head||now>=head.committedAt);
const visible=r=>r?{generation:r.generation,stream:r.stream,epoch:r.epoch,seq:r.seq,id:r.id,parent:r.parent,expectedHead:r.expectedHead,bytes:r.bytes,committedAt:r.committedAt}:null;
export function initReplica(sql){
  // Additive, compatible with the existing lease table and the v1 DO migration.
  sql.exec(`CREATE TABLE IF NOT EXISTS replica_streams (
    generation INTEGER PRIMARY KEY, stream TEXT NOT NULL UNIQUE, epoch INTEGER NOT NULL
  )`);
  sql.exec(`CREATE TABLE IF NOT EXISTS replica_frames (
    generation INTEGER NOT NULL, seq INTEGER NOT NULL, stream TEXT NOT NULL, epoch INTEGER NOT NULL,
    id TEXT NOT NULL UNIQUE, parent TEXT, expectedHead TEXT, bytes INTEGER NOT NULL, committedAt INTEGER NOT NULL,
    PRIMARY KEY(generation,seq)
  )`);
  sql.exec(`CREATE TABLE IF NOT EXISTS replica_seen_ids (id TEXT PRIMARY KEY, generation INTEGER NOT NULL)`);
}
const fetchHead=sql=>sql.exec('SELECT * FROM replica_frames ORDER BY generation DESC,seq DESC LIMIT 1').toArray()[0]??null;
const fetchPrevious=(sql,h)=>h?sql.exec('SELECT * FROM replica_frames WHERE generation=? ORDER BY seq DESC LIMIT 1',h.generation-1).toArray()[0]??null:null;
const commitFields=['instance','epoch','generation','stream','seq','id','parent','expectedHead','bytes'];
function validCommit(x){
  return fields(x,commitFields)&&uuid(x.instance)&&pos(x.epoch)&&pos(x.generation)&&stream(x.stream)&&
    Number.isSafeInteger(x.seq)&&x.seq>=0&&x.seq<=MAX_SEQ&&hash(x.id)&&
    (x.parent===null||hash(x.parent))&&(x.expectedHead===null||hash(x.expectedHead))&&
    Number.isSafeInteger(x.bytes)&&x.bytes>=1&&x.bytes<=MAX_BYTES&&x.id!==x.parent&&x.id!==x.expectedHead;
}
function sameCommit(h,x){
  return ['generation','stream','epoch','seq','id','parent','expectedHead','bytes'].every(k=>h[k]===x[k]);
}
// Invoked inside the very same synchronous transaction as reading the lease.
// No await / external R2 call in this transaction.
export function replicaCommand(sql,lease,node,action,input,now,{enabled=false,dryRun=false}={}){
  if(!['oracle','termux'].includes(node))return fail(400,'INVALID_REQUEST');
  const h=fetchHead(sql);
  if(!clockOk(lease,h,now))return fail(503,'CLOCK_UNCERTAIN');
  if(action==='replica-status'){
    if(!fields(input,[]))return fail(400,'INVALID_FIELDS');
    return ok({protocol:1,commitsEnabled:enabled,storageVerified:false,head:visible(h),previousHead:visible(fetchPrevious(sql,h)),serverNow:now});
  }
  if(action==='replica-manifest'){
    if(!fields(input,['headId'])||!hash(input.headId))return fail(400,'INVALID_FIELDS');
    // Explicit current or immediately previous head only. Never silently fall back.
    const selected=h?.id===input.headId?h:fetchPrevious(sql,h);
    if(!selected||selected.id!==input.headId)return fail(409,'HEAD_CHANGED');
    const rows=sql.exec('SELECT * FROM replica_frames WHERE generation=? ORDER BY seq',selected.generation).toArray();
    if(rows.length!==selected.seq+1||rows.some((r,i)=>r.seq!==i||r.parent!==(i?rows[i-1].id:null)||(i>0&&r.expectedHead!==rows[i-1].id)||r.stream!==selected.stream||r.epoch!==selected.epoch))return fail(503,'MANIFEST_INCONSISTENT');
    return ok({head:visible(selected),current:selected.id===h.id,frames:rows.map(visible),storageVerified:false,serverNow:now});
  }
  if(action!=='replica-commit')return fail(400,'INVALID_REQUEST');
  if(!enabled)return fail(503,'REPLICA_DISABLED');
  if(!validCommit(input))return fail(400,'INVALID_FIELDS');
  const x=input;
  // Never grant an old owner a receipt, not even on an idempotent retry.
  if(lease.node!==node||lease.instance!==x.instance.toLowerCase()||lease.epoch!==x.epoch||lease.expiresAt<=now)
    return fail(409,'LEASE_NOT_OWNED');
  if(h&&h.id===x.id){
    if(!sameCommit(h,x))return fail(409,'FRAME_CONFLICT');
    return ok({duplicate:true,head:visible(h),storageVerified:false,serverNow:now});
  }
  if(x.expectedHead!==(h?.id??null))return fail(409,'HEAD_CHANGED');
  // Limit current chain to 49 frames, conditionally rotate to a fresh stream.
  if(x.seq===0){
    if(x.parent!==null||x.generation!==(h?h.generation+1:1))return fail(409,'BASE_ORDER');
    if(x.generation>MAX_STREAMS)return fail(409,'HISTORY_LIMIT');
    if(sql.exec('SELECT generation FROM replica_streams WHERE stream=?',x.stream).toArray().length)
      return fail(409,'STREAM_REUSED');
  }else{
    if(!h||h.generation!==x.generation||h.stream!==x.stream||h.epoch!==x.epoch||h.seq+1!==x.seq||h.id!==x.parent)
      return fail(409,'CHAIN_ORDER');
  }
  // Metadata tracks ciphertext IDs only. R2 presence is intentionally unverified
  // until 4D.2. No real deployment should enable this experimental commit gate.
  if(sql.exec('SELECT id FROM replica_seen_ids WHERE id=?',x.id).toArray().length)return fail(409,'FRAME_REUSED');
  if(dryRun)return ok({duplicate:false,head:visible(h)});
  if(x.seq===0)sql.exec('INSERT INTO replica_streams(generation,stream,epoch) VALUES (?,?,?)',x.generation,x.stream,x.epoch);
  sql.exec('INSERT INTO replica_seen_ids(id,generation) VALUES (?,?)',x.id,x.generation);
  sql.exec(`INSERT INTO replica_frames(generation,seq,stream,epoch,id,parent,expectedHead,bytes,committedAt)
    VALUES (?,?,?,?,?,?,?,?,?)`,x.generation,x.seq,x.stream,x.epoch,x.id,x.parent,x.expectedHead,x.bytes,now);
  // Keep the two most recent manifest generations; retain all used stream IDs.
  // Nothing here deletes objects in R2. Older metadata are not restoration candidates.
  if(x.seq===0&&x.generation>2)sql.exec('DELETE FROM replica_frames WHERE generation<?',x.generation-1);
  // Advance only the coordinator's last observed clock, not the lease expiration.
  sql.exec('UPDATE lease SET updatedAt=? WHERE id=1',now);
  return ok({duplicate:false,head:visible({...x,committedAt:now}),storageVerified:false,serverNow:now});
}
