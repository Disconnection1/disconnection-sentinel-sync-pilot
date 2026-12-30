import {initUploads,uploadCommand} from './uploads.mjs';
import {initial,transition} from './lease.mjs';
import {initReplica,replicaCommand} from './replica.mjs';
export function initStore(sql) {
  sql.exec(`CREATE TABLE IF NOT EXISTS lease (
    id INTEGER PRIMARY KEY CHECK(id=1), node TEXT, instance TEXT,
    epoch INTEGER NOT NULL, expiresAt INTEGER NOT NULL, updatedAt INTEGER NOT NULL,
    CHECK((node IS NULL AND instance IS NULL) OR
          (node IN ('oracle','termux') AND instance IS NOT NULL))
  )`);
  initReplica(sql);
  initUploads(sql);
}
// The Durable Object transaction is synchronous: there is no await between read and write.
export function execute(storage,node,action,input,now=Date.now,options={}) {
  return storage.transactionSync(()=>{
    const s=storage.sql.exec('SELECT node,instance,epoch,expiresAt,updatedAt FROM lease WHERE id=1').toArray()[0]??initial();
    if(options.internal===true)return uploadCommand(storage.sql,s,node,action,input,now(),options);
    if(typeof action==='string'&&action.startsWith('replica-'))return replicaCommand(storage.sql,s,node,action,input,now(),options);
    const {status,body,next}=transition(s,node,action,input,now());
    if(next)storage.sql.exec(`INSERT INTO lease(id,node,instance,epoch,expiresAt,updatedAt)
      VALUES (1,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
      node=excluded.node,instance=excluded.instance,epoch=excluded.epoch,
      expiresAt=excluded.expiresAt,updatedAt=excluded.updatedAt`,
      next.node,next.instance,next.epoch,next.expiresAt,next.updatedAt);
    return {status,body};
  });
}
