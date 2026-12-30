import {MAX_BYTES} from './replica.mjs';
const key=id=>'dc-sync4g-v1/'+id+'.dci';
const hex=x=>x instanceof ArrayBuffer?Array.from(new Uint8Array(x),b=>b.toString(16).padStart(2,'0')).join(''):'';
const valid=(r,x)=>r?.size===x.bytes&&hex(r.checksums?.sha256)===x.id;
const headers={'cache-control':'no-store','x-content-type-options':'nosniff'};
const reply=(status,body)=>new Response(JSON.stringify(body),{status,headers:{...headers,'content-type':'application/json'}});
const fail=(status,error)=>reply(status,{ok:false,error});
// New uploads use one bounded buffer. Retries only consume chunks, without allocating
// another complete frame: the existing R2 object supplies the verified checksum.
// Do not cancel a valid incoming body while the client may still be transmitting.
async function readExact(request,n,collect=true){
  if(!request.body)throw Error('BODY_LENGTH');
  const out=collect?new Uint8Array(n):null;let offset=0;const reader=request.body.getReader();
  try{
    for(;;){
      const {done,value}=await reader.read();if(done)break;
      if(offset+value.byteLength>n){await reader.cancel();throw Error('BODY_LENGTH');}
      if(out)out.set(value,offset);offset+=value.byteLength;
    }
  }finally{reader.releaseLock();}
  if(offset!==n)throw Error('BODY_LENGTH');
  return out;
}
export async function r2Route(request,env,node,action,id){
  // Cannot be enabled simply by adding a binding; explicit opt-in too.
  if(env.REPLICA_UPLOADS!=='enabled'||!env.REPLICA_R2)return fail(503,'REPLICA_DISABLED');
  const stub=env.SENTINEL.getByName('disconnection-sync-4g-v1');
  const bucket=env.REPLICA_R2;
  if(action==='replica-budget'){
    const r=await stub.upload(node,'budget',{});return reply(r.status,r.body);
  }
  if(action==='replica-object'){
    const r=await stub.upload(node,'read',{id});
    if(r.status!==200)return reply(r.status,r.body);
    const object=await bucket.get(key(id));
    if(!valid(object,r.body)||!object?.body){await object?.body?.cancel();return fail(503,'OBJECT_INTEGRITY');}
    return new Response(object.body,{headers:{...headers,'content-type':'application/octet-stream','content-length':String(object.size)}});
  }
  if(request.headers.get('content-type')!=='application/octet-stream')return fail(415,'BINARY_REQUIRED');
  const raw=request.headers.get('x-sentinel-frame');let x;
  if(!raw||raw.length>1024)return fail(400,'INVALID_FIELDS');
  try{x=JSON.parse(raw);}catch{return fail(400,'INVALID_FIELDS');}
  if(!x||!Number.isSafeInteger(x.bytes)||x.bytes<1||x.bytes>MAX_BYTES||!(/^[a-f0-9]{64}$/.test(x.id??''))||String(x.bytes)!==request.headers.get('content-length'))return fail(400,'BODY_LENGTH');
  const pre=await stub.upload(node,'reserve',x);
  if(pre.status!==200)return reply(pre.status,pre.body);
  // HEAD first for safe retries after ambiguous network outcomes.
  let object=await bucket.head(key(x.id));
  if(!object){
    let body;
    try{body=await readExact(request,x.bytes);}catch{return fail(400,'BODY_LENGTH');}
    // Never overwrite a ciphertext ID, even if two requests race.
    await bucket.put(key(x.id),body,{onlyIf:new Headers({'if-none-match':'*'}),sha256:Uint8Array.from(x.id.match(/../g),s=>parseInt(s,16)).buffer,storageClass:'Standard'});
    object=await bucket.head(key(x.id));
  }else{
    // On a retry the stored object is the authority; no new upload. Drain the
    // declared bytes before replying so workerd does not interrupt the PUT.
    // A truncated or broken retry must not confirm an orphan.
    try{await readExact(request,x.bytes,false);}catch{return fail(400,'BODY_LENGTH');}
  }
  if(!valid(object,x))return fail(503,'OBJECT_INTEGRITY');
  const result=await stub.upload(node,'confirm',x);
  return reply(result.status,result.body);
}
