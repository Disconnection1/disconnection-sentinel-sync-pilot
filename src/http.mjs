import {r2Route} from './r2-route.mjs';
const headers={'cache-control':'no-store','content-type':'application/json; charset=utf-8','x-content-type-options':'nosniff'};
const respond=(status,body)=>new Response(JSON.stringify(body),{status,headers});
const error=(status,code)=>respond(status,{ok:false,error:code});
const tokenFormat=/^[0-9a-f]{64}$/;
const enc=new TextEncoder();
export async function verifyToken(provided,expected,compare=(a,b)=>crypto.subtle.timingSafeEqual(a,b)){
  const [a,b]=await Promise.all([crypto.subtle.digest('SHA-256',enc.encode(provided)),crypto.subtle.digest('SHA-256',enc.encode(expected))]);
  return compare(a,b);
}
async function boundedJson(request){
  if(!request.body)throw Error('EMPTY');
  const reader=request.body.getReader();
  let size=0;const chunks=[];
  try{
    for(;;){
      const {done,value}=await reader.read();
      if(done)break;
      size+=value.byteLength;
      if(size>1024){await reader.cancel();throw Error('TOO_LARGE');}
      chunks.push(value);
    }
  }finally{reader.releaseLock();}
  const buf=new Uint8Array(size);let offset=0;
  for(const c of chunks){buf.set(c,offset);offset+=c.byteLength;}
  return JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(buf));
}
export async function route(request,env,verify=verifyToken){
  try{
    const url=new URL(request.url);
    const match=/^\/v1\/(status|acquire|renew|release|replica-status|replica-manifest|replica-commit)$/.exec(url.pathname);
    const binary=/^\/v1\/(replica-upload|replica-budget|replica-object)(?:\/([a-f0-9]{64}))?$/.exec(url.pathname);
    if((!match&&!binary)||url.search||(binary&&Boolean(binary[2])!==(binary[1]==='replica-object')))return error(404,'NOT_FOUND');
    if(request.method!==(binary?(binary[1]==='replica-upload'?'PUT':'GET'):'POST'))return error(405,'METHOD_NOT_ALLOWED');
    // A deployment with missing or duplicated secrets must never grant control.
    if(!tokenFormat.test(env.ORACLE_TOKEN??'')||!tokenFormat.test(env.TERMUX_TOKEN??'')||env.ORACLE_TOKEN===env.TERMUX_TOKEN)
      return error(503,'COORDINATOR_NOT_CONFIGURED');
    const node=request.headers.get('x-sentinel-node');
    const expected=node==='oracle'?env.ORACLE_TOKEN:node==='termux'?env.TERMUX_TOKEN:null;
    if(!expected||!tokenFormat.test(expected))return error(401,'UNAUTHORIZED');
    const supplied=/^Bearer ([0-9a-f]{64})$/.exec(request.headers.get('authorization')??'')?.[1];
    if(!supplied||!await verify(supplied,expected))return error(401,'UNAUTHORIZED');
    if(binary)return await r2Route(request,env,node,binary[1],binary[2]);
    if(!/^application\/json(?:\s*;.*)?$/i.test(request.headers.get('content-type')??''))return error(415,'JSON_REQUIRED');
    if(Number(request.headers.get('content-length'))>1024)return error(413,'BODY_TOO_LARGE');
    let input;
    try{input=await boundedJson(request);}catch(e){return e.message==='TOO_LARGE'?error(413,'BODY_TOO_LARGE'):error(400,'INVALID_JSON');}
    const result=await env.SENTINEL.getByName('disconnection-sync-4g-v1').command(node,match[1],input);
    return respond(result.status,result.body);
  }catch{
    // Fail closed. Do not log payloads, credentials or participant data.
    return error(503,'COORDINATOR_UNAVAILABLE');
  }
}
