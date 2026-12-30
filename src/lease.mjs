// Pure policy: only a coordinator's own clock is accepted.
export const LEASE_MS = 120_000;
export const RENEW_MS = 30_000;
const nodes = new Set(['oracle','termux']);
const actions = new Set(['status','acquire','renew','release']);
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
export const initial = () => ({node:null, instance:null, epoch:0, expiresAt:0, updatedAt:0});
const reply = (status, body, next=null) => ({status, body, next});
const fail = (status,error) => reply(status,{ok:false,error});
export function transition(s,node,action,input,now) {
  if(!nodes.has(node)||!actions.has(action)||!input||typeof input!=='object'||Array.isArray(input))return fail(400,'INVALID_REQUEST');
  if(!Number.isSafeInteger(now)||now<0||now>Number.MAX_SAFE_INTEGER-LEASE_MS||now<s.updatedAt) return fail(503,'CLOCK_UNCERTAIN');
  const allowed = action==='status'?[]:action==='acquire'?['instance']:['instance','epoch'];
  if(Object.keys(input).some(k=>!allowed.includes(k)) || allowed.some(k=>!Object.hasOwn(input,k)))return fail(400,'INVALID_FIELDS');
  const live=Boolean(s.node&&s.expiresAt>now);
  const view=state=>({owner:state.node&&state.expiresAt>now?state.node:null,epoch:state.epoch,
    expiresAt:state.node&&state.expiresAt>now?state.expiresAt:null,serverNow:now});
  if(action==='status')return reply(200,{ok:true,...view(s)});
  if(typeof input.instance!=='string'||!uuid.test(input.instance))return fail(400,'INVALID_INSTANCE');
  const instance=input.instance.toLowerCase();
  if(action!=='acquire'&&(!Number.isSafeInteger(input.epoch)||input.epoch<1))return fail(400,'INVALID_EPOCH');
  const own=live&&s.node===node&&s.instance===instance;
  const grant=(state,next=null)=>reply(200,{ok:true,granted:true,...view(state),instance},next);
  const deny=error=>reply(409,{ok:false,error,...view(s)});
  if(action==='acquire'){
    if(live)return own?grant(s):deny('LEASE_HELD');
    // The standby is never allowed to bootstrap a new coordinator.
    if(s.epoch===0&&node!=='oracle')return deny('PRIMARY_NOT_INITIALIZED');
    if(s.epoch>=Number.MAX_SAFE_INTEGER)return fail(503,'EPOCH_EXHAUSTED');
    const n={node,instance,epoch:s.epoch+1,expiresAt:now+LEASE_MS,updatedAt:now};
    return grant(n,n);
  }
  if(!own||s.epoch!==input.epoch)return deny('LEASE_NOT_OWNED');
  if(action==='renew'){
    // A late renewal cannot resurrect an expired or transferred lease.
    const n={...s,expiresAt:now+LEASE_MS,updatedAt:now};
    return grant(n,n);
  }
  // Caller contract: stop the bot and confirm exit BEFORE releasing.
  const n={...s,node:null,instance:null,expiresAt:0,updatedAt:now};
  return reply(200,{ok:true,released:true,...view(n)},n);
}
