import {DurableObject} from 'cloudflare:workers';
import {initPilot,executePilot} from './pilot-store.mjs';
import {pilotRoute} from './pilot-http.mjs';
import {pilotProblem} from './pilot-policy.mjs';
const disabled=error=>({status:503,body:{ok:false,error}});
// Intentionally different class and Worker configuration from the live Sentinel.
export class SyncSentinelLease extends DurableObject {
  constructor(ctx,env){super(ctx,env);ctx.blockConcurrencyWhile(async()=>initPilot(ctx.storage.sql));}
  upload(node,action,input){const p=pilotProblem(this.env,'DO');return p?disabled(p):executePilot(this.ctx.storage,node,action,input,Date.now,{internal:true});}
  command(node,action,input){const p=pilotProblem(this.env,'DO');return p?disabled(p):executePilot(this.ctx.storage,node,action,input);}
}
export default {fetch(request,env){return pilotRoute(request,env);}};
