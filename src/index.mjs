import {DurableObject} from 'cloudflare:workers';
import {initStore,execute} from './store.mjs';
import {route} from './http.mjs';
export class SentinelLease extends DurableObject {
  constructor(ctx,env){
    super(ctx,env);
    ctx.blockConcurrencyWhile(async()=>{initStore(ctx.storage.sql);});
  }
  upload(node,action,input){return execute(this.ctx.storage,node,action,input,Date.now,{internal:true,enabled:this.env.REPLICA_UPLOADS==='enabled'&&Boolean(this.env.REPLICA_R2)});}
  command(node,action,input){return execute(this.ctx.storage,node,action,input,Date.now,{enabled:false});}
}
export default {fetch(request,env){return route(request,env);}};
