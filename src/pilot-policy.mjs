// This policy belongs exclusively to a isolated bounded pilot; no production names or secrets.
export const PILOT_REVISION='4g-sync-v1';
export const PILOT_PROTOCOL='disconnection-sentinel-sync-pilot-4g-v1';
export const PILOT_WORKER='disconnection-sentinel-sync-pilot';
export const PILOT_BUCKET='disconnection-sentinel-sync-pilot';
export const PILOT_LIMITS=Object.freeze({maxBytes:40*1024*1024,maxObjects:16,maxAttempts:32,maxReads:48,maxFrameBytes:10*1024*1024,maxRpc:512});
export function isPilotOrigin(input){
  try{
    const u=new URL(input);
    return u.protocol==='https:'&&/^disconnection-sentinel-sync-pilot\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.workers\.dev$/.test(u.hostname)&&!u.port&&!u.username&&!u.password&&u.pathname==='/'&&!u.search&&!u.hash;
  }catch{return false;}
}
export const pilotEnabled=env=>env.PILOT_PROTOCOL===PILOT_PROTOCOL&&env.REPLICA_UPLOADS==='enabled'&&Boolean(env.REPLICA_R2);

// Distinguish the edge and Durable Object gates without exposing env values.
export function pilotProblem(env,layer){
  if(!['EDGE','DO'].includes(layer))throw Error('PILOT_GATE_LAYER');
  if(env.PILOT_PROTOCOL!==PILOT_PROTOCOL)return 'PILOT_'+layer+'_PROTOCOL';
  if(env.REPLICA_UPLOADS!=='enabled')return 'PILOT_'+layer+'_DISABLED';
  if(!env.REPLICA_R2)return 'PILOT_'+layer+'_R2_MISSING';
  return null;
}
