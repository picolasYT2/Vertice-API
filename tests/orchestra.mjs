// Needs tests/orchestra-mock.mjs running and Vértice on port 10000 connected to it.
import assert from 'node:assert/strict';const base='http://127.0.0.1:10000',M='http://127.0.0.1:9915';let cookie='';
const J={'Content-Type':'application/json'},sess=()=>({...J,'X-Vertice-Request':'1',Cookie:cookie});
const r0=await fetch(base+'/account/register',{method:'POST',headers:sess(),body:JSON.stringify({name:'O',email:'orq@example.test',password:'orquesta-password'})});cookie=r0.headers.get('set-cookie').split(';')[0];
const key=(await (await fetch(base+'/account/keys',{method:'POST',headers:sess(),body:'{"name":"k","scopes":["ai"]}'})).json()).key;
const dev=(await (await fetch(base+'/account/keys',{method:'POST',headers:sess(),body:'{"name":"k","scopes":["dev"]}'})).json()).key;
const daily=async()=>(await (await fetch(base+'/account/me',{headers:sess()})).json()).daily;
const go=async(b,k=key)=>{const r=await fetch(base+'/v1/orchestrate',{method:'POST',headers:{...J,Authorization:'Bearer '+k},body:JSON.stringify(b)});return [r.status,await r.json()]};
const stats=async()=>(await fetch(M+'/stats')).json();const task='Plan para lanzar una app';await stats();
let [s,d]=await go({task,models:['alfa-1','beta-1','gamma-1'],coordinator:'lead-1'});assert.equal(s,200,JSON.stringify(d));
assert.equal(d.mode,'split');assert.equal(d.merged_by,'lead-1');assert.deepEqual(d.agents.map(a=>a.title),['Marketing','Costos','Riesgos']);let st=await stats();assert.equal(st.peak,3,'parallel');assert.equal(st.calls.length,5);assert.equal(await daily(),294);console.log('split ok',d.ms,'ms');
[s,d]=await go({task,mode:'compare',agents:2});assert.equal(s,200,JSON.stringify(d));assert.equal(d.mode,'compare');assert.equal(new Set(d.agents.map(a=>a.model)).size,2);console.log('auto',d.agents.map(a=>a.model));assert.equal(await daily(),288);
[s,d]=await go({task,models:['alfa-1','roto-1'],coordinator:'lead-1'});assert.equal(s,200);assert.equal(d.agents[1].status,'failed');assert.match(d.answer,/completado/);assert.equal(await daily(),282);
await fetch(M+'/lead/down');[s,d]=await go({task,models:['alfa-1','beta-1'],coordinator:'lead-1'});assert.equal(s,200);assert.equal(d.mode,'compare');assert.notEqual(d.merged_by,'lead-1');await fetch(M+'/lead/up');assert.equal(await daily(),276);console.log('lead down → merged by',d.merged_by);
[s,d]=await go({task,models:['roto-1','roto-1'],coordinator:'lead-1'});assert.equal(s,502);assert.equal(d.error.code,'all_agents_failed');assert.equal(await daily(),276,'refund');
for(const b of [{},{task:''},{task,mode:'x'},{task,agents:1},{task,agents:9},{task,agents:-1},{task,models:['alfa-1']},{task,models:'a'},{task,models:[1,2]},{task,stream:'s'},{task:'x'.repeat(20001)}])assert.equal((await go(b))[0],400,JSON.stringify(b).slice(0,60));
assert.equal((await go({task,models:['nope','alfa-1']}))[0],404);assert.equal((await go({task},dev))[0],403);assert.equal((await go({task},'x'))[0],401);assert.equal(await daily(),276);
assert.equal((await fetch(base+'/account/orchestrate',{method:'POST',headers:{...J,Cookie:cookie},body:JSON.stringify({task})})).status,403,'csrf');
assert.equal((await fetch(base+'/account/orchestrate',{method:'POST',headers:{...J,'X-Vertice-Request':'1'},body:JSON.stringify({task})})).status,401,'login');
// stream: failed run refunds
let t=await (await fetch(base+'/account/orchestrate',{method:'POST',headers:sess(),body:JSON.stringify({task,models:['roto-1','roto-1'],stream:true})})).text();assert.match(t,/all_agents_failed/);assert.match(t,/\[DONE\]/);await new Promise(r=>setTimeout(r,300));assert.equal(await daily(),276);
// hang up before any work: refund + model calls cancelled; after an agent delivered: charged
const cut=async(models,until)=>{await stats();const c=new AbortController(),r=await fetch(base+'/account/orchestrate',{method:'POST',signal:c.signal,headers:sess(),body:JSON.stringify({task,models,coordinator:'lead-1',stream:true})});const rd=r.body.getReader(),dec=new TextDecoder();let b='';while(!b.includes(until))b+=dec.decode((await rd.read()).value);c.abort();await new Promise(r=>setTimeout(r,6000));return [await daily(),(await stats()).aborted]};
let x=await cut(['lento-1','lento-1'],'"plan"');console.log('cut early',x);assert.equal(x[0],276);assert.ok(x[1]>=2);
x=await cut(['alfa-1','lento-1'],'agent.done');console.log('cut late',x);assert.equal(x[0],270);
// capacity: 4th concurrent run is refused, not charged
const many=await Promise.all([1,2,3,4].map(()=>go({task,agents:2,models:['alfa-1','beta-1'],coordinator:'lead-1'})));assert.deepEqual(many.map(v=>v[0]).sort(),[200,200,200,503]);assert.equal(await daily(),252);
console.log('orchestra API checks passed');
