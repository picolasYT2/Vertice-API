// Mock provider for tests/orchestra.mjs. Start Vértice with GEMINI_BASE_URL=http://127.0.0.1:9915/v1 and an empty database.
// Models: lead (plans+merges), alfa, beta, gamma, roto (always fails), lento (8 s)
import http from 'node:http';
const wait=ms=>new Promise(r=>setTimeout(r,ms));let active=0,peak=0,leadDown=false,calls=[],aborted=0;
http.createServer(async(q,r)=>{let b='';for await(const c of q)b+=c;
 if(q.url==='/stats'){r.end(JSON.stringify({peak,calls,aborted}));peak=0;calls=[];aborted=0;return}
 if(q.url.startsWith('/lead/')){leadDown=q.url.endsWith('down');r.end();return}
 r.setHeader('content-type','application/json');
 if(q.url.endsWith('/models')){r.end(JSON.stringify({data:q.url.startsWith('/v1')?['lead-1','alfa-1','beta-1','gamma-1','roto-1','lento-1'].map(id=>({id})):[]}));return}
 const j=JSON.parse(b),p=j.messages[0].content,kind=p.includes('Sos el coordinador')?'plan':p.startsWith('Juntá')?'merge':p.includes('TU PARTE')?'part':'whole';calls.push([j.model,kind]);
 let closed=false;r.on('close',()=>{if(!r.writableEnded){closed=true;aborted++}});
 active++;peak=Math.max(peak,active);await wait(j.model==='lento-1'?8000:kind==='part'||kind==='whole'?900+Math.random()*900:700);active--;if(closed)return;
 if(j.model==='roto-1'||(leadDown&&j.model==='lead-1')){r.statusCode=500;r.end('{"error":{"message":"x"}}');return}
 const n=+(p.match(/exactamente (\d)/)||[])[1];
 const content=kind==='plan'?'```json\n'+JSON.stringify(['Marketing','Costos','Riesgos','Calendario'].slice(0,n).map(t=>({title:t,task:'Desarrollá '+t.toLowerCase()+' del lanzamiento con ejemplos concretos.'})))+'\n```':kind==='merge'?'Plan de lanzamiento\n\n1. Marketing: <b>campaña</b> en redes.\n2. Costos: USD 500.\n3. Riesgos: demoras.'+(p.includes('Faltó la parte')?' [completado]':''):'Trabajo de '+j.model+' <img src=x onerror=alert(1)>';
 r.end(JSON.stringify({model:j.model,choices:[{index:0,message:{role:'assistant',content},finish_reason:'stop'}]}))}).listen(9915,'127.0.0.1');
