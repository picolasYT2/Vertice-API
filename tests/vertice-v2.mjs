import assert from 'node:assert/strict';
const base='http://127.0.0.1:10000';let cookie='';
async function req(path,method='GET',body,token){const r=await fetch(base+path,{method,headers:{'Content-Type':'application/json','X-Vertice-Request':'1',...(cookie?{Cookie:cookie}:{}),...(token?{Authorization:'Bearer '+token}:{})},...(body===undefined?{}:{body:JSON.stringify(body)})});if(r.headers.get('set-cookie'))cookie=r.headers.get('set-cookie').split(';')[0];return [r.status,await r.json()]}
assert.equal((await req('/v1/random/uuid'))[0],401);
assert.equal((await req('/account/register','POST',{email:'integration@example.test',name:'Test',password:'integration-password'}))[0],200);
let [code,key]=await req('/account/keys','POST',{name:'Test',scopes:['random','dev']});assert.equal(code,200);assert.match(key.key,/^vrt_[a-f0-9]{64}$/);
assert.equal((await req('/v1/tools/qrcode','POST',{text:'test'},key.key))[0],403);
assert.equal((await req('/v1/random/uuid','GET',undefined,key.key))[0],200);
assert.equal((await req('/account/me'))[1].daily,299);
assert.equal((await req('/v1/dev/json/validate','POST',{text:'invalid'},key.key))[0],400);
assert.equal((await req('/account/me'))[1].daily,299);
assert.equal((await req('/v1/dev/hash','POST',{text:'abc'},key.key))[1].sha256,'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad');
assert.equal((await req('/account/me'))[1].daily,298);
assert.equal((await req('/account/keys/'+key.id,'DELETE'))[0],200);
assert.equal((await req('/v1/random/uuid','GET',undefined,key.key))[0],401);
console.log('Vértice v2 integration checks passed');
