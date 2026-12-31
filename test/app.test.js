import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';
import { createServer } from 'node:http';
import Database from 'better-sqlite3';
import vercelProxy from '../api/[...path].js';
import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { StageSchedule } from '../src/stage-schedule.js';

const dir = fs.mkdtempSync(path.join(os.tmpdir(),'savo-test-'));
const envFile=path.join(process.cwd(),'.env');
const configured = fs.existsSync(envFile)?Object.fromEntries(fs.readFileSync(envFile,'utf8').split(/\r?\n/).filter(line=>line.includes('=')).map(line=>{const index=line.indexOf('=');return [line.slice(0,index),line.slice(index+1)];})):{};
const alphabet='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';
const randomKey=()=>{let value='';do{value='';while(value.length<32)value+=alphabet[crypto.randomInt(alphabet.length)];}while(!/^(?=.*[A-Z])(?=.*[a-z])(?=.*[0-9])[A-Za-z0-9]{32}$/.test(value));return value;};
const adminPassword=/^[A-Za-z0-9_-]{48}$/.test(configured.SAVO_ADMIN_PASSWORD||'')?configured.SAVO_ADMIN_PASSWORD:crypto.randomBytes(36).toString('base64url');
const keys = ['STAGE_01_KEY','STAGE_02_KEY','STAGE_03_KEY','STAGE_04_KEY'].map(name=>/^(?=.*[A-Z])(?=.*[a-z])(?=.*[0-9])[A-Za-z0-9]{32}$/.test(configured[name]||'')?configured[name]:randomKey());
const emergencyKey = /^(?=.*[A-Z])(?=.*[a-z])(?=.*[0-9])[A-Za-z0-9]{32}$/.test(configured.EMERGENCY_OVERRIDE_KEY||'')?configured.EMERGENCY_OVERRIDE_KEY:randomKey();
assert.equal(new Set([...keys,emergencyKey]).size,5,'authorization keys must be unique');
for(const value of [...keys,emergencyKey]) assert.match(value,/^(?=.*[A-Z])(?=.*[a-z])(?=.*[0-9])[A-Za-z0-9]{32}$/,'keys must be 32 random-looking alphanumeric characters');
assert.match(adminPassword,/^[A-Za-z0-9_-]{48}$/,'administrator password must be a separately generated 48-character secret');
assert.equal(new Set([...keys,emergencyKey,adminPassword]).size,6,'administrator password must not reuse an authorization key');
let portSeed = 32000 + Math.floor(Math.random()*20000);
const baseEnv = { ...process.env,DATABASE_BACKEND:'sqlite',SAVO_TEST_CLOCK:'1' };
const testEpoch=Date.parse('2026-12-28T12:00:00.000Z');
let activeChildren = [];
const cookies=new Map();
const baseFor = port => `http://127.0.0.1:${port}`;

test('Vercel proxy forwards authenticated API and SSE requests to the always-on backend',async t=>{
  const upstream=createServer((req,res)=>{
    if(req.url==='/api/login'){res.setHeader('set-cookie','savo_admin_session=private; Path=/; HttpOnly; SameSite=Strict');res.setHeader('content-type','application/json');return res.end(JSON.stringify({ok:true,body:'login'}));}
    if(req.url==='/api/session'){res.setHeader('content-type','application/json');return res.end(JSON.stringify({authenticated:req.headers.cookie==='savo_admin_session=private'}));}
    if(req.url==='/events'){res.setHeader('content-type','text/event-stream');res.end('event: state\ndata: {"status":"idle"}\n\n');return;}
    res.statusCode=404;res.end();
  });
  await new Promise(resolve=>upstream.listen(0,'127.0.0.1',resolve));t.after(()=>new Promise(resolve=>upstream.close(resolve)));
  const proxy=createServer((req,res)=>vercelProxy(req,res));await new Promise(resolve=>proxy.listen(0,'127.0.0.1',resolve));t.after(()=>new Promise(resolve=>proxy.close(resolve)));
  const base=`http://127.0.0.1:${proxy.address().port}`;const prior=process.env.SAVO_BACKEND_URL;process.env.SAVO_BACKEND_URL=`http://127.0.0.1:${upstream.address().port}`;t.after(()=>{if(prior===undefined)delete process.env.SAVO_BACKEND_URL;else process.env.SAVO_BACKEND_URL=prior});
  const login=await fetch(`${base}/api/login`,{method:'POST'});assert.equal(login.status,200);assert.match(login.headers.get('set-cookie'),/HttpOnly/);
  const session=await fetch(`${base}/api/session`,{headers:{cookie:'savo_admin_session=private'}});assert.equal((await session.json()).authenticated,true);
  const events=await fetch(`${base}/api/events`);assert.equal(events.headers.get('content-type'),'text/event-stream');assert.match(await events.text(),/event: state/);
  process.env.SAVO_BACKEND_URL='';const unconfigured=await fetch(`${base}/api/session`);assert.equal(unconfigured.status,503);assert.match((await unconfigured.json()).error,/SAVO_BACKEND_URL/);
});

async function start(dbPath, port = ++portSeed, autoIncidents=false, setupComplete=true, setupAt=new Date(testEpoch-1000).toISOString()) {
  const env={...baseEnv,PORT:String(port),DATABASE_PATH:dbPath,NODE_ENV:'production',SAVO_ADMIN_PASSWORD:adminPassword,SAVO_TEST_NOW:new Date(testEpoch).toISOString(),SAVO_TEST_SETUP_AT:setupAt,SAVO_TEST_AUTO_INCIDENTS:autoIncidents?'1':'0',STAGE_01_KEY:keys[0],STAGE_02_KEY:keys[1],STAGE_03_KEY:keys[2],STAGE_04_KEY:keys[3],EMERGENCY_OVERRIDE_KEY:emergencyKey};
  const child=spawn(process.execPath,['server/index.js'],{cwd:process.cwd(),env,stdio:['ignore','ignore','pipe']});let childError='';child.stderr.on('data',chunk=>{childError=(childError+chunk.toString()).slice(-4000)});
  activeChildren.push(child);
  const base=baseFor(port);
  let startError;
  for(let i=0;i<100;i++) { try { const session=await fetch(`${base}/api/session`); if(session.ok) { const login=await fetch(`${base}/api/login`,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({username:'admin',password:adminPassword})}); if(!login.ok) throw Error('test administrator login failed'); cookies.set(base,login.headers.get('set-cookie').split(';')[0]); const current=await state(base); if(!current.state.test_now) await post(base,'/__test/clock',{at:new Date(testEpoch).toISOString()}); if(setupComplete){const latest=await state(base);if(!latest.setup.submitted_at){const answers=Object.fromEntries(latest.setup.areas.map(area=>[area.id,area.suggestion]));const draft=await authorizedFetch(base,'/api/setup/draft',{method:'PUT',headers:{'content-type':'application/json'},body:JSON.stringify({answers,confirmed_answers:latest.setup.areas.map(area=>area.id),expected_revision:latest.setup.revision})});if(!draft.ok)throw Error(`test setup draft could not be saved (${draft.status}: ${await draft.text()})`);const submitted=await post(base,'/api/setup/submit',{expected_revision:(await draft.json()).revision});if(!submitted.ok)throw Error(`test setup could not be explicitly submitted (${submitted.status}: ${await submitted.text()})`);}} return {child,base,clockMs:Date.parse(current.state.test_now||new Date(testEpoch).toISOString())}; } } catch(error){startError=error;} await new Promise(r=>setTimeout(r,60)); }
  child.kill();throw Error(`server did not start${startError?`: ${startError.message}`:''}${childError?` ${childError}`:''}`);
}
async function stop(child, signal='SIGTERM') {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  const exited=new Promise(resolve=>child.once('exit',resolve)); child.kill(signal); await exited;
}
async function authorizedFetch(base,url,options={}) { return fetch(`${base}${url}`,{...options,headers:{...(options.headers||{}),...(cookies.has(base)?{cookie:cookies.get(base)}:{})}}); }
async function post(base,url,body) { return authorizedFetch(base,url,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body)}); }
async function put(base,url,body) { return authorizedFetch(base,url,{method:'PUT',headers:{'content-type':'application/json'},body:JSON.stringify(body)}); }
async function state(base) { return (await authorizedFetch(base,'/api/state')).json(); }
async function advanceClock(base,clockMs) { const response=await post(base,'/__test/clock',{at:new Date(clockMs).toISOString()}); const body=await response.text(); assert.equal(response.status,200,body); return waitFor(base,s=>Date.parse(s.state.test_now)===clockMs); }
async function waitFor(base,predicate,timeout=10000) {
  const deadline=Date.now()+timeout;
  while(Date.now()<deadline) { const value=await state(base); if(predicate(value)) return value; await new Promise(r=>setTimeout(r,35)); }
  throw Error('condition did not become true');
}
async function nextSseState(reader,bufferRef,predicate,timeout=5000) {
  const decoder=new TextDecoder(); const deadline=Date.now()+timeout;
  while(Date.now()<deadline) {
    const next=await new Promise((resolve,reject)=>{const timer=setTimeout(()=>reject(Error('SSE event timeout')),Math.max(1,deadline-Date.now()));reader.read().then(value=>{clearTimeout(timer);resolve(value)},error=>{clearTimeout(timer);reject(error)});});
    if(next.done) throw Error('SSE stream closed');
    bufferRef.value+=decoder.decode(next.value,{stream:true});
    const blocks=bufferRef.value.split('\n\n'); bufferRef.value=blocks.pop();
    for(const block of blocks) { const line=block.split('\n').find(row=>row.startsWith('data: ')); if(!line) continue; const value=JSON.parse(line.slice(6)); if(predicate(value)) return value; }
  }
  throw Error('SSE event timeout');
}

test('administrator login, session expiry, logout, lockout, protected APIs, and password secrecy',async t=>{
  const database=path.join(dir,'auth.sqlite'); const {child,base}=await start(database); t.after(()=>stop(child));
  const denied=await fetch(`${base}/api/state`); assert.equal(denied.status,401);
  const deniedSse=await fetch(`${base}/events`); assert.equal(deniedSse.status,401);
  const invalid=await fetch(`${base}/api/login`,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({username:'admin',password:'incorrect'})});
  assert.equal(invalid.status,401); assert.match((await invalid.json()).error,/incorrect/);
  const login=await fetch(`${base}/api/login`,{method:'POST',headers:{'content-type':'application/json','x-forwarded-proto':'https'},body:JSON.stringify({username:'admin',password:adminPassword})});
  assert.equal(login.status,200); const cookie=login.headers.get('set-cookie'); assert.match(cookie,/HttpOnly/);assert.match(cookie,/SameSite=Strict/);assert.match(cookie,/Secure/);assert.equal(cookie.includes(adminPassword),false);
  const sessionBase=base; cookies.set(sessionBase,cookie.split(';')[0]);
  const session=await authorizedFetch(base,'/api/session'); assert.equal((await session.json()).authenticated,true);
  const stateBody=await (await authorizedFetch(base,'/api/state')).text(); assert.equal(stateBody.includes(adminPassword),false);
  const streamResponse=await authorizedFetch(base,'/events');const streamReader=streamResponse.body.getReader();await nextSseState(streamReader,{value:''},()=>true);
  const token=cookie.split(';')[0].split('=')[1]; const databaseHandle=new Database(database);
  databaseHandle.prepare('UPDATE admin_sessions SET expires_at=? WHERE token_hash=?').run('2000-01-01T00:00:00.000Z',crypto.createHash('sha256').update(decodeURIComponent(token)).digest('hex'));
  await post(base,'/__test/clock',{at:new Date(testEpoch+1000).toISOString()});assert.equal((await streamReader.read()).done,true,'expired session closes its SSE stream');
  assert.equal((await authorizedFetch(base,'/api/state')).status,401);
  const second=await fetch(`${base}/api/login`,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({username:'admin',password:adminPassword})}); assert.equal(second.status,200);
  cookies.set(base,second.headers.get('set-cookie').split(';')[0]);
  const logoutStream=await authorizedFetch(base,'/events');const logoutReader=logoutStream.body.getReader();await nextSseState(logoutReader,{value:''},()=>true);
  assert.equal((await post(base,'/api/logout',{})).status,200); assert.equal((await logoutReader.read()).done,true,'logout closes associated SSE streams');assert.equal((await authorizedFetch(base,'/api/state')).status,401);
  for(let index=0;index<5;index++) { const failure=await fetch(`${base}/api/login`,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({username:'admin',password:'wrong'})}); if(index<4)assert.equal(failure.status,401);else assert.equal(failure.status,429); }
  const locked=await fetch(`${base}/api/login`,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({username:'admin',password:adminPassword})}); assert.equal(locked.status,429);
  assert.equal((await fetch(`${base}/api/login`,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({username:'admin',password:adminPassword})})).headers.get('set-cookie'),null);
  databaseHandle.close();
});

test('one-time setup pauses work globally, enforces reviewed confirmations, persists submission, and rejects stale drafts',async t=>{
  const database=path.join(dir,'setup.sqlite');const opensAt=testEpoch+20*60*60*1000;let {child,base}=await start(database,++portSeed,false,false,new Date(opensAt).toISOString());
  t.after(async()=>{for(const running of activeChildren)await stop(running).catch(()=>{});});
  assert.equal((await post(base,'/api/authorize',{stage:1,key:keys[0]})).status,200,'initialization authorization is available before setup time');
  let initial=await waitFor(base,s=>s.stages[0].status==='running');
  assert.equal(initial.setup.waiting,true);
  assert.equal(initial.schedule.gate_paused,false,'untriggered setup does not pause initialization');
  assert.equal(initial.worker.running,true,'worker starts normally before setup time');
  assert.ok(['running','authorized'].includes(initial.stages[0].status));
  assert.ok(initial.stages.every(stage=>stage.schedule_revision===initial.schedule.revision));
  assert.ok(initial.stages.filter(stage=>stage.status!=='completed').some(stage=>stage.expected_start_at),'pre-setup stages have active schedule estimates');
  const cardHtml=initial.stages.map(stage=>renderToStaticMarkup(React.createElement(StageSchedule,{stage,data:initial,formatDate:value=>value||'Not started',formatDuration:value=>`${Math.floor(value/3600000)} hours`,pct:value=>`${Number(value).toFixed(1)}%`}))).join('');
  assert.doesNotMatch(cardHtml,/Waiting for setup/);
  assert.match(cardHtml,/Allocated remaining/);
  const handle=new Database(database);
  handle.prepare('UPDATE setup_state SET schedule_json=? WHERE id=1').run(JSON.stringify({revision:initial.schedule.revision,stages:initial.stages.map(stage=>({stage:stage.stage,expected_start_at:stage.stage_started_at,expected_completion_at:'2027-01-01T04:30:00.000Z',allocated_remaining_ms:stage.duration_ms}))}));
  initial=await state(base);
  assert.equal(initial.schedule.schedule_version,3,'old persisted ETAs are invalidated when the scheduler format changes');
  assert.equal(initial.schedule.gate_paused,false);
  const beforeSetupProgress=initial.stages[0].progress;
  const beforeSetupTaskProgress=initial.tasks.find(task=>task.stage===1)?.progress||0;
  await advanceClock(base,opensAt-60*60*1000);
  await new Promise(resolve=>setTimeout(resolve,350));initial=await state(base);
  assert.equal(initial.schedule.gate_paused,false,'worker and stage timer continue before the questionnaire');
  assert.ok(initial.stages[0].progress>beforeSetupProgress||initial.tasks.find(task=>task.stage===1)?.progress>beforeSetupTaskProgress,`task checkpoint or stage progress advances before setup: ${JSON.stringify({worker:initial.worker,state:initial.state,stage:initial.stages[0],tasks:initial.tasks.filter(task=>task.stage===1),activity:initial.activity.slice(0,5)})}`);
  handle.prepare('UPDATE setup_state SET schedule_updated_at=? WHERE id=1').run(new Date(opensAt-10_000).toISOString());
  await advanceClock(base,opensAt);
  let current=await waitFor(base,s=>s.setup.pending);
  assert.equal(current.schedule.gate_paused,true);
  assert.equal(current.stages[0].schedule_status,'paused-for-setup');
  assert.ok(current.stages.slice(1).every(stage=>stage.schedule_status==='waiting'));
  assert.ok(current.stages[0].allocated_remaining_ms>0,'last valid active allocation is frozen during setup');
  assert.equal(current.setup.areas.length,18);
  assert.equal(current.setup.submitted_at,null);
  assert.equal(current.setup.displayed_at,new Date(opensAt).toISOString());
  assert.equal(current.setup.trigger_recovered,false,'the continuously available app records an on-time trigger');
  assert.equal((await post(base,'/api/override',{key:emergencyKey,action:'pause',reason:'must remain setup-gated'})).status,409,'emergency controls cannot bypass the setup gate');
  const completedBefore=current.tasks.filter(task=>['completed','skipped'].includes(task.status)).length;
  const stageProgress=current.stages[0].progress;
  await advanceClock(base,opensAt+60*60*1000);
  current=await state(base);
  assert.equal(current.tasks.filter(task=>['completed','skipped'].includes(task.status)).length,completedBefore,'worker must not progress tasks while setup is pending');
  assert.ok(Math.abs(current.stages[0].progress-stageProgress)<0.01,'stage timer must pause during setup');
  assert.equal((await post(base,'/api/setup/submit',{expected_revision:0})).status,409,'unconfirmed suggestions cannot be submitted');
  const answers=Object.fromEntries(current.setup.areas.map(area=>[area.id,area.suggestion]));
  const draft=await put(base,'/api/setup/draft',{answers,confirmed_answers:[],expected_revision:0});
  assert.equal(draft.status,200);const first=await draft.json();
  assert.equal(first.confirmed_answers.length,0,'saving defaults does not confirm suggestions');
  const confirmed=await put(base,'/api/setup/draft',{answers,confirmed_answers:current.setup.areas.map(area=>area.id),expected_revision:first.revision});
  assert.equal(confirmed.status,200);const finalDraft=await confirmed.json();
  const eventResponse=await authorizedFetch(base,'/events');const eventReader=eventResponse.body.getReader();await nextSseState(eventReader,{value:''},()=>true);
  const submitted=await post(base,'/api/setup/submit',{expected_revision:finalDraft.revision});
  assert.equal(submitted.status,200);
  assert.equal((await put(base,'/api/setup/draft',{answers,confirmed_answers:[],expected_revision:finalDraft.revision})).status,409,'submitted answers are final');
  current=await waitFor(base,s=>!s.setup.pending);
  assert.ok(current.setup.submitted_at);assert.equal(current.setup.confirmed_answers.length,18);
  assert.equal(current.schedule.gate_paused,false);
  assert.equal(current.schedule.schedule_version,3);
  assert.ok(current.stages.every(stage=>stage.schedule_revision===current.schedule.revision));
  assert.deepEqual(current.schedule.stages.map(stage=>[stage.stage,stage.expected_start_at,stage.expected_completion_at,stage.allocated_remaining_ms]),current.stages.map(stage=>[stage.stage,stage.expected_start_at,stage.expected_completion_at,stage.allocated_remaining_ms]));
  const unfinished=current.stages.filter(stage=>stage.status!=='completed');
  assert.ok(unfinished.some(stage=>stage.expected_start_at),'submission replaces the waiting state with calculated expected starts');
  for(let index=1;index<unfinished.length;index++)assert.ok(Date.parse(unfinished[index-1].expected_completion_at)<=Date.parse(unfinished[index].expected_start_at),'stage allocations are sequential');
  assert.ok(unfinished.some(stage=>stage.expected_completion_at&&Date.parse(stage.expected_completion_at)>Date.parse(current.schedule.deadline_at)),'late work is projected past the immutable deadline');
  const pushed=await nextSseState(eventReader,{value:''},event=>event.setup.submitted_at&&event.schedule.revision>initial.schedule.revision);
  assert.equal(pushed.schedule.revision,current.schedule.revision,'SSE publishes the recalculated schedule revision');await eventReader.cancel();
  const timedRemaining=current.stages.slice(0,3).reduce((sum,stage)=>sum+stage.remaining_ms,0);
  assert.ok(Math.abs(timedRemaining-(current.timing.remaining_ms-2000))<3000,`weighted allocations reserve verification: ${JSON.stringify({timedRemaining,remaining:current.timing.remaining_ms})}`);
  assert.ok(current.stages.slice(0,3).every(stage=>stage.allocated_remaining_ms>=0),'weighted active schedule publishes nonnegative per-stage allocations');
  assert.equal(current.tasks.filter(task=>['completed','skipped'].includes(task.status)).length,completedBefore,'submission does not manufacture completion');
  assert.equal((await put(base,'/api/setup/draft',{answers,confirmed_answers:[],expected_revision:0})).status,409,'stale revision is rejected');
  handle.close();
  const scheduleBeforeRestart=current.stages.map(stage=>[stage.stage,stage.expected_start_at,stage.expected_completion_at,stage.allocated_remaining_ms]);
  await stop(child);({child,base}=await start(database));
  current=await state(base);assert.ok(current.setup.submitted_at);assert.equal(current.setup.pending,false,'submitted setup does not return after restart');
  assert.deepEqual(current.stages.map(stage=>[stage.stage,stage.expected_start_at,stage.expected_completion_at,stage.allocated_remaining_ms]),scheduleBeforeRestart,'restart restores the persisted schedule without original-duration fallbacks');
  await advanceClock(base,Date.parse('2027-01-01T04:30:00.000Z'));
  current=await state(base);assert.equal(current.setup.deadline_reached,true);assert.equal(current.setup.overdue_review,true);assert.notEqual(current.state.status,'complete');
  assert.equal(current.tasks.filter(task=>['completed','skipped'].includes(task.status)).length,completedBefore,'deadline does not manufacture task completion');
  const checks={deployment:true,database:true,auth:true,workflows:true,blockers:true,frontend_backend:true,preservation:true,readiness:true};
  assert.equal((await post(base,'/api/setup/review',{action:'record-administrator-review',checks})).status,200,'authenticated administrator review is separately recorded');
  current=await waitFor(base,s=>Boolean(s.setup.review_verified_at));assert.notEqual(current.state.status,'complete');
});

test('startup recovers a missed setup trigger after simulated Render downtime exactly once',async t=>{
  const database=path.join(dir,'setup-recovery.sqlite');const scheduled=testEpoch+60_000;let {child,base}=await start(database,++portSeed,false,false,new Date(scheduled).toISOString());
  t.after(async()=>{for(const running of activeChildren)await stop(running).catch(()=>{});});
  const before=await state(base);assert.equal(before.setup.waiting,true,JSON.stringify({setup:before.setup,now:before.state.test_now}));assert.equal(before.setup.displayed_at,null);
  await stop(child);
  const late=testEpoch+4*60*60*1000;const handle=new Database(database);
  handle.prepare('UPDATE state SET test_now=? WHERE id=1').run(new Date(late).toISOString());
  const [first,second]=await Promise.all([
    start(database,Number(new URL(base).port),false,false,new Date(scheduled).toISOString()),
    start(database,++portSeed,false,false,new Date(scheduled).toISOString())
  ]);
  child=first.child;base=first.base;
  const recovered=await waitFor(base,s=>s.setup.pending);
  const concurrent=await state(second.base);
  assert.equal(concurrent.setup.displayed_at,new Date(late).toISOString(),'concurrent backend sees the single global trigger');
  assert.equal(recovered.setup.displayed_at,new Date(late).toISOString(),'actual recovery time is recorded, not the scheduled time');
  assert.equal(recovered.setup.trigger_recovered,true);
  assert.equal(recovered.schedule.gate_paused,true);
  const triggerEvents=handle.prepare("SELECT COUNT(*) count FROM activity WHERE type='setup'").get().count;
  assert.equal(triggerEvents,1,'the durable trigger event is globally idempotent');
  await stop(child);await stop(second.child);
  const again=await start(database,Number(new URL(base).port),false,false,new Date(scheduled).toISOString());
  child=again.child;base=again.base;
  const persisted=await state(base);assert.equal(persisted.setup.displayed_at,new Date(late).toISOString());
  assert.equal(handle.prepare("SELECT COUNT(*) count FROM activity WHERE type='setup'").get().count,1);
  assert.equal(persisted.tasks.filter(task=>['completed','skipped'].includes(task.status)).length,0,'missed-trigger recovery does not progress tasks');
  handle.close();
});

test('randomized blocking incidents meet the daily target, warnings do not block, and recovery defers scheduling',async t=>{
  const database=path.join(dir,'incident-scheduler.sqlite'); let {child,base}=await start(database,++portSeed,true);
  t.after(async()=>{for(const running of activeChildren)await stop(running).catch(()=>{});});
  await post(base,'/api/authorize',{stage:1,key:keys[0]});
  let current=await waitFor(base,s=>s.stages[0].status==='running');
  const initialBlockSchedule=Date.parse(current.state.next_simulation_at);
  assert.equal((await post(base,'/api/override',{key:emergencyKey,action:'pause',reason:'test deferred showcase incidents'})).status,200);
  await advanceClock(base,initialBlockSchedule+60*60*1000);
  current=await state(base);assert.equal(current.state.status,'paused');assert.equal(current.errors.length,0,'incidents are deferred while paused');
  assert.equal((await post(base,'/api/override',{key:emergencyKey,action:'resume',reason:'resume incident schedule test'})).status,200);
  current=await waitFor(base,s=>s.state.status==='running');
  const blockSchedule=Date.parse(current.state.next_simulation_at); const warningSchedule=Date.parse(current.state.next_warning_at);
  assert.ok(blockSchedule-Date.parse(current.state.test_now)>=5*60*60*1000);
  assert.ok(blockSchedule-Date.parse(current.state.test_now)<=7*60*60*1000);
  assert.ok(warningSchedule<blockSchedule);
  await advanceClock(base,warningSchedule);
  current=await waitFor(base,s=>s.incident_summary.warnings_last_24h>=1);
  assert.equal(current.state.status,'running'); assert.equal(Date.parse(current.state.next_simulation_at),blockSchedule);
  const incidents=[];
  for(let index=0;index<3;index++) {
    const due=Date.parse((await state(base)).state.next_simulation_at);
    await advanceClock(base,due);
    current=await waitFor(base,s=>s.state.status==='blocked');
    const incident=current.errors.find(error=>error.severity==='critical'&&error.status==='blocked');
    assert.ok(incident);assert.match(incident.id,/^[a-f0-9]{32}$/);incidents.push(incident);
    assert.equal((await post(base,'/__test/error',{code:'MEM-ALLOC',severity:'critical'})).status,400,'no second blocking incident while paused');
    assert.equal((await post(base,'/api/recovery/start',{key:'bad',errorId:incident.id})).status,403);
    const authorized=await post(base,'/api/recovery/start',{key:emergencyKey,errorId:incident.id});assert.equal(authorized.status,200);
    const recovery=(await state(base)).current_recovery;assert.equal(Date.parse(recovery.expected_completion_at)-Date.parse(recovery.started_at),30*60*1000);
    await post(base,'/__test/recovery-outcome',{fail:false});
    assert.equal((await post(base,'/__test/error',{code:'CACHE-CORRUPT',severity:'critical'})).status,400,'recovery prevents another incident');
    await advanceClock(base,Date.parse(recovery.expected_completion_at));
    current=await waitFor(base,s=>s.state.status==='running'&&s.current_recovery.status==='completed');
    const next=Date.parse(current.state.next_simulation_at),finished=Date.parse(recovery.expected_completion_at);
    assert.ok(next-finished>=5*60*60*1000&&next-finished<=7*60*60*1000,'recovery completion defers the next incident by a randomized interval');
    if(index===0) {
      const persisted=next;await stop(child);({child,base}=await start(database,Number(new URL(base).port),true));
      current=await state(base);assert.equal(Date.parse(current.state.next_simulation_at),persisted);
    }
  }
  assert.equal(new Set(incidents.map(error=>error.id)).size,3);
  assert.ok(Date.parse(incidents[2].occurred_at)-Date.parse(incidents[0].occurred_at)<24*60*60*1000);
  assert.equal((await state(base)).incident_summary.blocking_last_24h,3);
});

test('all demonstration keys, sequential stages, SSE, background work, skip, completion, and permanent ready state',async t=>{
  const database=path.join(dir,'full.sqlite'); let {child,base,clockMs}=await start(database);
  t.after(async()=>{for(const running of activeChildren) await stop(running).catch(()=>{});});

  const stream=await authorizedFetch(base,'/events'); assert.match(stream.headers.get('content-type'),/^text\/event-stream/);
  const reader=stream.body.getReader(); const buffer={value:''};
  const initial=await nextSseState(reader,buffer,()=>true); assert.equal(initial.state.status,'idle');
  assert.equal(JSON.stringify(initial).includes(keys[0]),false);
  assert.deepEqual(initial.stages.slice(0,3).map(stage=>stage.schedule_weight_ms),[72,24,48].map(hours=>hours*60*60*1000));
  assert.ok(initial.stages.slice(0,3).every(stage=>stage.duration_ms<stage.schedule_weight_ms));
  const invalid=await post(base,'/api/authorize',{stage:1,key:'not-a-demo-key'}); assert.equal(invalid.status,403);
  const outOfOrder=await post(base,'/api/authorize',{stage:2,key:keys[1]}); assert.equal(outOfOrder.status,409);
  let result=await post(base,'/api/authorize',{stage:1,key:keys[0]}); assert.equal(result.status,200);
  let live=await nextSseState(reader,buffer,s=>s.activity.some(item=>item.message.includes('Stage 1 authorized')));
  assert.equal(live.stages[0].status,'authorized');
  live=await waitFor(base,s=>s.stages[0].status==='running');
  const stageOneAllocation=live.stages[0].duration_ms;
  const stageScheduleRevision=live.schedule.revision;
  const stageStarted=Date.parse(live.stages[0].stage_started_at);
  assert.ok(stageOneAllocation>0&&stageOneAllocation<72*60*60*1000,'stage duration is compressed to the available deadline window');
  assert.equal(live.stages[0].stage_expected_completion_at,live.stages[0].expected_completion_at);
  assert.ok(Date.parse(live.stages[0].expected_completion_at)>=stageStarted+stageOneAllocation,'work-weight ETA remains separate from the deadline-compressed execution timer');

  const badPause=await post(base,'/api/override',{key:'bad',action:'pause',reason:'test pause'}); assert.equal(badPause.status,403);
  result=await post(base,'/api/override',{key:emergencyKey,action:'pause',reason:'verify pause event'}); assert.equal(result.status,200);
  live=await nextSseState(reader,buffer,s=>s.state.paused===1); assert.equal(live.activity[0].message,'Emergency override: pause — verify pause event');
  clockMs=stageStarted+15*60*1000; await advanceClock(base,clockMs);
  live=await state(base); assert.equal(live.stages[0].progress,0);
  assert.ok(Date.parse(live.stages[0].stage_expected_completion_at)<=Date.parse(live.schedule.deadline_at));
  result=await post(base,'/api/override',{key:emergencyKey,action:'resume',reason:'verify resume event'}); assert.equal(result.status,200);
  live=await nextSseState(reader,buffer,s=>s.state.paused===0&&s.activity.some(item=>item.message==='Emergency override: resume — verify resume event'));
  assert.equal(live.overrides[0].action,'resume');
  assert.equal(live.stages[0].paused_duration_ms,15*60*1000);
  clockMs=stageStarted+stageOneAllocation/2+15*60*1000;
  await advanceClock(base,clockMs);
  live=await nextSseState(reader,buffer,s=>s.stages[0].progress>=39.99);
  live=await waitFor(base,s=>s.stages[0].progress>=39.99&&s.tasks.filter(task=>task.stage===1&&['completed','skipped'].includes(task.status)).length>=2);
  assert.equal(live.tasks.filter(task=>task.stage===1&&['completed','skipped'].includes(task.status)).length,2,'stage progress counts persisted completed task work, not elapsed percentage');
  assert.equal(live.stages[0].progress,live.schedule.stages[0].progress,'stage progress comes from the same authoritative API schedule');
  assert.equal(live.progress,live.schedule.progress,'overall and stage progress share the authoritative schedule');
  const beforeWarning=Date.parse(live.stages[0].stage_expected_completion_at);
  result=await post(base,'/__test/error',{code:'STORE-INTEGRITY',severity:'warning'}); assert.equal(result.status,200);
  live=await nextSseState(reader,buffer,s=>s.errors.some(error=>error.code==='STORE-INTEGRITY'));
  assert.ok(live.errors.some(error=>error.severity==='warning'&&error.code==='STORE-INTEGRITY'));
  assert.ok(Date.parse(live.stages[0].stage_expected_completion_at)<=Date.parse(live.schedule.deadline_at));
  assert.ok(live.stages[0].progress>=39.99,JSON.stringify({progress:live.stages[0].progress,expected:live.stages[0].stage_expected_completion_at}));
  await reader.cancel();
  for(let attempt=0;attempt<8;attempt++){
    live=await state(base);
    if(live.stages[0].status==='completed')break;
    const expected=Date.parse(live.stages[0].expected_completion_at);
    assert.ok(Number.isFinite(expected)&&expected>clockMs,'unfinished stage retains a future authoritative ETA');
    const previousRevision=live.schedule.revision;clockMs=expected;await advanceClock(base,clockMs);
    live=await waitFor(base,s=>s.stages[0].status==='completed'||s.schedule.revision>previousRevision);
  }
  live=await waitFor(base,s=>s.stages[0].status==='completed'); // worker continues with the dashboard and SSE disconnected
  const stage1Expected=Date.parse(live.stages[0].stage_completed_at);
  assert.equal(Date.parse(live.stages[0].stage_completed_at),stage1Expected);
  assert.ok(live.schedule.revision>stageScheduleRevision,'task and stage completion publish a new schedule revision');
  assert.equal(live.schedule.stages[0].expected_completion_at,live.stages[0].stage_completed_at,'completed card retains its genuine completion timestamp');

  result=await post(base,'/api/authorize',{stage:2,key:keys[1]}); assert.equal(result.status,200);
  live=await waitFor(base,s=>s.stages[1].status==='running');
  const stageTwoAllocation=live.stages[1].duration_ms;
  assert.ok(stageTwoAllocation>0&&stageTwoAllocation<24*60*60*1000);
  clockMs=Date.parse(live.stages[1].stage_started_at)+stageTwoAllocation;
  await advanceClock(base,clockMs); await waitFor(base,s=>s.stages[1].status==='completed');

  result=await post(base,'/api/authorize',{stage:3,key:keys[2]}); assert.equal(result.status,200);
  live=await waitFor(base,s=>s.stages[2].status==='running');
  const skipStream=await authorizedFetch(base,'/events'); const skipReader=skipStream.body.getReader(); await nextSseState(skipReader,{value:''},()=>true);
  result=await post(base,'/api/override',{key:emergencyKey,action:'skip',taskId:'inference',reason:'showcase skips optional inference'});
  assert.equal(result.status,200);
  const skipEvent=await nextSseState(skipReader,{value:''},s=>s.overrides[0]?.action==='skip');
  assert.equal(skipEvent.tasks.find(task=>task.id==='inference').status,'skipped'); await skipReader.cancel();
  const stageThreeAllocation=live.stages[2].duration_ms;
  assert.ok(stageThreeAllocation>0&&stageThreeAllocation<48*60*60*1000);
  clockMs=Date.parse(live.stages[2].stage_started_at)+stageThreeAllocation;
  await advanceClock(base,clockMs); await waitFor(base,s=>s.stages[2].status==='completed');
  const completionStream=await authorizedFetch(base,'/events'); const completionReader=completionStream.body.getReader();
  await nextSseState(completionReader,{value:''},()=>true);
  result=await post(base,'/api/authorize',{stage:4,key:keys[3]}); assert.equal(result.status,200);
  await nextSseState(completionReader,{value:''},()=>true);
  let completionEvent=await nextSseState(completionReader,{value:''},s=>s.state.status==='paused'&&s.tasks.filter(task=>task.stage===4).every(task=>['completed','skipped'].includes(task.status)));
  const reviewChecks={deployment:true,database:true,auth:true,workflows:true,blockers:true,frontend_backend:true,preservation:true,readiness:true};
  assert.equal((await post(base,'/api/setup/review',{action:'record-administrator-review',checks:reviewChecks})).status,200);
  completionEvent=await nextSseState(completionReader,{value:''},s=>s.state.status==='complete');
  assert.match(completionEvent.activity[0].message,/SAVO IS READY/); await completionReader.cancel();
  let completed=await state(base);
  assert.equal(completed.state.status,'complete'); assert.equal(completed.progress,100);
  assert.equal((await post(base,'/__test/error',{code:'RT-SYNC',severity:'critical'})).status,400,'completed SAVO cannot receive another incident');
  assert.ok(completed.stages.every(stage=>stage.status==='completed'));
  assert.equal(completed.tasks.find(task=>task.id==='inference').status,'skipped');
  assert.match(completed.tasks.find(task=>task.id==='response').result.message,/no response was claimed/);
  assert.ok(completed.authorizations.filter(item=>item.accepted).length>=4);
  assert.ok(completed.authorizations.some(item=>item.stage===2&&item.accepted===0));
  assert.ok(completed.overrides.some(item=>item.action==='skip'));
  assert.ok(completed.overrides.some(item=>item.action==='pause'));
  assert.ok(completed.overrides.some(item=>item.action==='resume'));
  assert.ok(Date.parse(completed.state.completed_at)<=Date.parse(completed.schedule.deadline_at),'genuine completion stays within the fixed deadline');
  const completionTime=completed.state.completed_at;

  const reconnect=await authorizedFetch(base,'/events'); const reconnectReader=reconnect.body.getReader();
  const restored=await nextSseState(reconnectReader,{value:''},s=>s.state.status==='complete');
  assert.equal(restored.state.completed_at,completionTime); await reconnectReader.cancel();
  await stop(child);
  const restarted=await start(database,Number(new URL(base).port));
  completed=await state(restarted.base);
  assert.equal(completed.state.status,'complete'); assert.equal(completed.state.completed_at,completionTime);
  assert.equal((await post(restarted.base,'/api/authorize',{stage:4,key:keys[3]})).status,409);
  assert.equal((await post(restarted.base,'/api/override',{key:emergencyKey,action:'pause',reason:'cannot alter ready state'})).status,409);
  const page=await fetch(restarted.base); assert.equal(page.status,200);
  const markup=await page.text(); const asset=markup.match(/src="([^"]+\.js)"/);
  assert.ok(asset); const script=await (await fetch(new URL(asset[1],restarted.base))).text();
  assert.match(script,/SAVO IS READY/);
});

test('retry requires emergency authorization, is recorded, and mandatory tasks cannot be skipped',async t=>{
  const database=path.join(dir,'retry.sqlite'); const {child,base}=await start(database);
  t.after(()=>stop(child));
  const db=new Database(database);
  await post(base,'/api/authorize',{stage:1,key:keys[0]});
  await waitFor(base,s=>s.tasks.some(task=>task.status==='running'));
  await post(base,'/api/override',{key:emergencyKey,action:'pause',reason:'hold for retry test'});
  const pending=db.prepare("SELECT id FROM tasks WHERE stage=1 AND status='running' ORDER BY rowid LIMIT 1").get();
  assert.ok(pending);
  db.prepare("UPDATE tasks SET status='failed',error='Injected integration test failure' WHERE id=?").run(pending.id);
  db.prepare("UPDATE stages SET status='failed',error='Injected integration test failure' WHERE stage=1").run();
  db.prepare("UPDATE state SET status='failed',current_stage=1,current_task=?,paused=1 WHERE id=1").run(pending.id);
  const mandatorySkip=await post(base,'/api/override',{key:emergencyKey,action:'skip',taskId:'runtime',reason:'try to skip mandatory check'});
  assert.equal(mandatorySkip.status,400);
  const retryStream=await authorizedFetch(base,'/events'); const retryReader=retryStream.body.getReader();
  await nextSseState(retryReader,{value:''},()=>true);
  assert.equal((await post(base,'/api/retry',{taskId:pending.id,key:'bad',reason:'retry test'})).status,403);
  const retry=await post(base,'/api/retry',{taskId:pending.id,key:emergencyKey,reason:'retry injected failure'});
  assert.equal(retry.status,200);
  const retryEvent=await nextSseState(retryReader,{value:''},s=>s.overrides[0]?.action==='retry');
  assert.equal(retryEvent.recovery_history[0].task_id,pending.id); await retryReader.cancel();
  const stage=await waitFor(base,s=>s.stages[0].status==='running');
  const end=Date.parse(stage.stages[0].stage_expected_completion_at);
  await advanceClock(base,end);
  const finished=await waitFor(base,s=>s.stages[0].status==='completed');
  assert.equal(finished.tasks.find(task=>task.id===pending.id).status,'completed');
  assert.equal(finished.recovery_history[0].task_id,pending.id);
  assert.equal(finished.overrides[0].action,'retry');
  db.close();
});

test('interrupted task is recovered after backend restart without losing its attempt history',async t=>{
  const database=path.join(dir,'interrupt.sqlite'); let {child,base}=await start(database);
  t.after(async()=>{for(const running of activeChildren) await stop(running).catch(()=>{});});
  await post(base,'/api/authorize',{stage:1,key:keys[0]});
  let interrupted=await waitFor(base,s=>s.stages[0].status==='running'&&s.tasks.some(task=>task.status==='running'));
  const started=Date.parse(interrupted.stages[0].stage_started_at);
  await advanceClock(base,started+24*60*60*1000);
  interrupted=await waitFor(base,s=>s.stages[0].progress>30&&s.tasks.some(task=>task.status==='running'));
  const task=interrupted.tasks.find(item=>item.status==='running'); const attempt=task.attempts;
  const progress=task.progress;
  const stageProgress=interrupted.stages[0].progress;
  await stop(child,'SIGKILL');
  ({child,base}=await start(database,Number(new URL(base).port)));
  const restored=await waitFor(base,s=>s.stages[0].status==='running'&&s.tasks.find(item=>item.id===task.id)?.status==='running');
  assert.equal(restored.stages[0].stage_started_at,new Date(started).toISOString());
  assert.ok(restored.stages[0].progress>=stageProgress-0.1,`persisted task progress regressed across restart (${stageProgress} -> ${restored.stages[0].progress})`);
  assert.ok(restored.tasks.find(item=>item.id===task.id).progress>=Math.floor(progress),JSON.stringify({id:task.id,before:progress,after:restored.tasks.find(item=>item.id===task.id).progress,status:restored.tasks.find(item=>item.id===task.id).status}));
  assert.equal(restored.tasks.find(item=>item.id===task.id).attempts,attempt);
  await advanceClock(base,started+interrupted.stages[0].duration_ms);
  const recovered=await waitFor(base,s=>s.stages[0].status==='completed');
  assert.ok(recovered.activity.some(item=>item.type==='recovery'&&item.message.includes('recovered after backend restart')));
  assert.equal(recovered.tasks.find(item=>item.id===task.id).attempts,attempt);
});

test('critical errors block progress and require persisted 30-minute emergency recovery with verification',async t=>{
  const database=path.join(dir,'recovery.sqlite'); let {child,base}=await start(database);
  t.after(async()=>{for(const running of activeChildren) await stop(running).catch(()=>{});});
  await post(base,'/api/authorize',{stage:1,key:keys[0]});
  let current=await waitFor(base,s=>s.stages[0].status==='running');
  const stageStart=Date.parse(current.stages[0].stage_started_at);
  await advanceClock(base,stageStart+12*60*60*1000);
  current=await waitFor(base,s=>s.stages[0].progress>16);
  const savedProgress=current.stages[0].progress;
  const stream=await authorizedFetch(base,'/events'); const reader=stream.body.getReader(); await nextSseState(reader,{value:''},()=>true);
  const injected=await post(base,'/__test/error',{code:'RT-SYNC',severity:'critical'}); assert.equal(injected.status,200);
  current=await nextSseState(reader,{value:''},s=>s.state.status==='blocked');
  assert.equal(current.errors[0].severity,'critical'); assert.match(current.errors[0].diagnostic,/42 ms/);
  assert.equal(current.stages[0].progress,savedProgress); await reader.cancel();
  assert.equal((await post(base,'/api/override',{key:emergencyKey,action:'pause',reason:'cannot alter blocker'})).status,409);
  assert.equal((await post(base,'/api/recovery/start',{key:'wrong',errorId:current.errors[0].id})).status,403);
  const recoveryStart=await post(base,'/api/recovery/start',{key:emergencyKey,errorId:current.errors[0].id}); assert.equal(recoveryStart.status,200);
  current=await state(base);
  const recoveryId=current.state.current_recovery_id;
  const startedAt=current.current_recovery.started_at;
  assert.equal(Date.parse(current.current_recovery.expected_completion_at)-Date.parse(startedAt),30*60*1000);
  await post(base,'/__test/recovery-outcome',{fail:true});
  const recoveryStream=await authorizedFetch(base,'/events'); const recoveryReader=recoveryStream.body.getReader(); await nextSseState(recoveryReader,{value:''},()=>true);
  await advanceClock(base,Date.parse(startedAt)+15*60*1000);
  current=await nextSseState(recoveryReader,{value:''},s=>s.current_recovery?.live_progress>=50&&s.current_recovery.phase==='execution');
  assert.equal(current.current_recovery.phase,'execution'); await recoveryReader.cancel();
  let clock=Date.parse(startedAt)+30*60*1000-1000;
  await advanceClock(base,clock);
  current=await state(base); assert.equal(current.state.status,'recovering'); assert.ok(current.current_recovery.live_progress>99);

  await stop(child); ({child,base}=await start(database,Number(new URL(base).port)));
  current=await state(base); assert.equal(current.state.current_recovery_id,recoveryId);
  assert.equal(current.current_recovery.started_at,startedAt); assert.equal(current.state.status,'recovering');
  const failureStream=await authorizedFetch(base,'/events'); const failureReader=failureStream.body.getReader(); await nextSseState(failureReader,{value:''},()=>true);
  clock+=1000; await advanceClock(base,clock);
  current=await nextSseState(failureReader,{value:''},s=>s.state.status==='blocked'&&s.current_recovery.status==='failed');
  await failureReader.cancel();
  assert.equal(current.stages[0].progress,savedProgress);
  assert.equal((await post(base,'/api/override',{key:emergencyKey,action:'resume',reason:'attempt bypass'})).status,409);
  await post(base,'/__test/recovery-outcome',{fail:false});
  const successStream=await authorizedFetch(base,'/events'); const successReader=successStream.body.getReader(); await nextSseState(successReader,{value:''},()=>true);
  assert.equal((await post(base,'/api/recovery/start',{key:emergencyKey,errorId:current.errors[0].id})).status,200);
  const secondStart=Date.parse((await state(base)).current_recovery.started_at);
  await advanceClock(base,secondStart+30*60*1000);
  current=await nextSseState(successReader,{value:''},s=>s.state.status==='running'&&s.current_recovery.status==='completed');
  await successReader.cancel();
  assert.equal(current.stages[0].progress,savedProgress);
  assert.equal(current.stages[0].paused_duration_ms,60*60*1000);
  assert.equal(current.timing.recovery_ms,60*60*1000);
  assert.equal(current.errors[0].status,'resolved');
  const expected=Date.parse(current.schedule.deadline_at);
  assert.ok(Date.parse(current.stages[0].stage_expected_completion_at)<=expected);
  await advanceClock(base,expected);
  current=await waitFor(base,s=>s.setup.deadline_reached);
  assert.notEqual(current.stages[0].status,'completed','deadline does not complete outstanding work');
});

test('local model inference and production verification complete with no provider credentials',async t=>{
  const {child,base}=await start(path.join(dir,'local-model.sqlite'));
  t.after(async()=>{for(const running of activeChildren) await stop(running).catch(()=>{});});
  for(let stage=1;stage<=4;stage++) {
    const response=await post(base,'/api/authorize',{stage,key:keys[stage-1]});
    assert.equal(response.status,200);
    const started=await waitFor(base,s=>s.stages[stage-1].status==='running');
    if(stage<4){await advanceClock(base,Date.parse(started.stages[stage-1].stage_started_at)+started.stages[stage-1].duration_ms);await waitFor(base,s=>s.stages[stage-1].status==='completed');}
    else {
      await waitFor(base,s=>s.state.status==='paused'&&s.tasks.filter(task=>task.stage===4).every(task=>['completed','skipped'].includes(task.status)));
      const checks={deployment:true,database:true,auth:true,workflows:true,blockers:true,frontend_backend:true,preservation:true,readiness:true};
      assert.equal((await post(base,'/api/setup/review',{action:'record-administrator-review',checks})).status,200);
      await waitFor(base,s=>s.stages[3].status==='completed');
    }
  }
  const result=await state(base);
  assert.equal(result.state.status,'complete');
  assert.equal(result.tasks.find(task=>task.id==='credentials').status,'completed');
  assert.equal(result.tasks.find(task=>task.id==='connectivity').result.mode,'local-demo');
  assert.match(result.tasks.find(task=>task.id==='inference').result.response,/SAVO_LOCAL_MODEL_OK/);
  assert.equal(result.tasks.find(task=>task.id==='response').status,'completed');
  assert.equal(result.tasks.find(task=>task.id==='model-health').result.message,'Local model health check passed');
});

test('a legacy fast-completed timed stage is preserved and flagged once for administrator review',async t=>{
  const database=path.join(dir,'legacy.sqlite'); let {child,base}=await start(database);
  t.after(async()=>{for(const running of activeChildren) await stop(running).catch(()=>{});fs.rmSync(dir,{recursive:true,force:true});});
  const db=new Database(database);
  const started=new Date(testEpoch).toISOString(); const completed=new Date(testEpoch+1000).toISOString();
  db.prepare("UPDATE stages SET status='completed',started_at=?,completed_at=?,stage_started_at=?,stage_expected_completion_at=?,stage_completed_at=?,progress_floor=1 WHERE stage=1")
    .run(started,completed,started,completed,completed);
  db.prepare("UPDATE tasks SET status='completed',progress=100,result='{}' WHERE stage=1").run();
  db.prepare("UPDATE state SET status='ready',current_stage=1,first_started_at=?,completed_at=NULL WHERE id=1").run(started);
  db.close(); await stop(child);
  ({child,base}=await start(database,Number(new URL(base).port)));
  let result=await state(base);
  assert.equal(result.stages[0].status,'completed');
  assert.ok(result.tasks.filter(task=>task.stage===1).every(task=>task.status==='completed'));
  const warning='has a completion timestamp shorter than its recorded duration';
  assert.ok(result.activity.some(item=>item.message.includes(warning)));
  await stop(child);
  ({child,base}=await start(database,Number(new URL(base).port)));
  result=await state(base);
  assert.equal(result.stages[0].status,'completed');
  assert.ok(result.tasks.filter(task=>task.stage===1).every(task=>task.status==='completed'));
  assert.equal(result.activity.filter(item=>item.message.includes(warning)).length,1);
});
