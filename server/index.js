import 'dotenv/config';
import express from 'express';
import { randomInt } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { db, log, now, snapshot } from './db.js';
import { injectSimulatedError, seedLegacyStageClock, setPublishState, startRecovery, startWorker, wakeWorker, worker } from './worker.js';
import { authenticate, checkLogin, createSession, removeSession, sessionActive, workerHeaders } from './auth.js';

const app = express();
app.set('trust proxy',1);
const port = Number(process.env.PORT || 3001);
const __dirname = path.dirname(fileURLToPath(import.meta.url));
app.disable('x-powered-by'); app.use(express.json({ limit: '16kb' }));
const stageKeys = { 1:'STAGE_01_KEY', 2:'STAGE_02_KEY', 3:'STAGE_03_KEY', 4:'STAGE_04_KEY' };
const clients = new Set();
const publish = () => {
  const data = JSON.stringify(snapshot(worker));
  for (const client of clients) {
    if(!sessionActive(client.tokenHash)) { client.res.end(); clients.delete(client); continue; }
    try { client.res.write(`event: state\ndata: ${data}\n\n`); }
    catch { clients.delete(client); }
  }
};
setPublishState(publish);
setInterval(publish, 5000).unref();

app.get('/api/session',(req,res)=>res.set('Cache-Control','no-store').json({authenticated:authenticate(req)}));
app.post('/api/login',(req,res)=>{
  const result=checkLogin(req,res);
  if(!result.ok) return res.status(result.status).json({error:result.error});
  const expiresAt=createSession(req,res);
  res.set('Cache-Control','no-store').json({ok:true,expires_at:expiresAt});
});
app.post('/api/logout',(req,res)=>{const tokenHash=removeSession(req,res);for(const client of clients)if(client.tokenHash===tokenHash){client.res.end();clients.delete(client)}res.set('Cache-Control','no-store').json({ok:true});});
const requireAdmin=(req,res,next)=>{
  if(req.get('x-savo-worker-auth')&&req.get('x-savo-worker-auth')===workerHeaders['x-savo-worker-auth']) return next();
  if(!authenticate(req)) return res.status(401).json({error:'Administrator sign-in is required.'});
  next();
};
app.use('/api',requireAdmin);
app.use('/events',requireAdmin);

app.get('/api/state', (_req,res) => res.json(snapshot(worker)));
app.get('/api/health', (_req,res) => { try { res.json({ok:db.prepare('SELECT 1 as ok').get().ok === 1, worker:worker.running}); } catch { res.status(503).json({ok:false}); } });
app.get('/api/model/health', (_req,res) => res.json({ready:true,mode:'local-demo',runtime:'SAVO demonstration model'}));
app.post('/api/model/inference', (req,res) => {
  const prompt = req.body?.prompt;
  if (typeof prompt !== 'string' || prompt.trim().length < 1 || prompt.length > 500) return res.status(400).json({error:'Provide a prompt between 1 and 500 characters.'});
  res.json({mode:'local-demo',output:'SAVO_LOCAL_MODEL_OK — demonstration inference completed locally.'});
});
if (process.env.SAVO_TEST_CLOCK==='1') {
  app.post('/__test/clock',(req,res)=>{
    const date=new Date(req.body?.at);
    if(!Number.isFinite(date.getTime())) return res.status(400).json({error:'Provide a valid test timestamp.'});
    db.prepare('UPDATE state SET test_now=?,updated_at=? WHERE id=1').run(date.toISOString(),date.toISOString());
    wakeWorker(); publish(); res.json({now:date.toISOString()});
  });
  app.post('/__test/error',(req,res)=>{
    try { const id=injectSimulatedError(req.body?.code,req.body?.severity||'critical'); res.json({id}); }
    catch(error) { res.status(400).json({error:error.message}); }
  });
  app.post('/__test/recovery-outcome',(req,res)=>{
    if(typeof req.body?.fail!=='boolean') return res.status(400).json({error:'Provide a boolean fail value.'});
    db.prepare('UPDATE state SET force_recovery_failure=? WHERE id=1').run(req.body.fail?1:2); res.json({ok:true});
  });
}
app.get('/events', (req,res) => { res.set({ 'Content-Type':'text/event-stream','Cache-Control':'no-cache, no-transform','Connection':'keep-alive','X-Accel-Buffering':'no' }); res.flushHeaders(); res.write(`event: state\ndata: ${JSON.stringify(snapshot(worker))}\n\n`); if(!req.adminTokenHash){res.end();return}const client={res,tokenHash:req.adminTokenHash};clients.add(client);req.on('close',()=>clients.delete(client)); });
app.post('/api/authorize', (req,res) => {
  const stage = Number(req.body?.stage); const key = req.body?.key;
  if (![1,2,3,4].includes(stage) || typeof key !== 'string' || key.length > 1024) return res.status(400).json({error:'Provide a valid stage and authorization key.'});
  const expected = process.env[stageKeys[stage]];
  const earlierIncomplete = stage > 1 && db.prepare("SELECT COUNT(*) n FROM stages WHERE stage<? AND status!='completed'").get(stage).n;
  const stateStatus = db.prepare('SELECT status FROM state WHERE id=1').get().status;
  const complete = stateStatus === 'complete';
  const stageStatus=db.prepare('SELECT status FROM stages WHERE stage=?').get(stage)?.status;
  const keyValid = Boolean(expected && key && key === expected);
  const accepted = keyValid && !earlierIncomplete && !complete && stageStatus==='locked' && !['blocked','recovering'].includes(stateStatus);
  db.prepare('INSERT INTO authorizations(stage,accepted,created_at) VALUES(?,?,?)').run(stage,accepted?1:0,now());
  if (!keyValid) { log('authorization','Authorization rejected',stage); publish(); return res.status(403).json({error:'Authorization key is invalid or not configured.'}); }
  if (earlierIncomplete) { log('authorization',`Stage ${stage} authorization rejected: earlier stage incomplete`,stage); publish(); return res.status(409).json({error:`Stage ${stage} is locked until all earlier stages complete.`}); }
  if (complete) { log('authorization','Authorization rejected: first boot is already complete',stage); publish(); return res.status(409).json({error:'First boot is already complete.'}); }
  if(stageStatus!=='locked') { log('authorization',`Stage ${stage} is already authorized or has started`,stage); publish(); return res.status(409).json({error:'This stage is already authorized or has started.'}); }
  if(['blocked','recovering'].includes(stateStatus)) { log('authorization','Stage authorization rejected while recovery is required',stage); publish(); return res.status(409).json({error:'Complete emergency recovery before authorizing another stage.'}); }
  db.prepare("UPDATE stages SET status='authorized',error=NULL WHERE stage=? AND status='locked'").run(stage);
  db.prepare("UPDATE state SET status='ready',current_stage=?,updated_at=? WHERE id=1").run(stage,now());
  log('authorization',`Stage ${stage} authorized`,stage); publish(); res.json({ok:true});
});
app.post('/api/override', (req,res) => {
  const {key,action,reason,taskId} = req.body || {};
  if (typeof key !== 'string' || typeof action !== 'string' || typeof reason !== 'string' || reason.trim().length < 4 || reason.length > 500) return res.status(400).json({error:'Provide an action, key, and reason of at least 4 characters.'});
  if (!process.env.EMERGENCY_OVERRIDE_KEY || key !== process.env.EMERGENCY_OVERRIDE_KEY) { log('authorization','Emergency override authorization rejected'); return res.status(403).json({error:'Emergency override key is invalid or not configured.'}); }
  if (!['pause','resume','skip'].includes(action)) return res.status(400).json({error:'Unsupported override action.'});
  const paused = action === 'pause' ? 1 : action === 'resume' ? 0 : undefined;
  const tx = db.transaction(() => {
    const currentState=db.prepare('SELECT * FROM state WHERE id=1').get();
    if (currentState.status === 'complete') return {status:409,error:'First boot is already complete.'};
    if (['blocked','recovering'].includes(currentState.status)) return {status:409,error:'A blocking error requires verified emergency recovery before other controls can be used.'};
    let task;
    if (action === 'skip') {
      task = typeof taskId === 'string' && db.prepare('SELECT * FROM tasks WHERE id=?').get(taskId);
      if (!task || !task.optional || task.status !== 'pending') return {status:400,error:'Only an explicitly optional, pending task can be skipped.'};
      const prior = task.stage > 1 && db.prepare("SELECT COUNT(*) n FROM stages WHERE stage<? AND status!='completed'").get(task.stage).n;
      const stage = db.prepare('SELECT status FROM stages WHERE stage=?').get(task.stage)?.status;
      if (prior || !['authorized','running','failed'].includes(stage)) return {status:409,error:'The optional task can only be skipped after its stage is authorized.'};
      const changed = db.prepare("UPDATE tasks SET status='skipped',progress=100,result=?,completed_at=?,updated_at=? WHERE id=? AND status='pending'").run(JSON.stringify({reason:reason.trim()}),now(),now(),taskId).changes;
      if (!changed) return {status:409,error:'The optional task already started or changed status.'};
    }
    if (paused !== undefined) {
      const stage=currentState.current_stage&&db.prepare('SELECT * FROM stages WHERE stage=?').get(currentState.current_stage);
      if(paused && stage && stage.status==='running' && !stage.pause_started_at) db.prepare('UPDATE stages SET pause_started_at=? WHERE stage=?').run(now(),stage.stage);
      if(!paused && stage?.pause_started_at) {
        const pauseMs=Math.max(0,Date.parse(now())-Date.parse(stage.pause_started_at));
        db.prepare('UPDATE stages SET paused_duration_ms=paused_duration_ms+?,pause_started_at=NULL,stage_expected_completion_at=?,last_progress_update_at=? WHERE stage=?')
          .run(pauseMs,new Date(Date.parse(stage.stage_expected_completion_at)+pauseMs).toISOString(),now(),stage.stage);
      }
      if(!paused) {
        const schedule=new Date(Date.parse(now())+randomInt(5,8)*60*60*1000).toISOString();
        const warning=new Date(Date.parse(now())+randomInt(2,5)*60*60*1000).toISOString();
        db.prepare('UPDATE state SET next_simulation_at=?,next_warning_at=? WHERE id=1').run(schedule,warning);
        if(stage) db.prepare('UPDATE stages SET next_simulation_at=? WHERE stage=?').run(schedule,stage.stage);
      }
      db.prepare('UPDATE state SET paused=?,status=?,updated_at=? WHERE id=1').run(paused,paused?'paused':'running',now());
    }
    db.prepare('INSERT INTO overrides(action,reason,task_id,created_at) VALUES(?,?,?,?)').run(action,reason.trim(),taskId || null,now());
    log('recovery',`Emergency override: ${action} — ${reason.trim()}`,null,taskId || null);
    return null;
  });
  const error=tx.immediate();
  if (error) return res.status(error.status).json({error:error.error});
  publish(); res.json({ok:true});
});
app.post('/api/recovery/start',(req,res)=>{
  const {key,errorId}=req.body||{};
  if(typeof key!=='string'||key!==process.env.EMERGENCY_OVERRIDE_KEY) { log('authorization','Emergency recovery authorization rejected'); publish(); return res.status(403).json({error:'Emergency override key is invalid or not configured.'}); }
  if(typeof errorId!=='string'||errorId.length>80) return res.status(400).json({error:'Choose a valid blocking error for recovery.'});
  try { const recoveryId=startRecovery(errorId); res.json({ok:true,recoveryId}); }
  catch(error) { res.status(409).json({error:error.message}); }
});
app.post('/api/retry', (req,res) => {
  const {taskId,key,reason} = req.body || {};
  if (typeof key !== 'string' || key !== process.env.EMERGENCY_OVERRIDE_KEY) { log('authorization','Emergency retry authorization rejected'); publish(); return res.status(403).json({error:'Emergency override key is invalid or not configured.'}); }
  if (typeof reason !== 'string' || reason.trim().length < 4 || reason.length > 500) return res.status(400).json({error:'Provide a retry reason of at least 4 characters.'});
  const currentState=db.prepare('SELECT * FROM state WHERE id=1').get();
  if (currentState.status === 'complete') return res.status(409).json({error:'First boot is already complete.'});
  if (['blocked','recovering'].includes(currentState.status)) return res.status(409).json({error:'Resolve the blocking error through emergency recovery before retrying a task.'});
  const task = typeof taskId === 'string' && db.prepare('SELECT * FROM tasks WHERE id=?').get(taskId);
  if (!task || task.status !== 'failed') return res.status(400).json({error:'Choose a failed task to retry.'});
  const prior = task.stage > 1 && db.prepare("SELECT COUNT(*) n FROM stages WHERE stage<? AND status!='completed'").get(task.stage).n;
  if (prior) return res.status(409).json({error:'Earlier stages must be complete before retry.'});
  const tx = db.transaction(() => {
    const changed=db.prepare("UPDATE tasks SET status='pending',progress=0,error=NULL,updated_at=? WHERE id=? AND status='failed'").run(now(),taskId).changes;
    if (!changed) return {status:409,error:'The failed task changed before retry could be queued.'};
    const stage=db.prepare('SELECT * FROM stages WHERE stage=?').get(task.stage);
    if(stage && !stage.stage_started_at) seedLegacyStageClock(stage);
    const currentStage=stage?.stage_started_at?db.prepare('SELECT * FROM stages WHERE stage=?').get(task.stage):stage;
    if(currentStage?.pause_started_at) {
      const pauseMs=Math.max(0,Date.parse(now())-Date.parse(currentStage.pause_started_at));
      db.prepare("UPDATE stages SET status='running',error=NULL,paused_duration_ms=paused_duration_ms+?,pause_started_at=NULL,stage_expected_completion_at=?,last_progress_update_at=? WHERE stage=?")
        .run(pauseMs,new Date(Date.parse(currentStage.stage_expected_completion_at)+pauseMs).toISOString(),now(),task.stage);
    } else db.prepare("UPDATE stages SET status='running',error=NULL WHERE stage=? AND status='failed'").run(task.stage);
    db.prepare('UPDATE state SET status=\'ready\',paused=0,updated_at=? WHERE id=1').run(now());
    db.prepare('INSERT INTO recoveries(task_id,reason,created_at) VALUES(?,?,?)').run(taskId,reason.trim(),now());
    db.prepare("INSERT INTO overrides(action,reason,task_id,created_at) VALUES('retry',?,?,?)").run(reason.trim(),taskId,now());
    log('recovery',`Retry queued: ${task.name} — ${reason.trim()}`,task.stage,taskId);
    return null;
  });
  const error=tx.immediate();
  if (error) return res.status(error.status).json({error:error.error});
  publish(); res.json({ok:true});
});
app.use('/api', (_req,res) => res.status(404).json({error:'API route not found.'}));
if (process.env.NODE_ENV === 'production') { const dist = path.resolve(__dirname,'../dist'); app.use(express.static(dist)); app.get('*',(_req,res)=>res.sendFile(path.join(dist,'index.html'))); }
app.use((error,_req,res,_next) => { console.error('Request failed:',error.message); res.status(500).json({error:'The request could not be completed.'}); });

const server = app.listen(port, '0.0.0.0', () => { console.log(`SAVO backend listening on ${port}`); startWorker(); });
for (const signal of ['SIGINT','SIGTERM']) process.on(signal,()=>{
  for (const client of clients) client.res.end();
  clients.clear();
  server.close(); db.close(); process.exit(0);
});
