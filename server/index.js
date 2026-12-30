import 'dotenv/config';
import express from 'express';
import { randomInt } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { db, ensureSetupGate, log, now, setPersistedTestClock, snapshot } from './db.js';
import { injectSimulatedError, seedLegacyStageClock, setPublishState, startRecovery, startWorker, stopWorker, wakeWorker, worker } from './worker.js';
import { authenticate, checkLogin, createSession, removeSession, sessionActive, workerHeaders } from './auth.js';
import { allocateStageDurations, setupAreas, setupDeadline, validateAnswers } from './setup.js';
const app = express();
app.set('trust proxy', 1);
const port = Number(process.env.PORT || 3001);
const asyncHandler = handler => (req,res,next) => Promise.resolve(handler(req,res,next)).catch(next);
const __dirname = path.dirname(fileURLToPath(import.meta.url));
app.disable('x-powered-by');
app.use(express.json({
  limit: '16kb'
}));
const stageKeys = {
  1: 'STAGE_01_KEY',
  2: 'STAGE_02_KEY',
  3: 'STAGE_03_KEY',
  4: 'STAGE_04_KEY'
};
const clients = new Set();
const publish = async () => {
  const data = JSON.stringify(await snapshot(worker));
  for (const client of clients) {
    if (!(await sessionActive(client.tokenHash))) {
      client.res.end();
      clients.delete(client);
      continue;
    }
    try {
      client.res.write(`event: state\ndata: ${data}\n\n`);
    } catch {
      clients.delete(client);
    }
  }
};
setPublishState(publish);
setInterval(() => {
  void publish().catch(() => {});
}, 5000).unref();
app.get('/api/session', asyncHandler(async (req, res) => res.set('Cache-Control', 'no-store').json({
  authenticated: await authenticate(req)
})));
app.post('/api/login', asyncHandler(async (req, res) => {
  const result = await checkLogin(req, res);
  if (!result.ok) return res.status(result.status).json({
    error: result.error
  });
  const expiresAt = await createSession(req, res);
  res.set('Cache-Control', 'no-store').json({
    ok: true,
    expires_at: expiresAt
  });
}));
app.post('/api/logout', asyncHandler(async (req, res) => {
  const tokenHash = await removeSession(req, res);
  for (const client of clients) if (client.tokenHash === tokenHash) {
    client.res.end();
    clients.delete(client);
  }
  res.set('Cache-Control', 'no-store').json({
    ok: true
  });
}));
const requireAdmin = async (req, res, next) => {
  if (req.get('x-savo-worker-auth') && req.get('x-savo-worker-auth') === workerHeaders['x-savo-worker-auth']) return next();
  if (!(await authenticate(req))) return res.status(401).json({
    error: 'Administrator sign-in is required.'
  });
  next();
};
app.use('/api', asyncHandler(requireAdmin));
app.use('/events', asyncHandler(requireAdmin));
app.get('/api/state', asyncHandler(async (_req, res) => res.json(await snapshot(worker))));
app.get('/api/setup', asyncHandler(async (_req,res)=>{
  const state=await snapshot(worker);
  res.set('Cache-Control','no-store').json({areas:setupAreas,setup:state.setup});
}));
app.put('/api/setup/draft',asyncHandler(async(req,res)=>{
  const setup=await db.prepare('SELECT * FROM setup_state WHERE id=1').get();
  if(setup.submitted_at)return res.status(409).json({error:'Setup was already submitted and is final.'});
  const answers=req.body?.answers,expectedRevision=Number(req.body?.expected_revision),confirmed=req.body?.confirmed_answers;
  const invalid=validateAnswers(answers);
  if(invalid)return res.status(400).json({error:invalid});
  if(expectedRevision!==Number(setup.revision))return res.status(409).json({error:'The setup draft changed in another session. Reload the latest revision.'});
  if(!Array.isArray(confirmed)||confirmed.some(key=>!setupAreas.some(area=>area.id===key)))return res.status(400).json({error:'Confirmed answers must name valid setup areas.'});
  const retained=confirmed.filter(key=>typeof answers[key]==='string'&&answers[key].trim());
  const revision=Number(setup.revision)+1;
  const saved=await db.prepare('UPDATE setup_state SET answers=?,confirmed_answers=?,revision=?,updated_at=? WHERE id=1 AND revision=? AND submitted_at IS NULL').run(JSON.stringify(answers),JSON.stringify(retained),revision,now(),expectedRevision);
  if(!saved.changes)return res.status(409).json({error:'The setup draft changed in another session. Reload the latest revision.'});
  await publish();
  res.json({ok:true,revision,confirmed_answers:retained});
}));
app.post('/api/setup/submit',asyncHandler(async(req,res)=>{
  await db.prepare('SELECT id FROM setup_state WHERE id=1').get();
  const setup=await db.prepare('SELECT * FROM setup_state WHERE id=1').get();
  if(setup.submitted_at)return res.status(409).json({error:'Setup was already submitted.'});
  const invalid=validateAnswers(JSON.parse(setup.answers||'{}'));
  if(invalid)return res.status(409).json({error:'Complete and save every setup answer before submission.'});
  if(Number(req.body?.expected_revision)!==Number(setup.revision))return res.status(409).json({error:'The setup draft changed in another session. Review and confirm the latest revision.'});
  const confirmed=JSON.parse(setup.confirmed_answers||'[]');
  if(setupAreas.some(area=>!confirmed.includes(area.id)))return res.status(409).json({error:'Explicitly confirm every answer before submission.'});
  if(Date.parse(now())<Date.parse(setup.scheduled_at))return res.status(409).json({error:'Setup is not scheduled to open yet.'});
  await db.transaction(async()=>{
    const stamp=now();
    const pauseLength=Math.max(0,Date.parse(stamp)-Date.parse(setup.pause_started_at||stamp));
    const changed=await db.prepare('UPDATE setup_state SET displayed_at=COALESCE(displayed_at,?),submitted_at=?,paused_ms=paused_ms+?,pause_started_at=NULL,updated_at=? WHERE id=1 AND submitted_at IS NULL AND revision=?').run(stamp,stamp,pauseLength,stamp,setup.revision);
    if(!changed.changes)throw Object.assign(new Error('Setup changed in another session; reload and review it.'),{status:409});
    const timedStages=await db.prepare('SELECT stage,status,stage_started_at,duration_ms,eta_adjustment_ms,paused_duration_ms,pause_started_at FROM stages WHERE stage BETWEEN 1 AND 3 ORDER BY stage').all();
    const activeStage=timedStages.find(stage=>stage.status==='running');
    let effectivePause=pauseLength;
    if(activeStage?.pause_started_at&&setup.pause_started_at){const overlap=Math.max(0,Date.parse(stamp)-Math.max(Date.parse(activeStage.pause_started_at),Date.parse(setup.pause_started_at)));effectivePause=Math.max(0,pauseLength-overlap);}
    if(activeStage&&effectivePause)await db.prepare('UPDATE stages SET paused_duration_ms=paused_duration_ms+? WHERE stage=?').run(effectivePause,activeStage.stage);
    if(Date.parse(stamp)<Date.parse(setupDeadline)){
      const allocations=allocateStageDurations(timedStages,Date.parse(stamp),Date.parse(setupDeadline));
      for(const allocation of allocations){
        const stage=timedStages.find(item=>item.stage===allocation.stage);
        const dynamicPause=stage?.pause_started_at?Math.max(0,Date.parse(stamp)-Date.parse(stage.pause_started_at)):0;
        const elapsed=stage?.stage_started_at?Math.max(0,Date.parse(stamp)-Date.parse(stage.stage_started_at)-Number(stage.paused_duration_ms||0)-Math.max(dynamicPause,pauseLength)):0;
        const totalDuration=Math.max(0,elapsed+allocation.allocation_ms-Number(stage.eta_adjustment_ms||0));
        const expected=stage.stage_started_at?new Date(Date.parse(stamp)+allocation.allocation_ms+dynamicPause).toISOString():stage.stage_expected_completion_at;
        await db.prepare('UPDATE stages SET duration_ms=?,stage_expected_completion_at=COALESCE(?,stage_expected_completion_at) WHERE stage=? AND status!=\'completed\'').run(totalDuration,expected,stage.stage);
      }
    }
    await log('setup','Administrator submitted the SAVO setup questionnaire after reviewing and confirming all 18 answers.');
  })();
  await publish();
  await wakeWorker();
  res.json({ok:true,submitted_at:now(),deadline_at:setupDeadline,overdue:Date.parse(now())>=Date.parse(setupDeadline)});
}));
app.post('/api/setup/review',asyncHandler(async(req,res)=>{
  const checks=['deployment','database','auth','workflows','blockers','frontend_backend','preservation','readiness'];
  if(req.body?.action!=='record-administrator-review'||!checks.every(key=>req.body?.checks?.[key]===true))return res.status(400).json({error:'Complete all eight administrator review checks before recording the review.'});
  const setup=await db.prepare('SELECT * FROM setup_state WHERE id=1').get();
  if(!setup.submitted_at&&Date.parse(now())<Date.parse(setupDeadline))return res.status(409).json({error:'Submit setup before the deadline or wait until administrator intervention is required.'});
  const stamp=now();
  const pauseLength=setup.pause_started_at?Math.max(0,Date.parse(stamp)-Date.parse(setup.pause_started_at)):0;
  const activeStage=await db.prepare("SELECT stage,pause_started_at FROM stages WHERE status='running' ORDER BY stage LIMIT 1").get();
  let effectivePause=pauseLength;
  if(activeStage?.pause_started_at&&setup.pause_started_at){const overlap=Math.max(0,Date.parse(stamp)-Math.max(Date.parse(activeStage.pause_started_at),Date.parse(setup.pause_started_at)));effectivePause=Math.max(0,pauseLength-overlap);}
  const reviewTx=db.transaction(async()=>{
    await db.prepare('UPDATE setup_state SET review_verified_at=COALESCE(review_verified_at,?),paused_ms=paused_ms+?,pause_started_at=NULL,updated_at=? WHERE id=1').run(stamp,pauseLength,stamp);
    if(effectivePause&&activeStage)await db.prepare('UPDATE stages SET paused_duration_ms=paused_duration_ms+? WHERE stage=?').run(effectivePause,activeStage.stage);
  });
  await reviewTx();
  await db.prepare("UPDATE state SET status='running',paused=0,updated_at=? WHERE id=1 AND status='paused' AND current_stage=4").run(stamp);
  await log('admin-review','Administrator recorded the eight-part SAVO deployment review. This records review only and does not claim deployment or initialization success.');
  await publish();
  await wakeWorker();
  res.json({ok:true,reviewed_at:stamp});
}));
app.get('/api/health', asyncHandler(async (_req, res) => {
  try {
    res.json({
      ok: (await db.prepare('SELECT 1 as ok').get()).ok === 1,
      worker: worker.running
    });
  } catch {
    res.status(503).json({
      ok: false
    });
  }
}));
app.get('/api/model/health', (_req, res) => res.json({
  ready: true,
  mode: 'local-demo',
  runtime: 'SAVO demonstration model'
}));
app.post('/api/model/inference', (req, res) => {
  const prompt = req.body?.prompt;
  if (typeof prompt !== 'string' || prompt.trim().length < 1 || prompt.length > 500) return res.status(400).json({
    error: 'Provide a prompt between 1 and 500 characters.'
  });
  res.json({
    mode: 'local-demo',
    output: 'SAVO_LOCAL_MODEL_OK — demonstration inference completed locally.'
  });
});
if (process.env.SAVO_TEST_CLOCK === '1') {
  app.post('/__test/clock', asyncHandler(async (req, res) => {
    const date = new Date(req.body?.at);
    if (!Number.isFinite(date.getTime())) return res.status(400).json({
      error: 'Provide a valid test timestamp.'
    });
    await db.prepare('UPDATE state SET test_now=?,updated_at=? WHERE id=1').run(date.toISOString(), date.toISOString());
    setPersistedTestClock(date.toISOString());
    await wakeWorker();
    await publish();
    res.json({
      now: date.toISOString()
    });
  }));
  app.post('/__test/error', async (req, res) => {
    try {
      const id = await injectSimulatedError(req.body?.code, req.body?.severity || 'critical');
      res.json({
        id
      });
    } catch (error) {
      res.status(400).json({
        error: error.message
      });
    }
  });
  app.post('/__test/recovery-outcome', asyncHandler(async (req, res) => {
    if (typeof req.body?.fail !== 'boolean') return res.status(400).json({
      error: 'Provide a boolean fail value.'
    });
    await db.prepare('UPDATE state SET force_recovery_failure=? WHERE id=1').run(req.body.fail ? 1 : 2);
    res.json({
      ok: true
    });
  }));
}
app.get('/events', asyncHandler(async (req, res) => {
  res.set({
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache, no-transform',
    'Connection': 'keep-alive',
    'X-Accel-Buffering': 'no'
  });
  res.flushHeaders();
  res.write(`event: state\ndata: ${JSON.stringify(await snapshot(worker))}\n\n`);
  if (!req.adminTokenHash) {
    res.end();
    return;
  }
  const client = {
    res,
    tokenHash: req.adminTokenHash
  };
  clients.add(client);
  req.on('close', () => clients.delete(client));
}));
app.post('/api/authorize', asyncHandler(async (req, res) => {
  const setupGate=await ensureSetupGate();
  if(setupGate?.displayed_at&&!setupGate.submitted_at)return res.status(409).json({error:'Initialization is paused until the one-time SAVO setup questionnaire is submitted.'});
  const stage = Number(req.body?.stage);
  const key = req.body?.key;
  if (![1, 2, 3, 4].includes(stage) || typeof key !== 'string' || key.length > 1024) return res.status(400).json({
    error: 'Provide a valid stage and authorization key.'
  });
  const expected = process.env[stageKeys[stage]];
  const earlierIncomplete = stage > 1 && (await db.prepare("SELECT COUNT(*) n FROM stages WHERE stage<? AND status!='completed'").get(stage)).n;
  const stateStatus = (await db.prepare('SELECT status FROM state WHERE id=1').get()).status;
  const complete = stateStatus === 'complete';
  const stageStatus = (await db.prepare('SELECT status FROM stages WHERE stage=?').get(stage))?.status;
  const keyValid = Boolean(expected && key && key === expected);
  const accepted = keyValid && !earlierIncomplete && !complete && stageStatus === 'locked' && !['blocked', 'recovering'].includes(stateStatus);
  await db.prepare('INSERT INTO authorizations(stage,accepted,created_at) VALUES(?,?,?)').run(stage, accepted ? 1 : 0, now());
  if (!keyValid) {
    await log('authorization', 'Authorization rejected', stage);
    await publish();
    return res.status(403).json({
      error: 'Authorization key is invalid or not configured.'
    });
  }
  if (earlierIncomplete) {
    await log('authorization', `Stage ${stage} authorization rejected: earlier stage incomplete`, stage);
    await publish();
    return res.status(409).json({
      error: `Stage ${stage} is locked until all earlier stages complete.`
    });
  }
  if (complete) {
    await log('authorization', 'Authorization rejected: first boot is already complete', stage);
    await publish();
    return res.status(409).json({
      error: 'First boot is already complete.'
    });
  }
  if (stageStatus !== 'locked') {
    await log('authorization', `Stage ${stage} is already authorized or has started`, stage);
    await publish();
    return res.status(409).json({
      error: 'This stage is already authorized or has started.'
    });
  }
  if (['blocked', 'recovering'].includes(stateStatus)) {
    await log('authorization', 'Stage authorization rejected while recovery is required', stage);
    await publish();
    return res.status(409).json({
      error: 'Complete emergency recovery before authorizing another stage.'
    });
  }
  await db.prepare("UPDATE stages SET status='authorized',error=NULL WHERE stage=? AND status='locked'").run(stage);
  await db.prepare("UPDATE state SET status='ready',current_stage=?,updated_at=? WHERE id=1").run(stage, now());
  await log('authorization', `Stage ${stage} authorized`, stage);
  await publish();
  res.json({
    ok: true
  });
}));
app.post('/api/override', asyncHandler(async (req, res) => {
  const {
    key,
    action,
    reason,
    taskId
  } = req.body || {};
  if (typeof key !== 'string' || typeof action !== 'string' || typeof reason !== 'string' || reason.trim().length < 4 || reason.length > 500) return res.status(400).json({
    error: 'Provide an action, key, and reason of at least 4 characters.'
  });
  if (!process.env.EMERGENCY_OVERRIDE_KEY || key !== process.env.EMERGENCY_OVERRIDE_KEY) {
    await log('authorization', 'Emergency override authorization rejected');
    return res.status(403).json({
      error: 'Emergency override key is invalid or not configured.'
    });
  }
  const setupGate=await ensureSetupGate();
  if(setupGate?.displayed_at&&!setupGate.submitted_at)return res.status(409).json({error:'Initialization controls are paused until the one-time SAVO setup questionnaire is submitted.'});
  if (!['pause', 'resume', 'skip'].includes(action)) return res.status(400).json({
    error: 'Unsupported override action.'
  });
  const paused = action === 'pause' ? 1 : action === 'resume' ? 0 : undefined;
  const tx = db.transaction(async () => {
    const currentState = await db.prepare('SELECT * FROM state WHERE id=1').get();
    if (currentState.status === 'complete') return {
      status: 409,
      error: 'First boot is already complete.'
    };
    if (['blocked', 'recovering'].includes(currentState.status)) return {
      status: 409,
      error: 'A blocking error requires verified emergency recovery before other controls can be used.'
    };
    let task;
    if (action === 'skip') {
      task = typeof taskId === 'string' && (await db.prepare('SELECT * FROM tasks WHERE id=?').get(taskId));
      if (!task || !task.optional || task.status !== 'pending') return {
        status: 400,
        error: 'Only an explicitly optional, pending task can be skipped.'
      };
      const prior = task.stage > 1 && (await db.prepare("SELECT COUNT(*) n FROM stages WHERE stage<? AND status!='completed'").get(task.stage)).n;
      const stage = (await db.prepare('SELECT status FROM stages WHERE stage=?').get(task.stage))?.status;
      if (prior || !['authorized', 'running', 'failed'].includes(stage)) return {
        status: 409,
        error: 'The optional task can only be skipped after its stage is authorized.'
      };
      const changed = (await db.prepare("UPDATE tasks SET status='skipped',progress=100,result=?,completed_at=?,updated_at=? WHERE id=? AND status='pending'").run(JSON.stringify({
        reason: reason.trim()
      }), now(), now(), taskId)).changes;
      if (!changed) return {
        status: 409,
        error: 'The optional task already started or changed status.'
      };
    }
    if (paused !== undefined) {
      const stage = currentState.current_stage && (await db.prepare('SELECT * FROM stages WHERE stage=?').get(currentState.current_stage));
      if (paused && stage && stage.status === 'running' && !stage.pause_started_at) await db.prepare('UPDATE stages SET pause_started_at=? WHERE stage=?').run(now(), stage.stage);
      if (!paused && stage?.pause_started_at) {
        const pauseMs = Math.max(0, Date.parse(now()) - Date.parse(stage.pause_started_at));
        await db.prepare('UPDATE stages SET paused_duration_ms=paused_duration_ms+?,pause_started_at=NULL,stage_expected_completion_at=?,last_progress_update_at=? WHERE stage=?').run(pauseMs, new Date(Date.parse(stage.stage_expected_completion_at) + pauseMs).toISOString(), now(), stage.stage);
      }
      if (!paused) {
        const schedule = new Date(Date.parse(now()) + randomInt(5, 8) * 60 * 60 * 1000).toISOString();
        const warning = new Date(Date.parse(now()) + randomInt(2, 5) * 60 * 60 * 1000).toISOString();
        await db.prepare('UPDATE state SET next_simulation_at=?,next_warning_at=? WHERE id=1').run(schedule, warning);
        if (stage) await db.prepare('UPDATE stages SET next_simulation_at=? WHERE stage=?').run(schedule, stage.stage);
      }
      await db.prepare('UPDATE state SET paused=?,status=?,updated_at=? WHERE id=1').run(paused, paused ? 'paused' : 'running', now());
    }
    await db.prepare('INSERT INTO overrides(action,reason,task_id,created_at) VALUES(?,?,?,?)').run(action, reason.trim(), taskId || null, now());
    await log('recovery', `Emergency override: ${action} — ${reason.trim()}`, null, taskId || null);
    return null;
  });
  const error = await tx.immediate();
  if (error) return res.status(error.status).json({
    error: error.error
  });
  await publish();
  res.json({
    ok: true
  });
}));
app.post('/api/recovery/start', asyncHandler(async (req, res) => {
  const setupGate=await ensureSetupGate();
  if(setupGate?.displayed_at&&!setupGate.submitted_at)return res.status(409).json({error:'Recovery actions are paused until the one-time SAVO setup questionnaire is submitted.'});
  const {
    key,
    errorId
  } = req.body || {};
  if (typeof key !== 'string' || key !== process.env.EMERGENCY_OVERRIDE_KEY) {
    await log('authorization', 'Emergency recovery authorization rejected');
    await publish();
    return res.status(403).json({
      error: 'Emergency override key is invalid or not configured.'
    });
  }
  if (typeof errorId !== 'string' || errorId.length > 80) return res.status(400).json({
    error: 'Choose a valid blocking error for recovery.'
  });
  try {
    const recoveryId = await startRecovery(errorId);
    res.json({
      ok: true,
      recoveryId
    });
  } catch (error) {
    res.status(409).json({
      error: error.message
    });
  }
}));
app.post('/api/retry', asyncHandler(async (req, res) => {
  const setupGate=await ensureSetupGate();
  if(setupGate?.displayed_at&&!setupGate.submitted_at)return res.status(409).json({error:'Retries are paused until the one-time SAVO setup questionnaire is submitted.'});
  const {
    taskId,
    key,
    reason
  } = req.body || {};
  if (typeof key !== 'string' || key !== process.env.EMERGENCY_OVERRIDE_KEY) {
    await log('authorization', 'Emergency retry authorization rejected');
    await publish();
    return res.status(403).json({
      error: 'Emergency override key is invalid or not configured.'
    });
  }
  if (typeof reason !== 'string' || reason.trim().length < 4 || reason.length > 500) return res.status(400).json({
    error: 'Provide a retry reason of at least 4 characters.'
  });
  const currentState = await db.prepare('SELECT * FROM state WHERE id=1').get();
  if (currentState.status === 'complete') return res.status(409).json({
    error: 'First boot is already complete.'
  });
  if (['blocked', 'recovering'].includes(currentState.status)) return res.status(409).json({
    error: 'Resolve the blocking error through emergency recovery before retrying a task.'
  });
  const task = typeof taskId === 'string' && (await db.prepare('SELECT * FROM tasks WHERE id=?').get(taskId));
  if (!task || task.status !== 'failed') return res.status(400).json({
    error: 'Choose a failed task to retry.'
  });
  const prior = task.stage > 1 && (await db.prepare("SELECT COUNT(*) n FROM stages WHERE stage<? AND status!='completed'").get(task.stage)).n;
  if (prior) return res.status(409).json({
    error: 'Earlier stages must be complete before retry.'
  });
  const tx = db.transaction(async () => {
    const changed = (await db.prepare("UPDATE tasks SET status='pending',progress=0,error=NULL,updated_at=? WHERE id=? AND status='failed'").run(now(), taskId)).changes;
    if (!changed) return {
      status: 409,
      error: 'The failed task changed before retry could be queued.'
    };
    const stage = await db.prepare('SELECT * FROM stages WHERE stage=?').get(task.stage);
    if (stage && !stage.stage_started_at) await seedLegacyStageClock(stage);
    const currentStage = stage?.stage_started_at ? await db.prepare('SELECT * FROM stages WHERE stage=?').get(task.stage) : stage;
    if (currentStage?.pause_started_at) {
      const pauseMs = Math.max(0, Date.parse(now()) - Date.parse(currentStage.pause_started_at));
      await db.prepare("UPDATE stages SET status='running',error=NULL,paused_duration_ms=paused_duration_ms+?,pause_started_at=NULL,stage_expected_completion_at=?,last_progress_update_at=? WHERE stage=?").run(pauseMs, new Date(Date.parse(currentStage.stage_expected_completion_at) + pauseMs).toISOString(), now(), task.stage);
    } else await db.prepare("UPDATE stages SET status='running',error=NULL WHERE stage=? AND status='failed'").run(task.stage);
    await db.prepare('UPDATE state SET status=\'ready\',paused=0,updated_at=? WHERE id=1').run(now());
    await db.prepare('INSERT INTO recoveries(task_id,reason,created_at) VALUES(?,?,?)').run(taskId, reason.trim(), now());
    await db.prepare("INSERT INTO overrides(action,reason,task_id,created_at) VALUES('retry',?,?,?)").run(reason.trim(), taskId, now());
    await log('recovery', `Retry queued: ${task.name} — ${reason.trim()}`, task.stage, taskId);
    return null;
  });
  const error = await tx.immediate();
  if (error) return res.status(error.status).json({
    error: error.error
  });
  await publish();
  res.json({
    ok: true
  });
}));
app.use('/api', (_req, res) => res.status(404).json({
  error: 'API route not found.'
}));
if (process.env.NODE_ENV === 'production') {
  const dist = path.resolve(__dirname, '../dist');
  app.use(express.static(dist));
  app.get('*', (_req, res) => res.sendFile(path.join(dist, 'index.html')));
}
app.use((error, _req, res, _next) => {
  console.error('Request failed:', error.message);
  res.status(500).json({
    error: 'The request could not be completed.'
  });
});
const server = app.listen(port, '0.0.0.0', async () => {
  console.log(`SAVO backend listening on ${port}`);
  void startWorker().catch(error => console.error('SAVO worker failed to start:', error.message));
});
for (const signal of ['SIGINT', 'SIGTERM']) process.on(signal, async () => {
  for (const client of clients) client.res.end();
  clients.clear();
  await new Promise(resolve => server.close(resolve));
  await stopWorker();
  await db.close();
  process.exit(0);
});
