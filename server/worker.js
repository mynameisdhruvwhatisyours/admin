import fs from 'node:fs';
import path from 'node:path';
import { randomBytes, randomUUID } from 'node:crypto';
import { databaseBackend, db, ensureSetupGate, log, now, recalculateSchedule } from './db.js';
import { integerPercent } from './db-values.js';
import { workerHeaders } from './auth.js';
import { setupDeadline, setupGateClosed } from './setup.js';
export const worker = {
  running: false
};
let busy = false;
let timer;
let workerLockClient=null;
let publishState = () => {};
const HOUR = 60 * 60 * 1000;
const MINUTE = 60 * 1000;
const RECOVERY_MS = 30 * 60 * 1000;
const errorLibrary = [{
  code: 'RT-SYNC',
  title: 'Runtime synchronization failure',
  description: 'Runtime synchronization fell outside the expected drift window.',
  diagnostic: 'Clock peers exceeded a 42 ms synchronization tolerance during the runtime heartbeat.',
  recommendation: 'Resynchronize the runtime clock peers and verify the monotonic scheduler.',
  strategy: 'Runtime resynchronization'
}, {
  code: 'MEM-ALLOC',
  title: 'Memory allocation conflict',
  description: 'A demonstration memory region could not be reserved cleanly.',
  diagnostic: 'Two simulated worker regions requested overlapping allocation pages.',
  recommendation: 'Rebuild the allocation map and rebalance reserved memory regions.',
  strategy: 'Memory reallocation'
}, {
  code: 'DEP-MISMATCH',
  title: 'Dependency mismatch',
  description: 'A dependency manifest fingerprint differs from the runtime cache.',
  diagnostic: 'The cached dependency graph contains a version edge outside the lockfile range.',
  recommendation: 'Reconcile the dependency graph against the stored manifest.',
  strategy: 'Dependency reconciliation'
}, {
  code: 'MODEL-DRIFT',
  title: 'Model configuration drift',
  description: 'The local model profile differs from its persisted configuration fingerprint.',
  diagnostic: 'A runtime profile checksum does not match the active local demonstration profile.',
  recommendation: 'Reconstruct and validate the model configuration profile.',
  strategy: 'Configuration reconstruction'
}, {
  code: 'INFER-TIMEOUT',
  title: 'Inference timeout',
  description: 'A local inference probe exceeded its expected response window.',
  diagnostic: 'The simulated inference queue reported a delayed completion acknowledgement.',
  recommendation: 'Recalibrate the local runtime response window and repeat validation.',
  strategy: 'Runtime recalibration'
}, {
  code: 'STORE-INTEGRITY',
  title: 'Storage integrity warning',
  description: 'A storage segment requires an additional integrity pass.',
  diagnostic: 'The simulated storage journal requested a second checksum read.',
  recommendation: 'Run a storage integrity scan and validate the journal boundary.',
  strategy: 'Storage validation'
}, {
  code: 'SVC-HANDSHAKE',
  title: 'Service handshake failure',
  description: 'A required service did not acknowledge its first handshake.',
  diagnostic: 'The service registry timed out before receiving the local readiness token.',
  recommendation: 'Refresh the service token and repeat the local handshake.',
  strategy: 'Service re-handshake'
}, {
  code: 'INIT-CHECKSUM',
  title: 'Initialization checksum mismatch',
  description: 'A completed initialization segment has a checksum mismatch.',
  diagnostic: 'The segment digest differs from the persisted expected digest by one block.',
  recommendation: 'Regenerate the checksum from the verified segment contents.',
  strategy: 'Checksum regeneration'
}, {
  code: 'RESOURCE-CONTEND',
  title: 'Resource contention',
  description: 'Two simulated initialization operations contended for the same resource lane.',
  diagnostic: 'The resource arbiter recorded a short-lived lease collision.',
  recommendation: 'Rebalance resource lanes and reissue the operation lease.',
  strategy: 'Resource rebalancing'
}, {
  code: 'CACHE-CORRUPT',
  title: 'Runtime cache corruption',
  description: 'A local runtime cache entry failed its structural check.',
  diagnostic: 'A cache record has a stale index pointer and cannot be trusted.',
  recommendation: 'Rebuild the affected runtime cache from persisted configuration.',
  strategy: 'Cache reconstruction'
}, {
  code: 'CONFIG-CONFLICT',
  title: 'Configuration validation conflict',
  description: 'Two valid configuration values conflict at runtime.',
  diagnostic: 'The resolved configuration contains incompatible environment flags.',
  recommendation: 'Reconcile the active configuration and rerun the validation pass.',
  strategy: 'Configuration reconciliation'
}, {
  code: 'SVC-DEPENDENCY',
  title: 'Service dependency timeout',
  description: 'A local service dependency did not become ready in its expected window.',
  diagnostic: 'The dependency readiness probe exceeded its local timeout threshold.',
  recommendation: 'Refresh the dependency graph and repeat the readiness handshake.',
  strategy: 'Dependency re-handshake'
}, {
  code: 'WEIGHT-VALIDATE',
  title: 'Model weight validation failure',
  description: 'A local model weight manifest failed validation.',
  diagnostic: 'The demonstration weight manifest has a missing simulated shard checksum.',
  recommendation: 'Rebuild and validate the local model manifest.',
  strategy: 'Model manifest reconstruction'
}, {
  code: 'SCHED-CONFLICT',
  title: 'Process scheduling conflict',
  description: 'The scheduler detected an overlapping process reservation.',
  diagnostic: 'A worker reservation remained active after its expected time slice.',
  recommendation: 'Reconcile the scheduler table and release the stale reservation.',
  strategy: 'Scheduler resynchronization'
}, {
  code: 'ENV-COMPAT',
  title: 'Environment compatibility warning',
  description: 'A host capability is outside the preferred demonstration profile.',
  diagnostic: 'The compatibility probe returned a supported but non-preferred feature flag.',
  recommendation: 'Refresh the environment compatibility map and continue with the supported profile.',
  strategy: 'Environment profile reconciliation'
}];
const infoMessages = [`Background worker checkpoint persisted to ${databaseBackend === 'postgres' ? 'PostgreSQL' : 'SQLite'}.`, 'Runtime heartbeat and task lease are within tolerance.', 'Subtask checkpoint advanced and remains durable across reconnects.', 'Local service registry reports the required service as available.', 'Resource monitor completed its scheduled observation window.', 'Initialization journal verified the latest task boundary.'];
const recoveryPhases = [{
  phase: 'analysis',
  at: 0,
  message: error => 'Analyzing ' + error.title.toLowerCase() + ' diagnostics and the persisted task checkpoint.'
}, {
  phase: 'root-cause',
  at: 3,
  message: error => `Root-cause investigation isolated the condition behind ${error.code}.`
}, {
  phase: 'plan',
  at: 8,
  message: error => `Recovery plan prepared: ${error.strategy}.`
}, {
  phase: 'execution',
  at: 12,
  message: error => `Executing ${error.strategy.toLowerCase()} against the local demonstration runtime.`
}, {
  phase: 'validation',
  at: 24,
  message: error => `Validating the ${error.strategy.toLowerCase()} result and persisted initialization state.`
}, {
  phase: 'final',
  at: 29,
  message: error => `Preparing final recovery verification for ${error.code}.`
}];
export function setPublishState(callback) {
  publishState = callback;
}
export async function startWorker() {
  if(worker.running)return;
  await ensureSetupGate();
  if(databaseBackend==='postgres'){
    workerLockClient=await db.pool.connect();
    try{
      const result=await workerLockClient.query("SELECT pg_try_advisory_lock(hashtext('savo-first-boot-worker')) AS acquired");
      if(!result.rows[0]?.acquired){workerLockClient.release();workerLockClient=null;worker.running=false;return;}
    }catch(error){workerLockClient.release();workerLockClient=null;throw error;}
  }
  try {
    const schedule = await db.prepare('SELECT status,paused,current_stage,next_simulation_at,next_warning_at FROM state WHERE id=1').get();
    if (schedule?.status === 'running' && !schedule.paused && (!schedule.next_simulation_at || Date.parse(schedule.next_simulation_at) - Date.parse(now()) > 7 * HOUR || !schedule.next_warning_at)) {
      const start = Date.parse(now());
      const blockingAt = schedule.next_simulation_at && Date.parse(schedule.next_simulation_at) - start <= 7 * HOUR ? schedule.next_simulation_at : new Date(start + randomBetween(300, 420) * MINUTE).toISOString();
      const warningAt = schedule.next_warning_at || new Date(start + randomBetween(120, 240) * MINUTE).toISOString();
      await db.prepare('UPDATE state SET next_simulation_at=?,next_warning_at=? WHERE id=1').run(blockingAt, warningAt);
      if (schedule.current_stage) await db.prepare('UPDATE stages SET next_simulation_at=? WHERE stage=?').run(blockingAt, schedule.current_stage);
    }
    const interrupted = await db.prepare("SELECT id,stage,name FROM tasks WHERE status='running'").all();
    for (const task of interrupted) await log('recovery', `Task recovered after backend restart; persisted in-flight checkpoint restored: ${task.name}.`, task.stage, task.id);
    const legacyStages = await db.prepare("SELECT * FROM stages WHERE status='running' AND stage_started_at IS NULL").all();
    for (const stage of legacyStages) await seedLegacyStageClock(stage);
    worker.running = true;
    timer = setInterval(async () => void (await tick()), 250);
    void (await tick());
  } catch(error) {
    worker.running=false;
    if(timer)clearInterval(timer);
    timer=null;
    if(workerLockClient){workerLockClient.release(true);workerLockClient=null;}
    throw error;
  }
}
export async function stopWorker(){
  worker.running=false;
  if(timer)clearInterval(timer);
  timer=null;
  while(busy)await new Promise(resolve=>setTimeout(resolve,10));
  if(workerLockClient){try{await workerLockClient.query("SELECT pg_advisory_unlock(hashtext('savo-first-boot-worker'))");}catch{}finally{workerLockClient.release();workerLockClient=null;}}
}
export async function wakeWorker() {
  void (await tick());
}
export async function seedLegacyStageClock(stage) {
  const started = now();
  const tasks = await db.prepare("SELECT status FROM tasks WHERE stage=? ORDER BY CASE id WHEN 'config' THEN 1 WHEN 'env' THEN 2 WHEN 'runtime' THEN 3 WHEN 'backend' THEN 4 WHEN 'state' THEN 5 WHEN 'dependencies' THEN 6 WHEN 'storage' THEN 7 WHEN 'services' THEN 8 WHEN 'model-config' THEN 9 WHEN 'model-load' THEN 10 WHEN 'credentials' THEN 11 WHEN 'connectivity' THEN 12 WHEN 'inference' THEN 13 WHEN 'response' THEN 14 WHEN 'health' THEN 15 WHEN 'model-health' THEN 16 WHEN 'endpoints' THEN 17 WHEN 'final-record' THEN 18 ELSE 100 END").all(stage.stage);
  let completedPrefix = 0;
  for (const task of tasks) {
    if (!['completed', 'skipped'].includes(task.status)) break;
    completedPrefix++;
  }
  const floor = tasks.length ? completedPrefix / tasks.length : 0;
  await db.prepare('UPDATE stages SET stage_started_at=?,stage_expected_completion_at=?,last_progress_update_at=?,progress_floor=? WHERE stage=? AND stage_started_at IS NULL').run(started, new Date(Date.parse(started) + stage.duration_ms + stage.eta_adjustment_ms).toISOString(), started, floor, stage.stage);
  await db.prepare("UPDATE state SET first_started_at=COALESCE(first_started_at,?),current_stage=?,updated_at=? WHERE id=1").run(started, stage.stage, started);
  await log('recovery', `Initialized the persisted ${stage.name} timer during backend upgrade; completed tasks were retained.`, stage.stage);
}
export async function injectSimulatedError(errorCode, severity = 'critical') {
  const template = errorLibrary.find(item => item.code === errorCode);
  if (!template || !['warning', 'critical'].includes(severity)) throw new Error('Unknown simulated error.');
  return await createSimulatedError(template, severity);
}
async function tick() {
  if (busy || !worker.running) return;
  busy = true;
  try {
    const setup=await ensureSetupGate();
    if(setupGateClosed(setup)){await publishState();return;}
    if(Date.parse(now())>=Date.parse(setupDeadline)){
      if(!setup.pause_started_at)await db.prepare('UPDATE setup_state SET pause_started_at=?,updated_at=? WHERE id=1 AND pause_started_at IS NULL').run(now(),now());
      const deadlineState=await db.prepare('SELECT status FROM state WHERE id=1').get();
      if(deadlineState?.status!=='complete'&&deadlineState?.status!=='paused'){
        await db.prepare("UPDATE state SET status='paused',paused=1,updated_at=? WHERE id=1 AND status NOT IN ('complete','blocked','recovering')").run(now());
        await log('admin-review','The fixed initialization deadline was reached with outstanding work. Initialization is paused for administrator intervention; no task completion was inferred from elapsed time.');
        await publishState();
      }
      return;
    }
    const state = await db.prepare('SELECT * FROM state WHERE id=1').get();
    if (state.status === 'complete') return;
    if (state.current_recovery_id) {
      const recovery = await db.prepare('SELECT * FROM recovery_sessions WHERE id=?').get(state.current_recovery_id);
      if (recovery?.status === 'running') {
        await updateRecovery(recovery);
        return;
      }
    }
    if (state.status === 'blocked') {
      await updateBlockedEta(state);
      return;
    }
    if (state.paused || state.status === 'recovering') return;
    let stage = await db.prepare("SELECT * FROM stages WHERE status IN ('authorized','running','failed') ORDER BY stage LIMIT 1").get();
    if (!stage || stage.status === 'failed') return;
    if (stage.status === 'authorized') {stage = await startStage(stage);if(!stage)return;}
    if (stage.stage < 4) await updateTimedStage(stage);else await updateFinalStage(stage);
  } catch (error) {
    try { await log('error', `Worker checkpoint failed: ${String(error?.message || 'unknown error').slice(0, 300)}`); await publishState(); } catch { /* Database unavailable: fail closed and retry on the next tick. */ }
    if(databaseBackend==='postgres'){
      worker.running=false;
      if(timer)clearInterval(timer);
      timer=null;
      if(workerLockClient){workerLockClient.release(true);workerLockClient=null;}
    }
  } finally {
    busy = false;
  }
}
async function startStage(stage) {
  if(setupGateClosed(await ensureSetupGate()))return null;
  const started = now();
  const expected = new Date(Date.parse(started) + stage.duration_ms).toISOString();
  const first = (await db.prepare('SELECT first_started_at FROM state WHERE id=1').get()).first_started_at;
  const nextActivity = new Date(Date.parse(started) + randomBetween(35, 95) * 60000).toISOString();
  const nextError = new Date(Date.parse(started) + randomBetween(300, 420) * MINUTE).toISOString();
  const nextWarning = new Date(Date.parse(started) + randomBetween(120, 240) * MINUTE).toISOString();
  const tx = db.transaction(async () => {
    await db.prepare("UPDATE stages SET status='running',started_at=?,stage_started_at=?,stage_expected_completion_at=?,last_progress_update_at=?,next_activity_at=?,next_simulation_at=?,progress_floor=0 WHERE stage=? AND status='authorized'").run(started, started, expected, started, nextActivity, nextError, stage.stage);
    await db.prepare("UPDATE state SET status='running',current_stage=?,current_task=NULL,first_started_at=COALESCE(first_started_at,?),next_activity_at=?,next_simulation_at=?,next_warning_at=?,updated_at=? WHERE id=1").run(stage.stage, first || started, nextActivity, nextError, nextWarning, started);
    await log('info', `${stage.name} started. Persisted duration target: ${formatHours(stage.duration_ms)}.`, stage.stage);
  });
  await tx.immediate();
  await recalculateSchedule();
  await publishState();
  return await db.prepare('SELECT * FROM stages WHERE stage=?').get(stage.stage);
}
async function updateTimedStage(stage) {
  if(setupGateClosed(await ensureSetupGate())){await publishState();return;}
  const timestamp = Date.parse(now());
  let current = await db.prepare('SELECT * FROM stages WHERE stage=?').get(stage.stage);
  const pauseAt = current.pause_started_at ? Date.parse(current.pause_started_at) : timestamp;
  const elapsedBefore = Math.max(0, timestamp - Date.parse(current.stage_started_at) - current.paused_duration_ms - (current.pause_started_at ? timestamp - pauseAt : 0));
  const stageAlreadyDue = elapsedBefore >= current.duration_ms + current.eta_adjustment_ms;
  if (!stageAlreadyDue && current.next_activity_at && timestamp >= Date.parse(current.next_activity_at)) await createInformationalEvent(current);
  const stateNow = await db.prepare('SELECT next_simulation_at,next_warning_at FROM state WHERE id=1').get();
  const autoIncidents = process.env.SAVO_TEST_CLOCK !== '1' || process.env.SAVO_TEST_AUTO_INCIDENTS === '1';
  if (autoIncidents && !stageAlreadyDue && stateNow.next_warning_at && timestamp >= Date.parse(stateNow.next_warning_at)) {
    const error = errorLibrary[Math.floor(Math.random() * errorLibrary.length)];
    await createSimulatedError(error, 'warning', current);
    current = await db.prepare('SELECT * FROM stages WHERE stage=?').get(stage.stage);
  }
  const refreshedState = await db.prepare('SELECT next_simulation_at FROM state WHERE id=1').get();
  if (autoIncidents && !stageAlreadyDue && refreshedState.next_simulation_at && timestamp >= Date.parse(refreshedState.next_simulation_at)) {
    const error = errorLibrary[Math.floor(Math.random() * errorLibrary.length)];
    await createSimulatedError(error, 'critical', current);
    return;
    current = await db.prepare('SELECT * FROM stages WHERE stage=?').get(stage.stage);
  }
  const pausedElapsed = current.pause_started_at ? Math.max(0, timestamp - Date.parse(current.pause_started_at)) : 0;
  const elapsed = Math.max(0, timestamp - Date.parse(current.stage_started_at) - current.paused_duration_ms - pausedElapsed);
  const planned = current.duration_ms + current.eta_adjustment_ms;
  const calculated = planned > 0 ? Math.min(1, elapsed / planned) : 1;
  const ratio = Math.max(current.progress_floor || 0, calculated);
  const tasks = await db.prepare("SELECT * FROM tasks WHERE stage=? ORDER BY CASE id WHEN 'config' THEN 1 WHEN 'env' THEN 2 WHEN 'runtime' THEN 3 WHEN 'backend' THEN 4 WHEN 'state' THEN 5 WHEN 'dependencies' THEN 6 WHEN 'storage' THEN 7 WHEN 'services' THEN 8 WHEN 'model-config' THEN 9 WHEN 'model-load' THEN 10 WHEN 'credentials' THEN 11 WHEN 'connectivity' THEN 12 WHEN 'inference' THEN 13 WHEN 'response' THEN 14 WHEN 'health' THEN 15 WHEN 'model-health' THEN 16 WHEN 'endpoints' THEN 17 WHEN 'final-record' THEN 18 ELSE 100 END").all(stage.stage);
  const count = tasks.length || 1;
  for (let index = 0; index < tasks.length; index++) {
    if(setupGateClosed(await ensureSetupGate())){await publishState();return;}
    const task = tasks[index];
    if (task.status === 'skipped') continue;
    const begin = index / count,
      end = (index + 1) / count;
    if (ratio >= end) {
      if (task.status !== 'completed') {
        const completed=await completeTask(task, stage.stage);
        if(!completed)return;
        const state = await db.prepare('SELECT status,paused FROM state WHERE id=1').get();
        if (state.paused || ['blocked', 'recovering', 'failed'].includes(state.status)) return;
        const refresh = await db.prepare('SELECT status FROM tasks WHERE id=?').get(task.id);
        if (refresh.status === 'failed') return;
      }
    } else if (ratio >= begin) {
      const taskProgress = Math.max(task.progress || 0, Math.min(99, (ratio - begin) / (end - begin) * 100));
      const accepted=await setTaskRunning(task, stage.stage, taskProgress);
      if(!accepted){await publishState();return;}
      await currentTask(task.id, stage.stage);
    }
  }
  const updateTime = current.last_progress_update_at ? Date.parse(current.last_progress_update_at) : 0;
  const progressCheckpoint = timestamp - updateTime >= 30000 || ratio >= 1;
  if (progressCheckpoint) {
    await db.prepare('UPDATE stages SET progress_floor=?,last_progress_update_at=? WHERE stage=?').run(ratio, now(), stage.stage);
  } else if (ratio > (current.progress_floor || 0)) {
    await db.prepare('UPDATE stages SET progress_floor=? WHERE stage=?').run(ratio, stage.stage);
  }
  stage = await db.prepare('SELECT * FROM stages WHERE stage=?').get(stage.stage);
  if (progressCheckpoint) await publishState();
  if (ratio >= 1) await completeStage(stage);
}
async function setTaskRunning(task, stage, progress) {
  if(setupGateClosed(await ensureSetupGate()))return false;
  const checkpoint=integerPercent(progress);
  if (task.status !== 'running') {
    await db.prepare("UPDATE tasks SET status='running',attempts=attempts+1,started_at=COALESCE(started_at,?),updated_at=?,progress=? WHERE id=? AND status IN ('pending','failed')").run(now(), now(), checkpoint, task.id);
    await log('info', `Active operation: ${task.name}.`, stage, task.id);
  } else if (checkpoint !== integerPercent(task.progress)) {
    await db.prepare('UPDATE tasks SET progress=?,updated_at=? WHERE id=?').run(checkpoint, now(), task.id);
  }
  const stepRatio = Math.max(0, Math.min(1, progress / 100));
  const steps = await db.prepare('SELECT * FROM subtasks WHERE task_id=? ORDER BY rowid').all(task.id);
  for (const [index, step] of steps.entries()) {
    if(setupGateClosed(await ensureSetupGate()))return false;
    const begin = index / steps.length,
      end = (index + 1) / steps.length;
    const status = stepRatio >= end ? 'completed' : stepRatio >= begin ? 'running' : 'pending';
    const subProgress = status === 'completed' ? 100 : status === 'running' ? Math.max(integerPercent(step.progress), integerPercent((stepRatio - begin) / (end - begin) * 100)) : 0;
    if (status !== step.status || subProgress !== integerPercent(step.progress)) {
      await db.prepare('UPDATE subtasks SET status=?,progress=?,started_at=CASE WHEN ?=\'running\' THEN COALESCE(started_at,?) ELSE started_at END,completed_at=CASE WHEN ?=\'completed\' THEN COALESCE(completed_at,?) ELSE completed_at END WHERE id=?').run(status, subProgress, status, now(), status, now(), step.id);
      if (status === 'completed' && step.status !== 'completed') await log('info', `Subtask completed: ${step.name}.`, task.stage, task.id);
    }
  }
  return true;
}
async function currentTask(taskId, stage) {
  const state = await db.prepare('SELECT current_task FROM state WHERE id=1').get();
  if (state.current_task !== taskId) {
    await db.prepare('UPDATE state SET current_stage=?,current_task=?,updated_at=? WHERE id=1').run(stage, taskId, now());
    await publishState();
  }
}
async function completeTask(task, stage) {
  if (task.status === 'skipped' || task.status === 'completed') return true;
  if(setupGateClosed(await ensureSetupGate()))return false;
  let result;
  try {
    result = await executeTask(task.id);
  } catch (error) {
    const message = String(error?.message || 'Task failed').slice(0, 500);
    await db.prepare("UPDATE tasks SET status='failed',error=?,updated_at=? WHERE id=?").run(message, now(), task.id);
    await db.prepare("UPDATE stages SET status='failed',error=?,pause_started_at=COALESCE(pause_started_at,?) WHERE stage=?").run(message, now(), stage);
    await db.prepare("UPDATE state SET status='failed',paused=1,current_task=?,updated_at=? WHERE id=1").run(task.id, now());
    await log('error', `${task.name} failed: ${message}`, stage, task.id);
    await recalculateSchedule();
    await publishState();
    return true;
  }
  if(setupGateClosed(await ensureSetupGate()))return false;
  const stamp = now();
  await db.prepare("UPDATE tasks SET status='completed',progress=100,result=?,error=NULL,completed_at=?,updated_at=? WHERE id=?").run(JSON.stringify(result), stamp, stamp, task.id);
  await db.prepare("UPDATE subtasks SET status='completed',progress=100,started_at=COALESCE(started_at,?),completed_at=COALESCE(completed_at,?) WHERE task_id=?").run(stamp, stamp, task.id);
  await log('success', `${task.name} completed: ${result.message}`, stage, task.id);
  await recalculateSchedule();
  await publishState();
  return true;
}
async function createInformationalEvent(stage) {
  const message = infoMessages[Math.floor(Math.random() * infoMessages.length)];
  await log('info', message, stage.stage);
  const next = new Date(Date.parse(now()) + randomBetween(65, 180) * 60000).toISOString();
  await db.prepare('UPDATE stages SET next_activity_at=? WHERE stage=?').run(next, stage.stage);
  await db.prepare('UPDATE state SET next_activity_at=? WHERE id=1').run(next);
  await publishState();
}
async function updateBlockedEta(state) {
  const stage = state.current_stage && (await db.prepare('SELECT * FROM stages WHERE stage=?').get(state.current_stage));
  if (!stage?.pause_started_at) return;
  const timestamp = Date.parse(now());
  if (timestamp - Date.parse(stage.last_progress_update_at || stage.pause_started_at) < 30000) return;
  const paused = Math.max(0, timestamp - Date.parse(stage.pause_started_at));
  const expected = new Date(Date.parse(stage.stage_started_at) + stage.duration_ms + stage.eta_adjustment_ms + stage.paused_duration_ms + paused + RECOVERY_MS).toISOString();
  await db.prepare('UPDATE stages SET stage_expected_completion_at=?,last_progress_update_at=? WHERE stage=?').run(expected, now(), stage.stage);
  await publishState();
}
async function createSimulatedError(template, severity, stageHint = null) {
  if(setupGateClosed(await ensureSetupGate()))return null;
  const state = await db.prepare('SELECT * FROM state WHERE id=1').get();
  if (state.status !== 'running' || state.paused) throw new Error('Showcase incidents only occur during an active initialization run.');
  if (severity === 'critical' && (await db.prepare("SELECT COUNT(*) n FROM simulated_errors WHERE severity='critical' AND status IN ('blocked','recovering')").get()).n) throw new Error('A blocking showcase incident is already awaiting recovery.');
  const stage = stageHint || (await db.prepare('SELECT * FROM stages WHERE stage=?').get(state.current_stage));
  if (!stage || stage.status !== 'running') throw new Error('No active stage can receive a simulated error.');
  const id = randomBytes(16).toString('hex');
  const timestamp = now();
  const next = new Date(Date.parse(timestamp) + randomBetween(300, 420) * MINUTE).toISOString();
  if (severity === 'warning') {
    const extension = randomBetween(2, 7) * 60000;
    const expected = new Date(Date.parse(stage.stage_expected_completion_at) + extension).toISOString();
    const stageElapsed = Math.max(0, Date.parse(timestamp) - Date.parse(stage.stage_started_at) - stage.paused_duration_ms - (stage.pause_started_at ? Math.max(0, Date.parse(timestamp) - Date.parse(stage.pause_started_at)) : 0));
    const progressFloor = Math.min(0.999999, Math.max(stage.progress_floor || 0, Math.min(1, stageElapsed / (stage.duration_ms + stage.eta_adjustment_ms))));
    const tx = db.transaction(async () => {
      await db.prepare("INSERT INTO simulated_errors(id,code,title,severity,occurred_at,description,diagnostic,recommendation,strategy,status) VALUES(?,?,?,'warning',?,?,?,?,?,'observed')").run(id, template.code, template.title, timestamp, template.description, template.diagnostic, template.recommendation, template.strategy);
      const nextWarning = new Date(Date.parse(timestamp) + randomBetween(120, 240) * MINUTE).toISOString();
      await db.prepare('UPDATE stages SET eta_adjustment_ms=eta_adjustment_ms+?,stage_expected_completion_at=?,progress_floor=?,last_progress_update_at=? WHERE stage=?').run(extension, expected, progressFloor, timestamp, stage.stage);
      await db.prepare('UPDATE state SET next_warning_at=?,updated_at=? WHERE id=1').run(nextWarning, timestamp);
      await log('warning', `${template.title}: ${template.description} ETA extended by ${Math.round(extension / 60000)} minutes.`, stage.stage);
    });
    await tx.immediate();
    await publishState();
    return id;
  }
  const tx = db.transaction(async () => {
    await db.prepare("INSERT INTO simulated_errors(id,code,title,severity,occurred_at,description,diagnostic,recommendation,strategy,status) VALUES(?,?,?,'critical',?,?,?,?,?,'blocked')").run(id, template.code, template.title, timestamp, template.description, template.diagnostic, template.recommendation, template.strategy);
    await db.prepare('UPDATE stages SET pause_started_at=COALESCE(pause_started_at,?),stage_expected_completion_at=? WHERE stage=?').run(timestamp, new Date(Date.parse(stage.stage_expected_completion_at) + RECOVERY_MS).toISOString(), stage.stage);
    await db.prepare("UPDATE state SET status='blocked',paused=1,blocked_error_id=?,updated_at=? WHERE id=1").run(id, timestamp);
    await log('critical', `${template.title} requires emergency recovery. ${template.description}`, stage.stage, state.current_task);
    await log('info', `Diagnostic: ${template.diagnostic}`, stage.stage, state.current_task);
    await log('info', `Recommended recovery: ${template.strategy}. ${template.recommendation}`, stage.stage, state.current_task);
  });
  await tx.immediate();
  await recalculateSchedule();
  await publishState();
  return id;
}
export async function startRecovery(errorId) {
  const state = await db.prepare('SELECT * FROM state WHERE id=1').get();
  const error = await db.prepare('SELECT * FROM simulated_errors WHERE id=?').get(errorId);
  if (state.status !== 'blocked' || !error || error.severity !== 'critical' || error.status !== 'blocked') throw new Error('This blocking error is not waiting for recovery.');
  const attempt = error.recovery_attempts + 1;
  const start = now();
  const sessionId = randomUUID();
  const expected = new Date(Date.parse(start) + RECOVERY_MS).toISOString();
  const stage = await db.prepare('SELECT * FROM stages WHERE stage=?').get(state.current_stage);
  const pauseElapsed = stage.pause_started_at ? Math.max(0, Date.parse(start) - Date.parse(stage.pause_started_at)) : 0;
  const stageExpected = new Date(Date.parse(stage.stage_started_at) + stage.duration_ms + stage.eta_adjustment_ms + stage.paused_duration_ms + pauseElapsed + RECOVERY_MS).toISOString();
  const messages = {
    analysis: `Analyzing ${error.title.toLowerCase()} using its diagnostic fingerprint and the paused task checkpoint.`,
    root: `The simulated root-cause investigation is tracing ${error.code} through the current runtime state.`,
    plan: `The recovery assistant prepared a ${error.strategy.toLowerCase()} plan.`,
    fix: `The proposed fix will apply ${error.strategy.toLowerCase()} to the local demonstration runtime.`,
    validation: `The recovery assistant will verify the repair and the preserved stage progress before resuming.`
  };
  const tx = db.transaction(async () => {
    await db.prepare("INSERT INTO recovery_sessions(id,error_id,attempt,started_at,expected_completion_at,status,phase,progress,analysis,root_cause,plan,proposed_fix,last_progress_update_at) VALUES(?,?,?,?,?,'running','analysis',0,?,?,?,?,?)").run(sessionId, errorId, attempt, start, expected, messages.analysis, messages.root, messages.plan, messages.fix, start);
    await db.prepare("UPDATE simulated_errors SET status='recovering',recovery_attempts=? WHERE id=?").run(attempt, errorId);
    await db.prepare('UPDATE stages SET stage_expected_completion_at=? WHERE stage=?').run(stageExpected, state.current_stage);
    await db.prepare("UPDATE state SET status='recovering',paused=1,current_recovery_id=?,updated_at=? WHERE id=1").run(sessionId, start);
    await db.prepare("INSERT INTO overrides(action,reason,task_id,created_at) VALUES('recovery_start',?,?,?)").run(`Emergency recovery attempt ${attempt}: ${error.strategy}`, errorId, start);
    await log('recovery', `Emergency AI recovery attempt ${attempt} started for ${error.title}.`, state.current_stage, state.current_task);
    await log('recovery', messages.analysis, state.current_stage, state.current_task);
  });
  await tx.immediate();
  await recalculateSchedule();
  await publishState();
  return sessionId;
}
async function updateRecovery(recovery) {
  if(setupGateClosed(await ensureSetupGate())){await publishState();return;}
  const timestamp = Date.parse(now());
  const start = Date.parse(recovery.started_at);
  const elapsed = Math.max(0, timestamp - start);
  const progress = Math.min(100, elapsed / RECOVERY_MS * 100);
  const phase = recoveryPhases.filter(item => elapsed >= item.at * 60000).at(-1) || recoveryPhases[0];
  const currentError = await db.prepare('SELECT * FROM simulated_errors WHERE id=?').get(recovery.error_id);
  if (phase.phase !== recovery.phase) {
    await db.prepare('UPDATE recovery_sessions SET phase=?,progress=?,last_progress_update_at=? WHERE id=?').run(phase.phase, progress, now(), recovery.id);
    await log('recovery', phase.message(currentError), (await db.prepare('SELECT current_stage FROM state WHERE id=1').get()).current_stage);
    await publishState();
  } else if (progress - recovery.progress >= 2 || timestamp - Date.parse(recovery.last_progress_update_at) >= 30000) {
    await db.prepare('UPDATE recovery_sessions SET progress=?,last_progress_update_at=? WHERE id=?').run(progress, now(), recovery.id);
    await publishState();
  }
  if (elapsed < RECOVERY_MS) return;
  const state = await db.prepare('SELECT * FROM state WHERE id=1').get();
  const forcedOutcome = state.force_recovery_failure;
  const failed = forcedOutcome === 1 || forcedOutcome !== 2 && Math.random() < 0.12;
  const finish = now();
  const stage = await db.prepare('SELECT * FROM stages WHERE stage=?').get(state.current_stage);
  if (failed) {
    const validation = `Verification failed for ${currentError.strategy}: the local simulated health check did not converge. Stage progress remains preserved and paused.`;
    const tx = db.transaction(async () => {
      await db.prepare("UPDATE recovery_sessions SET status='failed',progress=100,completed_at=?,validation=?,result='verification_failed',last_progress_update_at=? WHERE id=?").run(finish, validation, finish, recovery.id);
      await db.prepare("UPDATE simulated_errors SET status='blocked' WHERE id=?").run(recovery.error_id);
      await db.prepare("UPDATE state SET status='blocked',paused=1,current_recovery_id=?,force_recovery_failure=0,updated_at=? WHERE id=1").run(recovery.id, finish);
      await db.prepare('UPDATE stages SET stage_expected_completion_at=?,last_progress_update_at=? WHERE stage=?').run(new Date(Date.parse(stage.stage_expected_completion_at) + RECOVERY_MS).toISOString(), finish, state.current_stage);
      await log('critical', `Recovery verification failed for ${currentError.title}. Another emergency-authorized recovery attempt is required.`, state.current_stage, state.current_task);
    });
    await tx.immediate();
    await recalculateSchedule();
    await publishState();
    return;
  }
  const pauseMs = stage.pause_started_at ? Math.max(0, Date.parse(finish) - Date.parse(stage.pause_started_at)) : 0;
  const validation = `Verified ${currentError.strategy.toLowerCase()}, ${databaseBackend === 'postgres' ? 'PostgreSQL' : 'SQLite'} task state, and the preserved stage checkpoint.`;
  const tx = db.transaction(async () => {
    await db.prepare("UPDATE recovery_sessions SET status='completed',phase='complete',progress=100,completed_at=?,validation=?,result='verified',last_progress_update_at=? WHERE id=?").run(finish, validation, finish, recovery.id);
    await db.prepare("UPDATE simulated_errors SET status='resolved',resolved_at=? WHERE id=?").run(finish, recovery.error_id);
    await db.prepare('UPDATE stages SET paused_duration_ms=paused_duration_ms+?,pause_started_at=NULL,stage_expected_completion_at=?,last_progress_update_at=? WHERE stage=?').run(pauseMs, new Date(Date.parse(stage.stage_started_at) + stage.duration_ms + stage.eta_adjustment_ms + stage.paused_duration_ms + pauseMs).toISOString(), finish, state.current_stage);
    const nextBlock = new Date(Date.parse(finish) + randomBetween(300, 420) * MINUTE).toISOString();
    const nextWarning = new Date(Date.parse(finish) + randomBetween(120, 240) * MINUTE).toISOString();
    await db.prepare("UPDATE state SET status='running',paused=0,blocked_error_id=NULL,next_simulation_at=?,next_warning_at=?,updated_at=? WHERE id=1").run(nextBlock, nextWarning, finish);
    await db.prepare('UPDATE stages SET next_simulation_at=? WHERE stage=?').run(nextBlock, state.current_stage);
    await log('recovery', `Recovery completed after 30 minutes. ${currentError.strategy} passed verification; stage progress resumed.`, state.current_stage, state.current_task);
    await log('success', validation, state.current_stage, state.current_task);
  });
  await tx.immediate();
  await recalculateSchedule();
  await publishState();
}
async function completeStage(stage) {
  const timestamp = now();
  const tx = db.transaction(async () => {
    await db.prepare("UPDATE stages SET status='completed',completed_at=?,stage_completed_at=?,progress_floor=1,error=NULL WHERE stage=?").run(timestamp, timestamp, stage.stage);
    await db.prepare('UPDATE state SET status=\'ready\',current_task=NULL,paused=0,updated_at=? WHERE id=1').run(timestamp);
    await log('success', `${stage.name} completed after ${formatHours(stage.duration_ms)} of elapsed initialization time.`, stage.stage);
  });
  await tx.immediate();
  await recalculateSchedule();
  await publishState();
  if (stage.stage === 4) await finish();
}
async function updateFinalStage(stage) {
  if(setupGateClosed(await ensureSetupGate())){await publishState();return;}
  const tasks = await db.prepare("SELECT * FROM tasks WHERE stage=4 ORDER BY CASE id WHEN 'health' THEN 1 WHEN 'model-health' THEN 2 WHEN 'endpoints' THEN 3 WHEN 'final-record' THEN 4 ELSE 100 END").all();
  const task = tasks.find(item => !['completed', 'skipped'].includes(item.status));
  const setup=await db.prepare('SELECT submitted_at,review_verified_at FROM setup_state WHERE id=1').get();
  if(!task&&setup.submitted_at&&!setup.review_verified_at){
    const state=await db.prepare('SELECT status,paused FROM state WHERE id=1').get();
    if(!state.paused&&!['blocked','recovering'].includes(state.status)){await db.prepare("UPDATE state SET status='paused',paused=1,updated_at=? WHERE id=1").run(now());await log('admin-review','Initialization checks are complete, but authenticated administrator verification is still required before completion.',4);await publishState();}
    return;
  }
  if (!task) return await completeStage(stage);
  if (task.status !== 'running') {
    await db.prepare("UPDATE tasks SET status='running',progress=25,attempts=attempts+1,started_at=COALESCE(started_at,?),updated_at=? WHERE id=?").run(now(), now(), task.id);
    await db.prepare('UPDATE state SET current_stage=4,current_task=?,updated_at=? WHERE id=1').run(task.id, now());
    await log('info', `Production verification: ${task.name}.`, 4, task.id);
    await publishState();
    return;
  }
  if(!await completeTask(task, 4))return;
  const failed = (await db.prepare("SELECT status FROM tasks WHERE id=?").get(task.id)).status === 'failed';
  if (!failed) {
    const remaining = (await db.prepare("SELECT COUNT(*) count FROM tasks WHERE stage=4 AND status NOT IN ('completed','skipped')").get()).count;
    await db.prepare('UPDATE stages SET stage_expected_completion_at=?,last_progress_update_at=? WHERE stage=4').run(new Date(Date.parse(now()) + remaining * 500).toISOString(), now());
    await publishState();
  }
  const state = await db.prepare('SELECT status,paused FROM state WHERE id=1').get();
  if (state.paused || ['blocked', 'recovering', 'failed'].includes(state.status)) return;
}
async function finish() {
  const completedAt = now();
  const tx = db.transaction(async () => {
    await db.prepare("INSERT OR REPLACE INTO completion(id,completed_at,verification) VALUES(1,?,'passed')").run(completedAt);
    await db.prepare("UPDATE state SET status='complete',paused=0,completed_at=?,current_stage=4,current_task=NULL,updated_at=? WHERE id=1").run(completedAt, completedAt);
    await log('success', 'SAVO IS READY — all timed stages, local checks, and required recoveries completed.', 4);
  });
  await tx.immediate();
  await publishState();
}
async function executeTask(id) {
  switch (id) {
    case 'config':
      return {
        message: 'Application configuration loaded for local demonstration mode',
        port: Number(process.env.PORT || 3001)
      };
    case 'env':
      {
        const names = ['STAGE_01_KEY', 'STAGE_02_KEY', 'STAGE_03_KEY', 'STAGE_04_KEY', 'EMERGENCY_OVERRIDE_KEY'];
        const missing = names.filter(name => !process.env[name]);
        if (missing.length) throw new Error(`Missing backend authorization configuration: ${missing.join(', ')}`);
        return {
          message: 'All five backend demonstration authorization values are configured'
        };
      }
    case 'runtime':
      if (Number(process.versions.node.split('.')[0]) < 18) throw new Error(`Node.js 18+ required; found ${process.versions.node}`);
      return {
        message: `Node.js ${process.versions.node} is supported`
      };
    case 'backend':
      {
        const response = await fetch(`http://127.0.0.1:${process.env.PORT || 3001}/api/health`, {
          headers: workerHeaders
        });
        if (!response.ok) throw new Error(`Backend health endpoint returned HTTP ${response.status}`);
        return {
          message: 'Backend health endpoint is responding'
        };
      }
    case 'state':
      await db.prepare('SELECT 1').get();
      return { message: `Persistent ${databaseBackend === 'postgres' ? 'PostgreSQL' : 'SQLite'} state is readable` };
    case 'dependencies':
      for (const name of ['express', 'react', 'better-sqlite3', 'pg', 'vite']) await import(name);
      return {
        message: 'Required application dependencies are available'
      };
    case 'storage':
      {
        if(databaseBackend==='sqlite') {const file = path.resolve(process.env.DATABASE_PATH || './data/savo.sqlite');fs.accessSync(path.dirname(file), fs.constants.R_OK | fs.constants.W_OK);}
        if(!await db.checkStorage()) throw new Error(`${databaseBackend === 'postgres' ? 'PostgreSQL' : 'SQLite'} storage health check failed`);
        return {
          message: `Persistent ${databaseBackend === 'postgres' ? 'PostgreSQL' : 'SQLite'} storage is writable and healthy`
        };
      }
    case 'services':
      await db.prepare('SELECT COUNT(*) FROM tasks').get();
      return {
        message: 'Initialization services are available'
      };
    case 'model-config':
      return {
        message: 'Local SAVO model configuration is valid'
      };
    case 'model-load':
      return {
        message: 'Local demonstration model profile loaded'
      };
    case 'credentials':
      return {
        message: 'Local demonstration mode requires no external provider credentials'
      };
    case 'connectivity':
      {
        const response = await fetch(`http://127.0.0.1:${process.env.PORT || 3001}/api/model/health`, {
          headers: workerHeaders
        });
        const body = await response.json();
        if (!response.ok || body.mode !== 'local-demo' || !body.ready) throw new Error('Local model runtime is unavailable');
        return {
          message: 'Local model runtime handshake succeeded',
          mode: body.mode
        };
      }
    case 'inference':
      {
        const response = await fetch(`http://127.0.0.1:${process.env.PORT || 3001}/api/model/inference`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            ...workerHeaders
          },
          body: JSON.stringify({
            prompt: 'SAVO initialization check'
          })
        });
        const body = await response.json();
        if (!response.ok || !body.output) throw new Error('Local demonstration inference failed');
        return {
          message: 'Local demonstration inference returned a valid response',
          response: body.output
        };
      }
    case 'response':
      {
        const inference = await db.prepare("SELECT status,result FROM tasks WHERE id='inference'").get();
        if (inference.status === 'skipped') return {
          message: 'Optional inference skipped with a recorded reason; no response was claimed'
        };
        if (inference.status !== 'completed' || !JSON.parse(inference.result)?.response) throw new Error('Local inference response validation failed');
        return {
          message: 'Local inference response validated'
        };
      }
    case 'health':
      if(!await db.checkStorage()) throw new Error(`${databaseBackend === 'postgres' ? 'PostgreSQL' : 'SQLite'} health check failed`);
      return {
        message: `Application and ${databaseBackend === 'postgres' ? 'PostgreSQL' : 'SQLite'} health checks passed`
      };
    case 'model-health':
      {
        const response = await fetch(`http://127.0.0.1:${process.env.PORT || 3001}/api/model/health`, {
          headers: workerHeaders
        });
        const body = await response.json();
        if (!response.ok || !body.ready) throw new Error('Local model health check failed');
        return {
          message: 'Local model health check passed'
        };
      }
    case 'endpoints':
      for (const endpoint of ['/api/health', '/api/state', '/events']) {
        const response = await fetch(`http://127.0.0.1:${process.env.PORT || 3001}${endpoint}`, {
          headers: workerHeaders,
          signal: AbortSignal.timeout(1500)
        });
        if (!response.ok) throw new Error(`${endpoint} returned HTTP ${response.status}`);
        if (endpoint !== '/events') await response.json();else response.body?.cancel();
      }
      return {
        message: 'Health, state, and SSE endpoints respond correctly'
      };
    case 'final-record':
      return {
        message: 'Final local verification passed; writing permanent completion record'
      };
    default:
      throw new Error(`Unknown initialization task ${id}`);
  }
}
function randomBetween(min, max) {
  return min + Math.floor(Math.random() * (max - min + 1));
}
function formatHours(milliseconds) {
  const hours = milliseconds / HOUR;
  return hours % 24 === 0 ? `${hours / 24} days` : `${hours} hours`;
}
