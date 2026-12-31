import fs from 'node:fs';
import path from 'node:path';
import { AsyncLocalStorage } from 'node:async_hooks';
import Database from 'better-sqlite3';
import pg from 'pg';
import { clockNow, setTestClockReader } from './clock.js';
import { setupAreas, setupDeadline, setupGateClosed, setupScheduledAt } from './setup.js';
import { buildSchedule, SCHEDULE_VERSION, STAGE_WEIGHTS_MS } from './scheduler.js';
import { integerMilliseconds } from './db-values.js';

const { Pool } = pg;
pg.types.setTypeParser(20,value=>Number(value));
const requestedBackend=String(process.env.DATABASE_BACKEND||(process.env.NODE_ENV==='production'?'postgres':'sqlite')).toLowerCase();
if(!['sqlite','postgres'].includes(requestedBackend)) throw new Error('DATABASE_BACKEND must be sqlite or postgres.');
if(requestedBackend==='postgres'&&!process.env.DATABASE_URL) throw new Error('DATABASE_URL is required when DATABASE_BACKEND=postgres.');
export const databaseBackend=requestedBackend;
const transactionContext=new AsyncLocalStorage();
const dbPath=path.resolve(process.env.DATABASE_PATH||'./data/savo.sqlite');

function pgSql(sql) {
  let index=0, output='', quote=null;
  for(let i=0;i<sql.length;i++) {
    const ch=sql[i];
    if(quote) { output+=ch; if(ch===quote&&sql[i+1]===quote) output+=sql[++i]; else if(ch===quote) quote=null; continue; }
    if(ch==='\''||ch==='"') { quote=ch; output+=ch; continue; }
    if(ch==='?') output+=`$${++index}`; else output+=ch;
  }
  return output;
}

class AsyncDatabase {
  constructor() {
    this.isPostgres=databaseBackend==='postgres';
    if(this.isPostgres) this.pool=new Pool({connectionString:process.env.DATABASE_URL,ssl:process.env.PGSSLMODE==='disable'?false:{rejectUnauthorized:false},max:Number(process.env.PG_POOL_MAX||10),connectionTimeoutMillis:Number(process.env.PG_CONNECT_TIMEOUT_MS||10000),idleTimeoutMillis:30000,allowExitOnIdle:false});
    else { fs.mkdirSync(path.dirname(dbPath),{recursive:true}); this.sqlite=new Database(dbPath); this.sqlite.pragma('journal_mode = WAL'); this.sqlite.pragma('foreign_keys = ON'); }
  }
  prepare(sql) {
    const normalized=this.isPostgres?sql.replace(/\bINSERT\s+OR\s+IGNORE\s+INTO\b/ig,'INSERT INTO').replace(/\bINSERT\s+OR\s+REPLACE\s+INTO\s+completion\b/ig,'INSERT INTO completion').replace(/\browid\b/ig,'id'):sql;
    const ignore=this.isPostgres&&/\bINSERT\s+OR\s+IGNORE\s+INTO\b/i.test(sql);
    const replaceCompletion=this.isPostgres&&/\bINSERT\s+OR\s+REPLACE\s+INTO\s+completion\b/i.test(sql);
    if(!this.isPostgres) return this.sqlite.prepare(sql);
    let statement=ignore&&!/\bON\s+CONFLICT\b/i.test(normalized)?`${normalized} ON CONFLICT DO NOTHING`:normalized;
    if(replaceCompletion)statement=`${normalized} ON CONFLICT (id) DO UPDATE SET completed_at=EXCLUDED.completed_at,verification=EXCLUDED.verification`;
    const query=async(...params)=>{const client=transactionContext.getStore();return (client||this.pool).query(pgSql(statement),params);};
    return {get:async(...params)=>(await query(...params)).rows[0],all:async(...params)=>(await query(...params)).rows,run:async(...params)=>{const result=await query(...params);return {changes:result.rowCount,lastInsertRowid:null};}};
  }
  exec(sql) { if(!this.isPostgres) return this.sqlite.exec(sql); return Promise.all(sql.split(';').map(item=>item.trim()).filter(Boolean).map(item=>this.prepare(item).run())); }
  pragma(sql) { if(!this.isPostgres) return this.sqlite.pragma(sql); }
  transaction(callback) {
    if(!this.isPostgres) {
      const execute=async()=>{this.sqlite.exec('BEGIN IMMEDIATE');try{const value=await callback();this.sqlite.exec('COMMIT');return value;}catch(error){this.sqlite.exec('ROLLBACK');throw error;}};
      execute.immediate=execute;return execute;
    }
    const execute=async()=>{const client=await this.pool.connect();try{await client.query('BEGIN');const value=await transactionContext.run(client,callback);await client.query('COMMIT');return value;}catch(error){try{await client.query('ROLLBACK');}catch{}throw error;}finally{client.release();}};
    execute.immediate=execute; return execute;
  }
  async close() { if(this.isPostgres) await this.pool.end(); else this.sqlite.close(); }
  async checkStorage() { if(this.isPostgres){await this.prepare('SELECT 1').get();return true;} return this.prepare('PRAGMA quick_check').get().quick_check==='ok'; }
}
export const db=new AsyncDatabase();
let testClockValue=process.env.SAVO_TEST_CLOCK==='1'?process.env.SAVO_TEST_NOW||null:null;
setTestClockReader(()=>testClockValue);

const postgresSchema=`
CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY CHECK(id=1), status TEXT NOT NULL, current_stage INTEGER, current_task TEXT, paused INTEGER NOT NULL DEFAULT 0, completed_at TEXT, updated_at TEXT NOT NULL, first_started_at TEXT, blocked_error_id TEXT, current_recovery_id TEXT, next_activity_at TEXT, next_simulation_at TEXT, next_warning_at TEXT, test_now TEXT, force_recovery_failure INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS stages (stage INTEGER PRIMARY KEY, name TEXT NOT NULL, status TEXT NOT NULL, started_at TEXT, completed_at TEXT, error TEXT, stage_started_at TEXT, stage_expected_completion_at TEXT, stage_completed_at TEXT, last_progress_update_at TEXT, duration_ms BIGINT NOT NULL DEFAULT 0, eta_adjustment_ms BIGINT NOT NULL DEFAULT 0, paused_duration_ms BIGINT NOT NULL DEFAULT 0, pause_started_at TEXT, next_activity_at TEXT, next_simulation_at TEXT, progress_floor DOUBLE PRECISION NOT NULL DEFAULT 0, schedule_weight_ms BIGINT NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS tasks (id TEXT PRIMARY KEY, stage INTEGER NOT NULL, name TEXT NOT NULL, optional INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'pending', progress DOUBLE PRECISION NOT NULL DEFAULT 0, result TEXT, error TEXT, attempts INTEGER NOT NULL DEFAULT 0, started_at TEXT, completed_at TEXT, updated_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS subtasks (id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(id), name TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', progress DOUBLE PRECISION NOT NULL DEFAULT 0, started_at TEXT, completed_at TEXT);
CREATE TABLE IF NOT EXISTS activity (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, type TEXT NOT NULL, message TEXT NOT NULL, stage INTEGER, task_id TEXT, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS authorizations (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, stage INTEGER NOT NULL, accepted INTEGER NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS overrides (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, action TEXT NOT NULL, reason TEXT NOT NULL, task_id TEXT, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS recoveries (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, task_id TEXT NOT NULL, reason TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS completion (id INTEGER PRIMARY KEY CHECK(id=1), completed_at TEXT NOT NULL, verification TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS simulated_errors (id TEXT PRIMARY KEY, code TEXT NOT NULL, title TEXT NOT NULL, severity TEXT NOT NULL, occurred_at TEXT NOT NULL, description TEXT NOT NULL, diagnostic TEXT NOT NULL, recommendation TEXT NOT NULL, strategy TEXT NOT NULL, status TEXT NOT NULL, resolved_at TEXT, recovery_attempts INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS recovery_sessions (id TEXT PRIMARY KEY, error_id TEXT NOT NULL REFERENCES simulated_errors(id), attempt INTEGER NOT NULL, global_attempt BIGINT, started_at TEXT NOT NULL, expected_completion_at TEXT NOT NULL, completed_at TEXT, status TEXT NOT NULL, phase TEXT NOT NULL, progress DOUBLE PRECISION NOT NULL DEFAULT 0, analysis TEXT NOT NULL, root_cause TEXT NOT NULL, plan TEXT NOT NULL, proposed_fix TEXT NOT NULL, validation TEXT, result TEXT, last_progress_update_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS recovery_attempt_sequence (id INTEGER PRIMARY KEY CHECK(id=1), last_attempt BIGINT NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS admin_sessions (token_hash TEXT PRIMARY KEY, created_at TEXT NOT NULL, expires_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS admin_login_attempts (identity TEXT PRIMARY KEY, attempts INTEGER NOT NULL DEFAULT 0, window_started_at TEXT NOT NULL, locked_until TEXT, last_attempt_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS setup_state (id INTEGER PRIMARY KEY CHECK(id=1), scheduled_at TEXT NOT NULL, displayed_at TEXT, submitted_at TEXT, answers TEXT, confirmed_answers TEXT NOT NULL DEFAULT '[]', revision INTEGER NOT NULL DEFAULT 0, pause_started_at TEXT, paused_ms BIGINT NOT NULL DEFAULT 0, review_verified_at TEXT, updated_at TEXT NOT NULL, deadline_at TEXT, trigger_state TEXT NOT NULL DEFAULT 'pending', trigger_recovered INTEGER NOT NULL DEFAULT 0, schedule_revision INTEGER NOT NULL DEFAULT 0, schedule_updated_at TEXT);`;

async function postgresColumn(table,column,definition) {
  await db.prepare(`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS ${column} ${definition}`).run();
}
async function initializePostgres() {
  // CREATE IF NOT EXISTS and additive column migrations leave populated rows intact.
  const migrate=db.transaction(async()=>{
    for(const statement of postgresSchema.split(';').map(value=>value.trim()).filter(Boolean)) await db.prepare(statement).run();
    const columns={state:{first_started_at:'TEXT',blocked_error_id:'TEXT',current_recovery_id:'TEXT',next_activity_at:'TEXT',next_simulation_at:'TEXT',next_warning_at:'TEXT',test_now:'TEXT',force_recovery_failure:'INTEGER NOT NULL DEFAULT 0'},stages:{stage_started_at:'TEXT',stage_expected_completion_at:'TEXT',stage_completed_at:'TEXT',last_progress_update_at:'TEXT',duration_ms:'BIGINT NOT NULL DEFAULT 0',eta_adjustment_ms:'BIGINT NOT NULL DEFAULT 0',paused_duration_ms:'BIGINT NOT NULL DEFAULT 0',pause_started_at:'TEXT',next_activity_at:'TEXT',next_simulation_at:'TEXT',progress_floor:'DOUBLE PRECISION NOT NULL DEFAULT 0',schedule_weight_ms:'BIGINT NOT NULL DEFAULT 0'},tasks:{progress:'DOUBLE PRECISION NOT NULL DEFAULT 0'},subtasks:{progress:'DOUBLE PRECISION NOT NULL DEFAULT 0'},recovery_sessions:{global_attempt:'BIGINT'},setup_state:{deadline_at:'TEXT',trigger_state:"TEXT NOT NULL DEFAULT 'pending'",trigger_recovered:'INTEGER NOT NULL DEFAULT 0',schedule_revision:'INTEGER NOT NULL DEFAULT 0',schedule_updated_at:'TEXT',schedule_json:'TEXT'},simulated_errors:{code:"TEXT NOT NULL DEFAULT 'SIM'",title:"TEXT NOT NULL DEFAULT 'Simulation event'"}};
    for(const [table,items] of Object.entries(columns)) for(const [column,definition] of Object.entries(items)) await postgresColumn(table,column,definition);
    // Legacy BIGINT percentages cannot store real fractional task checkpoints.
    // Convert in place, preserving every existing value and enabling precision.
    for(const table of ['tasks','subtasks']) {
      const type=await db.prepare("SELECT data_type FROM information_schema.columns WHERE table_schema=current_schema() AND table_name=? AND column_name='progress'").get(table);
      if(type&&type.data_type!=='double precision') await db.prepare(`ALTER TABLE ${table} ALTER COLUMN progress TYPE DOUBLE PRECISION USING progress::double precision`).run();
    }
  });
  await migrate();
}

async function initializeSqlite() {
  const migrateSchema=db.transaction(async()=>{
  db.exec(`
CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY CHECK(id=1), status TEXT NOT NULL, current_stage INTEGER, current_task TEXT, paused INTEGER NOT NULL DEFAULT 0, completed_at TEXT, updated_at TEXT NOT NULL, first_started_at TEXT, blocked_error_id TEXT, current_recovery_id TEXT, next_activity_at TEXT, next_simulation_at TEXT, next_warning_at TEXT, test_now TEXT, force_recovery_failure INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS stages (stage INTEGER PRIMARY KEY, name TEXT NOT NULL, status TEXT NOT NULL, started_at TEXT, completed_at TEXT, error TEXT, stage_started_at TEXT, stage_expected_completion_at TEXT, stage_completed_at TEXT, last_progress_update_at TEXT, duration_ms INTEGER NOT NULL DEFAULT 0, eta_adjustment_ms INTEGER NOT NULL DEFAULT 0, paused_duration_ms INTEGER NOT NULL DEFAULT 0, pause_started_at TEXT, next_activity_at TEXT, next_simulation_at TEXT, progress_floor REAL NOT NULL DEFAULT 0, schedule_weight_ms INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS tasks (id TEXT PRIMARY KEY, stage INTEGER NOT NULL, name TEXT NOT NULL, optional INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'pending', progress REAL NOT NULL DEFAULT 0, result TEXT, error TEXT, attempts INTEGER NOT NULL DEFAULT 0, started_at TEXT, completed_at TEXT, updated_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS subtasks (id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(id), name TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', progress REAL NOT NULL DEFAULT 0, started_at TEXT, completed_at TEXT);
CREATE TABLE IF NOT EXISTS activity (id INTEGER PRIMARY KEY AUTOINCREMENT, type TEXT NOT NULL, message TEXT NOT NULL, stage INTEGER, task_id TEXT, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS authorizations (id INTEGER PRIMARY KEY AUTOINCREMENT, stage INTEGER NOT NULL, accepted INTEGER NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS overrides (id INTEGER PRIMARY KEY AUTOINCREMENT, action TEXT NOT NULL, reason TEXT NOT NULL, task_id TEXT, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS recoveries (id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL, reason TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS completion (id INTEGER PRIMARY KEY CHECK(id=1), completed_at TEXT NOT NULL, verification TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS simulated_errors (id TEXT PRIMARY KEY, code TEXT NOT NULL, title TEXT NOT NULL, severity TEXT NOT NULL, occurred_at TEXT NOT NULL, description TEXT NOT NULL, diagnostic TEXT NOT NULL, recommendation TEXT NOT NULL, strategy TEXT NOT NULL, status TEXT NOT NULL, resolved_at TEXT, recovery_attempts INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS recovery_sessions (id TEXT PRIMARY KEY, error_id TEXT NOT NULL REFERENCES simulated_errors(id), attempt INTEGER NOT NULL, global_attempt INTEGER, started_at TEXT NOT NULL, expected_completion_at TEXT NOT NULL, completed_at TEXT, status TEXT NOT NULL, phase TEXT NOT NULL, progress REAL NOT NULL DEFAULT 0, analysis TEXT NOT NULL, root_cause TEXT NOT NULL, plan TEXT NOT NULL, proposed_fix TEXT NOT NULL, validation TEXT, result TEXT, last_progress_update_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS recovery_attempt_sequence (id INTEGER PRIMARY KEY CHECK(id=1), last_attempt INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS admin_sessions (token_hash TEXT PRIMARY KEY, created_at TEXT NOT NULL, expires_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS admin_login_attempts (identity TEXT PRIMARY KEY, attempts INTEGER NOT NULL DEFAULT 0, window_started_at TEXT NOT NULL, locked_until TEXT, last_attempt_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS setup_state (id INTEGER PRIMARY KEY CHECK(id=1), scheduled_at TEXT NOT NULL, displayed_at TEXT, submitted_at TEXT, answers TEXT, confirmed_answers TEXT NOT NULL DEFAULT '[]', revision INTEGER NOT NULL DEFAULT 0, pause_started_at TEXT, paused_ms INTEGER NOT NULL DEFAULT 0, review_verified_at TEXT, updated_at TEXT NOT NULL, deadline_at TEXT, trigger_state TEXT NOT NULL DEFAULT 'pending', trigger_recovered INTEGER NOT NULL DEFAULT 0, schedule_revision INTEGER NOT NULL DEFAULT 0, schedule_updated_at TEXT, schedule_json TEXT);`);
  const migrate=(table,items)=>{const known=new Set(db.prepare(`PRAGMA table_info(${table})`).all().map(item=>item.name));for(const [name,definition] of Object.entries(items))if(!known.has(name))db.exec(`ALTER TABLE ${table} ADD COLUMN ${name} ${definition}`);};
  migrate('tasks',{progress:'INTEGER NOT NULL DEFAULT 0'});migrate('state',{first_started_at:'TEXT',blocked_error_id:'TEXT',current_recovery_id:'TEXT',next_activity_at:'TEXT',next_simulation_at:'TEXT',next_warning_at:'TEXT',test_now:'TEXT',force_recovery_failure:'INTEGER NOT NULL DEFAULT 0'});migrate('stages',{stage_started_at:'TEXT',stage_expected_completion_at:'TEXT',stage_completed_at:'TEXT',last_progress_update_at:'TEXT',duration_ms:'INTEGER NOT NULL DEFAULT 0',eta_adjustment_ms:'INTEGER NOT NULL DEFAULT 0',paused_duration_ms:'INTEGER NOT NULL DEFAULT 0',pause_started_at:'TEXT',next_activity_at:'TEXT',next_simulation_at:'TEXT',progress_floor:'REAL NOT NULL DEFAULT 0',schedule_weight_ms:'INTEGER NOT NULL DEFAULT 0'});migrate('recovery_sessions',{global_attempt:'INTEGER'});migrate('setup_state',{deadline_at:'TEXT',trigger_state:"TEXT NOT NULL DEFAULT 'pending'",trigger_recovered:'INTEGER NOT NULL DEFAULT 0',schedule_revision:'INTEGER NOT NULL DEFAULT 0',schedule_updated_at:'TEXT',schedule_json:'TEXT'});migrate('simulated_errors',{code:"TEXT NOT NULL DEFAULT 'SIM'",title:"TEXT NOT NULL DEFAULT 'Simulation event'"});
  });
  await migrateSchema();
}

if(databaseBackend==='postgres') await initializePostgres(); else await initializeSqlite();
const recoverySequenceMigration=db.transaction(async()=>{
  await db.prepare('UPDATE recovery_sessions SET global_attempt=(SELECT COUNT(*) FROM recovery_sessions prior WHERE prior.started_at<recovery_sessions.started_at OR (prior.started_at=recovery_sessions.started_at AND prior.id<=recovery_sessions.id)) WHERE global_attempt IS NULL').run();
  await db.prepare('INSERT OR IGNORE INTO recovery_attempt_sequence(id,last_attempt) VALUES(1,0)').run();
  const maximum=Number((await db.prepare('SELECT COALESCE(MAX(global_attempt),0) AS value FROM recovery_sessions').get()).value||0);
  await db.prepare('UPDATE recovery_attempt_sequence SET last_attempt=CASE WHEN last_attempt<? THEN ? ELSE last_attempt END WHERE id=1').run(maximum,maximum);
});
await recoverySequenceMigration();
export const now=()=>clockNow();
export function setPersistedTestClock(value){testClockValue=value;}
export async function log(type,message,stage=null,taskId=null) { await db.prepare('INSERT INTO activity(type,message,stage,task_id,created_at) VALUES(?,?,?,?,?)').run(type,message,stage,taskId,now()); }
export async function allocateRecoveryAttempt(){const row=await db.prepare('UPDATE recovery_attempt_sequence SET last_attempt=last_attempt+1 WHERE id=1 RETURNING last_attempt').get();if(!row)throw new Error('Recovery attempt sequence is not initialized.');return Number(row.last_attempt);}

export async function initializeRows() {
  const stages=['Core Initialization','Environment Preparation','Model Initialization','Production Verification'];
  const tasks=[['config',1,'Load application configuration',0],['env',1,'Validate environment variables',0],['runtime',1,'Check Node.js runtime',0],['backend',1,'Check backend availability',0],['state',1,'Initialize application state',0],['dependencies',2,'Verify required dependencies',0],['storage',2,'Prepare persistent storage',0],['services',2,'Initialize required services',0],['model-config',2,'Verify model runtime configuration',0],['model-load',3,'Load model configuration',0],['credentials',3,'Validate provider credentials',0],['connectivity',3,'Check provider connectivity',0],['inference',3,'Perform test inference',1],['response',3,'Validate model response',0],['health',4,'Run application health checks',0],['model-health',4,'Verify model connectivity',0],['endpoints',4,'Verify required endpoints',0],['final-record',4,'Save final initialization record',0]];
  const insertStage=db.prepare("INSERT OR IGNORE INTO stages(stage,name,status,duration_ms) VALUES(?,?, 'locked',?)");
  const insertTask=db.prepare("INSERT OR IGNORE INTO tasks(id,stage,name,optional,status,updated_at) VALUES(?,?,?,?,'pending',?)");
  const tx=db.transaction(async()=>{
    for(let i=0;i<stages.length;i++) await insertStage.run(i+1,stages[i],[72,24,48,0][i]*3600000);
    for(const [id,stage,name,optional] of tasks) await insertTask.run(id,stage,name,optional,now());
    await db.prepare("INSERT OR IGNORE INTO state(id,status,updated_at) VALUES(1,'idle',?)").run(now());
    const rows=await db.prepare('SELECT id,name FROM tasks').all();
    for(const task of rows) {const labels=[`Inspect ${task.name.toLowerCase()} inputs`,`Execute ${task.name.toLowerCase()}`,`Validate ${task.name.toLowerCase()} result`];for(let i=0;i<labels.length;i++)await db.prepare('INSERT OR IGNORE INTO subtasks(id,task_id,name) VALUES(?,?,?)').run(`${task.id}-${i+1}`,task.id,labels[i]);}
  });
  await tx();
}
await initializeRows();
const setupSchedule=process.env.SAVO_TEST_CLOCK==='1'&&process.env.SAVO_TEST_SETUP_AT||'2026-12-31T04:30:00.000Z';
const setupMigration=db.transaction(async()=>{
  if(databaseBackend==='postgres')await db.prepare("CREATE TABLE IF NOT EXISTS setup_state (id INTEGER PRIMARY KEY CHECK(id=1), scheduled_at TEXT NOT NULL, displayed_at TEXT, submitted_at TEXT, answers TEXT, confirmed_answers TEXT NOT NULL DEFAULT '[]', revision INTEGER NOT NULL DEFAULT 0, pause_started_at TEXT, paused_ms BIGINT NOT NULL DEFAULT 0, review_verified_at TEXT, updated_at TEXT NOT NULL, deadline_at TEXT, trigger_state TEXT NOT NULL DEFAULT 'pending', trigger_recovered INTEGER NOT NULL DEFAULT 0, schedule_revision INTEGER NOT NULL DEFAULT 0, schedule_updated_at TEXT, schedule_json TEXT)").run();
  await db.prepare("INSERT OR IGNORE INTO setup_state(id,scheduled_at,confirmed_answers,updated_at,deadline_at,schedule_updated_at) VALUES(1,?,'[]',?,?,?)").run(setupSchedule,now(),setupDeadline,now());
});
await setupMigration();
const scheduleBootstrap=db.transaction(async()=>{
  await db.prepare('UPDATE setup_state SET deadline_at=COALESCE(deadline_at,?),trigger_state=CASE WHEN submitted_at IS NOT NULL THEN \'submitted\' WHEN displayed_at IS NOT NULL THEN \'triggered\' ELSE \'pending\' END,pause_started_at=CASE WHEN submitted_at IS NULL AND displayed_at IS NOT NULL THEN COALESCE(pause_started_at,displayed_at) ELSE pause_started_at END,schedule_updated_at=COALESCE(schedule_updated_at,?) WHERE id=1').run(setupDeadline,now());
  await db.prepare('UPDATE stages SET schedule_weight_ms=CASE stage WHEN 1 THEN ? WHEN 2 THEN ? WHEN 3 THEN ? ELSE 0 END WHERE schedule_weight_ms=0').run(...STAGE_WEIGHTS_MS.slice(0,3));
});
await scheduleBootstrap();
testClockValue=(await db.prepare('SELECT test_now FROM state WHERE id=1').get())?.test_now||testClockValue;

// Fill only missing/zero compatibility values. Existing nonzero Neon timing values are retained.
await db.prepare('UPDATE stages SET duration_ms=CASE stage WHEN 1 THEN ? WHEN 2 THEN ? WHEN 3 THEN ? ELSE 0 END WHERE duration_ms=0 AND stage<4').run(72*3600000,24*3600000,48*3600000);
await db.prepare("UPDATE stages SET stage_started_at=COALESCE(stage_started_at,started_at,completed_at),stage_completed_at=COALESCE(stage_completed_at,completed_at),stage_expected_completion_at=COALESCE(stage_expected_completion_at,completed_at),progress_floor=1 WHERE status='completed' AND (stage_started_at IS NULL OR stage_completed_at IS NULL OR stage_expected_completion_at IS NULL OR progress_floor=0)").run();

// Preserve legacy completion and task records for administrator review. A short recorded
// duration is an integrity concern, not permission to reset persisted production progress.
const currentState=await db.prepare('SELECT status FROM state WHERE id=1').get();
if(currentState?.status!=='complete') {
  const completed=await db.prepare("SELECT * FROM stages WHERE stage BETWEEN 1 AND 3 AND status='completed'").all();
  const legacy=completed.filter(stage=>!stage.stage_started_at||!stage.stage_completed_at||Date.parse(stage.stage_completed_at)-Date.parse(stage.stage_started_at)<stage.duration_ms+stage.eta_adjustment_ms+stage.paused_duration_ms);
  for(const stage of legacy){const message=`Legacy Stage ${String(stage.stage).padStart(2,'0')} has a completion timestamp shorter than its recorded duration. Existing stage, task, subtask, and history records were preserved for administrator review.`;const recorded=await db.prepare('SELECT id FROM activity WHERE type=\'warning\' AND message=? LIMIT 1').get(message);if(!recorded)await log('warning',message,stage.stage);}
}

export async function snapshot(worker={}) {
  await ensureSetupGate();
  const state=await db.prepare('SELECT * FROM state WHERE id=1').get();
  const setup=await db.prepare('SELECT * FROM setup_state WHERE id=1').get();
  const asMs=value=>value?Date.parse(value):null,currentMs=Date.parse(now());
  const taskOrder="CASE id WHEN 'config' THEN 1 WHEN 'env' THEN 2 WHEN 'runtime' THEN 3 WHEN 'backend' THEN 4 WHEN 'state' THEN 5 WHEN 'dependencies' THEN 6 WHEN 'storage' THEN 7 WHEN 'services' THEN 8 WHEN 'model-config' THEN 9 WHEN 'model-load' THEN 10 WHEN 'credentials' THEN 11 WHEN 'connectivity' THEN 12 WHEN 'inference' THEN 13 WHEN 'response' THEN 14 WHEN 'health' THEN 15 WHEN 'model-health' THEN 16 WHEN 'endpoints' THEN 17 WHEN 'final-record' THEN 18 ELSE 100 END";
  const rawTasks=await db.prepare(`SELECT * FROM tasks ORDER BY stage,${taskOrder}`).all();
  const tasks=[];for(const task of rawTasks)tasks.push({...task,result:parse(task.result),subtasks:await db.prepare('SELECT * FROM subtasks WHERE task_id=? ORDER BY id').all(task.id)});
  const rawStages=await db.prepare('SELECT * FROM stages ORDER BY stage').all();
  const scheduleRevision=Number(setup.schedule_revision||0);
  const liveSchedule=buildSchedule({now:now(),setup,stages:rawStages,tasks,deadlineAt:setup.deadline_at||setupDeadline,setupAt:setup.scheduled_at||setupScheduledAt});
  const persisted=parse(setup.schedule_json);
  // The trigger transaction advances the setup revision but deliberately does
  // not replace the pre-trigger plan. Reuse that immediately preceding plan so
  // the active stage's allocation is frozen while the questionnaire is open.
  const persistedRevision=Number(persisted?.revision);
  const frozenPreTriggerPlan=setupGateClosed(setup)&&persistedRevision===scheduleRevision-1;
  const schedule=persisted&&((persistedRevision===scheduleRevision)||frozenPreTriggerPlan)&&Number(persisted.schedule_version)===SCHEDULE_VERSION&&Array.isArray(persisted.stages)?persisted:liveSchedule;
  schedule.gate_paused=setupGateClosed(setup);
  if(schedule.gate_paused)schedule.stages=schedule.stages.map(plan=>({...plan,schedule_status:setup.displayed_at&&plan.status==='running'?'paused-for-setup':'waiting'}));
  const deadline=setup.deadline_at||setupDeadline;
  schedule.server_now=now();
  schedule.setup_at=setup.scheduled_at||setupScheduledAt;
  schedule.deadline_at=deadline;
  schedule.setup_countdown_ms=Math.max(0,Date.parse(schedule.setup_at)-currentMs);
  schedule.deadline_remaining_ms=Math.max(0,Date.parse(deadline)-currentMs);
  schedule.deadline_reached=currentMs>=Date.parse(deadline);
  schedule.setup_status=setup.submitted_at?'submitted':setup.displayed_at?'triggered':currentMs>=Date.parse(schedule.setup_at)?'pending-recovery':'pending';
  schedule.setup_triggered_at=setup.displayed_at||null;
  schedule.setup_recovered=Boolean(Number(setup.trigger_recovered||0));
  schedule.status=schedule.deadline_reached?'deadline-reached':schedule.gate_paused?setup.displayed_at?'paused-for-setup':'waiting-for-setup':'scheduled';
  schedule.expected_completion_at=schedule.deadline_reached?null:schedule.stages.findLast(stage=>stage.expected_completion_at)?.expected_completion_at||null;
  schedule.deadline_risk=setupGateClosed(setup)&&persisted?persisted.deadline_risk:liveSchedule.deadline_risk;
  schedule.at_risk=liveSchedule.at_risk;
  schedule.progress=liveSchedule.progress;
  schedule.completed_tasks=liveSchedule.completed_tasks;
  schedule.task_count=liveSchedule.task_count;
  schedule.revision=scheduleRevision;
  const stages=[];
  for(const stage of rawStages) {
    const started=asMs(stage.stage_started_at),completed=asMs(stage.stage_completed_at),stagePauseNow=stage.pause_started_at?Math.max(0,currentMs-asMs(stage.pause_started_at)):0,setupPauseNow=started!==null&&setup.displayed_at&&setup.pause_started_at?Math.max(0,currentMs-asMs(setup.pause_started_at)):0,pausedNow=stagePauseNow&&setupPauseNow?Math.max(stagePauseNow,setupPauseNow):stagePauseNow+setupPauseNow,elapsed=started===null?0:Math.max(0,currentMs-started-stage.paused_duration_ms-pausedNow);
    const finalTasks=stage.duration_ms===0?tasks.filter(task=>task.stage===stage.stage):[],finalDone=finalTasks.filter(task=>['completed','skipped'].includes(task.status)).length;
    const plan=schedule.stages.find(item=>Number(item.stage)===Number(stage.stage));
    const livePlan=liveSchedule.stages.find(item=>Number(item.stage)===Number(stage.stage));
    const progress=livePlan?.progress??(completed!==null?100:finalTasks.length?finalDone/finalTasks.length*100:0);
    const expected=plan?.expected_completion_at||null;
    let remaining=Number(plan?.allocated_remaining_ms||0);
    if(plan?.schedule_status==='completed')remaining=0;
    else if(schedule.gate_paused)remaining=Number(plan?.allocated_remaining_ms||0);
    const stageRisk=completed!==null?'completed':expected&&Date.parse(expected)>Date.parse(deadline)?'projected-late':expected&&Date.parse(expected)>Date.parse(deadline)-6*60*60*1000?'at-risk':'on-track';
    stages.push({...stage,progress,elapsed_ms:elapsed,remaining_ms:remaining,allocated_remaining_ms:remaining,estimated_remaining_ms:plan?.estimated_remaining_ms||0,stage_expected_completion_at:stage.stage_expected_completion_at,expected_start_at:plan?.expected_start_at||null,expected_completion_at:expected,deadline_risk:stageRisk,schedule_status:plan?.schedule_status||'waiting',schedule_revision:scheduleRevision});
  }
  const done=tasks.filter(task=>['completed','skipped'].includes(task.status)).length,complete=state.status==='complete',progress=complete?100:Math.min(99.9,schedule.progress),currentStage=stages.find(stage=>stage.stage===state.current_stage);
  const currentRecovery=state.current_recovery_id?await db.prepare('SELECT * FROM recovery_sessions WHERE id=?').get(state.current_recovery_id):null,recoverySessions=await db.prepare('SELECT * FROM recovery_sessions ORDER BY global_attempt DESC,started_at DESC').all(),recoveryTotalMs=recoverySessions.reduce((sum,item)=>sum+(item.completed_at?Date.parse(item.completed_at)-Date.parse(item.started_at):item.status==='running'?Math.max(0,currentMs-Date.parse(item.started_at)):0),0),firstStarted=asMs(state.first_started_at),elapsedTotalMs=firstStarted===null?0:Math.max(0,currentMs-firstStarted);
  const setupPauseMs=Number(setup.paused_ms||0)+(setup.displayed_at&&!setup.submitted_at&&setup.pause_started_at?Math.max(0,currentMs-Date.parse(setup.pause_started_at)):0);
  const generalPauseMs=stages.reduce((sum,stage)=>sum+Number(stage.paused_duration_ms||0)+(stage.pause_started_at?Math.max(0,currentMs-Date.parse(stage.pause_started_at)):0),0);
  const emergencyPauseMs=Math.max(0,generalPauseMs-Number(setup.paused_ms||0));
  const summary=await db.prepare("SELECT SUM(CASE WHEN severity='critical' THEN 1 ELSE 0 END) blockers,SUM(CASE WHEN severity='warning' THEN 1 ELSE 0 END) warnings FROM simulated_errors WHERE occurred_at>=?").get(new Date(currentMs-86400000).toISOString());
  const unresolvedBlockers=await db.prepare("SELECT id,code,title,status,occurred_at FROM simulated_errors WHERE severity='critical' AND status IN ('blocked','recovering','failed') ORDER BY occurred_at DESC").all();
  schedule.revision=scheduleRevision;
  schedule.stages=stages.map(({stage,name,status,progress,schedule_status,expected_start_at,expected_completion_at,allocated_remaining_ms,estimated_remaining_ms,schedule_revision,deadline_risk})=>({stage,name,status,progress,schedule_status,expected_start_at,expected_completion_at,allocated_remaining_ms,estimated_remaining_ms,schedule_revision,deadline_risk}));
  const setupPending=setupGateClosed(setup);
  if(setupPending)state.effective_status='paused-for-setup';else state.effective_status=state.status;
  schedule.progress_formula='weighted stage progress: sum(stage allocation weight × persisted task/subtask completion ratio) / sum(stage allocation weight)';
  return {state,storage:{backend:databaseBackend,read_verified:true,checked_at:now()},setup:{areas:setupAreas,scheduled_at:setup.scheduled_at,displayed_at:setup.displayed_at,trigger_state:setup.trigger_state,trigger_recovered:Boolean(Number(setup.trigger_recovered||0)),submitted_at:setup.submitted_at,answers:parse(setup.answers),confirmed_answers:parse(setup.confirmed_answers)||[],revision:Number(setup.revision),pending:setupPending,waiting:!setup.submitted_at&&!setup.displayed_at&&currentMs<Date.parse(setup.scheduled_at),deadline_at:deadline,deadline_reached:currentMs>=Date.parse(deadline),overdue_review:Boolean(setup.submitted_at&&currentMs>=Date.parse(deadline)&&!setup.review_verified_at),review_verified_at:setup.review_verified_at,admin_contact:process.env.SAVO_ADMIN_CONTACT||null},schedule,stages,tasks,progress,unresolved_blockers:unresolvedBlockers,incident_summary:{blocking_last_24h:Number(summary.blockers)||0,warnings_last_24h:Number(summary.warnings)||0,next_blocking_at:state.next_simulation_at},timing:{elapsed_ms:elapsedTotalMs,wall_elapsed_ms:elapsedTotalMs,active_initialization_ms:Math.max(0,elapsedTotalMs-setupPauseMs-emergencyPauseMs),setup_pause_ms:setupPauseMs,emergency_pause_ms:emergencyPauseMs,recovery_ms:recoveryTotalMs,recovery_duration_policy:'30-minute minimum; completion is verified on the next worker tick',deadline_at:deadline,expected_completion_at:complete?state.completed_at:schedule.expected_completion_at,remaining_ms:schedule.deadline_remaining_ms,current_stage_expected_completion_at:currentStage?.stage_expected_completion_at||null},errors:await db.prepare('SELECT * FROM simulated_errors ORDER BY occurred_at DESC LIMIT 30').all(),recovery_sessions:recoverySessions,current_recovery:currentRecovery?{...currentRecovery,live_progress:Math.min(100,Math.max(0,(currentMs-Date.parse(currentRecovery.started_at))/1800000*100)),remaining_ms:Math.max(0,1800000-(currentMs-Date.parse(currentRecovery.started_at)))}:null,activity:await db.prepare('SELECT * FROM activity ORDER BY id DESC LIMIT 80').all(),authorizations:await db.prepare('SELECT * FROM authorizations ORDER BY id DESC LIMIT 20').all(),overrides:await db.prepare('SELECT * FROM overrides ORDER BY id DESC LIMIT 20').all(),recovery_history:await db.prepare('SELECT * FROM recoveries ORDER BY created_at DESC LIMIT 20').all(),worker:{running:Boolean(worker.running),processing:Boolean(worker.running&&!setupPending&&!state.paused),pid:process.pid,...(worker.extra||{})}};
}
export async function ensureSetupGate() {
  const setup=await db.prepare('SELECT * FROM setup_state WHERE id=1').get();
  if(!setup||setup.displayed_at||setup.submitted_at||Date.parse(now())<Date.parse(setup.scheduled_at))return setup;
  const stamp=now();
  const scheduledMs=Date.parse(setup.scheduled_at),lastSeen=Date.parse(setup.schedule_updated_at||setup.updated_at);
  const recovered=Date.parse(stamp)-scheduledMs>60_000||Number.isFinite(lastSeen)&&lastSeen<scheduledMs-30_000?1:0;
  const changed=await db.prepare("UPDATE setup_state SET displayed_at=?,trigger_state='triggered',trigger_recovered=?,pause_started_at=?,updated_at=?,schedule_revision=schedule_revision+1,schedule_updated_at=? WHERE id=1 AND displayed_at IS NULL AND submitted_at IS NULL").run(stamp,recovered,stamp,stamp,stamp);
  if(changed.changes) await log('setup',recovered?'The missed one-time SAVO setup trigger was recovered after downtime. Initialization remains paused until all answers are confirmed and submitted.':'The one-time SAVO setup questionnaire is due. Initialization is paused until all answers are confirmed and submitted.');
  return await db.prepare('SELECT * FROM setup_state WHERE id=1').get();
}
export async function recalculateSchedule() {
  await ensureSetupGate();
  const setup=await db.prepare('SELECT * FROM setup_state WHERE id=1').get();
  const stageRows=await db.prepare('SELECT * FROM stages ORDER BY stage').all();
  const rawTasks=await db.prepare('SELECT * FROM tasks ORDER BY stage,id').all();
  const tasks=[];
  for(const task of rawTasks)tasks.push({...task,subtasks:await db.prepare('SELECT * FROM subtasks WHERE task_id=? ORDER BY id').all(task.id)});
  const stamp=now();
  const schedule=buildSchedule({now:stamp,setup,stages:stageRows,tasks,deadlineAt:setup.deadline_at||setupDeadline,setupAt:setup.scheduled_at||setupScheduledAt});
  const previous=parse(setup.schedule_json);
  if(schedule.gate_paused&&previous&&previous.schedule_version>=2&&previous.schedule_version<=SCHEDULE_VERSION&&Array.isArray(previous.stages))schedule.stages=schedule.stages.map(item=>{const saved=previous.stages.find(prior=>Number(prior.stage)===Number(item.stage));return saved?{...item,expected_start_at:saved.expected_start_at,expected_completion_at:saved.expected_completion_at,allocated_remaining_ms:saved.allocated_remaining_ms}:item;});
  const nextRevision=Number(setup.schedule_revision||0)+1;
  schedule.revision=nextRevision;
  schedule.stages=schedule.stages.map(item=>({...item,schedule_revision:nextRevision}));
  await db.transaction(async()=>{
    for(const item of schedule.stages){
      const prior=stageRows.find(stage=>Number(stage.stage)===Number(item.stage));
      if(!prior||prior.status==='completed')continue;
      const allocated=Number(item.allocated_remaining_ms||0);
      const started=prior.stage_started_at?Date.parse(prior.stage_started_at):null;
      const paused=Number(prior.paused_duration_ms||0)+(prior.pause_started_at?Math.max(0,Date.parse(stamp)-Date.parse(prior.pause_started_at)):0);
      const elapsed=started===null?0:Math.max(0,Date.parse(stamp)-started-paused);
      const duration=integerMilliseconds(schedule.gate_paused?Number(prior.duration_ms||0):Number(item.stage)===4?0:Math.max(0,elapsed+allocated-Number(prior.eta_adjustment_ms||0)));
      await db.prepare('UPDATE stages SET duration_ms=?,stage_expected_completion_at=?,last_progress_update_at=? WHERE stage=? AND status!=\'completed\'').run(duration,item.expected_completion_at,stamp,item.stage);
    }
    await db.prepare('UPDATE setup_state SET schedule_json=?,schedule_revision=?,schedule_updated_at=? WHERE id=1').run(JSON.stringify(schedule),nextRevision,stamp);
  })();
  return schedule;
}
function parse(value){if(!value)return null;try{return JSON.parse(value);}catch{return value;}}
