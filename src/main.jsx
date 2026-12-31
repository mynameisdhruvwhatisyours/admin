import React, { useEffect, useMemo, useState } from 'react';
import { createRoot } from 'react-dom/client';
import './style.css';
import { StageSchedule } from './stage-schedule.js';

const stageNames=['Core Initialization','Environment Preparation','Model Initialization','Production Verification'];
const api=async(url,options={})=>{const response=await fetch(url,{...options,headers:{'Content-Type':'application/json',...(options.headers||{})}});const body=await response.json();if(!response.ok){const error=new Error(body.error||`Request failed (${response.status})`);error.status=response.status;throw error}return body;};
const formatDuration=milliseconds=>{
  let minutes=Math.max(0,Math.floor((milliseconds||0)/60000));
  const days=Math.floor(minutes/1440);minutes%=1440;const hours=Math.floor(minutes/60);minutes%=60;
  return [days?`${days} day${days===1?'':'s'}`:null,hours?`${hours} hour${hours===1?'':'s'}`:null,`${minutes} minute${minutes===1?'':'s'}`].filter(Boolean).join(', ');
};
const formatDate=value=>value?new Intl.DateTimeFormat('en-IN',{timeZone:'Asia/Kolkata',dateStyle:'long',timeStyle:'short'}).format(new Date(value))+' IST':'Not started';
const pct=value=>`${Math.min(100,Math.max(0,Number(value)||0)).toFixed(value>0&&value<10?2:1)}%`;
const progressWidth=value=>`${Math.min(100,Math.max(0,Number(value)||0)).toFixed(value>0&&value<10?2:1)}%`;

function App(){
  const [authenticated,setAuthenticated]=useState(null);
  const [data,setData]=useState(null);
  const [username,setUsername]=useState('admin');
  const [adminPassword,setAdminPassword]=useState('');
  const [showAdminPassword,setShowAdminPassword]=useState(false);
  const [authError,setAuthError]=useState('');
  const [authBusy,setAuthBusy]=useState(false);
  const [key,setKey]=useState('');
  const [overrideKey,setOverrideKey]=useState('');
  const [reason,setReason]=useState('');
  const [notice,setNotice]=useState('');
  const [busy,setBusy]=useState(false);
  const [connected,setConnected]=useState(false);
  const [clientNow,setClientNow]=useState(Date.now());
  const [serverOffset,setServerOffset]=useState(0);
  const applySnapshot=next=>{const receivedAt=Date.now();setServerOffset(Date.parse(next.schedule?.server_now||receivedAt)-receivedAt);setData(previous=>!previous||Date.parse(next.schedule?.server_now||0)>=Date.parse(previous.schedule?.server_now||0)?next:previous)};
  const refresh=()=>api('/api/state').then(applySnapshot).catch(error=>{if(error.status===401)setAuthenticated(false);setNotice(error.message)});
  useEffect(()=>{const timer=setInterval(()=>setClientNow(Date.now()),1000);return()=>clearInterval(timer)},[]);
  useEffect(()=>{let active=true;api('/api/session').then(session=>{if(active)setAuthenticated(session.authenticated)}).catch(()=>{if(active){setAuthError('Unable to reach the sign-in service.');setAuthenticated(false)}});return()=>{active=false}},[]);
  useEffect(()=>{
    if(!authenticated)return;
    let source;let closed=false;let retry;
    const connect=()=>{if(closed)return;source=new EventSource('/events');source.onopen=()=>setConnected(true);source.addEventListener('state',event=>{try{applySnapshot(JSON.parse(event.data));setConnected(true)}catch{setNotice('Received an invalid state update. Reconnecting…')}});source.onerror=()=>{if(closed)return;setConnected(false);source.close();refresh();retry=setTimeout(connect,1800)};};
    refresh();connect();return()=>{closed=true;source?.close();clearTimeout(retry)};
  },[authenticated]);
  const currentStage=data?.stages?.find(stage=>stage.stage===data?.state?.current_stage);
  const currentTask=data?.tasks?.find(task=>task.id===data?.state?.current_task);
  const currentError=data?.errors?.find(error=>error.id===data?.state?.blocked_error_id);
  const stageTasks=useMemo(()=>((data?.tasks||[]).reduce((groups,task)=>{(groups[task.stage]||=[]).push(task);return groups},{})),[data]);
  async function act(action){setBusy(true);setNotice('');try{await action();await refresh()}catch(error){if(error.status===401)setAuthenticated(false);setNotice(error.message)}finally{setBusy(false)}}
  async function login(event){event.preventDefault();setAuthBusy(true);setAuthError('');try{await api('/api/login',{method:'POST',body:JSON.stringify({username,password:adminPassword})});setAdminPassword('');setAuthenticated(true)}catch(error){setAuthError(error.message)}finally{setAuthBusy(false)}}
  async function logout(){try{await api('/api/logout',{method:'POST',body:'{}'})}finally{setData(null);setAdminPassword('');setAuthenticated(false)}}

  if(authenticated===null)return <main className="login-page"><section className="login-box"><div className="brand">SavikaBee <span>·</span> SAVO First Boot</div><p className="eyebrow">ADMINISTRATOR ACCESS</p><p className="login-wait">Checking secure administrator session…</p></section></main>;
  if(!authenticated)return <main className="login-page"><section className="login-box"><div className="brand">SavikaBee <span>·</span> SAVO First Boot</div><div className="login-heading"><p className="eyebrow">SYSTEM INITIALIZATION CONTROL</p><h1>Administrator sign in</h1><p>Sign in to access the SAVO initialization console.</p></div><form onSubmit={login} className="login-form"><label>Username<input autoComplete="username" value={username} onChange={event=>setUsername(event.target.value)} required/></label><label>Password<span className="password-control"><input type={showAdminPassword?'text':'password'} autoComplete="current-password" value={adminPassword} onChange={event=>setAdminPassword(event.target.value)} required/><button type="button" className="show-password" aria-label={showAdminPassword?'Hide password':'Show password'} onClick={()=>setShowAdminPassword(value=>!value)}>{showAdminPassword?'Hide':'Show'}</button></span></label>{authError&&<p className="login-error" role="alert">{authError}</p>}<button className="login-submit" disabled={authBusy||!username||!adminPassword}>{authBusy?'Signing in…':'Sign in'}</button></form><div className="login-foot">Protected administrator session · HTTP-only cookie</div></section></main>;

  if(!data)return <main className="loading">Connecting to SAVO First Boot…</main>;
  const elapsedSinceSnapshot=Math.max(0,clientNow+serverOffset-Date.parse(data.schedule.server_now||clientNow+serverOffset));
  const setupCountdown=Math.max(0,data.schedule.setup_countdown_ms-elapsedSinceSnapshot);
  const deadlineCountdown=Math.max(0,data.schedule.deadline_remaining_ms-elapsedSinceSnapshot);
  if(data.setup?.deadline_reached)return <AdministratorHandoff data={data} onSaved={refresh}/>;
  if(data.setup?.pending)return <SetupScreen setup={data.setup} data={data} onSaved={refresh}/>;
  if(data.state.status==='complete')return <main className="ready">
    <div className="brand">SavikaBee <span>·</span> SAVO First Boot</div>
    <div className="ready-content"><div className="check">✓</div><p className="eyebrow">FIRST BOOT COMPLETED</p><h1>SAVO IS READY</h1>
      <p className="ready-copy">All four initialization stages completed and final local verification passed.</p>
      <div className="completion-meta"><div><span>Completed</span><strong>{formatDate(data.state.completed_at)}</strong></div><div><span>Total elapsed</span><strong>{formatDuration(data.timing.elapsed_ms)}</strong></div><div><span>Recovery time</span><strong>{formatDuration(data.timing.recovery_ms)}</strong></div></div>
      <div className="stage-summary">{data.stages.map(stage=><div key={stage.stage}><span className="mini-check">✓</span><span>Stage {String(stage.stage).padStart(2,'0')}<small>{stage.name}</small><small>Started {formatDate(stage.stage_started_at)} · Finished {formatDate(stage.stage_completed_at)}</small></span><b>Completed</b></div>)}</div>
    </div>
  </main>;

  return <main className="shell">
    <header><div className="brand">SavikaBee <span>·</span> SAVO First Boot</div><div className="header-tools"><div className="worker"><i className={connected&&!data.schedule.gate_paused&&!data.state.paused?'dot live':'dot'}></i>{data.schedule.gate_paused?'Worker paused for setup':data.state.paused?'Worker paused':data.worker.running?'Worker active':'Worker offline'}<span className="sep">·</span>{connected?'Live updates connected':'Reconnecting'}<span className="sep">·</span>{data.storage.backend.toUpperCase()}</div><button className="logout-button" onClick={logout}>Sign out</button></div></header>
    <section className="intro"><div><p className="eyebrow">SYSTEM INITIALIZATION</p><h1>First boot</h1><p className="sub">Authoritative server schedule · all displayed times use Asia/Kolkata</p></div><div className="progress-number">{pct(data.progress)}</div></section>
    {data.setup.waiting&&<section className="setup-alert"><strong>Initialization is running · one-time setup is upcoming</strong><p>The worker continues processing eligible tasks. Setup opens {formatDate(data.setup.scheduled_at)}.</p><p>Questionnaire countdown: {formatDuration(setupCountdown)} · Fixed final deadline: {formatDate(data.schedule.deadline_at)}</p><p>Current stage and genuine task progress remain active until setup opens.</p></section>}
    {data.setup.pending&&<section className="setup-alert" role="status"><strong>Setup questionnaire active · initialization paused</strong><p>All task and stage checkpoints are preserved. Remaining initialization timers are paused until the confirmed questionnaire is submitted.</p><p>Scheduled: {formatDate(data.setup.scheduled_at)} · Actually triggered: {formatDate(data.setup.displayed_at)}{data.setup.trigger_recovered?' · recovered after downtime':''} · Fixed final deadline: {formatDate(data.schedule.deadline_at)}</p></section>}
    <div className="overall-progress-meta"><span>Overall initialization progress</span><span>{pct(data.progress)}</span></div><div className="progress-track"><div style={{width:progressWidth(data.progress)}}/></div>
    <section className="current"><div className="current-main"><p className="label">CURRENT STATUS</p><h2>{currentTask?.name||statusTitle(data.state.status)}</h2><p className="muted">{currentStage?`Stage ${String(currentStage.stage).padStart(2,'0')} — ${currentStage.name}`:'Authorize Stage 1 to begin.'}</p>
      {currentTask&&<div className="current-task-detail"><p>{currentTask.result?.message||taskDescription(currentTask.name)}</p><span className="task-progress"><i style={{width:progressWidth(currentTask.progress)}}/></span><div className="subtask-row">{currentTask.subtasks?.map((subtask,index)=><span className={subtask.status} key={subtask.id}>{index+1}. {subtask.name} · {pct(subtask.progress)}</span>)}</div></div>}
    </div><span className={`pill ${data.schedule.gate_paused?'paused':data.state.status}`}>{data.schedule.gate_paused?'Paused for setup':stateStatusLabel(data.state.status)}</span></section>
    <section className="timing-strip">
      <div><span>ESTIMATED OVERALL COMPLETION</span><strong>{formatDate(data.schedule.expected_completion_at)}</strong><small className={`risk-${data.schedule.deadline_risk||'on-track'}`}>{data.schedule.deadline_risk==='projected-late'?'Projected late':data.schedule.deadline_risk==='at-risk'?'At risk':data.schedule.deadline_risk==='deadline-reached'?'Deadline reached':'On track'}</small></div>
      <div><span>FIXED DEADLINE</span><strong>{formatDate(data.schedule.deadline_at)}</strong><small>{data.schedule.deadline_reached?'Deadline reached; completion is not implied':`${formatDuration(deadlineCountdown)} remaining`}</small></div>
      <div><span>TOTAL ELAPSED</span><strong>{data.state.status==='idle'?'Not started':formatDuration(data.timing.elapsed_ms)}</strong><small>{data.state.status==='idle'?'Initialization has not started':'Includes authorized recovery and pause time'}</small></div>
      <div><span>RECOVERY TIME</span><strong>{data.state.status==='idle'?'Not started':formatDuration(data.timing.recovery_ms)}</strong><small>{data.state.status==='idle'?'No recovery session is active':'Each recovery requires 30 minutes'}</small></div>
    </section>

    {data.state.status==='blocked'&&currentError&&<section className="blocking" role="alert">
      <div className="blocking-heading"><span className="severity-tag">{currentError.severity.toUpperCase()} · ADMINISTRATOR ACTION REQUIRED</span><span className="error-id">INCIDENT {currentError.id}</span></div>
      <small className="incident-time">{currentError.code} · {formatDate(currentError.occurred_at)} · Recovery attempts: {currentError.recovery_attempts||0}</small>
      <h2>{currentError.title}</h2><p>{currentError.description} Initialization is paused. Emergency authorization is required to begin verified recovery.</p>
      <div className="diagnostics"><div><span>Diagnostic</span><p>{currentError.diagnostic}</p></div><div><span>Recovery recommendation</span><p>{currentError.recommendation}</p></div><div><span>Recovery strategy</span><p>{currentError.strategy}</p></div><div><span>Recovery state</span><p>{currentError.status}</p></div></div>
      {data.current_recovery?.status==='failed'&&<p className="recovery-failed">Verification failed. Progress is preserved; authorize another 30-minute recovery attempt.</p>}
      <label>Emergency authorization key<input type="password" autoComplete="off" value={overrideKey} onChange={event=>setOverrideKey(event.target.value)} placeholder="Emergency recovery key"/></label>
      <button disabled={busy||!overrideKey} onClick={()=>act(()=>api('/api/recovery/start',{method:'POST',body:JSON.stringify({key:overrideKey,errorId:currentError.id})}))}>Start 30-minute recovery</button>
    </section>}

    {data.current_recovery?.status==='running'&&<section className="recovery-panel">
      <div className="section-heading"><h2>Emergency AI recovery</h2><span className="stage-status running">{data.current_recovery.phase}</span></div>
      <div className="recovery-progress"><div style={{width:`${data.current_recovery.live_progress}%`}}/></div>
      <div className="recovery-meta"><strong>{pct(data.current_recovery.live_progress)}</strong><span>Expected completion {formatDate(data.current_recovery.expected_completion_at)}</span><span>{formatDuration(data.current_recovery.remaining_ms)} remaining</span></div>
      <ol className="recovery-steps"><li className={phaseClass(data.current_recovery.phase,'analysis')}>Error analysis <small>{data.current_recovery.analysis}</small></li><li className={phaseClass(data.current_recovery.phase,'root-cause')}>Root-cause investigation <small>{data.current_recovery.root_cause}</small></li><li className={phaseClass(data.current_recovery.phase,'plan')}>Recovery plan <small>{data.current_recovery.plan}</small></li><li className={phaseClass(data.current_recovery.phase,'execution')}>Proposed fix and execution <small>{data.current_recovery.proposed_fix}</small></li><li className={phaseClass(data.current_recovery.phase,'validation')}>Validation <small>{data.current_recovery.validation||'Checking the repair and the saved stage checkpoint.'}</small></li></ol>
    </section>}

    <div className="layout"><section className="stages"><div className="section-heading"><h2>Initialization stages</h2><span>Strict sequential execution</span></div>
      {data.stages.map(stage=>{const tasks=stageTasks[stage.stage]||[];return <article className={`stage ${stage.status} ${stage.schedule_status}`} key={stage.stage}>
        <div className="stage-top"><div className="stage-index">{String(stage.stage).padStart(2,'0')}</div><div className="stage-title"><h3>{stage.name}</h3><p>{tasks.filter(task=>['completed','skipped'].includes(task.status)).length} of {tasks.length} tasks complete · {pct(stage.progress)}</p></div><span className={`stage-status ${stage.status}`}>{stageDisplayStatus(stage,data)}</span></div>
        <StageSchedule stage={stage} data={data} formatDate={formatDate} formatDuration={formatDuration} pct={pct}/>
        <div className="task-list">{tasks.map(task=><div className="task" key={task.id}><span className={`task-mark ${task.status}`}>{task.status==='completed'?'✓':task.status==='running'?'·':task.status==='failed'?'!':'○'}</span><span className="task-name">{task.name}{task.optional&&<em>Optional</em>}{task.error&&<small className="task-error">{task.error}</small>}{task.result?.message&&<small>{task.result.message}</small>}<small className="task-progress-label">Task progress · {pct(task.progress)}</small><span className="task-progress"><i style={{width:progressWidth(task.progress)}}/></span>{task.subtasks?.map(subtask=><small className="subtask-live" key={subtask.id}>{subtask.status==='completed'?'✓':subtask.status==='running'?'·':'○'} {subtask.name} · {pct(subtask.progress)}<span className="task-progress"><i style={{width:progressWidth(subtask.progress)}}/></span></small>)}</span><span className="task-state">{task.status}</span>{task.optional&&task.status==='pending'&&<button className="skip" disabled={busy||!overrideKey||reason.trim().length<4} onClick={()=>act(()=>api('/api/override',{method:'POST',body:JSON.stringify({key:overrideKey,action:'skip',reason,taskId:task.id})}))}>Skip</button>}</div>)}</div>
        {stage.status==='locked'&&<div className="auth-row"><input aria-label={`Stage ${stage.stage} authorization key`} type="password" autoComplete="off" placeholder={`Stage ${String(stage.stage).padStart(2,'0')} authorization key`} value={key} onChange={event=>setKey(event.target.value)} onKeyDown={event=>event.key==='Enter'&&key&&act(async()=>{await api('/api/authorize',{method:'POST',body:JSON.stringify({stage:stage.stage,key})});setKey('')})}/><button disabled={!key||busy} onClick={()=>act(async()=>{await api('/api/authorize',{method:'POST',body:JSON.stringify({stage:stage.stage,key})});setKey('')})}>Authorize stage</button></div>}
        {stage.status==='failed'&&tasks.filter(task=>task.status==='failed').map(task=><button className="retry" key={task.id} disabled={busy||!overrideKey||reason.trim().length<4} onClick={()=>act(()=>api('/api/retry',{method:'POST',body:JSON.stringify({taskId:task.id,key:overrideKey,reason})}))}>Retry failed task</button>)}
      </article>})}
    </section>
    <aside>
      <section className="panel"><div className="section-heading"><h2>Live activity</h2><span className="live-label"><i className="dot live"/>LIVE</span></div><div className="activity">{data.activity.length?data.activity.slice(0,18).map(item=><div className="activity-item" key={item.id}><i className={`activity-dot ${item.type}`}/><div><p>{item.message}</p><time>{formatDate(item.created_at)}</time></div></div>):<p className="muted empty">Activity will appear here when initialization begins.</p>}</div></section>
      <section className="panel error-history"><div className="section-heading"><h2>System events</h2><span>{data.incident_summary?.blocking_last_24h||0} blockers / 24h · {data.errors.length} total</span></div>{data.errors.length?data.errors.slice(0,6).map(error=><div className={`error-row ${error.severity}`} key={error.id}><b>{error.code} · {error.severity}</b><span>{error.title}</span><small>{formatDate(error.occurred_at)} · {error.status}</small></div>):<p className="muted empty">No warnings or blocking errors.</p>}</section>
      <section className="panel error-history"><div className="section-heading"><h2>Recovery history</h2><span>{data.recovery_sessions.length} attempts · 30-minute minimum per attempt</span></div>{data.recovery_sessions.length?data.recovery_sessions.slice(0,5).map(session=><div className={`recovery-history-row ${session.status}`} key={session.id}><b>Attempt {session.global_attempt||session.attempt} · {session.status}</b><span>{session.plan}</span><small>Started {formatDate(session.started_at)} · Target {formatDate(session.expected_completion_at)}</small>{session.completed_at&&<small>Finished {formatDate(session.completed_at)} · actual {formatDuration(Date.parse(session.completed_at)-Date.parse(session.started_at))}</small>}{session.validation&&<small className="recovery-validation">{session.validation}</small>}</div>):<p className="muted empty">No recovery attempts recorded.</p>}</section>
      <section className="panel override"><div className="section-heading"><h2>Emergency controls</h2></div><p className="muted">Pause or resume a non-blocked run. Critical errors require the dedicated recovery flow above.</p><label>Emergency key<input type="password" autoComplete="off" value={overrideKey} onChange={event=>setOverrideKey(event.target.value)} placeholder="Emergency authorization key"/></label><label>Action reason<input value={reason} onChange={event=>setReason(event.target.value)} placeholder="Reason for this action"/></label><div className="override-actions"><button className="secondary" disabled={busy||!overrideKey||reason.trim().length<4||data.state.paused||data.state.status==='blocked'} onClick={()=>act(()=>api('/api/override',{method:'POST',body:JSON.stringify({key:overrideKey,action:'pause',reason})}))}>Pause</button><button disabled={busy||!overrideKey||reason.trim().length<4||!data.state.paused||data.state.status==='blocked'} onClick={()=>act(()=>api('/api/override',{method:'POST',body:JSON.stringify({key:overrideKey,action:'resume',reason})}))}>Resume</button></div></section>
      <section className="note"><span>i</span><p>Schedule and stage estimates come from the persisted server timeline. All dates are displayed in Asia/Kolkata (IST). Time allocation does not mark tasks complete.</p></section>
    </aside></div>
    {notice&&<div className="toast" role="alert">{notice}<button onClick={()=>setNotice('')}>Dismiss</button></div>}
    <footer><span>SAVO INITIALIZATION CONTROL PLANE</span><span>Persistent state · {data.storage.backend.toUpperCase()} · Asia/Kolkata</span></footer>
  </main>;
}

function statusTitle(status){return ({idle:'Awaiting Initialization',ready:'Ready to continue',running:'Initialization in progress',paused:'Initialization paused',blocked:'Critical error — recovery required',recovering:'Emergency recovery in progress',failed:'Task failed',complete:'SAVO IS READY'})[status]||'Initialization status';}
function stateStatusLabel(status){return status==='idle'?'Awaiting Initialization':status;}
function stageStatusLabel(status){return status==='locked'?'Not started':status;}
function stageDisplayStatus(stage,data){if(stage.status==='completed')return 'Completed';if(stage.status==='failed')return 'Blocked';if(data.schedule.gate_paused)return stage.schedule_status==='paused-for-setup'?'Paused for setup':'Waiting';if(data.state.status==='blocked')return 'Blocked';if(data.state.paused||data.state.status==='paused'||data.state.status==='recovering')return stage.status==='running'?'Paused':'Waiting';if(stage.status==='running')return 'Active';return stage.status==='authorized'?'Authorized · waiting':'Waiting';}
function taskDescription(taskName){return `Backend worker is processing ${taskName.toLowerCase()} against the persisted local initialization state.`;}
function phaseClass(current,target){const phases=['analysis','root-cause','plan','execution','validation','final'];return phases.indexOf(current)>=phases.indexOf(target)?'done':'';}

function SetupScreen({setup,data,onSaved}){
  const [answers,setAnswers]=useState(()=>setup.answers||Object.fromEntries(setup.areas.map(area=>[area.id,area.suggestion])));
  const [confirmed,setConfirmed]=useState(()=>new Set(setup.confirmed_answers||[]));
  const [revision,setRevision]=useState(setup.revision||0);
  const [busy,setBusy]=useState(false);
  const [message,setMessage]=useState('');
  const [error,setError]=useState('');
  const dirtyRef=React.useRef(false);
  useEffect(()=>{if(!dirtyRef.current&&Number(setup.revision)>revision){setAnswers(setup.answers||Object.fromEntries(setup.areas.map(area=>[area.id,area.suggestion])));setConfirmed(new Set(setup.confirmed_answers||[]));setRevision(Number(setup.revision));setMessage('A newer setup draft was synchronized from another session.');}},[setup.revision]);
  const update=(id,value)=>{dirtyRef.current=true;setAnswers(current=>({...current,[id]:value}));setConfirmed(current=>{const next=new Set(current);next.delete(id);return next;});};
  async function save(nextAnswers=answers,nextConfirmed=[...confirmed]){
    setBusy(true);setError('');try{const result=await api('/api/setup/draft',{method:'PUT',body:JSON.stringify({answers:nextAnswers,confirmed_answers:nextConfirmed,expected_revision:revision})});setRevision(result.revision);setConfirmed(new Set(result.confirmed_answers));dirtyRef.current=false;setMessage('Draft saved across sessions. Suggestions remain unconfirmed until you confirm them.');return result;}catch(reason){setError(reason.message);throw reason;}finally{setBusy(false);}
  }
  async function submit(){try{let submitRevision=revision;if(dirtyRef.current){const result=await save();submitRevision=result.revision;}setBusy(true);await api('/api/setup/submit',{method:'POST',body:JSON.stringify({expected_revision:submitRevision})});await onSaved();}catch(reason){setError(reason.message);}finally{setBusy(false);}}
  const allConfirmed=setup.areas.every(area=>confirmed.has(area.id));
  const activeStage=data?.stages?.find(stage=>Number(stage.stage)===Number(data?.state?.current_stage));
  function defaults(){setAnswers(Object.fromEntries(setup.areas.map(area=>[area.id,area.suggestion])));setConfirmed(new Set());dirtyRef.current=true;setMessage('Suggested defaults restored. Review and explicitly confirm each answer before submitting.');}
  async function confirmAll(){const next=new Set(setup.areas.map(area=>area.id));try{await save(answers,[...next]);}catch{}}
  return <main className="setup-page"><div className="setup-card"><p className="eyebrow">ONE-TIME SAVO SETUP · ASIA/KOLKATA</p><h1>Setup required</h1><p className="setup-alert" role="alert">Initialization is paused across all sessions until all 18 answers are reviewed, explicitly confirmed, and submitted.</p><section className="setup-progress"><strong>Preserved initialization progress: {pct(data?.progress||0)}</strong><p>Current stage: {activeStage?.name||'None active'} · {activeStage?'Paused for setup':data?.state?.status||'paused'} · {data?.tasks?.filter(task=>['completed','skipped'].includes(task.status)).length||0} of {data?.tasks?.length||0} tasks complete.</p><p>Remaining initialization countdowns are paused. The final deadline remains {formatDate(data?.schedule?.deadline_at||setup.deadline_at)}.</p></section><p>Scheduled for {formatDate(setup.scheduled_at)} · Trigger status: {setup.trigger_state||'triggered'}{setup.displayed_at?` · Actual trigger: ${formatDate(setup.displayed_at)}`:''}{setup.trigger_recovered?' · Recovered after downtime':''}. Drafts persist between sessions and restarts. Suggestions are not confirmed automatically.</p><div className="setup-actions"><button className="secondary" disabled={busy} onClick={defaults}>Restore defaults</button><button className="secondary" disabled={busy} onClick={()=>save()}>Save draft</button><button className="secondary" disabled={busy} onClick={confirmAll}>Confirm all reviewed answers</button></div><ol className="setup-areas">{setup.areas.map((area,index)=><li key={area.id}><label htmlFor={`setup-${area.id}`}>{index+1}. {area.label}</label><small>Suggestion: {area.suggestion}</small><textarea id={`setup-${area.id}`} rows={3} maxLength={2000} value={answers[area.id]||''} onChange={event=>update(area.id,event.target.value)}/><label className="answer-confirm"><input type="checkbox" checked={confirmed.has(area.id)} disabled={busy||!answers[area.id]?.trim()} onChange={event=>{const next=new Set(confirmed);event.target.checked?next.add(area.id):next.delete(area.id);setConfirmed(next);dirtyRef.current=true;}}/> I reviewed and confirm this answer</label></li>)}</ol><section className="setup-review"><h2>Review before submission</h2><p>{confirmed.size} of 18 answers explicitly confirmed · draft revision {revision}</p>{error&&<p className="setup-error" role="alert">{error}</p>}{message&&<p role="status">{message}</p>}<button disabled={busy||!allConfirmed} onClick={submit}>{busy?'Saving…':'Submit confirmed setup'}</button></section></div></main>;
}

function AdministratorHandoff({data,onSaved}){
  const items=[['deployment','Review the current deployment.'],['database','Verify Neon database connectivity and persistence.'],['auth','Test authentication and authorization.'],['workflows','Test all mandatory initialization workflows.'],['blockers','Review outstanding blockers.'],['frontend_backend','Verify frontend and backend behavior.'],['preservation','Confirm required files and database backups are safely preserved.'],['readiness','Review deployment readiness and approve the next deployment action.']];
  const [checks,setChecks]=useState({});const [busy,setBusy]=useState(false);const [error,setError]=useState('');const [showSetup,setShowSetup]=useState(false);
  async function record(){setBusy(true);setError('');try{await api('/api/setup/review',{method:'POST',body:JSON.stringify({action:'record-administrator-review',checks})});await onSaved();}catch(reason){setError(reason.message);}finally{setBusy(false);}}
  if(showSetup&&data.setup.pending)return <SetupScreen setup={data.setup} data={data} onSaved={onSaved}/>;
  const blockers=data.unresolved_blockers||[];
  const activeStage=data.stages.find(stage=>Number(stage.stage)===Number(data.state.current_stage));
  return <main className="handoff-page"><div className="handoff-card"><p className="urgent-label">URGENT — SAVO INITIALIZATION DEADLINE REACHED</p><h1>CALL ADMINISTRATOR FOR IMMEDIATE TESTING AND DEPLOYMENT REVIEW</h1><p className="action-required">ACTION REQUIRED ASAP</p><p className="handoff-status">{data.setup.submitted_at?'Setup submitted. Initialization remains subject to genuine task completion and administrator review.':'Setup questionnaire is still incomplete. Initialization remains paused; the missed deadline requires administrator intervention.'}</p><p className="handoff-contact">Administrator contact: {data.setup.admin_contact||'Use the configured administrator contact route. No verified phone number or email is configured here.'}</p><section className="handoff-facts"><p><b>Genuine progress:</b> {pct(data.progress)} · {data.tasks.filter(task=>['completed','skipped'].includes(task.status)).length} of {data.tasks.length} tasks complete.</p><p><b>Current stage:</b> {activeStage?.name||'None active'} ({data.state.status}).</p><p><b>Outstanding blockers:</b> {blockers.length?blockers.map(error=>`${error.code}: ${error.title}`).join('; '):'No unresolved critical incident is recorded.'}</p><p><b>Database read:</b> {data.storage.read_verified?'reachable':'not verified'} via {data.storage.backend}, checked {formatDate(data.storage.checked_at)}. This screen does not assert end-to-end persistence verification.</p><p><b>Authentication and required workflows:</b> administrator checks required below; no automatic approval.</p><p><b>Backups and deployment:</b> require administrator verification. Render deployment/testing is not represented as complete.</p></section>{data.setup.pending&&<button className="secondary" onClick={()=>setShowSetup(true)}>Open overdue setup questionnaire</button>}<ol className="handoff-list">{items.map(([id,label])=><li key={id}><label><input type="checkbox" checked={Boolean(checks[id])} onChange={event=>setChecks(current=>({...current,[id]:event.target.checked}))}/>{label}</label></li>)}</ol>{error&&<p className="setup-error" role="alert">{error}</p>}{data.setup.review_verified_at&&<p role="status">Administrator review recorded at {formatDate(data.setup.review_verified_at)}. This is a review record, not deployment approval or an initialization success claim.</p>}<button disabled={busy||items.some(([id])=>!checks[id])} onClick={record}>{busy?'Recording review…':'Record authenticated administrator review'}</button><p className="handoff-truth">Outstanding state: {data.state.status}; {data.tasks.filter(task=>!['completed','skipped'].includes(task.status)).length} tasks remain incomplete. Deployment has not been tested or verified by this screen.</p></div></main>;
}

createRoot(document.getElementById('root')).render(<App/>);
