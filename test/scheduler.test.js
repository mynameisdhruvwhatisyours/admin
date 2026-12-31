import test from 'node:test';
import assert from 'node:assert/strict';
import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { buildSchedule, taskCompletion } from '../server/scheduler.js';
import { StageSchedule } from '../src/stage-schedule.js';

const deadline='2027-01-01T04:30:00.000Z';
const scheduled='2026-12-31T04:30:00.000Z';
const now='2026-12-31T00:00:00.000Z';
const task=(id,stage,status='pending')=>({id,stage,status,progress:status==='completed'?100:0,subtasks:[]});
function fixture(submitted=false){
  const stages=[
    {stage:1,name:'Core Initialization',status:'running',schedule_weight_ms:259200000,duration_ms:259200000,stage_started_at:'2026-12-28T23:34:00.000Z'},
    {stage:2,name:'Environment Preparation',status:'locked',schedule_weight_ms:86400000,duration_ms:86400000},
    {stage:3,name:'Model Initialization',status:'locked',schedule_weight_ms:172800000,duration_ms:172800000},
    {stage:4,name:'Production Verification',status:'locked',schedule_weight_ms:0,duration_ms:0}
  ];
  const tasks=[...Array.from({length:5},(_,i)=>task(`s1-${i}`,1,i<3?'completed':'pending')),...Array.from({length:4},(_,i)=>task(`s2-${i}`,2)),...Array.from({length:5},(_,i)=>task(`s3-${i}`,3)),...Array.from({length:4},(_,i)=>task(`s4-${i}`,4))];
  return {stages,tasks,setup:{scheduled_at:scheduled,displayed_at:submitted?scheduled:null,submitted_at:submitted?now:null,trigger_recovered:0,schedule_revision:7},deadlineAt:deadline,setupAt:scheduled};
}
const makeSchedule=input=>buildSchedule({...input,now,deadlineAt:deadline,setupAt:scheduled});
const formatDuration=ms=>`${Math.floor(ms/3600000)} hours`;
const formatDate=value=>value||'Not started';
const pct=value=>`${Number(value).toFixed(1)}%`;

test('before the setup trigger, initialization stages remain scheduled and are not mislabeled as setup-paused',()=>{
  const input=fixture(false);const schedule=makeSchedule(input);
  assert.equal(schedule.gate_paused,false);
  for(const stage of schedule.stages.filter(item=>item.status!=='completed')){
    assert.notEqual(stage.schedule_status,'waiting-for-setup');
    assert.ok(stage.expected_start_at);
    const html=renderToStaticMarkup(React.createElement(StageSchedule,{stage,data:{schedule,setup:{},state:{}},formatDate,formatDuration,pct}));
    assert.doesNotMatch(html,/Waiting for setup|Paused for setup/);
    assert.match(html,/Estimated start/);
  }
});

test('triggered setup pauses every unfinished stage and suppresses its timer allocation',()=>{
  const input=fixture(false);input.now=scheduled;input.setup.displayed_at=scheduled;
  const schedule=buildSchedule({...input,now:scheduled,deadlineAt:deadline,setupAt:scheduled});
  assert.equal(schedule.gate_paused,true);
  for(const stage of schedule.stages.filter(item=>item.status!=='completed')){
    assert.equal(stage.schedule_status,stage.status==='running'?'paused-for-setup':'waiting');
    assert.equal(stage.expected_start_at,null);
    assert.equal(stage.expected_completion_at,null);
    assert.equal(stage.allocated_remaining_ms,0);
  }
});

test('submitted schedule estimates unfinished stages sequentially and reports deadline risk without moving deadline',()=>{
  const input=fixture(true);const schedule=makeSchedule(input);
  assert.equal(schedule.schedule_version,3);
  assert.equal(schedule.gate_paused,false);
  assert.equal(schedule.revision,7);
  const [core,environment,model,verification]=schedule.stages;
  assert.equal(core.expected_start_at,input.stages[0].stage_started_at,'active expected start retains its genuine start');
  assert.ok(Date.parse(core.expected_completion_at)<=Date.parse(environment.expected_start_at));
  assert.ok(Date.parse(environment.expected_completion_at)<=Date.parse(model.expected_start_at));
  assert.ok(Date.parse(model.expected_completion_at)<=Date.parse(verification.expected_start_at));
  assert.ok(Date.parse(verification.expected_completion_at)>Date.parse(deadline));
  assert.equal(core.expected_completion_at,environment.expected_start_at);
  assert.equal(environment.expected_completion_at,model.expected_start_at);
  assert.equal(model.expected_completion_at,verification.expected_start_at);
  assert.equal(schedule.deadline_at,deadline);
  assert.equal(schedule.expected_completion_at,verification.expected_completion_at);
  assert.equal(schedule.deadline_risk,'projected-late');
  assert.ok(schedule.stages.every(stage=>stage.expected_completion_at===null||Date.parse(stage.expected_completion_at)<=Date.parse(schedule.expected_completion_at)));
});

test('pending tasks stay at zero and persisted running checkpoints drive progress without time-based growth',()=>{
  const input=fixture(true);
  input.tasks[3].status='running';input.tasks[3].progress=23.172930482506285;
  const first=makeSchedule(input);
  input.now='2026-12-31T00:05:00.000Z';
  const later=buildSchedule({...input,now:input.now,deadlineAt:deadline,setupAt:scheduled});
  assert.equal(first.stages[0].progress,later.stages[0].progress);
  assert.equal(taskCompletion(input.tasks[4]),0);
  assert.ok(first.stages[0].progress>0);
});

test('task completion recalculates active allocation while preserving the recorded start',()=>{
  const input=fixture(true);const before=makeSchedule(input);const recorded=input.stages[0].stage_started_at;
  input.tasks.find(item=>item.id==='s1-3').status='completed';input.tasks.find(item=>item.id==='s1-3').progress=100;
  const after=makeSchedule(input);
  assert.equal(input.stages[0].stage_started_at,recorded);
  assert.equal(after.stages[0].expected_start_at,recorded);
  assert.ok(Date.parse(after.stages[0].expected_completion_at)<Date.parse(before.stages[0].expected_completion_at));
  assert.notEqual(after.stages[1].expected_start_at,before.stages[1].expected_start_at);
});

test('completed stage keeps recorded timestamps and receives no new allocation',()=>{
  const input=fixture(true);Object.assign(input.stages[0],{status:'completed',stage_completed_at:'2026-12-29T02:00:00.000Z'});
  const complete=makeSchedule(input).stages[0];
  assert.equal(complete.expected_start_at,input.stages[0].stage_started_at);
  assert.equal(complete.expected_completion_at,input.stages[0].stage_completed_at);
  assert.equal(complete.allocated_remaining_ms,0);
  assert.equal(complete.schedule_status,'completed');
});
