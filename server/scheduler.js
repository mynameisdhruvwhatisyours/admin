export const TIME_ZONE = 'Asia/Kolkata';
export const STAGE_WEIGHTS_MS = Object.freeze([259200000, 86400000, 172800000, 0]);

const done = status => status === 'completed' || status === 'skipped';

export function taskCompletion(task) {
  const subtasks = task.subtasks || [];
  if (done(task.status)) return 1;
  if (!subtasks.length) return Math.max(0, Math.min(1, Number(task.progress || 0) / 100));
  const subtaskRatio = subtasks.reduce((sum, item) => sum + (done(item.status) ? 1 : Math.max(0, Math.min(1, Number(item.progress || 0) / 100))), 0) / subtasks.length;
  return Math.max(Number(task.progress || 0) / 100, subtaskRatio);
}

export function buildSchedule({ now, setup, stages, tasks, deadlineAt, setupAt }) {
  const current = Date.parse(now);
  const deadline = Date.parse(deadlineAt);
  const scheduled = Date.parse(setupAt);
  const submitted = Boolean(setup.submitted_at);
  const triggered = Boolean(setup.displayed_at);
  const gate = !submitted;
  const work = stages.map(stage => {
    const rows = tasks.filter(task => Number(task.stage) === Number(stage.stage));
    const ratio = rows.length ? rows.reduce((sum, task) => sum + taskCompletion(task), 0) / rows.length : 0;
    return { stage, rows, ratio, weight: Number(stage.schedule_weight_ms || STAGE_WEIGHTS_MS[Number(stage.stage) - 1] || 0) };
  });
  const completedTasks = tasks.filter(task => done(task.status)).length;
  const timed = work.filter(item => item.weight > 0 && item.stage.status !== 'completed');
  const remainingWeight = timed.reduce((sum, item) => sum + item.weight * Math.max(0, 1 - item.ratio), 0);
  const startAt = gate ? Math.max(current, scheduled) : current;
  const available = Math.max(0, deadline - startAt);
  const verify = work.find(item => Number(item.stage.stage) === 4);
  const verificationAllocation = verify?.rows.filter(task => !done(task.status)).length * 500 || 0;
  const active = work.find(item => item.stage.status === 'running');
  const activeEndStored = active?.stage.stage_expected_completion_at ? Date.parse(active.stage.stage_expected_completion_at) : NaN;
  const activeEnd = active ? Math.min(deadline, Number.isFinite(activeEndStored) ? Math.max(current, activeEndStored) : current + Math.max(0, Number(active.stage.duration_ms || 0) - Number(active.stage.eta_adjustment_ms || 0))) : null;
  const activeRemaining = active ? Math.max(0, activeEnd - current) : 0;
  const future = timed.filter(item => !active || Number(item.stage.stage) > Number(active.stage.stage));
  const futureWeight = future.reduce((sum, item) => sum + item.weight * Math.max(0, 1 - item.ratio), 0);
  const futureBudget = Math.max(0, deadline - Math.max(startAt, active ? activeEnd : startAt) - verificationAllocation);
  let futureAssigned = 0;
  let cursor = active ? activeEnd : startAt;
  const plans = work.map(item => {
    const { stage } = item;
    if (stage.status === 'completed') return { ...stage, progress: 100, schedule_status: 'completed', expected_start_at: stage.stage_started_at || stage.started_at, expected_completion_at: stage.stage_completed_at || stage.completed_at, allocated_remaining_ms: 0 };
    if (gate && triggered) return { ...stage, progress: item.ratio * 100, schedule_status: 'paused', expected_start_at: null, expected_completion_at: null, allocated_remaining_ms: 0 };
    let allocation = 0;
    let expectedStart;
    let expectedEnd;
    if (active && item === active) {
      allocation = activeRemaining;
      expectedStart = stage.stage_started_at || new Date(current).toISOString();
      expectedEnd = activeEnd;
    } else if (item.weight > 0 && futureWeight > 0 && futureBudget > 0) {
      const need = item.weight * Math.max(0, 1 - item.ratio);
      allocation = Math.round(futureBudget * need / futureWeight);
      if (item === future.at(-1)) allocation = Math.max(0, futureBudget - futureAssigned);
      expectedStart = new Date(cursor).toISOString();
      futureAssigned += allocation;
      cursor += allocation;
      expectedEnd = cursor;
    } else if (Number(stage.stage) === 4) {
      allocation = verificationAllocation;
      expectedStart = new Date(Math.min(deadline, cursor)).toISOString();
      expectedEnd = Math.min(deadline, cursor + allocation);
    } else {
      expectedStart = new Date(Math.min(deadline, cursor)).toISOString();
      expectedEnd = null;
    }
    return { ...stage, progress: item.ratio * 100, schedule_status: gate ? 'waiting-for-setup' : item === active ? stage.pause_started_at ? 'paused' : 'active' : 'waiting', expected_start_at: expectedStart, expected_completion_at: allocation && expectedEnd !== null ? new Date(Math.min(deadline, expectedEnd)).toISOString() : null, allocated_remaining_ms: allocation };
  });
  const weightedTotal = work.reduce((sum, item) => sum + item.weight, 0) || 1;
  const progress = work.reduce((sum, item) => sum + item.weight * item.ratio, 0) / weightedTotal * 100;
  const deadlineReached = current >= deadline;
  const setupStatus = submitted ? 'submitted' : triggered ? 'triggered' : current >= scheduled ? 'pending-recovery' : 'pending';
  return {
    timezone: TIME_ZONE, server_now: now, setup_at: setupAt, setup_status: setupStatus,
    setup_triggered_at: setup.displayed_at || null, setup_recovered: Boolean(Number(setup.trigger_recovered || 0)),
    setup_countdown_ms: Math.max(0, scheduled - current), deadline_at: deadlineAt,
    deadline_remaining_ms: Math.max(0, deadline - current), deadline_reached: deadlineReached,
    gate_paused: gate, at_risk: remainingWeight + verificationAllocation > available,
    available_work_window_ms: available, original_remaining_weight_ms: remainingWeight,
    completed_tasks: completedTasks, task_count: tasks.length, progress: Math.min(100, progress),
    current_stage: active?.stage.stage || plans.find(stage => stage.status !== 'completed')?.stage || null,
    stages: plans, revision: Number(setup.schedule_revision || 0),
    expected_completion_at: deadlineReached ? null : deadlineAt,
    status: deadlineReached ? 'deadline-reached' : gate ? triggered ? 'paused-for-setup' : 'waiting-for-setup' : 'scheduled'
  };
}
