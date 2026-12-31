import React from 'react';

export function stageAllocationLabel(stage, data, formatDuration) {
  if (stage.status === 'completed' || stage.schedule_status === 'completed') return 'Completed';
  if (stage.status === 'failed' || (data.state?.status === 'blocked' && Number(data.state.current_stage) === Number(stage.stage))) return 'Blocked';
  if (data.schedule?.gate_paused) return data.setup?.displayed_at ? 'Paused for setup' : 'Waiting for setup';
  const allocated = Number(stage.allocated_remaining_ms || 0);
  if (allocated > 0 && allocated < 60_000) return 'Under 1 minute';
  if (allocated > 0) return formatDuration(allocated);
  if (data.state?.paused || data.state?.status === 'paused' || stage.schedule_status === 'paused') return 'Paused';
  return 'Waiting';
}

export function StageSchedule({ stage, data, formatDate, formatDuration, pct }) {
  const h = React.createElement;
  const allocation = stageAllocationLabel(stage, data, formatDuration);
  const duration = stage.status === 'completed' ? 'Completed' : stage.status === 'failed' ? 'Blocked' : allocation;
  return h(React.Fragment, null,
    h('div', { className: 'stage-progress' },
      h('div', null, h('span', null, pct(stage.progress)), h('span', null, duration)),
      h('div', { className: 'stage-track' }, h('i', { style: { width: `${stage.progress}%` } }))
    ),
    h('div', { className: 'stage-timing' },
      h('span', null, 'Expected start ', h('b', null, formatDate(stage.expected_start_at))),
      h('span', null, 'Expected completion ', h('b', null, formatDate(stage.expected_completion_at))),
      h('span', null, 'Allocated remaining ', h('b', null, allocation)),
      h('span', null, 'Recorded start ', h('b', null, formatDate(stage.stage_started_at)))
    )
  );
}
