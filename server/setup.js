export const setupScheduledAt = '2026-12-31T04:30:00.000Z';
export const setupDeadline = '2027-01-01T04:30:00.000Z';
export const setupAreas = [
  ['identity','SAVO identity','Confirm the name, purpose, and identity SAVO should present.'],
  ['environment','Environment','Choose the target environment and its operational boundaries.'],
  ['deployment','Deployment name and region','Set the deployment name and hosting region.'],
  ['timezone','Timezone','Asia/Kolkata (IANA timezone)'],
  ['runtime','Model runtime','Confirm the model runtime and required capabilities.'],
  ['response_style','Response style','Set the default voice, tone, and response behavior.'],
  ['answer_detail','Answer detail','Choose the expected answer depth and formatting.'],
  ['uncertainty','Uncertainty handling','Require clear uncertainty and source limitations.'],
  ['tools','Tools and external actions','Choose which tools and external actions are allowed.'],
  ['availability','Availability','Set availability expectations and service hours.'],
  ['maintenance','Maintenance','Define maintenance windows and communication expectations.'],
  ['readiness','Readiness','Define readiness checks required before use.'],
  ['security','Security and authentication','Confirm authentication, access, and security requirements.'],
  ['verification','Verification','Set required tests and acceptance checks.'],
  ['logging','Logging','Choose operational events and retention expectations.'],
  ['configuration','Configuration handling','Confirm how configuration and secrets are managed.'],
  ['admin_contact','Admin contact','Enter the verified administrator contact or escalation route.'],
  ['escalation','Escalation','Define escalation conditions and response expectations.']
].map(([id,label,suggestion])=>({id,label,suggestion}));

export function validateAnswers(value) {
  if(!value||typeof value!=='object'||Array.isArray(value))return 'Answers must be an object.';
  for(const area of setupAreas)if(typeof value[area.id]!=='string'||!value[area.id].trim()||value[area.id].length>2000)return `Provide an editable answer for ${area.label} (up to 2,000 characters).`;
  return null;
}

export function allocateStageDurations(stages,nowMs,deadlineMs) {
  const remaining=stages.filter(stage=>stage.status!=='completed');
  const weight=remaining.reduce((sum,stage)=>sum+Math.max(0,Number(stage.duration_ms)||0),0);
  const budget=Math.max(0,deadlineMs-nowMs);
  if(!weight||!budget)return [];
  let assigned=0;
  return remaining.map((stage,index)=>{
    const value=index===remaining.length-1?budget-assigned:Math.floor(budget*Math.max(0,Number(stage.duration_ms)||0)/weight);
    assigned+=value;
    return {stage:stage.stage,allocation_ms:value};
  });
}
