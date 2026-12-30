import pg from 'pg';

if(!process.env.DATABASE_URL) throw new Error('DATABASE_URL is not set in this terminal.');
const {Client}=pg;
const expected={activity:62,admin_login_attempts:0,admin_sessions:9,authorizations:2,completion:0,overrides:2,recoveries:0,recovery_sessions:2,setup_state:1,simulated_errors:7,stages:4,state:1,subtasks:54,tasks:18};
const client=new Client({connectionString:process.env.DATABASE_URL,ssl:process.env.PGSSLMODE==='disable'?false:{rejectUnauthorized:false},connectionTimeoutMillis:10000});
try {
  await client.connect();
  await client.query('BEGIN READ ONLY');
  const schema=await client.query("SELECT table_name FROM information_schema.tables WHERE table_schema='public' AND table_type='BASE TABLE'");
  const names=new Set(schema.rows.map(row=>row.table_name));
  const missing=Object.keys(expected).filter(name=>!names.has(name));
  if(missing.length) throw new Error(`Missing expected public tables: ${missing.join(', ')}`);
  const counts={};
  for(const table of Object.keys(expected)) {
    const result=await client.query(`SELECT COUNT(*)::bigint AS count FROM public."${table}"`);
    counts[table]=Number(result.rows[0].count);
  }
  const problems=[];
  for(const [table,baseline] of Object.entries(expected)) {
    if(table==='admin_sessions')continue; // Expired sessions are intentionally removed by authentication.
    if(['state','stages','subtasks','tasks'].includes(table)&&counts[table]!==baseline)problems.push(`${table} expected ${baseline}, found ${counts[table]}`);
    else if(counts[table]<baseline)problems.push(`${table} is below the imported baseline ${baseline} (found ${counts[table]})`);
  }
  const duplicateTasks=await client.query('SELECT id,COUNT(*) FROM public.tasks GROUP BY id HAVING COUNT(*)>1 LIMIT 1');
  const duplicateSubtasks=await client.query('SELECT id,COUNT(*) FROM public.subtasks GROUP BY id HAVING COUNT(*)>1 LIMIT 1');
  if(duplicateTasks.rowCount||duplicateSubtasks.rowCount)problems.push('duplicate task or subtask primary keys found');
  await client.query('ROLLBACK');
  console.log('Read-only Neon verification counts:');
  for(const [table,count] of Object.entries(counts))console.log(`${table}: ${count} (import baseline ${expected[table]})`);
  if(problems.length)throw new Error(problems.join('; '));
  console.log('PASS: expected SAVO tables and imported baseline records are present. No database writes were performed.');
} catch(error) {
  try { await client.query('ROLLBACK'); } catch {}
  throw error;
} finally { await client.end(); }
