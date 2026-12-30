import 'dotenv/config';
import test from 'node:test';
import assert from 'node:assert/strict';
import pg from 'pg';

const url=process.env.DATABASE_URL;
test('Neon public SAVO schema retains imported tables and baseline records (read only)',{skip:!url},async()=>{
  const {Client}=pg,client=new Client({connectionString:url,ssl:process.env.PGSSLMODE==='disable'?false:{rejectUnauthorized:false},connectionTimeoutMillis:10000});
  await client.connect();
  try {
    await client.query('BEGIN READ ONLY');
    const tables=['activity','admin_login_attempts','admin_sessions','authorizations','completion','overrides','recoveries','recovery_sessions','setup_state','simulated_errors','stages','state','subtasks','tasks'];
    const listed=await client.query("SELECT table_name FROM information_schema.tables WHERE table_schema='public' AND table_type='BASE TABLE'");
    const found=new Set(listed.rows.map(row=>row.table_name));
    assert.deepEqual(tables.filter(name=>!found.has(name)),[],'all imported public tables exist');
    const baseline={activity:62,admin_login_attempts:0,admin_sessions:9,authorizations:2,completion:0,overrides:2,recoveries:0,recovery_sessions:2,setup_state:1,simulated_errors:7,stages:4,state:1,subtasks:54,tasks:18};
    for(const [table,min] of Object.entries(baseline)){
      const result=await client.query(`SELECT COUNT(*)::bigint AS count FROM public."${table}"`);
      const count=Number(result.rows[0].count);
      if(table==='admin_sessions')continue; // Expired sessions may be cleaned as part of normal auth.
      if(['state','stages','subtasks','tasks'].includes(table))assert.equal(count,min,`${table} initialization rows are not duplicated`);
      else assert.ok(count>=min,`${table} retains at least its imported records`);
    }
    const state=await client.query('SELECT id,status FROM public.state WHERE id=1');
    assert.equal(state.rowCount,1,'the permanent SAVO state row exists exactly once');
    await client.query('ROLLBACK');
  } finally { await client.end(); }
});
