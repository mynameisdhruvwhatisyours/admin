import 'dotenv/config';
import fs from 'node:fs';
import path from 'node:path';
import Database from 'better-sqlite3';
import pg from 'pg';

const backend=String(process.env.DATABASE_BACKEND||'sqlite').toLowerCase();
if(backend==='sqlite'){
  const filename=path.resolve(process.env.DATABASE_PATH||'./data/savo.sqlite');
  if(!fs.existsSync(filename))throw new Error(`SQLite database does not exist yet: ${filename}. Start the application once to initialize it.`);
  const db=new Database(filename,{readonly:true,fileMustExist:true});
  try{
    const integrity=db.pragma('quick_check',{simple:true});
    if(integrity!=='ok')throw new Error(`SQLite quick_check returned ${integrity}.`);
    const counts=Object.fromEntries(['state','stages','tasks','subtasks','setup_state'].map(table=>[table,db.prepare(`SELECT COUNT(*) AS count FROM ${table}`).get().count]));
    console.log(JSON.stringify({backend,integrity,counts},null,2));
  }finally{db.close();}
}else if(backend==='postgres'){
  if(!process.env.DATABASE_URL)throw new Error('DATABASE_URL is not set in this terminal.');
  const {Client}=pg,client=new Client({connectionString:process.env.DATABASE_URL,ssl:process.env.PGSSLMODE==='disable'?false:{rejectUnauthorized:false},connectionTimeoutMillis:10000});
  try{
    await client.connect();await client.query('BEGIN READ ONLY');
    const identity=await client.query('SELECT current_database() AS database_name,current_user AS database_role');
    const tables=await client.query("SELECT table_name FROM information_schema.tables WHERE table_schema='public' AND table_type='BASE TABLE' ORDER BY table_name");
    const counts={};for(const table of tables.rows)counts[table.table_name]=Number((await client.query(`SELECT COUNT(*)::bigint AS count FROM public."${table.table_name}"`)).rows[0].count);
    await client.query('ROLLBACK');
    console.log(JSON.stringify({backend,...identity.rows[0],tables:counts},null,2));
  }catch(error){try{await client.query('ROLLBACK')}catch{}throw error;}finally{await client.end();}
}else throw new Error('DATABASE_BACKEND must be sqlite or postgres.');
