import 'dotenv/config';
import fs from 'node:fs';
import path from 'node:path';
import Database from 'better-sqlite3';

const source=path.resolve(process.env.DATABASE_PATH||'./data/savo.sqlite');
if(!fs.existsSync(source))throw new Error(`SQLite source does not exist: ${source}`);
const stamp=new Date().toISOString().replace(/[:.]/g,'-');
const destination=path.join(path.dirname(source),`savo-backup-${stamp}.sqlite`);
const db=new Database(source,{readonly:true,fileMustExist:true});
try{await db.backup(destination);console.log(`Created ${destination}`);}finally{db.close();}
