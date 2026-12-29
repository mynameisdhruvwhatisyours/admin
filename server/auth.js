import crypto from 'node:crypto';
import { databaseBackend, db } from './db.js';
const password = process.env.SAVO_ADMIN_PASSWORD;
if (typeof password !== 'string' || password.length < 32) throw new Error('SAVO_ADMIN_PASSWORD must be configured with at least 32 characters.');
const salt = crypto.randomBytes(16);
const passwordHash = crypto.scryptSync(password, salt, 64);
const COOKIE = 'savo_admin_session';
const SESSION_MS = 8 * 60 * 60 * 1000;
const WINDOW_MS = 15 * 60 * 1000;
const MAX_FAILURES = 5;
const loginQueues=new Map();
const workerToken = crypto.randomBytes(32).toString('hex');
export const workerHeaders = {
  'x-savo-worker-auth': workerToken
};
const digest = value => crypto.createHash('sha256').update(value).digest('hex');
const stamp = value => new Date(value).toISOString();
function cookieToken(req) {
  const raw = req.headers.cookie || '';
  const pair = raw.split(';').map(value => value.trim()).find(value => value.startsWith(`${COOKIE}=`));
  return pair ? decodeURIComponent(pair.slice(COOKIE.length + 1)) : null;
}
export function sessionCookie(req, token, maxAge = SESSION_MS) {
  const secure = req.secure || req.get('x-forwarded-proto') === 'https';
  return `${COOKIE}=${encodeURIComponent(token)}; Path=/; HttpOnly; SameSite=Strict; Max-Age=${Math.floor(maxAge / 1000)}${secure ? '; Secure' : ''}`;
}
export async function authenticate(req) {
  const token = cookieToken(req);
  if (!token || token.length > 128) return false;
  const session = await db.prepare('SELECT expires_at FROM admin_sessions WHERE token_hash=?').get(digest(token));
  if (!session) return false;
  if (Date.parse(session.expires_at) <= Date.now()) {
    await db.prepare('DELETE FROM admin_sessions WHERE token_hash=?').run(digest(token));
    return false;
  }
  req.adminTokenHash = digest(token);
  return true;
}
export async function sessionActive(tokenHash) {
  if (!tokenHash) return false;
  const session = await db.prepare('SELECT expires_at FROM admin_sessions WHERE token_hash=?').get(tokenHash);
  return Boolean(session && Date.parse(session.expires_at) > Date.now());
}
export async function createSession(req, res) {
  const token = crypto.randomBytes(32).toString('base64url');
  const created = Date.now(),
    expires = created + SESSION_MS;
  await db.prepare('INSERT INTO admin_sessions(token_hash,created_at,expires_at) VALUES(?,?,?)').run(digest(token), stamp(created), stamp(expires));
  res.setHeader('Set-Cookie', sessionCookie(req, token));
  return stamp(expires);
}
export async function removeSession(req, res) {
  const token = cookieToken(req);
  const tokenHash = token ? digest(token) : null;
  if (tokenHash) await db.prepare('DELETE FROM admin_sessions WHERE token_hash=?').run(tokenHash);
  res.setHeader('Set-Cookie', sessionCookie(req, '', 0));
  return tokenHash;
}
export async function checkLogin(req, res) {
  const identity=String(req.socket.remoteAddress||req.ip||'unknown').slice(0,200);
  const attempt=()=>checkLoginForIdentity(req,identity);
  if(databaseBackend==='postgres') {
    const transaction=db.transaction(async()=>{
      await db.prepare('SELECT pg_advisory_xact_lock(hashtext(?))').get(identity);
      return attempt();
    });
    return transaction();
  }
  const previous=loginQueues.get(identity)||Promise.resolve();
  let release;const current=new Promise(resolve=>{release=resolve;});loginQueues.set(identity,current);
  await previous;
  try{return await attempt();}finally{release();if(loginQueues.get(identity)===current)loginQueues.delete(identity);}
}
async function checkLoginForIdentity(req,identity) {
  const time = Date.now();
  let row = await db.prepare('SELECT * FROM admin_login_attempts WHERE identity=?').get(identity);
  if (row?.locked_until && Date.parse(row.locked_until) > time) return {
    ok: false,
    status: 429,
    error: 'Too many failed sign-in attempts. Try again after the temporary lockout.'
  };
  if (row && time - Date.parse(row.window_started_at) >= WINDOW_MS) row = null;
  const supplied = req.body?.password;
  const username = req.body?.username;
  const candidate = typeof supplied === 'string' && supplied.length <= 1024 ? supplied : '';
  const candidateHash = crypto.scryptSync(candidate, salt, 64);
  const passwordOk = crypto.timingSafeEqual(candidateHash, passwordHash);
  const valid = typeof username === 'string' && username === 'admin' && passwordOk;
  if (valid) {
    await db.prepare('DELETE FROM admin_login_attempts WHERE identity=?').run(identity);
    return {
      ok: true
    };
  }
  const attempts = (row?.attempts || 0) + 1;
  const locked = attempts >= MAX_FAILURES ? stamp(time + WINDOW_MS) : null;
  await db.prepare(`INSERT INTO admin_login_attempts(identity,attempts,window_started_at,locked_until,last_attempt_at)
    VALUES(?,?,?,?,?) ON CONFLICT(identity) DO UPDATE SET attempts=excluded.attempts,window_started_at=excluded.window_started_at,locked_until=excluded.locked_until,last_attempt_at=excluded.last_attempt_at`).run(identity, attempts, row?.window_started_at || stamp(time), locked, stamp(time));
  return {
    ok: false,
    status: locked ? 429 : 401,
    error: locked ? 'Too many failed sign-in attempts. Try again after the temporary lockout.' : 'Username or password is incorrect.'
  };
}
export function sessionExpirationMs() {
  return SESSION_MS;
}
