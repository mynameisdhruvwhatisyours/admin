const hopByHopHeaders=new Set(['connection','keep-alive','proxy-authenticate','proxy-authorization','te','trailer','transfer-encoding','upgrade','content-length']);

export const config={maxDuration:300,api:{bodyParser:false}};
const jsonError=(res,status,error)=>{res.statusCode=status;res.setHeader('Content-Type','application/json; charset=utf-8');res.setHeader('Cache-Control','no-store');res.end(JSON.stringify({error}));};

export default async function handler(req,res) {
  const backend=process.env.SAVO_BACKEND_URL;
  if(!backend) return jsonError(res,503,'Backend proxy is not configured. Set SAVO_BACKEND_URL to the public origin of the always-on SAVO backend in Vercel.');
  let backendUrl;
  try { backendUrl=new URL(backend); }
  catch { return jsonError(res,503,'SAVO_BACKEND_URL must be a valid backend origin.'); }
  if(!['http:','https:'].includes(backendUrl.protocol)||backendUrl.username||backendUrl.password) return jsonError(res,503,'SAVO_BACKEND_URL must use HTTP or HTTPS and must not contain credentials.');

  const incoming=new URL(req.url,'http://vercel.local');
  const backendPath=incoming.pathname==='/api/events'?'/events':incoming.pathname;
  if(!backendPath.startsWith('/api/')&&backendPath!=='/events') return jsonError(res,404,'Backend route not found.');
  backendUrl.pathname=`${backendUrl.pathname.replace(/\/$/,'')}${backendPath}`;
  backendUrl.search=incoming.search;

  const headers=new Headers();
  for(const name of ['accept','content-type','cookie','last-event-id','x-forwarded-proto']) {
    const value=req.headers[name];
    if(typeof value==='string') headers.set(name,value);
  }
  const controller=new AbortController();
  res.on('close',()=>{if(!res.writableEnded)controller.abort()});
  try {
    let body;
    if(!['GET','HEAD'].includes(req.method||'GET')) {
      const chunks=[];
      for await(const chunk of req) chunks.push(Buffer.isBuffer(chunk)?chunk:Buffer.from(chunk));
      body=Buffer.concat(chunks);
    }
    const upstream=await fetch(backendUrl,{method:req.method||'GET',headers,body,signal:controller.signal,redirect:'manual'});
    res.statusCode=upstream.status;
    for(const [name,value] of upstream.headers) if(!hopByHopHeaders.has(name.toLowerCase())) res.setHeader(name,value);
    if(!upstream.body||req.method==='HEAD') return res.end();
    if(upstream.headers.get('content-type')?.includes('text/event-stream')) res.flushHeaders();
    for await(const chunk of upstream.body) {
      if(!res.write(Buffer.from(chunk))) await new Promise(resolve=>res.once('drain',resolve));
    }
    res.end();
  } catch(error) {
    if(res.writableEnded||res.destroyed) return;
    if(controller.signal.aborted) return res.end();
    res.statusCode=502;
    res.setHeader('Content-Type','application/json; charset=utf-8');
    res.setHeader('Cache-Control','no-store');
    res.end(JSON.stringify({error:'The SAVO backend could not be reached.'}));
  }
}
