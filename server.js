const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');
const PORT = process.env.PORT || 3000;
const server = http.createServer((req,res)=>{
  const pathname = new URL(req.url, 'http://localhost').pathname;
  const file = pathname === '/' ? 'index.html' : path.basename(pathname);
  const full = path.join(__dirname, file);
  if (!fs.existsSync(full) || !fs.statSync(full).isFile()) { res.writeHead(404); return res.end('Not found'); }
  const ext = path.extname(full);
  res.writeHead(200, {'Content-Type': ext === '.html' ? 'text/html; charset=utf-8' : 'application/octet-stream','Cache-Control':'no-store'});
  fs.createReadStream(full).pipe(res);
});
const wss = new WebSocket.Server({server});
let waiting = null;
let online = 0;
const matches = new Map();
function send(ws,obj){ if(ws && ws.readyState===WebSocket.OPEN) ws.send(JSON.stringify(obj)); }
function stats(){ const n=[...wss.clients].filter(c=>c.readyState===WebSocket.OPEN).length; for(const c of wss.clients)send(c,{type:'stats',online:n}); }
function pair(a,b){ const id=Date.now()+'-'+Math.random().toString(36).slice(2); const match={id,a,b}; matches.set(id,match); a.match=match;a.role=0;b.match=match;b.role=1;send(a,{type:'paired',role:0});send(b,{type:'paired',role:1}); }
function partner(ws){const m=ws.match;if(!m)return null;return ws===m.a?m.b:m.a;}
function leave(ws,notify=true){const m=ws.match;if(m){const other=partner(ws);if(notify)send(other,{type:'opponent-left'});if(other)other.match=null;matches.delete(m.id);ws.match=null;}if(waiting===ws)waiting=null;}
wss.on('connection',ws=>{
  stats();
  ws.on('message',raw=>{let msg;try{msg=JSON.parse(raw.toString())}catch{return;}
    if(msg.type==='hello'){stats();return;}
    if(msg.type==='queue'){
      if(ws.match)return;
      if(waiting && waiting!==ws && waiting.readyState===WebSocket.OPEN){const other=waiting;waiting=null;pair(other,ws);}
      else{waiting=ws;send(ws,{type:'queued'});}
      return;
    }
    if(msg.type==='cancel'){if(waiting===ws)waiting=null;send(ws,{type:'cancelled'});return;}
    const other=partner(ws);if(!other)return;
    if(ws.role===0 && ['start','state','finish'].includes(msg.type))send(other,msg);
    else if(ws.role===1 && ['input','fire','restart'].includes(msg.type))send(other,msg);
  });
  ws.on('close',()=>{leave(ws,true);stats();});
  ws.on('error',()=>{leave(ws,true);});
});
server.listen(PORT,()=>console.log('RIVER DUEL matchmaking server listening on '+PORT));
