const http=require('node:http');
const fs=require('node:fs');
const path=require('node:path');
const os=require('node:os');
const crypto=require('node:crypto');
const rooms=new Map();
const port=Number(process.env.PORT)||8080;
const game=fs.readFileSync(path.join(__dirname,'blackout-ward.html'));
function json(res,status,value){
 res.writeHead(status,{'Content-Type':'application/json','Cache-Control':'no-store'});
 res.end(JSON.stringify(value));
}
function send(client,data){
 if(client&&client.stream&&!client.stream.destroyed)
  client.stream.write('data: '+JSON.stringify(data)+'\n\n');
}
function broadcast(room,data,except){
 for(const client of Object.values(room.clients))if(client!==except)send(client,data);
}
function token(){return crypto.randomBytes(18).toString('hex')}
function code(){
 const alphabet='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
 let value='';for(let i=0;i<6;i++)value+=alphabet[crypto.randomInt(alphabet.length)];
 return rooms.has(value)?code():value;
}
function ready(room){
 if(room.clients.host?.stream&&room.clients.guest?.stream){
  send(room.clients.host,{type:'ready'});
  send(room.clients.guest,{type:'ready'});
 }
}
async function body(req){
 let chunks=[],length=0;
 for await(const chunk of req){
  length+=chunk.length;if(length>300000)throw Error('Message too large');
  chunks.push(chunk);
 }
 return JSON.parse(Buffer.concat(chunks).toString()||'{}');
}
function identify(room,id){
 if(!room)return null;
 return Object.values(room.clients).find(c=>c.id===id)||null;
}
function removeClient(room,client){
 if(!room||!client)return;
 if(client.stream){client.stream.end();client.stream=null}
 if(client.timer)clearTimeout(client.timer);
 delete room.clients[client.role];
 broadcast(room,{type:'peer-left'});
 if(client.role==='host'||!room.clients.host){
  for(const other of Object.values(room.clients))if(other.stream)other.stream.end();
  rooms.delete(room.code);
 }
}
const server=http.createServer(async(req,res)=>{
 try{
  const url=new URL(req.url,'http://localhost');
  if(req.method==='GET'&&(url.pathname==='/'||url.pathname==='/blackout-ward.html')){
   res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});res.end(game);return;
  }
  if(req.method==='GET'&&url.pathname==='/api/events'){
   let room=rooms.get(url.searchParams.get('room')),client=identify(room,url.searchParams.get('id'));
   if(!client){json(res,404,{error:'Room not found'});return}
   if(client.timer){clearTimeout(client.timer);client.timer=null}
   if(client.stream)client.stream.end();
   res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache','Connection':'keep-alive'});
   res.write(': connected\n\n');client.stream=res;ready(room);
   const heartbeat=setInterval(()=>{if(!res.destroyed)res.write(': keepalive\n\n')},15000);
   res.on('close',()=>{
    clearInterval(heartbeat);
    if(client.stream!==res)return;
    client.stream=null;
    client.timer=setTimeout(()=>{if(!client.stream)removeClient(room,client)},12000);
   });
   return;
  }
  if(req.method!=='POST'||!url.pathname.startsWith('/api/')){json(res,404,{error:'Not found'});return}
  let data=await body(req);
  if(url.pathname==='/api/create'){
   let roomCode=code(),id=token();
   rooms.set(roomCode,{code:roomCode,created:Date.now(),clients:{host:{id,role:'host',stream:null}}});
   json(res,200,{room:roomCode,id,role:'host'});return;
  }
  let room=rooms.get(String(data.room||'').toUpperCase());
  if(url.pathname==='/api/join'){
   if(!room||room.clients.guest){json(res,400,{error:'Room unavailable'});return}
   let id=token();room.clients.guest={id,role:'guest',stream:null};
   json(res,200,{room:room.code,id,role:'guest'});return;
  }
  let client=identify(room,data.id);
  if(!client){json(res,404,{error:'Room not found'});return}
  if(url.pathname==='/api/leave'){
   removeClient(room,client);json(res,200,{ok:true});return;
  }
  if(url.pathname==='/api/message'){
   let other=room.clients[client.role==='host'?'guest':'host'];
   if(!other?.stream){json(res,409,{error:'Peer disconnected'});return}
   send(other,{type:'message',data:data.message});
   json(res,200,{ok:true});return;
  }
  json(res,404,{error:'Not found'});
 }catch{if(!res.headersSent)json(res,400,{error:'Could not process request'});else res.end()}
});
setInterval(()=>{
 for(const room of rooms.values()){
  if(Date.now()-room.created>6*60*60*1000)removeClient(room,room.clients.host);
 }
},60000).unref();
server.listen(port,'0.0.0.0',()=>{
 console.log('Blackout Ward is running.');
 console.log('Open http://localhost:'+port);
 for(const list of Object.values(os.networkInterfaces()))for(const addr of list||[])
  if(addr.family==='IPv4'&&!addr.internal)console.log('Local network: http://'+addr.address+':'+port);
});
