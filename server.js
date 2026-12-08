'use strict';
/* Фонк-петух: сервер таблицы лидеров для Telegram Mini App.
   Без зависимостей. Нужен Node.js 22.5+ (встроенный node:sqlite).
   Локально (SQLite, Node 22.5+):  BOT_TOKEN=123:ABC ALLOWED_ORIGIN=https://твой-домен node server.js
   Бесплатный хостинг (Render + Neon):  добавь DATABASE_URL=postgres://... и сервер сам перейдёт на Postgres. */
const http=require('node:http'),crypto=require('node:crypto'),fs=require('node:fs'),path=require('node:path');
const ECON=JSON.parse(fs.readFileSync(path.join(__dirname,'economy.json'),'utf8'));
const BOT_TOKEN=process.env.BOT_TOKEN||'';
if(!BOT_TOKEN){console.error('Укажи BOT_TOKEN (токен бота из @BotFather)');process.exit(1)}
const DATABASE_URL=process.env.DATABASE_URL||'';
const PORT=+process.env.PORT||8787,ORIGIN=process.env.ALLOWED_ORIGIN||'',DB_FILE=process.env.DB_FILE||path.join(__dirname,'petukh.db');
const MAX_AUTH_AGE=+process.env.MAX_AUTH_AGE||86400,PEPPER=process.env.PEPPER||BOT_TOKEN,TRUST_PROXY=process.env.TRUST_PROXY==='1';
const FIRST_MAX_TOT=+process.env.FIRST_MAX_TOT||5e15,MIN_SYNC_MS=+process.env.MIN_SYNC_MS||15000,TAPS_PER_SEC=14,TAPS_MAX=+process.env.TAPS_MAX||28;   // TAPS_MAX: потолок тапов/сек (несколько пальцев), TAPS_PER_SEC: расчётная скорость для оценки дохода

/* ---------- БД: два адаптера с одинаковым интерфейсом ---------- */
const BOARDS={total:'rating',level:'level',semki:'tot',taps:'taps',arena_level:'arlv',arena_wins:'wins',jump:'jump',egg:'egg',ludo:'ludo_games'};
const COLS=['uid','pid','uname','name','look','tot','level','taps','arlv','wins','jump','egg','skins','gear','rating','ludo_games','ludo_wins','ludo_net'];
/* колонки, добавленные позже: старые базы дополняются ALTER TABLE (ошибку «уже есть» игнорируем) */
const NEW_COLS=[['ludo_games','INTEGER DEFAULT 0'],['ludo_wins','INTEGER DEFAULT 0'],['ludo_net','REAL DEFAULT 0']];
const TABLE=(big,real)=>`CREATE TABLE IF NOT EXISTS users(uid TEXT PRIMARY KEY,pid TEXT UNIQUE NOT NULL,uname TEXT DEFAULT '',name TEXT DEFAULT '',anon INTEGER DEFAULT 0,banned INTEGER DEFAULT 0,look TEXT DEFAULT '{}',
tot ${real} DEFAULT 0,level INTEGER DEFAULT 1,taps ${big} DEFAULT 0,arlv INTEGER DEFAULT 1,wins INTEGER DEFAULT 0,jump INTEGER DEFAULT 0,egg INTEGER DEFAULT 0,skins INTEGER DEFAULT 0,gear INTEGER DEFAULT 0,rating INTEGER DEFAULT 0,created ${big},sync_ms ${big} DEFAULT 0)`;
const INDEXES=['rating','tot','level','taps','arlv','wins','jump','egg'].map(c=>`CREATE INDEX IF NOT EXISTS i_${c} ON users(${c} DESC)`);
function makeSqlite(file){const {DatabaseSync}=require('node:sqlite');const db=new DatabaseSync(file);db.exec(TABLE('INTEGER','REAL'));INDEXES.forEach(q=>db.exec(q));for(const [c,d] of NEW_COLS){try{db.exec(`ALTER TABLE users ADD COLUMN ${c} ${d}`)}catch(e){}}
 const get=db.prepare('SELECT * FROM users WHERE uid=?'),up=db.prepare(`INSERT INTO users(${COLS.join(',')},created,sync_ms) VALUES(${COLS.map(c=>'@'+c).join(',')},@now,@now)
  ON CONFLICT(uid) DO UPDATE SET ${COLS.slice(2).map(c=>c+'=@'+c).join(',')},sync_ms=@now`),top={},rk={};
 for(const [b,c] of Object.entries(BOARDS)){top[b]=db.prepare(`SELECT pid,uname,name,anon,look,ludo_games,ludo_wins,ludo_net,${c} AS v FROM users WHERE banned=0 AND ${c}>0 ORDER BY ${c} DESC,sync_ms ASC LIMIT ?`);rk[b]=db.prepare(`SELECT 1+COUNT(*) AS r FROM users WHERE banned=0 AND ${c}>?`)}
 const cnt=db.prepare('SELECT COUNT(*) c FROM users WHERE banned=0'),anon=db.prepare('UPDATE users SET anon=? WHERE uid=?');
 return{kind:'sqlite',init:async()=>{},getUser:async uid=>get.get(uid)||null,upsert:async o=>{up.run(o)},top:async(b,l)=>top[b].all(l),rankOf:async(b,v)=>rk[b].get(v).r,count:async()=>cnt.get().c,setAnon:async(uid,v)=>{anon.run(v,uid)}}}
function makePg(pool){const q=(s,a)=>pool.query(s,a).then(r=>r.rows);
 return{kind:'postgres',init:async()=>{await q(TABLE('BIGINT','DOUBLE PRECISION'));for(const [c,d] of NEW_COLS)await q(`ALTER TABLE users ADD COLUMN IF NOT EXISTS ${c} ${d}`);for(const s of INDEXES){try{await q(s)}catch(e){console.warn('index skipped:',e.message)}}},
  getUser:async uid=>(await q('SELECT * FROM users WHERE uid=$1',[uid]))[0]||null,
  upsert:async o=>{await q(`INSERT INTO users(${COLS.join(',')},created,sync_ms) VALUES(${COLS.map((_,i)=>'$'+(i+1)).join(',')},$${COLS.length+1},$${COLS.length+1})
   ON CONFLICT(uid) DO UPDATE SET ${COLS.slice(2).map(c=>c+'=EXCLUDED.'+c).join(',')},sync_ms=EXCLUDED.sync_ms`,[...COLS.map(c=>o[c]),o.now])},
  top:async(b,l)=>q(`SELECT pid,uname,name,anon,look,ludo_games,ludo_wins,ludo_net,${BOARDS[b]} AS v FROM users WHERE banned=0 AND ${BOARDS[b]}>0 ORDER BY ${BOARDS[b]} DESC,sync_ms ASC LIMIT $1`,[l]),
  rankOf:async(b,v)=>+(await q(`SELECT 1+COUNT(*) AS r FROM users WHERE banned=0 AND ${BOARDS[b]}>$1`,[v]))[0].r,
  count:async()=>+(await q('SELECT COUNT(*) AS c FROM users WHERE banned=0'))[0].c,
  setAnon:async(uid,v)=>{await q('UPDATE users SET anon=$1 WHERE uid=$2',[v,uid])}}}
let DB;
if(DATABASE_URL){const pg=require('pg');pg.types.setTypeParser(20,v=>parseInt(v,10));DB=makePg(new pg.Pool({connectionString:DATABASE_URL,max:4,idleTimeoutMillis:30000,connectionTimeoutMillis:20000}))}
else DB=makeSqlite(DB_FILE);
const useDb=a=>{DB=a;ready=DB.init()};
let ready=DB.init();
console.log('БД:',DB.kind);

/* ---------- Подпись Telegram (initData) ---------- */
function verifyInitData(raw){
 if(typeof raw!=='string'||raw.length<20||raw.length>4096)return null;
 const p=new URLSearchParams(raw),hash=p.get('hash');if(!hash||!/^[0-9a-f]{64}$/.test(hash))return null;p.delete('hash');
 const dcs=[...p.entries()].sort(([a],[b])=>a<b?-1:a>b?1:0).map(([k,v])=>k+'='+v).join('\n');
 const secret=crypto.createHmac('sha256','WebAppData').update(BOT_TOKEN).digest();
 const calc=crypto.createHmac('sha256',secret).update(dcs).digest(),given=Buffer.from(hash,'hex');
 if(given.length!==calc.length||!crypto.timingSafeEqual(given,calc))return null;
 const ad=+p.get('auth_date');if(!Number.isFinite(ad)||Math.abs(Date.now()/1000-ad)>MAX_AUTH_AGE)return null;
 let u;try{u=JSON.parse(p.get('user')||'')}catch{return null}
 if(!u||!Number.isSafeInteger(u.id)||u.id<=0||u.is_bot)return null;
 return u}
const clean=(x,n=32)=>String(x==null?'':x).replace(/[\u0000-\u001f\u007f<>\u200e\u200f\u202a-\u202e\u2066-\u2069]/g,'').trim().slice(0,n);
const pidOf=uid=>crypto.createHash('sha256').update(PEPPER+':'+uid).digest('hex').slice(0,12);

/* ---------- Проверка правдоподобия прогресса ---------- */
const ITEM_BY=new Map(ECON.items.map(i=>[i.id,i])),SKIN_BY=new Map(ECON.skins.map(s=>[s.id,s])),GEAR_BY=new Map(ECON.gear.map(g=>[g.id,g]));
/* старая (мягкая) формула опыта оставлена нарочно: это верхняя граница для проверки уровня. Новая клиентская формула тяжелее, честные игроки под эту границу всегда проходят, а прокачанные ранее не отклоняются */
const needXp=l=>Math.floor(100+Math.pow(l,1.55)*35),cumXp=L=>{let s=0;for(let l=1;l<L;l++)s+=needXp(l);return s};
const MIN_EV=4;   // минимальный номер сезона клиента: старые версии игры не принимаются, чтобы не залить в базу данные прошлого сезона
const stageOf=l=>{let r=0;[1,5,12,22,35,50].forEach((m,k)=>{if(l>=m)r=k});return r};
class Bad extends Error{}const bad=m=>{throw new Bad(m)};
const num=(x,min,max,n)=>{if(typeof x!=='number'||!Number.isFinite(x)||x<min||x>max)bad(n);return x};
const int=(x,min,max,n)=>Math.floor(num(x,min,max,n));
function incomeBound(items,eggs,arlv,achN){ // верхняя оценка семечек/сек при активной игре
 let cb=1,a=0,cm=1,am=1;for(const it of ECON.items){const l=items[it.id]||0;if(it.t==='c')cb+=it.v*l;else if(it.t==='a')a+=it.v*l;else if(it.t==='cm')cm+=it.v*l;else am+=it.v*l}
 const M=am+eggs*.5+Math.min(1,(arlv-1)*.02)+achN*.02+2;   // +скин(≤1)+одежда(≤1)
 const tap=cb*cm*M*3,auto=a*M*3;                           // бусты и комбо x3
 return (auto+tap*TAPS_PER_SEC*3*1.6)*1.5}                 // комбо x3, криты, награды арены
function rating(u){return Math.round(250*Math.log10(1+u.tot)+40*u.level+80*u.arlv+5*Math.min(u.wins,500)+3*Math.sqrt(u.jump)+4*Math.sqrt(u.egg)+15*u.skins+8*u.gear)}
function validate(sn,prev,now){
 if(!sn||typeof sn!=='object'||sn.v!==1)bad('format');
 if(!(Number.isInteger(sn.ev)&&sn.ev>=MIN_EV))bad('old season');
 const tot=num(sn.tot,0,1e22,'tot'),level=int(sn.level,1,300,'level'),taps=int(sn.taps,0,3e9,'taps'),arlv=int(sn.arLv,1,10000,'arLv'),wins=int(sn.wins,0,1e6,'wins'),
  jump=Math.min(5000,int(sn.jump,0,1e9,'jump')),egg=Math.min(800,int(sn.egg,0,1e9,'egg')),plays=int(sn.plays,0,1e6,'plays'),eggs=int(sn.eggs,0,1e5,'eggs'),achN=int(sn.ach,0,200,'ach');
 if(!sn.items||typeof sn.items!=='object'||Array.isArray(sn.items))bad('items');
 let spent=0;const items={};
 for(const [id,lv] of Object.entries(sn.items)){const it=ITEM_BY.get(id);if(!it)bad('item id');const l=int(lv,0,400,'item lvl');items[id]=l;if(l>0)spent+=it.b*(Math.pow(it.m,l)-1)/(it.m-1)}
 const ld=sn.ludo&&typeof sn.ludo==='object'?sn.ludo:{};const lgames=int(ld.games??0,0,1e8,'ludo games'),lwins=int(ld.wins??0,0,lgames,'ludo wins'),lnet=num(ld.net??0,-1e22,1e22,'ludo net');
 if(!Array.isArray(sn.skins)||sn.skins.length>60||!Array.isArray(sn.gear)||sn.gear.length>80||!Array.isArray(sn.worn)||sn.worn.length>12)bad('cosmetics');
 const skins=[...new Set(sn.skins)],gear=[...new Set(sn.gear)];
 for(const id of skins){const k=SKIN_BY.get(id);if(!k)bad('skin id');spent+=k.c}
 for(const id of gear){const g=GEAR_BY.get(id);if(!g)bad('gear id');spent+=g.c}
 if(typeof sn.skin!=='string'||!skins.includes(sn.skin))bad('skin');
 const worn=[],slots=new Set();for(const id of sn.worn){if(!gear.includes(id))bad('worn');const g=GEAR_BY.get(id);if(slots.has(g.slot))bad('slot');slots.add(g.slot);worn.push(id)}
 if(spent>tot*1.001+1000)bad('spent>earned');
 const dt=prev&&prev.sync_ms?Math.max(1,(now-prev.sync_ms)/1000):0;
 const maxTot=dt?prev.tot+incomeBound(items,eggs,arlv,achN)*Math.max(300,Math.min(dt,7*86400))+1e3:FIRST_MAX_TOT;   // минимум 2 минуты дохода: награды за уровень, серии, лудо
 if(tot>maxTot)bad('tot growth');
 if(cumXp(level)>taps+wins*(15+2*arlv)+plays*305+300)bad('level');
 if(arlv-1>wins)bad('arena');
 const lprev=prev&&prev.ludo_games||0;if(dt&&lgames-lprev>dt*2+30)bad('ludo rate');else if(!dt&&lgames>1e6)bad('ludo first');
 if(dt){if(taps-prev.taps>dt*TAPS_MAX+60)bad('taps rate');if(wins-prev.wins>dt/5+3)bad('wins rate')}else if(taps>3e6)bad('taps first');
 const mx=(a,b)=>Math.max(a,b||0);
 const u={ludo_games:mx(lgames,prev&&prev.ludo_games),ludo_wins:mx(lwins,prev&&prev.ludo_wins),ludo_net:lnet,tot:mx(tot,prev&&prev.tot),level:mx(level,prev&&prev.level),taps:mx(taps,prev&&prev.taps),arlv:mx(arlv,prev&&prev.arlv),wins:mx(wins,prev&&prev.wins),jump:mx(jump,prev&&prev.jump),egg:mx(egg,prev&&prev.egg),skins:skins.length,gear:gear.length};
 u.rating=rating(u);u.look=JSON.stringify({skin:sn.skin,stage:stageOf(u.level),worn});return u}

/* ---------- HTTP ---------- */
const hits=new Map();
function limited(key,max,win){const n=Date.now(),h=hits.get(key);if(!h||n-h.t>win){hits.set(key,{t:n,c:1});return false}return ++h.c>max}
setInterval(()=>{const n=Date.now();for(const [k,h] of hits)if(n-h.t>120000)hits.delete(k)},60000).unref();
function send(res,code,obj){res.writeHead(code,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store','X-Content-Type-Options':'nosniff',...cors(res.req)});res.end(JSON.stringify(obj))}
function cors(req){const o=req.headers.origin;const h={'Vary':'Origin'};if(o&&ORIGIN&&o===ORIGIN){h['Access-Control-Allow-Origin']=o;h['Access-Control-Allow-Headers']='Authorization, Content-Type';h['Access-Control-Allow-Methods']='GET, POST, OPTIONS';h['Access-Control-Max-Age']='600'}return h}
function readBody(req,max=8192){return new Promise((ok,no)=>{let n=0;const c=[];req.on('data',d=>{n+=d.length;if(n>max){no(new Bad('big'));req.destroy()}else c.push(d)});req.on('end',()=>ok(Buffer.concat(c).toString('utf8')));req.on('error',no)})}
function auth(req){const h=req.headers.authorization||'';return h.startsWith('tma ')?verifyInitData(h.slice(4)):null}
const server=http.createServer(async(req,res)=>{res.req=req;
 try{
  const ip=(TRUST_PROXY&&(req.headers['x-forwarded-for']||'').split(',')[0].trim())||req.socket.remoteAddress||'?';
  if(limited('ip:'+ip,120,60000))return send(res,429,{error:'rate'});
  if(req.method==='OPTIONS'){res.writeHead(204,cors(req));return res.end()}
  const url=new URL(req.url,'http://x');
  if(url.pathname==='/health')return send(res,200,{ok:true});
  const tg=auth(req);if(!tg)return send(res,401,{error:'auth'});
  const uid=String(tg.id),pid=pidOf(uid),prev=await DB.getUser(uid);
  if(prev&&prev.banned)return send(res,403,{error:'banned'});
  if(req.method==='POST'&&url.pathname==='/api/sync'){
   if(limited('u:'+uid,30,60000)||(prev&&Date.now()-prev.sync_ms<MIN_SYNC_MS))return send(res,429,{error:'slow'});
   let sn;try{sn=JSON.parse(await readBody(req))}catch{return send(res,400,{error:'json'})}
   let u;try{u=validate(sn,prev,Date.now())}catch(e){if(e instanceof Bad){console.warn('reject',pid,e.message);return send(res,422,{error:'rejected'})}throw e}
   await DB.upsert({uid,pid,uname:/^[A-Za-z0-9_]{5,32}$/.test(tg.username||'')?tg.username:'',name:clean(tg.first_name)||'Игрок',now:Date.now(),...u});
   return send(res,200,{ok:true,rating:u.rating})}
  if(req.method==='POST'&&url.pathname==='/api/profile'){
   if(limited('p:'+uid,10,60000))return send(res,429,{error:'rate'});
   let b;try{b=JSON.parse(await readBody(req,512))}catch{return send(res,400,{error:'json'})}
   if(!prev)return send(res,404,{error:'sync first'});
   await DB.setAnon(uid,b&&b.anon===true?1:0);return send(res,200,{ok:true})}
  if(req.method==='GET'&&url.pathname==='/api/top'){
   if(limited('t:'+uid,40,60000))return send(res,429,{error:'rate'});
   const board=url.searchParams.get('board');if(!Object.hasOwn(BOARDS,board))return send(res,400,{error:'board'});
   const lim=Math.min(100,Math.max(1,parseInt(url.searchParams.get('limit'),10)||50));
   const rows=(await DB.top(board,lim)).map((r,i)=>({rank:i+1,pid:r.pid,name:r.anon?'Игрок #'+r.pid.slice(0,4):(r.name||'Игрок'),uname:r.anon?'':(r.uname||''),look:safeJson(r.look),value:Number(r.v),ludo:{games:Number(r.ludo_games)||0,wins:Number(r.ludo_wins)||0,net:Number(r.ludo_net)||0}}));
   let me=null;if(prev){const v=Number(prev[BOARDS[board]]);me={pid,anon:!!prev.anon,value:v,rank:v>0?await DB.rankOf(board,v):null}}
   return send(res,200,{board,rows,me,total:await DB.count()})}
  return send(res,404,{error:'not found'});
 }catch(e){console.error('err',e&&e.message);if(!res.headersSent)send(res,500,{error:'server'})}});
function safeJson(s){try{const o=JSON.parse(s);return{skin:String(o.skin||'def'),stage:o.stage|0,worn:Array.isArray(o.worn)?o.worn.map(String):[]}}catch{return{skin:'def',stage:0,worn:[]}}}
if(require.main===module)ready.then(()=>server.listen(PORT,'0.0.0.0',()=>console.log('leaderboard on :'+PORT))).catch(e=>{console.error('БД недоступна:',e.message);process.exit(1)});
module.exports={server,verifyInitData,validate,rating,incomeBound,makePg,useDb,ready:()=>ready};
