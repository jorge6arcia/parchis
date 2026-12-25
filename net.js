/* Partidas a distancia: los móviles comparten la partida con un código de 4 letras.
   Cada jugada publica el estado completo con un número de versión (R.v); gana siempre el más alto,
   (quién lleva cada color va aparte, en R.ov, para que reincorporarse no choque con una jugada),
   así que un móvil que se queda dormido o sin cobertura se pone al día solo al volver.
   Los mensajes pasan por servidores MQTT públicos: solo viajan jugadas, ningún dato personal. */
const BROKERS=window.PARCHIS_BROKERS||['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt'];
const TOPIC='parchis-7k2q/v4/',ABC='ABCDEFGHJKMNPQRSTUVWXYZ23456789';
let R=null;                 // sala: {code,v,ov,host,people:[id],own:[id|'cpu' por color],started,act,S}
let queue=[],wake=null;     // jugadas del otro móvil pendientes de ver
let joining=null;           // {code,ov,colors} petición pendiente al que creó la sala; colors null = solo entrar
const ME=(()=>{const mk=()=>Array.from(crypto.getRandomValues(new Uint8Array(6)),b=>b.toString(16).padStart(2,'0')).join('');
 try{let i=localStorage.getItem('parchis-id');if(!/^[a-f0-9]{12}$/.test(i||''))localStorage.setItem('parchis-id',i=mk());return i}catch{return mk()}})();
const clone=o=>JSON.parse(JSON.stringify(o));
const newCode=()=>{let s='';while(s.length<4){const b=crypto.getRandomValues(new Uint8Array(1))[0];if(b<ABC.length*8)s+=ABC[b%ABC.length]}return s};
const cleanCode=t=>{const c=String(t).toUpperCase().replace(/[^A-Z0-9]/g,'');return c.length===4&&[...c].every(x=>ABC.includes(x))?c:null};

/* Lo que llega por la red no es de fiar: se reconstruye campo a campo o se descarta */
function checkState(s){
 const int=(x,a,b)=>Number.isInteger(x)&&x>=a&&x<=b,n=s?.n;if(n!==4&&n!==6)return null;
 const grid=(g,a,b)=>Array.isArray(g)&&g.length===n&&g.every(r=>Array.isArray(r)&&r.length===4&&r.every(x=>int(x,a,b)));
 const ref=x=>x==null?null:Array.isArray(x)&&int(x[0],0,n-1)&&int(x[1],0,3)?[x[0],x[1]]:null;
 if(!grid(s.pos,-1,17*n+3)||!grid(s.stamp,0,1e6)||!int(s.turn,0,s.duo?1:n-1)||s.duo&&n!==4||!['roll','move','over'].includes(s.phase)||!int(s.die,0,6)||!int(s.steps,0,20)||!int(s.sixes,0,3)||!int(s.clock,0,1e6))return null;
 if(!Array.isArray(s.ctrl)||s.ctrl.length!==n||!Array.isArray(s.fresh)||s.fresh.length!==n)return null;
 const win=Array.isArray(s.win)&&s.win.length<3&&s.win.length&&s.win.every(x=>int(x,0,n-1))?[...s.win]:null;
 if(s.phase==='over'&&!win)return null;
 return{n,duo:!!s.duo,teams:!!s.teams||!!s.duo,ctrl:s.ctrl.map(x=>x==='h'?'h':'c'),pos:s.pos.map(r=>[...r]),stamp:s.stamp.map(r=>[...r]),clock:s.clock,turn:s.turn,phase:s.phase,
  fresh:s.fresh.map(Boolean),out:!!s.out,open:!!s.open,die:s.die,steps:s.steps,bonus:!!s.bonus,sixes:s.sixes,last:ref(s.last),sent:ref(s.sent),win}}
const isId=x=>typeof x==='string'&&/^[a-f0-9]{12}$/.test(x);
function checkRoom(o,code){
 const S=checkState(o?.S),id=isId;
 if(!S||!Number.isInteger(o.v)||o.v<1||o.v>1e7||!Number.isInteger(o.ov)||o.ov<1||o.ov>1e6||!id(o.host)||!Array.isArray(o.own)||o.own.length!==S.n||!o.own.every(x=>x==='cpu'||id(x))||!Array.isArray(o.people)||o.people.length>6||!o.people.every(id))return null;
 const a=o.act,act=a&&Number.isInteger(a.r)&&a.r>=1&&a.r<=6?{r:a.r}:a&&Number.isInteger(a.m)&&a.m>=0&&a.m<8?{m:a.m}:null;
 return{code,v:o.v,ov:o.ov,host:o.host,people:[...o.people],own:[...o.own],started:!!o.started,act,S}}

const Net={list:[],code:null,peers:{},timer:0,lastRepub:0,
 get up(){return this.list.some(c=>c.connected)},
 get peer(){return Object.values(this.peers).some(t=>Date.now()-t<13000)},
 open(code){
  if(this.code===code)return true;this.close();
  if(!window.mqtt)return false;
  this.code=code;const base=TOPIC+code;
  this.list=BROKERS.map(u=>{const c=mqtt.connect(u,{clientId:'p'+ME+Math.random().toString(16).slice(2,8),clean:true,keepalive:25,reconnectPeriod:2500,connectTimeout:9000});
   c.on('connect',()=>c.subscribe(base+'/#',{qos:1},()=>{this.ping();setTimeout(()=>{if(this.code===code&&R?.code===code)this.room(true)},1500)}));
   c.on('message',(t,b)=>{if(this.code!==code||b.length>6000)return;let o;try{o=JSON.parse(b.toString())}catch{return}
    const k=t.slice(base.length+1);if(k==='room')gotRoom(checkRoom(o,code));else if(k==='claim')gotClaim(o);else if(k==='ping')gotPing(o);else if(k==='bye')gotBye(o)});
   c.on('error',()=>{});return c});
  this.timer=setInterval(()=>this.ping(),4000);return true},
 close(){clearInterval(this.timer);this.list.forEach(c=>c.end(true));this.list=[];this.code=null;this.peers={}},
 send(k,o,retain){const s=JSON.stringify(o);this.list.forEach(c=>{if(c.connected||retain)c.publish(TOPIC+this.code+'/'+k,s,{qos:1,retain:!!retain})})},
 room(force){if(!R||!force&&Date.now()-this.lastRepub<1200)return;this.lastRepub=Date.now();const{code,...o}=R;this.send('room',o,true)},
 ping(){if(!this.code)return;this.send('ping',{id:ME,v:R?.code===this.code?R.v:0,ov:R?.code===this.code?R.ov:0});if(joining&&R?.code===this.code)this.send('claim',{id:ME,colors:joining.colors??null,ov:joining.ov});netLine();drawLobby()}};
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&Net.code){Net.list.forEach(c=>{if(!c.connected)c.reconnect()});Net.ping();lockScreen()}});
addEventListener('online',()=>Net.list.forEach(c=>{if(!c.connected)c.reconnect()}));
async function lockScreen(){if(R?.started)try{await navigator.wakeLock?.request('screen')}catch{}}

const mine=()=>{if(!R)return true;const o=R.own[E.player(S)];return o===ME||o==='cpu'&&R.host===ME}; // ¿mueve este móvil?
function push(act,next){R={...R,v:R.v+1,act,S:clone(next)};Net.room(true);save()}
function gotPing(o){if(typeof o?.id!=='string'||o.id===ME||!/^[a-f0-9]{12}$/.test(o.id))return;const nuevo=!Net.peers[o.id];Net.peers[o.id]=Date.now();if(nuevo){Net.ping();drawLobby()}if(R&&(o.v<R.v||o.ov<R.ov))Net.room();netLine()}
function gotRoom(o){
 if(!o)return;
 let seats=true; // ¿ha cambiado quién lleva cada color?
 if(R&&R.code===o.code&&(!R.started||!o.started)){ // en la sala manda el último cambio del que la creó
  if(o.ov<R.ov)return Net.room();if(o.ov===R.ov)return}
 else if(R&&R.code===o.code){
  const older=o.v<R.v||o.ov<R.ov;seats=o.ov>R.ov;
  if(!seats)o={...o,own:R.own,ov:R.ov,started:R.started};
  if(o.v<=R.v){if(older)Net.room();if(!seats)return;o={...o,v:R.v,act:R.act,S:R.S}}}
 const next=!seats&&R.started&&o.act&&o.v===R.v+1&&!$('game').hidden&&S.phase!=='over';
 R=o;
 if(next){queue.push(o);if(wake){const w=wake;wake=null;w()}save();return}
 queue=[];S=clone(o.S);
 joining=!R.started&&!R.people.includes(ME)?{code:R.code,ov:R.ov,colors:null}:null;
 if(R.started&&R.own.includes(ME)){if($('setup').hidden||!$('game').hidden)enter()}else{if($('end').open)$('end').close();lobby();if(joining)Net.ping()}
 save()}
const pairs=own=>R.S.duo?[own[0],own[1],own[0],own[1]]:own;
function change(o,quiet){R={...R,...o,ov:R.ov+1};S=clone(R.S);queue=[];Net.room(true);save();if(!quiet)lobby()}
function seat(own,S,id){ // color de partida para quien entra; luego puede cambiarlo
 const u=unitsOf(S),free=u.filter(x=>own[x[0]]==='cpu'),h=own.indexOf(ME);if(!free.length)return own;
 const pick=S.teams&&!S.duo&&h>=0&&free.find(x=>x[0]===(h+S.n/2)%S.n)||free[0];
 return own.map((x,c)=>pick.includes(c)?id:x)}
function gotClaim(o){ // solo el que creó la sala reparte colores
 if(!R||R.host!==ME||!isId(o?.id)||o.id===ME)return;
 const inside=R.people.includes(o.id);
 if(o.colors===null){if(R.started||inside)return Net.room();if(R.people.length>=R.S.n)return;
  return change({people:[...R.people,o.id],own:seat(R.own,R.S,o.id)})}
 if(!Array.isArray(o.colors)||o.ov!==R.ov)return Net.room();
 const people=inside||R.people.length>5?R.people:[...R.people,o.id];
 if(R.started){const own=pairs(R.own.map((x,c)=>o.colors.includes(c)&&x!=='cpu'&&x!==ME?o.id:x));change({own,people},true);return enter()}
 change({people,own:pairs(R.own.map((x,c)=>o.colors.includes(c)?(x==='cpu'?o.id:x):x===o.id?'cpu':x))})}
function gotBye(o){if(R&&R.host===ME&&!R.started&&o?.id!==ME&&R.people.includes(o?.id)){delete Net.peers[o.id];change({people:R.people.filter(x=>x!==o.id),own:R.own.map(x=>x===o.id?'cpu':x)})}}
function enter(){lines=[];if($('end').open)$('end').close();go();lockScreen();netLine()}
function netLine(){const e=$('net');e.hidden=!R;if(!R)return;
 e.textContent=`Partida ${R.code} · `+(!Net.up?'sin conexión, reintentando…':Net.peer?'el otro móvil está conectado':'esperando al otro móvil…');e.classList.toggle('off',!Net.up||!Net.peer)}

/* ---------- Sala: aquí se elige modo y colores antes de empezar ---------- */
const unitsOf=S=>S.duo?[[1,3],[0,2]]:S.pos.map((_,c)=>[c]);
const unitName=u=>u.map((c,i)=>i?low(c):name(c)).join(' y ');
const link=()=>location.origin+location.pathname+'#'+R.code;
const blank=(mode,teams)=>{const duo=mode==='duo',n=mode==='6'?6:4;return E.make(n,duo||teams,Array(n).fill('h'),duo)};
const share=(S,people)=>people.reduce((own,id)=>seat(own,S,id),Array(S.n).fill('cpu'));
function create(){
 leave();S=blank(cfg.mode,cfg.teams);
 R={code:newCode(),v:1,ov:1,host:ME,people:[ME],own:share(S,[ME]),started:false,act:null,S:clone(S)};
 save();if(!Net.open(R.code)){R=null;S=null;setup();return oops()}history.replaceState(null,'','#'+R.code);lobby()}
function oops(){$('joinMsg').textContent='No se ha podido cargar la conexión. Comprueba internet y recarga la página.'}
function join(code){leave();joining={code,colors:null};if(!Net.open(code)){joining=null;return oops()}
 history.replaceState(null,'','#'+code);lobby();
 const w=joining;setTimeout(()=>{if(joining===w&&!R)$('lobT').textContent=`No encuentro la sala ${code}. Comprueba el código y que el otro móvil tenga el juego abierto. Sigo buscando…`},9000)}
function leave(){
 if(R&&!R.started)Net.list.forEach(c=>{if(c.connected)R.host===ME?c.publish(TOPIC+R.code+'/room','',{retain:true}):c.publish(TOPIC+R.code+'/bye',JSON.stringify({id:ME}))});
 const l=Net.list;Net.list=[];setTimeout(()=>l.forEach(c=>c.end(true)),600);Net.close();
 if(R)S=null;R=null;joining=null;queue=[];wake=null;lobKey='';if(location.hash)history.replaceState(null,'',location.pathname);netLine()}
function resumeRoom(){S=clone(R.S);queue=[];Net.open(R.code);if(R.started&&R.own.includes(ME))enter();else{if(!R.started&&!R.people.includes(ME))joining={code:R.code,ov:R.ov,colors:null};lobby()}}
let lobKey='';
function lobby(){if($('lobby').hidden)show('lobby');lobKey='';drawLobby()}
const who=id=>id===ME?'Tú':id==='cpu'?'Ordenador':'Móvil '+(R.people.indexOf(id)+1||'?');
function drawLobby(){
 if($('lobby').hidden)return;
 if(!R){$('lobH').textContent='Entrando en la sala';for(const i of['lobShare','lobCfg','lobStart'])$(i).hidden=true;if(!lobKey){lobKey='x';$('lobT').textContent=`Buscando la sala ${joining?.code}…`}return}
 const host=R.host===ME,on=id=>id===ME||Date.now()-(Net.peers[id]||0)<13000,seated=id=>R.own.includes(id);
 const others=R.people.filter(id=>id!==ME&&on(id)),ready=others.length>0&&seated(ME)&&others.every(seated);
 const mode=R.S.duo?'duo':String(R.S.n),key=JSON.stringify([R.ov,R.started,others,joining,cfg.board]);if(key===lobKey)return;lobKey=key;
 $('lobC').textContent=R.code;$('lobShare').hidden=R.started;$('lobCfg').hidden=false;
 $('lobW').href='https://wa.me/?text='+encodeURIComponent(`¿Jugamos al parchís? Toca aquí para entrar: ${link()}\n(Código: ${R.code})`);
 $('lobStart').hidden=!host||R.started;$('lobStart').disabled=!ready;
 $('lobMode').hidden=R.started;$('lobTeamBox').hidden=R.started||R.S.duo;
 const btn=(k,v,t,s,cur)=>`<button data-l="${k}" data-v="${v}" aria-pressed="${cur===v}" ${host?'':'disabled'}>${t}<small>${s}</small></button>`;
 $('lobModes').innerHTML=btn('mode','4','4 jugadores','Tablero de cuatro',mode)+btn('mode','6','6 jugadores','Tablero de seis',mode)+btn('mode','duo','1 contra 1','Dos colores cada uno',mode);
 $('lobTeams').innerHTML=btn('teams','true','Por parejas','Con el color de enfrente',String(R.S.teams))+btn('teams','false','Cada uno por su cuenta','Sin aliados',String(R.S.teams));
 if(R.started){$('lobH').textContent='La partida ya ha empezado';$('lobT').textContent='Toca tu color para seguir jugando.'}
 else{$('lobH').textContent='Sala de la partida';
  $('lobT').textContent=!others.length?(host?'Manda el enlace y espera a que entre el otro móvil. Mientras, ve eligiendo.':'Esperando al móvil que creó la sala…'):!ready?(host?'Falta alguien por elegir color.':'Elige tu color.'):host?'Ya estáis todos. Cuando queráis, pulsa Empezar.':'Todo listo. Empieza la partida quien creó la sala, que también elige el modo.'}
 $('lobWho').textContent='En la sala: '+R.people.map(id=>who(id)+(id===R.host&&id!==ME?' (creó la sala)':'')+(on(id)?'':' (sin conexión)')).join(', ');
 $('lobPick').innerHTML=unitsOf(R.S).filter(u=>!R.started||R.own[u[0]]!=='cpu'&&R.own[u[0]]!==R.host).map(u=>{const o=R.own[u[0]],wait=joining?.colors?.includes(u[0])&&o!==ME;
  return`<button class="pickc" data-u="${u}" aria-pressed="${o===ME}" ${!R.started&&!host&&o!=='cpu'&&o!==ME?'disabled':''}>${u.map(c=>dot(color(c))).join('')}<b>${unitName(u)}</b><span>${wait?'…':who(o)}</span></button>`}).join('')}
$('lobby').addEventListener('click',e=>{const b=e.target.closest('button');if(!b||!R)return;const host=R.host===ME,{l,v,u}=b.dataset;
 if(l&&host&&!R.started){const mode=l==='mode'?v:R.S.duo?'duo':String(R.S.n),teams=l==='teams'?v==='true':cfg.teams;cfg.mode=mode;cfg.teams=teams;const n=blank(mode,teams);change({v:R.v+1,act:null,S:n,own:share(n,R.people)})}
 else if(u){const cs=u.split(',').map(Number),o=R.own[cs[0]];
  if(host&&!R.started)change({own:R.own.map((x,c)=>cs.includes(c)?(o==='cpu'?ME:'cpu'):x)}); // también puede quitar a otro
  else{const mine=R.own.flatMap((x,c)=>x===ME?[c]:[]);joining={code:R.code,ov:R.ov,colors:o===ME?mine.filter(c=>!cs.includes(c)):[...mine,...cs]};Net.ping();drawLobby()}}});
$('lobStart').onclick=()=>{if(!R||R.host!==ME||R.started)return;
 const n=E.make(R.S.n,R.S.teams,R.own.map(x=>x==='cpu'?'c':'h'),R.S.duo);change({v:R.v+1,act:null,started:true,S:n},true);enter()};
$('endCfg').onclick=()=>{if(R?.host!==ME)return;const n=E.make(R.S.n,R.S.teams,R.S.ctrl,R.S.duo);S=n;$('end').close();change({v:R.v+1,act:null,started:false,S:n})};
$('create').onclick=create;
$('joinF').onsubmit=e=>{e.preventDefault();const c=cleanCode($('code').value);if(!c){$('joinMsg').textContent='El código tiene 4 letras o números.';return}$('joinMsg').textContent='';if(R?.code===c)resumeRoom();else join(c)};
$('lobX').onclick=()=>{leave();save();show(false)};
$('lobCopy').onclick=async()=>{try{await navigator.clipboard.writeText(link());$('lobCopy').textContent='Copiado'}catch{$('lobCopy').textContent=link()}setTimeout(()=>$('lobCopy').textContent='Copiar enlace',2500)};
addEventListener('hashchange',()=>{const c=cleanCode(location.hash);if(c&&c!==R?.code&&c!==joining?.code)join(c)});
