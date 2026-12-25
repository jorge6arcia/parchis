/* Partidas a distancia: los móviles comparten la partida con un código de 4 letras.
   Cada jugada publica el estado completo con un número de versión (R.v); gana siempre el más alto,
   (quién lleva cada color va aparte, en R.ov, para que reincorporarse no choque con una jugada),
   así que un móvil que se queda dormido o sin cobertura se pone al día solo al volver.
   Los mensajes pasan por servidores MQTT públicos: solo viajan jugadas, ningún dato personal. */
const BROKERS=window.PARCHIS_BROKERS||['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt'];
const TOPIC='parchis-7k2q/v3/',ABC='ABCDEFGHJKMNPQRSTUVWXYZ23456789';
let R=null;                 // sala: {code,v,ov,host,duo,own:[id|'cpu'|null por color],started,act,S}
let queue=[],wake=null;     // jugadas del otro móvil pendientes de ver
let joining=null;           // {code,units} mientras se intenta entrar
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
function checkRoom(o,code){
 const S=checkState(o?.S),id=x=>typeof x==='string'&&/^[a-f0-9]{12}$/.test(x);
 if(!S||!Number.isInteger(o.v)||o.v<1||o.v>1e7||!Number.isInteger(o.ov)||o.ov<1||o.ov>1e6||!id(o.host)||!Array.isArray(o.own)||o.own.length!==S.n||!o.own.every(x=>x===null||x==='cpu'||id(x)))return null;
 const a=o.act,act=a&&Number.isInteger(a.r)&&a.r>=1&&a.r<=6?{r:a.r}:a&&Number.isInteger(a.m)&&a.m>=0&&a.m<8?{m:a.m}:null;
 return{code,v:o.v,ov:o.ov,host:o.host,duo:!!o.duo&&S.n===4,own:[...o.own],started:!!o.started,act,S}}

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
    const k=t.slice(base.length+1);if(k==='room')gotRoom(checkRoom(o,code));else if(k==='claim')gotClaim(o);else if(k==='ping')gotPing(o)});
   c.on('error',()=>{});return c});
  this.timer=setInterval(()=>this.ping(),4000);return true},
 close(){clearInterval(this.timer);this.list.forEach(c=>c.end(true));this.list=[];this.code=null;this.peers={}},
 send(k,o,retain){const s=JSON.stringify(o);this.list.forEach(c=>{if(c.connected||retain)c.publish(TOPIC+this.code+'/'+k,s,{qos:1,retain:!!retain})})},
 room(force){if(!R||!force&&Date.now()-this.lastRepub<1200)return;this.lastRepub=Date.now();const{code,...o}=R;this.send('room',o,true)},
 ping(){if(!this.code)return;this.send('ping',{id:ME,v:R?.code===this.code?R.v:0,ov:R?.code===this.code?R.ov:0});if(joining?.units)this.send('claim',{id:ME,colors:joining.units});netLine()}};
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&Net.code){Net.list.forEach(c=>{if(!c.connected)c.reconnect()});Net.ping();lockScreen()}});
addEventListener('online',()=>Net.list.forEach(c=>{if(!c.connected)c.reconnect()}));
async function lockScreen(){if(R?.started)try{await navigator.wakeLock?.request('screen')}catch{}}

const mine=()=>{if(!R)return true;const o=R.own[E.player(S)];return o===ME||o==='cpu'&&R.host===ME}; // ¿mueve este móvil?
function push(act,next){R={...R,v:R.v+1,act,S:clone(next)};Net.room(true);save()}
function gotPing(o){if(typeof o?.id!=='string'||o.id===ME||!/^[a-f0-9]{12}$/.test(o.id))return;const nuevo=!Net.peers[o.id];Net.peers[o.id]=Date.now();if(nuevo)Net.ping();if(R&&(o.v<R.v||o.ov<R.ov))Net.room();netLine()}
function gotRoom(o){
 if(!o)return;
 let seats=true; // ¿ha cambiado quién lleva cada color?
 if(R&&R.code===o.code){
  const older=o.v<R.v||o.ov<R.ov;seats=o.ov>R.ov;
  if(!seats)o={...o,own:R.own,ov:R.ov,started:R.started};
  if(o.v<=R.v){if(older)Net.room();if(!seats)return;o={...o,v:R.v,act:R.act,S:R.S}}}
 const next=!seats&&R.started&&o.act&&o.v===R.v+1&&!$('game').hidden&&S.phase!=='over';
 R=o;
 if(next){queue.push(o);if(wake){const w=wake;wake=null;w()}save();return}
 queue=[];S=clone(o.S);
 if(R.own.includes(ME))joining=null;
 if(R.started&&R.own.includes(ME)){if($('setup').hidden||!$('game').hidden)enter()}else lobby();
 save()}
function gotClaim(o){ // solo el que creó la partida reparte colores
 if(!R||R.host!==ME||typeof o?.id!=='string'||!/^[a-f0-9]{12}$/.test(o.id)||o.id===ME||!Array.isArray(o.colors))return;
 const cs=o.colors.filter(c=>Number.isInteger(c)&&c>=0&&c<R.S.n&&R.own[c]!==o.id&&(R.own[c]===null||R.started&&R.own[c]!=='cpu'&&R.own[c]!==ME));
 if(!cs.length)return;
 R.own=R.own.map((x,c)=>cs.includes(c)?o.id:x);
 const go=!R.started&&!R.own.includes(null);if(go)R.started=true;
 R={...R,ov:R.ov+1};queue=[];Net.room(true);S=clone(R.S);save();
 if(R.started)enter();else lobby()}
function enter(){lines=[];if($('end').open)$('end').close();go();lockScreen();netLine()}
function netLine(){const e=$('net');e.hidden=!R;if(!R)return;
 e.textContent=`Partida ${R.code} · `+(!Net.up?'sin conexión, reintentando…':Net.peer?'el otro móvil está conectado':'esperando al otro móvil…');e.classList.toggle('off',!Net.up||!Net.peer)}

/* ---------- Crear y unirse ---------- */
const unitsOf=()=>R.duo?[[1,3],[0,2]]:R.own.map((_,c)=>[c]);
const unitName=u=>u.map((c,i)=>i?low(c):name(c)).join(' y ');
const link=()=>location.origin+location.pathname+'#'+R.code;
function create(){
 const duo=cfg.mode==='duo',arr=duo?cfg.duo:cfg['p'+cfg.mode],n=cfg.mode==='6'?6:4;
 if(!arr.includes('r')){const h=Math.max(0,arr.indexOf('h'));arr[(h+(duo?1:cfg.teams?n/2:1))%arr.length]='r'}
 if(!arr.includes('h')&&!arr.includes('c'))arr[0]='h';
 const seats=duo?[arr[1],arr[0],arr[1],arr[0]]:[...arr];
 leave();S=E.make(n,duo||cfg.teams,seats.map(x=>x==='c'?'c':'h'),duo);
 R={code:newCode(),v:1,ov:1,host:ME,duo,own:seats.map(x=>x==='h'?ME:x==='c'?'cpu':null),started:false,act:null,S:clone(S)};
 save();if(!Net.open(R.code)){R=null;S=null;setup();return oops()}lobby()}
function oops(){$('joinMsg').textContent='No se ha podido cargar la conexión. Comprueba internet y recarga la página.'}
function join(code){leave();joining={code};if(!Net.open(code)){joining=null;return oops()}
 history.replaceState(null,'','#'+code);lobby();
 const w=joining;setTimeout(()=>{if(joining===w&&!R)$('lobT').textContent=`No encuentro la partida ${code}. Comprueba el código y que el otro móvil tenga el juego abierto. Sigo buscando…`},9000)}
function leave(){if(R&&R.host===ME&&!R.started)Net.list.forEach(c=>c.connected&&c.publish(TOPIC+R.code+'/room','',{retain:true}));
 const l=Net.list;Net.list=[];setTimeout(()=>l.forEach(c=>c.end(true)),600);Net.close();
 if(R)S=null;R=null;joining=null;queue=[];wake=null;if(location.hash)history.replaceState(null,'',location.pathname);netLine()}
function resumeRoom(){S=clone(R.S);queue=[];Net.open(R.code);if(R.started&&R.own.includes(ME))enter();else{if(!R.own.includes(ME))joining={code:R.code};lobby()}}
function lobby(){
 show('lobby');const host=R?.host===ME;$('lobHost').hidden=!host;$('lobPick').replaceChildren();
 if(!R){$('lobH').textContent='Entrando en la partida';$('lobT').textContent=`Buscando la partida ${joining.code}…`;return}
 if(host){$('lobH').textContent='Partida creada';$('lobC').textContent=R.code;
  $('lobT').textContent='Manda el enlace. Cuando el otro móvil entre, la partida empieza sola.';
  $('lobW').href='https://wa.me/?text='+encodeURIComponent(`¿Jugamos al parchís? Toca aquí para entrar: ${link()}\n(Código: ${R.code})`)}
 else if(R.own.includes(ME)){$('lobH').textContent='Ya estás dentro';$('lobT').textContent='Esperando a que entren los demás…'}
 else if(joining?.units){$('lobH').textContent='Entrando en la partida';$('lobT').textContent='Un momento…'}
 else{
  const free=unitsOf().filter(u=>u.every(c=>R.started?R.own[c]!=='cpu'&&R.own[c]!==R.host:R.own[c]===null));
  if(!free.length){$('lobH').textContent='Partida completa';$('lobT').textContent='No quedan colores libres en esta partida.';return}
  if(free.length===1&&!R.started){claim(free[0]);return}
  $('lobH').textContent='Elige tu color';$('lobT').textContent=R.started?'La partida ya ha empezado. ¿Con qué color sigues?':'';
  $('lobPick').replaceChildren(...free.map(u=>{const b=document.createElement('button');b.className='pickc';b.innerHTML=u.map(c=>dot(color(c))).join('');b.append(' '+unitName(u));b.onclick=()=>claim(u);return b}));return}
 $('lobPick').replaceChildren(...unitsOf().map(u=>{const d=document.createElement('div'),o=R.own[u[0]];d.className='seat';d.innerHTML=`<b>${u.map(c=>dot(color(c))).join('')}</b>`;d.firstChild.append(' '+unitName(u));
  d.append(o===ME?'Tú':o==='cpu'?'Ordenador':o?'Dentro':'Esperando…');return d}))}
function claim(u){joining={...(joining||{code:R.code}),units:u};Net.ping();lobby()}
$('create').onclick=create;
$('joinF').onsubmit=e=>{e.preventDefault();const c=cleanCode($('code').value);if(!c){$('joinMsg').textContent='El código tiene 4 letras o números.';return}$('joinMsg').textContent='';if(R?.code===c)resumeRoom();else join(c)};
$('lobX').onclick=()=>{leave();save();show(false)};
$('lobCopy').onclick=async()=>{try{await navigator.clipboard.writeText(link());$('lobCopy').textContent='Copiado'}catch{$('lobCopy').textContent=link()}setTimeout(()=>$('lobCopy').textContent='Copiar enlace',2500)};
addEventListener('hashchange',()=>{const c=cleanCode(location.hash);if(c&&c!==R?.code&&c!==joining?.code)join(c)});
