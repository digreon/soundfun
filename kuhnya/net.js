/* Общая кухня без аккаунтов: телефоны обмениваются состоянием через два открытых MQTT-сервера.
   Каждый шлёт своё полное состояние, поэтому дубли и потери не страшны. */
(()=>{
const KEY='b3a2dd93b04d946e21919c84',BR=window.__BROKERS||['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt'];
const id='k'+Math.random().toString(36).slice(2,10).padEnd(8,'0'),T='nyk/'+KEY+'/',mine={},ps={},hs=[],cs=[];
const mk=(k,p)=>({peer:k,by:null,isMe:k===id,sameTab:k===id,kind:'viewer',guest:false,presence:p});ps[id]=mk(id,{});
let live=false,last=0,want=false;const up=()=>cl.some(c=>c.connected);
const fire=(joined,updated,left)=>{const ch={peers:Object.values(ps),joined,updated,left};hs.forEach(h=>h(ch))};
const conn=()=>{const v=up();if(v!==live){live=v;cs.forEach(f=>f(v))}};
let q=0;const send=()=>{if(!('n'in mine))return;last=Date.now();want=false;const m=JSON.stringify({q:++q,p:mine});cl.forEach(c=>c.connected&&c.publish(T+id,m,{qos:0}))};
const drop=k=>{const p=ps[k];if(p&&k!==id){delete ps[k];fire([],[],[p])}};
const cl=BR.map(u=>{const c=mqtt.connect(u,{clientId:'nyk_'+id+Math.random().toString(36).slice(2,6),keepalive:25,reconnectPeriod:2500,connectTimeout:9000,clean:true});
 c.on('connect',()=>{c.subscribe(T+'+',{qos:0},()=>{conn();send()})});c.on('close',conn);c.on('error',()=>{});
 c.on('message',(t,b)=>{const k=t.slice(T.length);if(k===id||!/^k[a-z0-9]{8}$/.test(k)||b.length>9000)return;let d;try{d=JSON.parse(b.toString())}catch{return}
  if(d.bye)return drop(k);const old=ps[k];if(!old&&Object.keys(ps).length>24)return;if(old&&d.q<old.q&&old.q-d.q<1e6)return;const s=JSON.stringify(d.p||{});if(old&&old.s===s){old.at=Date.now();old.q=d.q;return}
  const p=mk(k,d.p||{});p.s=s;p.q=d.q;p.at=Date.now();ps[k]=p;fire(old?[]:[p],old?[p]:[],[]);if(!old)want=true});return c});
setInterval(()=>{const n=Date.now();if(want||n-last>3000)send();for(const k in ps)if(k!==id&&n-ps[k].at>10000)drop(k)},250);
addEventListener('pagehide',()=>cl.forEach(c=>c.connected&&c.publish(T+id,'{"bye":1}')));
const room={presence:async p=>{Object.assign(mine,p);ps[id]=mk(id,{...mine});send()},onPeers:h=>{hs.push(h);setTimeout(()=>fire(Object.values(ps),[],[]),0)},onConnection:h=>{cs.push(h);setTimeout(()=>h(up()),0)}};
window.claude={use:async n=>n==='room'?room:null};
})();
