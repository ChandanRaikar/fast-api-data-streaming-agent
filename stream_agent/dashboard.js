
const $=id=>document.getElementById(id);
const counts=["processed","normal","anomaly","warming_up","insights"];
const labels=["Processed","Normal","Anomalies","Warming up","Insights"];
let items=[], seen=new Set(), controller=null, generation=0, cursor=null, timer=null, header={};
function el(tag,text,cls){const n=document.createElement(tag); n.textContent=text??""; if(cls)n.className=cls; return n}
function status(text,live=false){$("status").textContent=text;$("dot").className=live?"dot live":"dot"}
function renderStats(data={}){$("metrics").replaceChildren(...counts.map((k,i)=>{let n=el("div","","metric");n.append(el("div",labels[i],"muted"),el("strong",(data[k]??0).toLocaleString(),k==="anomaly"?"anomaly":""));return n}))}
function render(){
 const decisions=items.filter(x=>x.type==="decision");
 $("events").replaceChildren(...decisions.slice(0,25).map(x=>{const d=x.data,e=d.event,tr=el("tr");[new Date(e.timestamp).toLocaleTimeString(),e.source,e.metric,Number(e.value).toFixed(2),d.status.replace("_"," "),d.z_score==null?"—":d.z_score.toFixed(2)].forEach((v,i)=>tr.append(el("td",v,i===4?d.status:"")));return tr}));
 const insights=items.filter(x=>x.type==="insight").slice(0,4);
 $("insights").replaceChildren(...(insights.length?insights.map(x=>{const d=x.data,n=el("div","","insight");n.append(el("strong",d.source+" / "+d.metric,d.severity==="critical"?"anomaly":"warming_up"),el("p",d.summary),el("p",d.recommendation),el("small",d.method.replace("_"," "),"muted"));return n}):[el("p","Waiting for anomalies.")]));
 const first=decisions[0]?.data.event, data=first?decisions.filter(x=>x.data.event.source===first.source&&x.data.event.metric===first.metric).slice(0,60).reverse():[];
 $("chart-label").textContent=first?first.source+" / "+first.metric:"Waiting for readings";
 draw(data);
}
function draw(data){const c=$("chart"),r=c.getBoundingClientRect(),dpr=devicePixelRatio||1;c.width=Math.round(r.width*dpr);c.height=Math.round(r.height*dpr);const a=c.getContext("2d");a.scale(dpr,dpr);const w=r.width,h=r.height,left=54,top=16,right=12,bottom=20;if(!data.length||w<100)return;const vals=data.map(x=>x.data.event.value),lo=Math.min(...vals),hi=Math.max(...vals),span=Math.max(hi-lo,1);const y=v=>h-bottom-(v-lo)/span*(h-top-bottom),x=i=>left+i/Math.max(data.length-1,1)*(w-left-right);a.font="11px system-ui";for(let i=0;i<=4;i++){const v=lo+span*i/4,p=y(v);a.strokeStyle="#233244";a.beginPath();a.moveTo(left,p);a.lineTo(w-right,p);a.stroke();a.fillStyle="#95a8bc";a.fillText(v.toFixed(1),2,p+4)}a.beginPath();a.strokeStyle="#78b8ff";a.lineWidth=2;vals.forEach((v,i)=>i?a.lineTo(x(i),y(v)):a.moveTo(x(i),y(v)));a.stroke();data.forEach((v,i)=>{a.fillStyle=v.data.status==="anomaly"?"#ff7d87":"#78b8ff";a.beginPath();a.arc(x(i),y(vals[i]),v.data.status==="anomaly"?5:2.5,0,Math.PI*2);a.fill()})}
function accept(id,body){cursor=id;if(seen.has(id))return;seen.add(id);items.unshift({id,...body});if(items.length>200){const old=items.pop();seen.delete(old.id)}render()}
async function json(path,signal){const res=await fetch(path,{headers:header,signal});if(!res.ok)throw Error("HTTP "+res.status);return res.json()}
async function refresh(sig){renderStats(await json("/api/stats",sig))}
async function connect(){
 const my=++generation;controller?.abort();clearInterval(timer);controller=new AbortController();const sig=controller.signal;cursor=null;header=$("key").value?{"X-API-Key":$("key").value}:{};$("error").textContent="";status("Connecting");
 try{items=await json("/api/activity?limit=200",sig);if(my!==generation)return;seen=new Set(items.map(x=>x.id));cursor=items[0]?.id??"0-0";render();await refresh(sig);timer=setInterval(()=>refresh(sig).catch(()=>{}),2000);
 while(!sig.aborted&&my===generation){
   try{const res=await fetch("/api/stream?cursor="+encodeURIComponent(cursor),{headers:header,signal:sig});if(!res.ok)throw Error("HTTP "+res.status);status("Live",true);$("error").textContent="";const reader=res.body.getReader(),dec=new TextDecoder();let buffer="";
   while(true){const {value,done}=await reader.read();if(done)break;buffer+=dec.decode(value,{stream:true});let pos;while((pos=buffer.indexOf("\n\n"))>=0){const block=buffer.slice(0,pos);buffer=buffer.slice(pos+2);const id=block.match(/^id: (.+)$/m),data=block.match(/^data: (.+)$/m);if(id&&data)accept(id[1],JSON.parse(data[1]))}}}
   catch(e){if(sig.aborted)return;$("error").textContent=e.message}
   if(!sig.aborted){status("Reconnecting");await new Promise(r=>setTimeout(r,1500))}
 }
 }catch(e){if(!sig.aborted){status("Offline");$("error").textContent=e.message}}
}
$("connect").onclick=connect;window.addEventListener("resize",render);renderStats();render();connect();
