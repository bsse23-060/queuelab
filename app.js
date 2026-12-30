"use strict";
const demoData=window.QUEUE_REPLAY, $=id=>document.getElementById(id);
let data=demoData, origin=0,lastTime=Math.max(1,...data.map(e=>e.at)),totalJobs=[...new Set(data.map(e=>e.job_id))],loadEpoch=0;
let pos=data.length, selected=3, timer=null;
const esc=v=>String(v??"—").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const stateNames={ready:"Ready",running:"Running",succeeded:"Succeeded",dead:"Dead letter"};
const relative=t=>t-origin;
const explanations={
 enqueued:"A new job enters the ready state. Its scheduled availability may be in the future.",
 deduplicated:"The matching idempotency key returns the existing job instead of creating duplicate work.",
 claimed:"The transaction assigns a worker, increments the attempt epoch and sets a lease deadline.",
 succeeded:"A live claim committed its result and released its ownership.",
 retry:"Failure returns the job to ready with exponential backoff, provided another attempt is allowed.",
 renewed:"The current attempt extended its deadline; the attempt epoch did not change.",
 lease_expired:"No completion arrived before the deadline. The next claim transaction reaped the old lease; another attempt can run only after backoff.",
 dead:"The attempt budget is exhausted, so this job is retained in dead-letter state and no longer claimable."
};
function visibleEvents(){return data.slice(0,pos).filter(e=>!$("filter").checked||e.job_id===selected)}

function safeReplay(text){
 if(typeof text!=='string'||text.length>2_000_000)throw Error('Choose a JSON event log up to 2 MB.');
 let parsed;try{parsed=JSON.parse(text)}catch{throw Error('Invalid JSON event log.')}
 if(!Array.isArray(parsed)||parsed.length<1||parsed.length>2000)throw Error('Expected 1–2,000 events from the queue events command.');
 const integer=v=>Number.isSafeInteger(v)&&v>=0;
 const textField=(v,max)=>typeof v==='string'&&v.length<=max;
 const optionalText=(v,max)=>v===null||textField(v,max);
 const seen=new Map();let seq=-1,at=-1;
 for(const e of parsed){
  if(!e||!integer(e.seq)||e.seq<=seq||!integer(e.at)||e.at<at||!integer(e.job_id)||e.job_id<1||!Object.hasOwn(explanations,e.kind)||!textField(e.note,8192))throw Error('Invalid or out-of-order audit event.');
  const j=e.snapshot;
  if(!j||j.id!==e.job_id||!textField(j.key,128)||!textField(j.kind,32)||!Object.hasOwn(stateNames,j.state)||!integer(j.attempts)||!integer(j.max_attempts)||j.max_attempts<1||j.max_attempts>10||j.attempts>j.max_attempts||!integer(j.available)||!(j.lease_until===null||integer(j.lease_until))||!optionalText(j.owner,128)||!optionalText(j.error,4096)||!textField(j.payload,4096)||!optionalText(j.result,65536))throw Error('Invalid job snapshot.');
  try{JSON.parse(j.payload);if(j.result!==null)JSON.parse(j.result)}catch{throw Error('Invalid JSON in snapshot payload/result.')}
  const prior=seen.get(e.job_id);
  if(!prior&&e.kind!=='enqueued')throw Error('Each job must start with its enqueue event; import the complete audit log.');
  if(prior&&e.kind==='enqueued')throw Error('Duplicate enqueue snapshot.');
  const matches=changes=>Object.keys(prior).every(key=>Object.hasOwn(j,key)&&j[key]===(Object.hasOwn(changes,key)?changes[key]:prior[key]));
  const active=prior?.state==='running', live=active&&prior.lease_until>e.at;
  const validOwner=typeof j.owner==='string'&&!!j.owner.trim();
  const withinLease=integer(j.lease_until)&&j.lease_until>e.at&&j.lease_until-e.at<=3600;
  const backoff=prior?Math.min(60,2**(prior.attempts-1)):0;
  const failure=typeof j.error==='string'&&!!j.error.trim();
  let valid=false;
  switch(e.kind){
   case 'enqueued':
    valid=j.key.trim()!==''&&['digest','flaky','reject'].includes(j.kind)&&j.state==='ready'&&j.attempts===0&&j.available>=e.at&&j.owner===null&&j.lease_until===null&&j.result===null&&j.error===null;break;
   case 'deduplicated': valid=matches({});break;
   case 'claimed':
    valid=prior.state==='ready'&&prior.available<=e.at&&prior.attempts<prior.max_attempts&&validOwner&&withinLease&&matches({state:'running',attempts:prior.attempts+1,owner:j.owner,lease_until:j.lease_until});break;
   case 'renewed':
    valid=live&&withinLease&&j.lease_until>prior.lease_until&&matches({lease_until:j.lease_until});break;
   case 'succeeded':
    valid=live&&j.result!==null&&matches({state:'succeeded',result:j.result,error:null,owner:null,lease_until:null});break;
   case 'retry':
   case 'lease_expired':
    valid=(e.kind==='retry'?live:active&&prior.lease_until<=e.at&&j.error==='Lease expired')&&prior.attempts<prior.max_attempts&&failure&&matches({state:'ready',available:e.at+backoff,error:j.error,owner:null,lease_until:null});break;
   case 'dead':
    valid=active&&prior.attempts===prior.max_attempts&&failure&&matches({state:'dead',available:e.at,error:j.error,owner:null,lease_until:null});break;
  }
  if(!valid)throw Error('Invalid queue state transition at event '+e.seq+'.');
  seen.set(e.job_id,j);if(seen.size>100)throw Error('At most 100 jobs supported in the browser.');
  seq=e.seq;at=e.at;
 }
 return parsed;
}
function useReplay(next,label){
 stop();data=next;origin=data[0].at;lastTime=Math.max(1,data.at(-1).at-origin);
 totalJobs=[...new Set(data.map(e=>e.job_id))];pos=data.length;selected=totalJobs[0];
 $("cursor").max=data.length;$("trace-source").textContent=label+' / '+data.length+' events';
 $("trace-description").textContent=label==='SQLite WAL'?'Deterministic synthetic workload':'User-loaded audit log · data stays local';
 $("filter").checked=false;for(const b of document.querySelectorAll('[data-case]'))b.disabled=!data.some(e=>e.kind===b.dataset.case);
 render();
}
$("load-replay").onchange=async()=>{
 const file=$("load-replay").files[0];if(!file)return;
 $("load-replay").value='';const epoch=++loadEpoch;
 try{if(file.size>2_000_000)throw Error('Choose a JSON event log up to 2 MB.');const next=safeReplay(await file.text());if(epoch!==loadEpoch)return;useReplay(next,'Local audit JSON');$("import-status").textContent='Audit loaded. '+next.length+' events. Export keeps original timestamps.'}
 catch(e){if(epoch===loadEpoch)$("import-status").textContent='Import rejected: '+e.message+' Previous replay retained.';}
};
$("load-demo").onclick=()=>{loadEpoch++;useReplay(demoData,'SQLite WAL');selected=3;render();$("import-status").textContent='Built-in demo restored.'};
function render(){
 const visible=data.slice(0,pos), current=visible.at(-1), now=current?relative(current.at):0, jobs=new Map(visible.map(e=>[e.job_id,e.snapshot]));
 $("case-note").textContent=current?'#'+current.seq+' / JOB #'+current.job_id+' / '+current.kind+' - '+(explanations[current.kind]||current.note):'No transactions yet. Move forward to see jobs enter the queue.';
 $("export-scope").textContent=visibleEvents().length+' visible event'+(visibleEvents().length===1?'':'s')+($("filter").checked?' for selected job #'+selected:' across all jobs')+'. Export uses this same filter and frame.';
 $("cursor").value=pos;$("counter").textContent=pos+"/"+data.length+" · t+"+now+"s";
 $("metrics").innerHTML=[["Elapsed",now+"s",""],...Object.entries(stateNames).map(([key,label])=>[label,[...jobs.values()].filter(j=>j.state===key).length,key])].map(([label,val,cls])=>'<div class="metric"><span>'+label+'</span><strong class="'+cls+'">'+val+'</strong></div>').join("");
 $("timeline").innerHTML=totalJobs.map(id=>{
  const events=visible.filter(e=>e.job_id===id), first=data.find(e=>e.job_id===id).snapshot;
  const segments=events.map((e,i)=>{
   const start=relative(e.at)/lastTime*100, end=(events[i+1]?relative(events[i+1].at):now)/lastTime*100, width=Math.max(0,end-start);
   return '<span class="segment '+e.snapshot.state+'" title="'+esc(e.kind+" at "+relative(e.at)+"s")+'" style="left:'+Math.min(start,99.4)+'%;width:'+Math.min(width,100-start)+'%"></span>';
  }).join("");
  return '<div class="lane"><button data-select="'+id+'" aria-pressed="'+(id===selected)+'" class="'+(id===selected?"selected":"")+'">'+esc(first.key)+'</button><div class="track">'+segments+'<span class="pin" style="left:'+Math.min(now/lastTime*100,99.7)+'%"></span></div></div>';
 }).join("")+'<div class="ticks">'+Array.from({length:Math.min(7,lastTime+1)},(_,i)=>Math.round(i*lastTime/(Math.min(7,lastTime+1)-1))).map(t=>'<span>'+t+'s</span>').join("")+'</div>';
 const j=jobs.get(selected);$("job-id").textContent="JOB #"+selected;
 $("inspector").innerHTML=j?'<dl>'+[["Key",j.key],["State",stateNames[j.state]],["Operation",j.kind],["Attempt",j.attempts+" / "+j.max_attempts],["Owner",j.owner],["Lease until",j.lease_until===null?null:"t+"+relative(j.lease_until)+"s"],["Available at","t+"+relative(j.available)+"s"],["Last error",j.error]].map(([k,v])=>'<dt>'+esc(k)+'</dt><dd>'+esc(v)+'</dd>').join("")+'</dl><section class="evidence" aria-label="Stored audit evidence"><h3>Payload · stored JSON</h3><pre id="payload-json"></pre><h3>Result · stored JSON</h3><pre id="result-json"></pre></section>':'<p>Not yet enqueued at this frame.</p>';
 // The SQLite snapshot already contains serialized JSON. Parsing and stringifying
 // it again would silently round integer IDs or turn very large numbers into null.
 if(j){
  $("payload-json").textContent=j.payload;
  $("result-json").textContent=j.result===null?"No result committed.":j.result;
 }
 $("events").innerHTML=visibleEvents().reverse().map(e=>'<tr data-job="'+e.job_id+'" class="'+(e.seq===current?.seq?"current":"")+'"><td><button class="event-jump" data-seq="'+e.seq+'" aria-label="Jump to event '+e.seq+'">'+e.seq+'</button></td><td>+'+relative(e.at)+'s</td><td>#'+e.job_id+'</td><td class="'+e.snapshot.state+'">'+esc(e.kind)+'</td><td>'+esc(e.note)+'</td></tr>').join("")||'<tr><td colspan="5">No events in this view.</td></tr>';
}
function stop(){clearInterval(timer);timer=null;$("play").textContent="▶ Play"}
function move(n){pos=Math.max(0,Math.min(data.length,n));render();if(pos===data.length)stop()}
function play(){if(timer){stop();return}if(pos===data.length)move(0);$("play").textContent="Ⅱ Pause";timer=setInterval(()=>move(pos+1),Number($("speed").value))}
$("play").onclick=play;$("reset").onclick=()=>{stop();move(0)};$("next").onclick=()=>{stop();move(pos+1)};$("back").onclick=()=>{stop();move(pos-1)};$("cursor").max=data.length;$("cursor").oninput=e=>{stop();move(Number(e.target.value))};$("speed").onchange=()=>{if(timer){stop();play()}};
document.querySelectorAll('[data-case]').forEach(button=>button.addEventListener('click',()=>{
 const i=data.findIndex(e=>e.kind===button.dataset.case);if(i<0)return;stop();selected=data[i].job_id;move(i+1);
}));
$("filter").onchange=render;$("timeline").onclick=e=>{const b=e.target.closest("[data-select]");if(b){selected=Number(b.dataset.select);render();$("timeline").querySelector("[data-select='"+selected+"']").focus()}};$("events").onclick=e=>{const row=e.target.closest("[data-job]");if(row){selected=Number(row.dataset.job);const jump=e.target.closest("[data-seq]");if(jump){stop();const idx=data.findIndex(event=>event.seq===Number(jump.dataset.seq));if(idx>=0){move(idx+1);$("events").querySelector("[data-seq='"+jump.dataset.seq+"']")?.focus()}}else render()}};
$("export").onclick=()=>{const blob=new Blob([JSON.stringify(visibleEvents(),null,2)],{type:"application/json"}),url=URL.createObjectURL(blob),a=document.createElement("a");a.href=url;a.download="queuelab-audit.json";a.click();setTimeout(()=>URL.revokeObjectURL(url),1000)};
render();
