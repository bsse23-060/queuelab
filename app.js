"use strict";
const data=window.QUEUE_REPLAY, $=id=>document.getElementById(id);
let pos=data.length, selected=3, timer=null;
const esc=v=>String(v??"—").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const stateNames={ready:"Ready",running:"Running",succeeded:"Succeeded",dead:"Dead letter"};
const lastTime=Math.max(...data.map(e=>e.at));
const totalJobs=[...new Set(data.map(e=>e.job_id))];
function render(){
 const visible=data.slice(0,pos), now=visible.at(-1)?.at??0, jobs=new Map(visible.map(e=>[e.job_id,e.snapshot]));
 $("cursor").value=pos;$("counter").textContent=pos+"/"+data.length+" · t+"+now+"s";
 $("metrics").innerHTML=[["Elapsed",now+"s",""],...Object.entries(stateNames).map(([key,label])=>[label,[...jobs.values()].filter(j=>j.state===key).length,key])].map(([label,val,cls])=>'<div class="metric"><span>'+label+'</span><strong class="'+cls+'">'+val+'</strong></div>').join("");
 $("timeline").innerHTML=totalJobs.map(id=>{
  const events=visible.filter(e=>e.job_id===id), first=data.find(e=>e.job_id===id).snapshot;
  const segments=events.map((e,i)=>{
   const start=e.at/lastTime*100, end=(events[i+1]?.at??now)/lastTime*100, width=Math.max(0,end-start);
   return '<span class="segment '+e.snapshot.state+'" title="'+esc(e.kind+" at "+e.at+"s")+'" style="left:'+Math.min(start,99.4)+'%;width:'+Math.min(width,100-start)+'%"></span>';
  }).join("");
  return '<div class="lane"><button data-select="'+id+'" class="'+(id===selected?"selected":"")+'">'+esc(first.key)+'</button><div class="track">'+segments+'<span class="pin" style="left:'+Math.min(now/lastTime*100,99.7)+'%"></span></div></div>';
 }).join("")+'<div class="ticks">'+Array.from({length:lastTime+1},(_,i)=>'<span>'+i+'s</span>').join("")+'</div>';
 const j=jobs.get(selected);$("job-id").textContent="JOB #"+selected;
 $("inspector").innerHTML=j?'<dl>'+[["Key",j.key],["State",stateNames[j.state]],["Operation",j.kind],["Attempt",j.attempts+" / "+j.max_attempts],["Owner",j.owner],["Lease until",j.lease_until],["Available at",j.available+"s"],["Last error",j.error]].map(([k,v])=>'<dt>'+esc(k)+'</dt><dd>'+esc(v)+'</dd>').join("")+'</dl><pre>'+esc(JSON.stringify({payload:JSON.parse(j.payload),result:j.result?JSON.parse(j.result):null},null,2))+'</pre>':'<p>Not yet enqueued at this frame.</p>';
 $("events").innerHTML=visible.filter(e=>!$("filter").checked||e.job_id===selected).reverse().map(e=>'<tr data-job="'+e.job_id+'" class="'+(e.seq===pos?"current":"")+'"><td>'+e.seq+'</td><td>+'+e.at+'s</td><td>#'+e.job_id+'</td><td class="'+e.snapshot.state+'">'+esc(e.kind)+'</td><td>'+esc(e.note)+'</td></tr>').join("")||'<tr><td colspan="5">No events in this view.</td></tr>';
}
function stop(){clearInterval(timer);timer=null;$("play").textContent="▶ Play"}
function move(n){pos=Math.max(0,Math.min(data.length,n));render();if(pos===data.length)stop()}
function play(){if(timer){stop();return}if(pos===data.length)move(0);$("play").textContent="Ⅱ Pause";timer=setInterval(()=>move(pos+1),Number($("speed").value))}
$("play").onclick=play;$("reset").onclick=()=>{stop();move(0)};$("next").onclick=()=>{stop();move(pos+1)};$("back").onclick=()=>{stop();move(pos-1)};$("cursor").max=data.length;$("cursor").oninput=e=>{stop();move(Number(e.target.value))};$("speed").onchange=()=>{if(timer){stop();play()}};
$("filter").onchange=render;$("timeline").onclick=e=>{const b=e.target.closest("[data-select]");if(b){selected=Number(b.dataset.select);render()}};$("events").onclick=e=>{const row=e.target.closest("[data-job]");if(row){selected=Number(row.dataset.job);render()}};
$("export").onclick=()=>{const blob=new Blob([JSON.stringify(data.slice(0,pos),null,2)],{type:"application/json"}),url=URL.createObjectURL(blob),a=document.createElement("a");a.href=url;a.download="queuelab-audit.json";a.click();setTimeout(()=>URL.revokeObjectURL(url),1000)};
render();
