const $ = id => document.getElementById(id);
const safe = value => String(value ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const clock = seconds => new Date(seconds*1000).toLocaleTimeString([], {hour:"2-digit",minute:"2-digit",second:"2-digit"});
let toastTimer;
function toast(message){const el=$("toast");el.textContent=message;el.classList.add("show");clearTimeout(toastTimer);toastTimer=setTimeout(()=>el.classList.remove("show"),2600)}
function render(data){
  $("nodeId").textContent=data.node_id||"Unknown node";
  $("modeLabel").textContent=data.mode||"INITIALIZING";
  $("systemStatus").textContent=data.status==="running"?"All local services running":"Starting services";
  const c=data.congestion||{}, state=c.state||"Starting", score=Number(c.score||0);
  $("state").textContent=state;$("state").className="state-badge "+state.toLowerCase();
  $("score").innerHTML=`${score.toFixed(1)}<small>%</small>`;
  $("scoreNote").textContent=state==="Fluid"?"Traffic is moving freely":state==="Impeded"?"Traffic is beginning to slow":state==="Gridlocked"?"Heavy congestion detected":"Waiting for road data";
  $("meterFill").style.width=Math.max(0,Math.min(100,score))+"%";
  $("meterFill").style.background=state==="Gridlocked"?"var(--red)":state==="Impeded"?"var(--amber)":"var(--green)";
  $("reason").textContent=(c.reasons||[]).join(" · ")||"Collecting the first observations…";
  const t=data.traffic||{}, lanes=t.lanes||{};
  $("vehicles").textContent=t.vehicle_count??"—";
  $("occupancy").textContent=Number(t.average_occupancy||0).toFixed(1)+"%";
  $("inference").textContent=Number(data.processing?.inference_ms||0).toFixed(1)+" ms";
  $("fps").textContent=Number(data.processing?.fps||0).toFixed(1);
  $("frameLabel").textContent="Frame "+(data.processing?.frame_number??"—");
  const s=data.signal||{};$("signalPhase").textContent=(s.phase||"—").replaceAll("_"," ");
  $("signalReason").textContent=s.reason||"No recommendation yet";$("greenSeconds").textContent=s.green_seconds??"—";
  $("lanes").innerHTML=Object.entries(lanes).map(([name,l])=>{
    const occ=Math.max(0,Math.min(100,Number(l.occupancy||0))), cls=l.vehicle_classes||{};
    return `<div class="lane-row"><div class="lane-top"><b>${safe(name.replaceAll("_"," ").toUpperCase())}</b><span>${Number(l.vehicle_count||0)} vehicles · ${occ.toFixed(1)}% occupied</span></div><div class="lane-bar"><i style="width:${occ}%"></i></div><div class="lane-sub">Cars ${Number(cls.car||0)} · Motorcycles ${Number(cls.motorcycle||0)} · Buses ${Number(cls.bus||0)} · Trucks ${Number(cls.truck||0)}</div></div>`;
  }).join("")||'<div class="empty-state">No lane measurements available</div>';
  const net=data.network||{}, peers=net.connected_peers||[];
  $("peerCount").textContent=peers.length;$("broadcasts").textContent=net.broadcasts??0;
  $("received").textContent=net.received_messages??0;
  $("peers").innerHTML=peers.length?peers.map(p=>`<span class="peer-chip"><i></i>${safe(p)}</span>`).join(""):'<span class="empty-state">No peers connected · start another node on this network or set P2P_BOOTSTRAP</span>';
  $("events").innerHTML=(data.events||[]).slice(0,12).map(e=>`<tr><td>${clock(e.timestamp||Date.now()/1000)}</td><td>${safe(e.event_type)}</td><td>${safe(JSON.stringify(e.payload||{}).slice(0,210))}</td></tr>`).join("")||'<tr><td colspan="3" class="empty-state">No events recorded yet</td></tr>';
}
async function refresh(){try{const r=await fetch("/api/metrics",{cache:"no-store"});if(r.ok)render(await r.json())}catch(e){$("systemStatus").textContent="Reconnecting…"}}
$("restartBtn").addEventListener("click",async()=>{try{const r=await fetch("/api/restart",{method:"POST"});toast(r.ok?"Feed restarted":"Could not restart feed")}catch(e){toast("Could not reach the local node")}});
$("emergencyBtn").addEventListener("click",async()=>{try{const r=await fetch("/api/simulate/emergency",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({lane_id:$("emergencyLane").value})});const d=await r.json();if(!r.ok)throw Error(d.message);toast("Emergency priority active for 45 seconds");refresh()}catch(e){toast(e.message||"Could not run the test")}});
refresh();setInterval(refresh,1200);
