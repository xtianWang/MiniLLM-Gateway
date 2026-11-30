"""Self-contained monitoring page served by the gateway."""

DASHBOARD_HTML = """<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>MiniLLM Gateway | Monitoring</title>
<style>
*{box-sizing:border-box}body{color-scheme:dark;background:#0d141b;color:#edf5f9;font:16px system-ui;margin:auto;max-width:1100px;padding:5vw}
header,section{margin-bottom:2rem}header{display:flex;align-items:center;justify-content:space-between;gap:1rem;flex-wrap:wrap}
h1{letter-spacing:-.04em;margin:.4rem 0}h2{font-size:1.15rem}small,label{color:#aabdc9}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:12px}
article{background:#16212b;border:1px solid #30414d;padding:18px;border-radius:12px}
strong{display:block;font-size:2rem;font-variant-numeric:tabular-nums;margin-top:8px}
button{background:#93ead5;color:#102821;border:0;border-radius:8px;font-weight:bold;padding:12px;cursor:pointer}
button:disabled{opacity:.6}canvas{width:100%;height:56px}b{border-radius:5px;padding:3px 6px}
.CLOSED{background:#155638}.OPEN{background:#892d39}.HALF_OPEN{background:#f1cf69;color:#302605}
</style><header><div><small>MiniLLM Gateway</small><h1>Traffic overview</h1><span id="connection" role="status">Connecting…</span></div>
<div><button id="burst">Send Test Burst (10x)</button> <small id="result" role="status"></small></div></header>
<section class="grid" id="kpis"></section><section class="grid" id="timings"></section>
<h2>Circuit breakers</h2><section id="circuits" class="grid"></section>
<script>
const byId=id=>document.getElementById(id);
function element(parent,tag,text){
 const node=document.createElement(tag);node.textContent=text;parent.append(node);return node;
}
const values=['Total Requests','Success Rate','RPS','Cache Hit + Coalesced Rate','Rate-Limited (429)','Upstream Failures'].map(name=>{
 const card=element(byId('kpis'),'article','');element(card,'small',name);return element(card,'strong','—');
});
const charts=['Latency','TTFT'].map(name=>{
 const card=element(byId('timings'),'article','');element(card,'h2',name+' (ms)');
 const canvas=element(card,'canvas','');canvas.width=600;canvas.height=100;
 element(card,'small','P95 trend');return {canvas,stats:element(card,'p',''),history:[]};
});
function plot({canvas,stats,history},data){
 stats.textContent=['p50','p95','p99'].map(p=>p.toUpperCase()+' '+data[p].toFixed(1)).join('  ·  ');
 history.push(data.p95);if(history.length>90)history.shift();
 const ctx=canvas.getContext('2d'),peak=Math.max(1,...history);
 ctx.clearRect(0,0,600,100);ctx.beginPath();
 history.forEach((v,i)=>ctx.lineTo(i*599/89,97-94*v/peak));
 ctx.strokeStyle='#93ead5';ctx.lineWidth=3;ctx.stroke();
}
let previous;
const stream=new EventSource('/metrics/stream');
stream.onopen=()=>byId('connection').textContent='Live';
stream.onerror=()=>{previous=null;byId('connection').textContent='Reconnecting…'};
stream.onmessage=event=>{
 const s=JSON.parse(event.data),n=s.total_requests,now=performance.now();
 const rate=x=>n?(100*x/n).toFixed(1)+'%':'—';
 const successes=Object.entries(s.status_codes).reduce((sum,[code,v])=>sum+(code>=200&&code<300?v:0),0);
 const rps=previous&&n>=previous.n?((n-previous.n)*1000/(now-previous.now)).toFixed(1):'—';
 previous={n,now};
 [n,rate(successes),rps,rate(s.cache_hits+s.coalesced_requests),s.rate_limited,
 Object.values(s.upstream_failures).reduce((a,b)=>a+b,0)].forEach((v,i)=>values[i].textContent=v);
 plot(charts[0],s.latency_ms);plot(charts[1],s.ttft_ms);
 const circuits=byId('circuits');circuits.replaceChildren();
 for(const [name,state] of Object.entries(s.circuit_breakers)){
  const card=element(circuits,'article','');element(card,'h2',name);
  element(card,'b',state.toUpperCase()).className=state.toUpperCase();
  element(card,'p',(s.upstream_failures[name]||0)+' upstream failures');
 }
};
byId('burst').onclick=async function(){
 this.disabled=true;byId('result').textContent='Sending…';
 const responses=await Promise.allSettled(Array.from({length:10},()=>fetch('/v1/chat/completions',{
 method:'POST',headers:{'Content-Type':'application/json'},
 body:JSON.stringify({model:'mock',messages:[{role:'user',content:'Hello from the dashboard'}]})
 })));
 const ok=responses.filter(r=>r.status==='fulfilled'&&r.value.ok).length;
 byId('result').textContent=ok+'/10 succeeded';this.disabled=false;
};
</script></html>"""
