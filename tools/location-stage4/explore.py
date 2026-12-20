import csv
import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
rows = [
    r
    for r in csv.DictReader((root / "tracks.csv").open())
    if r["period"] in ("busy", "quiet")
    and r["mode"] in ("operational", "native_post20", "full_history")
]
(root / "comparison.html").write_text(
    """<!doctype html><meta charset=utf-8><title>Stage 4 • Radar accuracy</title>
<style>body{background:#10202c;color:#e7effa;font:15px system-ui;margin:3%}select,input{color:inherit;background:#203746;padding:9px;border:1px solid #496778;border-radius:6px}table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}td,th{padding:9px;text-align:right;border-bottom:1px solid #314959}th{position:sticky;top:0;background:#203746;cursor:pointer}td:first-child,th:first-child{text-align:left;white-space:nowrap}p{color:#a9c3d5}.best{color:#70edbd;background:#193c3e}tr:hover{background:#263c4f}</style>
<h1>Radar accuracy · Stage 4</h1>
<select id=mode><option value=operational>Saved history · evidence period</option><option value=native_post20>Equal start · after 20</option><option value=full_history>Full capture · six methods</option></select>
<select id=period><option>busy</option><option>quiet</option></select>
<select id=metric><option value=p50>Median error</option><option value=p90>P90 error</option><option value=final>Last error</option><option value=step>Median movement</option><option value=vs_hourly>Median error minus hourly</option><option value=vs_roll20>Median error minus rolling 20</option></select>
<input id=find placeholder="Radar, IID, track or site"> <label><input type=checkbox checked id=matched> Matched only</label>
<p id=note></p><p>Metres · green marks the minimum before rounding. Negative differences favour the method. Click a heading to sort. Matched tracks have ≥3 half-hour blocks in each traffic group. * indicates an uncertain scoring pin.</p>
<table><thead><tr></tr></thead><tbody></tbody></table><script>
const data="""
    + json.dumps(rows).replace("<", r"\u003c")
    + """;
const get=id=>document.getElementById(id), keys=['roll20','roll100','geomed','kalman','hourly','three_hour','disjoint','quality_hourly'];
let sort=1,dir=1;
function draw(){
 let groups={},k=get('metric').value;
 for(const r of data){
 if(r.mode!==get('mode').value||r.period!==get('period').value||get('matched').checked&&r.matched!=='True')continue;
 let label=r.radar+' · '+r.site+(r.uncertain==='True'?' *':'');
 if(!(label+' IID '+r.iid+' track '+r.track).toLowerCase().includes(get('find').value.toLowerCase()))continue;
 let a=groups[r.track]??=[label,+r.iid,+r.track,+r.blocks,+r.updates];
 a[5+keys.indexOf(r.method)]=r[k]===''?null:+r[k];
 }
 const rows=Object.values(groups), body=document.querySelector('tbody'), head=document.querySelector('thead tr');
 get('note').textContent=rows.length+' tracks · '+(get('period').value==='quiet'?'under 50':'150 or more')+' fresh ADS-B aircraft over the previous 30 minutes (median). '+(get('mode').value==='native_post20'?'All methods start with instrumented fits.':'Hours without quality measurements receive neutral weight.');
 body.replaceChildren();head.replaceChildren();
 ['Radar and site','IID','Track','Blocks','Fits','Roll 20','Roll 100','Spatial','Kalman','Hourly','3 h','Disjoint','Weighted hourly'].forEach((v,i)=>{
 if(i>10&&get('mode').value==='full_history')return;
 let h=document.createElement('th');h.textContent=v+(sort===i?(dir===1?' ↑':' ↓'):'');h.onclick=()=>{dir=sort===i?-dir:1;sort=i;draw()};head.append(h)});
 rows.sort((a,b)=>dir*(sort===0?a[0].localeCompare(b[0]):a[sort]-b[sort])||a[2]-b[2]);
 for(let a of rows){let tr=body.insertRow(),best=Math.min(...a.slice(5).filter(x=>x!=null));a.forEach((x,i)=>{let t=tr.insertCell();t.textContent=i<5?x:x==null?'—':x.toFixed(1);if(i>=5&&x===best&&k!=='step')t.className='best'})}
}
document.querySelectorAll('select,input').forEach(e=>e.oninput=()=>{sort=1;dir=1;draw()});draw()
</script>"""
)
