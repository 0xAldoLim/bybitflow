"use strict";
// Tick dataset panel: a missing value reads "not measured yet", never zero; partial and met states.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const source = fs.readFileSync("src/bybit_flow/static/app.js", "utf8").split('window.addEventListener("hashchange"')[0];
const overview = {scanner:{state:"collecting",deep_selected:30,eligible:72,deep_symbols:[]},exchange:"binance",at_ms:10_000_000,
 health:{recorder:true,queued:0,records_written:1,recorder_metrics:{state:"NORMAL",events_dropped:0}},
 storage:{used_bytes:1e9,budget_bytes:30e9},warnings:[],decisions:{opportunities:[],active:[],blocked:[]},signals:[],watchlist:[]};
const targets = {symbol_hours:3000,days:20};
class Element {
 constructor(){this.innerHTML="";this.textContent="";this.attrs={};}
 addEventListener(){}
 setAttribute(name,value){this.attrs[name]=value;}
 append(){}
}
async function view(ticks) {
 const nodes=Object.fromEntries(["error","refresh-state","view","status","system-summary","clock","runtime-warnings","title"].map(id=>["#"+id,new Element()]));
 const fixtures={overview,forward:{label:"Research",opportunities:0,policies:{}},ticks};
 const document={activeElement:{tagName:"BODY"},querySelector:s=>nodes[s]||null,querySelectorAll:()=>[],createElement:()=>new Element()};
 const context=vm.createContext({document,location:{hash:"#overview"},AbortSignal,Map,Date,console,
  fetch:async url=>{const data=fixtures[url.slice(5)];if(data instanceof Error)throw data;
   if(data===undefined)throw Error("Unexpected request: "+url);
   return {ok:true,status:200,text:async()=>JSON.stringify(data)};}});
 vm.runInContext(source,context);
 await vm.runInContext("render()",context);
 const html=nodes["#view"].innerHTML;
 return html.slice(html.indexOf("<h2>Tick dataset</h2>"), html.indexOf("<h2>Storage outlook</h2>"));
}
(async()=>{
 const missing=await view({targets,progress:null,digest:null,at_ms:10_000_000});
 assert.match(missing,/Tick dataset/);
 assert.equal((missing.match(/not measured yet/g)||[]).length,2);
 assert.doesNotMatch(missing,/<progress/);
 assert.doesNotMatch(missing,/>0 \/ /);
 assert.match(missing,/Digest not run yet/);
 assert.match(missing,/re-run once, unchanged, when both are met\./);
 const failedFirst=await view({targets,progress:{state:"ERROR",error_type:"RuntimeError"},digest:{state:"DIGESTED",at_ms:10_000_000-5*60000},at_ms:10_000_000});
 assert.equal((failedFirst.match(/not measured yet/g)||[]).length,2);
 assert.match(failedFirst,/last ran 5 min ago/);
 assert.match(failedFirst,/last measurement failed \(RuntimeError\)/);
 assert.doesNotMatch(failedFirst,/showing the previous figures/);
 const failedLater=await view({targets,progress:{state:"ERROR",error_type:"OSError",symbol_hours:120.5,days:3,unreadable_parts:2,at_ms:10_000_000-3600000},digest:{state:"DIGESTED",at_ms:10_000_000},at_ms:10_000_000});
 assert.match(failedLater,/120\.5 \/ 3,000/);
 assert.match(failedLater,/last measurement failed \(OSError\); showing the previous figures/);
 assert.match(failedLater,/2 unreadable parts not counted/);
 const short=await view({targets,progress:{state:"MEASURED",symbol_hours:2999.96,days:20,at_ms:10_000_000},digest:{state:"DIGESTED",at_ms:10_000_000},at_ms:10_000_000});
 assert.match(short,/2,999\.9 \/ 3,000/);
 assert.doesNotMatch(short,/3,000 \/ 3,000/);
 assert.equal((short.match(/tick-progress met/g)||[]).length,1);  // days met, hours not
 assert.match(short,/UTC days with at least one symbol-hour/);
 const partial=await view({targets,progress:{state:"MEASURING",symbol_hours:851.62,days:7,parts_pending:4,at_ms:10_000_000},digest:{state:"CATCHING_UP",at_ms:10_000_000},at_ms:10_000_000});
 assert.match(partial,/851\.6 \/ 3,000/);
 assert.match(partial,/7 \/ 20/);
 assert.match(partial,/<progress max="3000" value="851.62">/);
 assert.match(partial,/4 parts still to read/);
 assert.match(partial,/Digest catching up · last ran just now/);
 const met=await view({targets,progress:{state:"MEASURED",symbol_hours:3120,days:21,rerun_point_reached:true,at_ms:10_000_000},digest:{state:"DIGESTED",at_ms:10_000_000-3*3600000},at_ms:10_000_000});
 assert.match(met,/<progress max="3000" value="3000">/);
 assert.equal((met.match(/tick-progress met/g)||[]).length,2);
 assert.match(met,/the fixed re-run point is reached/);
 assert.match(met,/last ran 180 min ago|last ran 3 h ago/);
 assert.doesNotMatch(met.toLowerCase(),/validated|sufficient/);
 assert.doesNotMatch(met,/Integrity:/);  // nothing reported, nothing claimed
 const checked=await view({targets,progress:{state:"MEASURED",symbol_hours:900,days:8,parts_unverified:50,at_ms:10_000_000},digest:{state:"DIGESTED",at_ms:10_000_000,verified_total:1200,unverified_total:34,checksum_mismatch_total:0},at_ms:10_000_000});
 assert.match(checked,/Integrity: 1,200 recorded segments matched their hash · 34 had no hash \(recorded before hashes; unverified\) · 50 dataset parts have no recorded hash \(unverified\)\./);
 assert.doesNotMatch(checked,/failed/);
 const broken=await view({targets,progress:{state:"MEASURED",symbol_hours:900,days:8,parts_checksum_mismatch:1,at_ms:10_000_000},digest:{state:"DIGESTED",at_ms:10_000_000,verified_total:0,checksum_mismatch_total:2},at_ms:10_000_000});
 assert.match(broken,/0 recorded segments matched their hash/);
 assert.match(broken,/<span class="red">2 failed the checksum and were left as gaps<\/span>/);
 assert.match(broken,/<span class="red">1 dataset part failed the recorded hash<\/span>/);
 const offline=await view(new Error("report offline"));
 assert.match(offline,/Progress temporarily unavailable/);
 console.log("Tick dataset panel: missing, failed, partial, met and unavailable states render truthfully.");
})().catch(error=>{console.error(error);process.exitCode=1;});
