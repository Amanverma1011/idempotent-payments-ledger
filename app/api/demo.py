# ruff: noqa: E501  (the inline HTML page has long lines)
"""Browser demo served at /. It only calls the public API, so it shows exactly what a client sees."""

from fastapi import APIRouter
from fastapi.responses import HTMLResponse

router = APIRouter(include_in_schema=False)


@router.get("/", response_class=HTMLResponse)
async def page() -> str:
    return PAGE


PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Idempotent Payments Ledger - Live demo</title>
<style>
:root{--bg:#0b1220;--card:#131c2e;--line:#22304a;--txt:#e6edf7;--mut:#93a4bf;--acc:#60a5fa;--bad:#f87171;--ok:#34d399}
*{box-sizing:border-box}body{margin:0;font:15px/1.5 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:var(--bg);color:var(--txt)}
header{padding:28px 20px 8px;max-width:1000px;margin:auto}h1{margin:0 0 6px;font-size:26px}header p{margin:0;color:var(--mut)}
main{max-width:1000px;margin:auto;padding:16px 20px 40px;display:grid;gap:16px}
.card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:18px}
.card h2{margin:0 0 4px;font-size:17px}.card p.s{margin:0 0 12px;color:var(--mut);font-size:14px}
button{background:var(--acc);color:#061528;border:0;border-radius:8px;padding:9px 14px;font-weight:600;cursor:pointer}
button.sec{background:transparent;color:var(--acc);border:1px solid var(--acc)}button:disabled{opacity:.45;cursor:not-allowed}
.row{display:flex;gap:10px;flex-wrap:wrap;align-items:center}
.stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin-top:12px}
.stat{background:#0e1626;border:1px solid var(--line);border-radius:10px;padding:10px}.stat b{display:block;font-size:22px}.stat span{color:var(--mut);font-size:12px}
pre{background:#0e1626;border:1px solid var(--line);border-radius:10px;padding:10px;overflow:auto;font-size:12.5px;margin:12px 0 0;max-height:240px}
.ok{color:var(--ok)}.bad{color:var(--bad)}a{color:var(--acc)}footer{max-width:1000px;margin:auto;padding:0 20px 30px;color:var(--mut);font-size:13px}
</style></head><body>
<header><h1>Idempotent Payments Ledger</h1>
<p>Double-entry ledger where clients can retry safely: duplicates, timeouts and concurrent retries never move money twice. FastAPI · PostgreSQL · Redis. <a href="/docs">API docs</a></p>
<p style="font-size:13px;margin-top:6px;color:var(--mut)">Free hosting: the first request after a quiet spell can take up to a minute.</p></header>
<main>
<section class="card"><h2>Balances</h2><p class="s">Every action below uses the public API. Reconciliation checks that total debits equal total credits across the whole ledger.</p>
<div class="row"><button id="setup">Create demo wallets (Alice gets Rs 1,000)</button><span id="sinfo"></span></div>
<div class="stats"><div class="stat"><b id="ba">-</b><span>Alice</span></div><div class="stat"><b id="bb">-</b><span>Bob</span></div>
<div class="stat"><b id="rec">-</b><span>ledger reconciliation</span></div></div></section>

<section class="card"><h2>1. Pay, then retry the same request</h2>
<p class="s">A phone loses the response and sends the payment again with the same Idempotency-Key. The ledger replays the first result instead of paying twice.</p>
<div class="row"><button id="pay" disabled>Pay Rs 250 Alice to Bob</button><button id="retry" class="sec" disabled>Retry same request</button></div>
<pre id="pout">Create the demo wallets first.</pre></section>

<section class="card"><h2>2. 20 identical requests at the same moment</h2>
<p class="s">Fires 20 parallel copies of one payment with the same key. Exactly one transfer should exist and Rs 100 should move once.</p>
<div class="row"><button id="dup" disabled>Send 20 duplicates in parallel</button><span id="dinfo"></span></div></section>

<section class="card"><h2>3. Double-spend race</h2>
<p class="s">Fires 50 parallel payments from Alice, each for one tenth of her balance. Row locking must let exactly 10 through and reject the rest for insufficient funds.</p>
<div class="row"><button id="race" disabled>Run the race</button><span id="rinfo"></span></div>
<div class="stats"><div class="stat"><b id="rs">-</b><span>succeeded</span></div><div class="stat"><b id="rf">-</b><span>rejected</span></div><div class="stat"><b id="rb2">-</b><span>Alice afterwards</span></div></div></section>
</main>
<footer>Built by Aman Verma · <a href="https://github.com/Amanverma1011/idempotent-payments-ledger">Source on GitHub</a></footer>
<script>
const $=id=>document.getElementById(id);const H={'content-type':'application/json','X-Client-Id':'browser-demo-'+Math.random().toString(36).slice(2,8)};
let pool,alice,bob,payKey;const rs=p=>'Rs '+(p/100).toLocaleString('en-IN',{maximumFractionDigits:2});
async function j(url,opt){const r=await fetch(url,opt);let b=null;try{b=await r.json()}catch(e){}return{s:r.status,b,h:r.headers}}
const acct=o=>j('/v1/accounts',{method:'POST',headers:H,body:JSON.stringify(o)});
const pay=(src,dst,amt,key)=>j('/v1/transfers',{method:'POST',headers:{...H,'Idempotency-Key':key},body:JSON.stringify({source_account_id:src,dest_account_id:dst,amount:amt,reference:'browser demo'})});
async function bal(id){const r=await j('/v1/accounts/'+id);return r.b?r.b.balance:null}
async function refresh(){if(!alice)return;$('ba').textContent=rs(await bal(alice));$('bb').textContent=rs(await bal(bob));
 const r=await j('/v1/reconciliation');$('rec').innerHTML=r.b&&r.b.ok?'<span class=ok>balanced</span>':'<span class=bad>check</span>'}
$('setup').onclick=async()=>{$('setup').disabled=true;$('sinfo').textContent='Creating…';const t=Date.now();
 const p=await acct({owner_ref:'demo-settlement-'+t,allow_negative:true});const a=await acct({owner_ref:'demo-alice-'+t});const b=await acct({owner_ref:'demo-bob-'+t});
 $('setup').disabled=false;if(p.s!==201||a.s!==201||b.s!==201){$('sinfo').innerHTML='<span class=bad>Could not create wallets</span>';return}
 pool=p.b.id;alice=a.b.id;bob=b.b.id;await pay(pool,alice,100000,'fund-'+crypto.randomUUID());
 $('sinfo').textContent='Wallets ready';['pay','dup','race'].forEach(i=>$(i).disabled=false);$('retry').disabled=true;$('pout').textContent='Ready.';refresh()};
async function doPay(retry){if(!retry)payKey='pay-'+crypto.randomUUID();const r=await pay(alice,bob,25000,payKey);
 const replay=r.h.get('Idempotent-Replayed')==='true';
 $('pout').textContent=(r.s===201?(replay?'Replayed: same transfer returned, no money moved again\\n':'Paid\\n'):'HTTP '+r.s+'\\n')+JSON.stringify(r.b,null,2);
 if(r.s===201)$('retry').disabled=false;refresh()}
$('pay').onclick=()=>doPay(false);$('retry').onclick=()=>doPay(true);
$('dup').onclick=async()=>{$('dup').disabled=true;const key='dup-'+crypto.randomUUID();const before=await bal(bob);
 const rs2=await Promise.all(Array.from({length:20},()=>pay(alice,bob,10000,key)));const ids=new Set(rs2.filter(r=>r.s===201).map(r=>r.b.id));
 const after=await bal(bob);$('dup').disabled=false;
 $('dinfo').innerHTML=(ids.size===1&&after-before===10000?'<span class=ok>':'<span class=bad>')+'20 requests, '+ids.size+' transfer, Bob received '+rs(after-before)+'</span>';refresh()};
$('race').onclick=async()=>{$('race').disabled=true;$('rinfo').textContent='Running…';const b=await bal(alice);const each=Math.floor(b/10);
 if(each<1){$('rinfo').textContent='Alice has no money left. Create new wallets.';$('race').disabled=false;return}
 const res=await Promise.all(Array.from({length:50},()=>pay(alice,bob,each,'race-'+crypto.randomUUID())));
 const ok=res.filter(r=>r.s===201).length;$('rs').textContent=ok;$('rf').textContent=50-ok;$('rb2').textContent=rs(await bal(alice));
 $('rinfo').innerHTML=(ok===10?'<span class=ok>Exactly 10 payments of ':'<span class=bad>'+ok+' payments of ')+rs(each)+' went through</span>';$('race').disabled=false;refresh()};
</script></body></html>"""
