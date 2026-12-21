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
 $('pout').textContent=(r.s===201?(replay?'Replayed: same transfer returned, no money moved again\n':'Paid\n'):'HTTP '+r.s+'\n')+JSON.stringify(r.b,null,2);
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
