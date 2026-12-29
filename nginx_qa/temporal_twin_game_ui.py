"""Self-contained same-origin game interface (no third-party requests)."""

HTML = """<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Цифровой организм</title><link rel="stylesheet" href="/game/style.css"></head>
<body><main><header><p class="eyebrow">Temporal Digital Twin</p><h1>Мой цифровой организм</h1>
<p>Учебная симуляция. Не медицинская модель. История оригинала не меняется от игровых исправлений.</p></header>
<section class="panel"><h2>Подключение</h2><form id="connect"><label>Идентификатор двойника<input id="twin" value="synthetic-person" required pattern="[a-z0-9][a-z0-9_-]{0,62}"></label>
<label>Ключ игрока<input id="token" type="password" required autocomplete="off"></label><button>Открыть двойника</button></form></section>
<div id="status" role="status" aria-live="polite"></div>
<section id="workspace" hidden><div class="panel"><div class="heading"><h2>Состояние и время</h2><button id="refresh" class="secondary">Обновить</button></div>
<label>Снимок<select id="history"></select></label><div id="organ-grid" class="organ-grid"></div>
<p id="detail"></p><div id="links"></div></div>
<div class="panel"><h2>Предложить исправление или развитие</h2><p>Добавь орган или измени его параметры. Изменения отправятся в очередь спринтов; появятся в отдельной симуляции только после двух проверок.</p>
<form id="edit"><label>Узел<input id="node" required pattern="[a-z0-9][a-z0-9_-]{0,62}" value="heart"></label>
<label>Модель<select id="model"><option>heart</option><option>genome</option><option>lung</option><option>neural</option><option>liver</option><option>kidney</option><option>support</option></select></label>
<label>Уровень (0—1)<input id="level" type="number" min="0" max="1" step="0.01" value="0.5" required></label>
<label>Связь (0—1)<input id="gain" type="number" min="0" max="1" step="0.01" value="0.5" required></label>
<label>Входящий сигнал от узла<select id="input-node"><option value="">Нет</option></select></label>
<label>Логическое время (UTC)<input id="time" required></label><button>Передать агентам</button></form></div>
<div class="panel"><h2>Сценарии и проверки</h2><div id="scenarios"></div></div>
<div class="panel"><h2>Внешнее наблюдение</h2><p>Отдельный ключ источника нужен для внесения сведений об оригинале. Только синтетический сигнал в этой игре.</p>
<form id="observe"><label>Ключ источника<input id="source-token" type="password" required autocomplete="off"></label>
<label>Узел<input id="source-node" value="genome" required></label><label>Сигнал (0—1)<input id="signal" type="number" min="0" max="1" step="0.01" required value="0.6"></label><label>Время UTC<input id="observed-at" required></label><button>Передать наблюдение</button></form></div></section>
</main><script src="/game/app.js" defer></script></body></html>"""

CSS = """*{box-sizing:border-box}body{margin:0;background:#eff5f6;color:#12333c;font:16px system-ui,sans-serif}main{max-width:940px;margin:auto;padding:32px 20px 60px}header{padding:24px 4px}h1{font-size:clamp(2rem,5vw,3rem);margin:6px 0}h2{font-size:1.2rem;margin:0 0 12px}.eyebrow{font-weight:700;color:#176b6b;letter-spacing:.09em}.panel{background:#fff;border:1px solid #d9e7e9;border-radius:18px;padding:24px;margin:16px 0;box-shadow:0 8px 24px #12333c08}form{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:16px;align-items:end}label{display:grid;gap:7px;font-size:.88rem;font-weight:600}input,select,button{font:inherit;padding:10px;border:1px solid #adc5c8;border-radius:9px;width:100%;background:#fff;color:inherit}button{background:#176b6b;color:white;border:none;font-weight:650;cursor:pointer}.secondary{background:#e5f1f0;color:#175759;width:auto}.organ-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:12px;margin:18px 0}.organ{background:#eaf5f3;border-radius:12px;padding:16px;overflow-wrap:anywhere}.organ strong{display:block;font-size:1.2rem}.heading{display:flex;justify-content:space-between;align-items:center;gap:12px}article{border-top:1px solid #dde8e9;padding:14px 0}article button{width:auto;margin-top:8px}#status{color:#176b6b;white-space:pre-wrap;overflow-wrap:anywhere}p{line-height:1.55}small{color:#4d666d}#links{font-size:.9rem;color:#48696e}button:focus-visible,input:focus-visible,select:focus-visible{outline:3px solid #eea44d;outline-offset:2px}"""

JS = r"""'use strict';
const q=id=>document.getElementById(id);
let twin='', token='', selected=null, scenarios=[];
const root=()=>'/v1/twins/'+encodeURIComponent(twin)+'/game';
const status=s=>{q('status').textContent=s;};
function option(select,value,label){const o=document.createElement('option');o.value=value;o.textContent=label;select.append(o);}
async function call(path,method='GET',body=null,credential=token){
 const r=await fetch(path,{method,headers:{Authorization:'Bearer '+credential,...(body?{'Content-Type':'application/json'}:{})},
  ...(body?{body:JSON.stringify(body)}:{}),cache:'no-store',redirect:'error'});
 const data=await r.json();if(!r.ok)throw Error(data.error||'REQUEST_FAILED');return data;
}
const wrapped=fn=>async e=>{e?.preventDefault();try{await fn();}catch(err){status('Операция остановлена: '+err.message);}};
async function loadSnapshot(id){
 selected=await call(root()+'/snapshots/'+encodeURIComponent(id));q('organ-grid').replaceChildren();
 q('input-node').replaceChildren();option(q('input-node'),'','Нет');
 for(const [id,node] of Object.entries(selected.graph.nodes)){
  const card=document.createElement('div');card.className='organ';
  const title=document.createElement('strong');title.textContent=id;
  const label=document.createElement('small');label.textContent=node.module;card.append(title,label);
  const values=selected.simulation?.ticks; if(values){const p=document.createElement('p');p.textContent='Сигнал: '+values[values.length-1][id];card.append(p);}
  q('organ-grid').append(card);option(q('input-node'),id,id);
 }
 q('links').textContent=selected.graph.edges.map(e=>e.from+' → '+e.to).join(' · ');
 q('detail').textContent=selected.mode==='observed'?'Наблюдаемое состояние':'Отдельная симуляция';
 q('time').value=selected.time;q('observed-at').value=new Date().toISOString();
}
async function refresh(){
 const data=await call(root()+'/history');scenarios=await call(root()+'/scenarios');const choices=q('history');choices.replaceChildren();
 for(const snap of data.snapshots)option(choices,snap.id,snap.time+' · '+snap.mode);
 for(const s of scenarios)if(s.result)option(choices,s.result.snapshot,'Исправленный сценарий '+s.id.slice(0,8));
 if(selected&&[...choices.options].some(o=>o.value===selected.id))choices.value=selected.id;
 await loadSnapshot(choices.value);const box=q('scenarios');box.replaceChildren();
 for(const s of scenarios){const a=document.createElement('article');const p=document.createElement('p');
 const labels={pending:'Ожидает спринт',submitted:'Спринт и Review',applied:'Проверено и сохранено',blocked:'Заблокировано'};
 p.textContent=s.id.slice(0,12)+' — '+(labels[s.status]||s.status)+(s.error?' · '+s.error:'');a.append(p);
 if(s.result){const b=document.createElement('button');b.type='button';b.textContent='Открыть историю';b.onclick=wrapped(async()=>{choices.value=s.result.snapshot;await loadSnapshot(s.result.snapshot);});a.append(b);const run=document.createElement('button');run.type='button';run.className='secondary';run.textContent='Запустить сценарий';run.onclick=wrapped(async()=>{await call(root()+'/scenarios/'+s.id+'/select','POST',{});status('Сценарий выбран для оператора.');});a.append(run);}
 box.append(a);}
}
q('connect').onsubmit=wrapped(async()=>{twin=q('twin').value;token=q('token').value;q('token').value='';selected=null;
 await refresh();q('workspace').hidden=false;status('Двойник подключён.');});
q('refresh').onclick=wrapped(refresh);q('history').onchange=wrapped(()=>loadSnapshot(q('history').value));
q('edit').onsubmit=wrapped(async()=>{
 if(!selected)throw Error('NO_SNAPSHOT');
 const graph={nodes:Object.entries(selected.graph.nodes).map(([id,n])=>({id,kind:n.kind,module:n.module,params:n.params})),edges:[...selected.graph.edges]};
 const id=q('node').value;const node={id,kind:'organ-model',module:q('model').value,params:{level:Number(q('level').value),gain:Number(q('gain').value)}};
 graph.nodes=graph.nodes.filter(n=>n.id!==id);graph.nodes.push(node);
 if(q('input-node').value&&!graph.edges.some(e=>e.from===q('input-node').value&&e.to===id))graph.edges.push({from:q('input-node').value,to:id,relation:'signal'});
 const parent=scenarios.find(s=>s.result?.snapshot===selected.id);
 const body={request_id:crypto.randomUUID(),base:selected.id,graph,time:q('time').value,...(parent?{parent:parent.id}:{})};
 const response=await call(root()+'/scenarios','POST',body);status('Сценарий принят: '+response.id.slice(0,12));await refresh();
});
q('observe').onsubmit=wrapped(async()=>{
 const credential=q('source-token').value;q('source-token').value='';
 await call('/v1/twins/'+encodeURIComponent(twin)+'/observations','POST',{event_id:crypto.randomUUID(),observed_at:q('observed-at').value,
 node:q('source-node').value,measurements:{progress:{value:Number(q('signal').value),unit:'synthetic-unit'}}},credential);
 selected=null;await refresh();status('Наблюдение получено.');
});
"""
