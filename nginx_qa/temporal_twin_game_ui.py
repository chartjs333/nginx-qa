"""Same-origin, accessible game dashboard. All state is read from the twin API."""

HTML = """<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Цифровой организм</title><link rel="stylesheet" href="/game/style.css"></head>
<body><main class="app">
<header class="top"><a href="/game" class="brand" aria-label="Цифровой организм, начало"><span class="brand-mark" aria-hidden="true">✦</span><span>Мой цифровой организм<small>Temporal Digital Twin</small></span></a><span class="tag">Учебная симуляция</span></header>
<section id="login" class="login">
 <div class="login-intro"><span class="kicker">Лаборатория развития</span><h1>От клетки<br>к организму.</h1><p>Исследуй модели органов, путешествуй во времени и предлагай изменения, которые проверят агенты.</p><img src="/game/body.webp" alt="Иллюстрация человеческого организма" width="768" height="1152"></div>
 <div class="login-card"><h2>Открой свой мир</h2><p class="muted">Подключись к своему цифровому двойнику. Ключи остаются только в памяти открытой страницы.</p>
 <form id="connect"><label for="twin">Идентификатор двойника</label><input id="twin" value="synthetic-person" required pattern="[a-z0-9][a-z0-9_-]{0,62}" autocomplete="off" spellcheck="false">
 <label for="token">Ключ игрока</label><input id="token" type="password" required autocomplete="off"><button class="primary">Открыть двойника <span aria-hidden="true">→</span></button></form>
 <p class="notice">Это не медицинская модель. Игровые исправления не меняют историю оригинала.</p></div>
</section>
<div id="status" role="status" aria-live="polite" aria-atomic="true"></div>
<section id="workspace" hidden>
 <div class="session"><div><span class="kicker">Подключённый двойник</span><strong id="session-name"></strong><small id="local-runtime-status" class="fine" hidden></small></div><div class="session-actions"><button id="refresh" class="secondary" type="button">↻ Обновить</button><button id="disconnect" class="quiet" type="button">Выйти</button></div></div>
 <div class="layout">
  <nav aria-label="Разделы игры" class="nav">
   <button data-view="organism" aria-current="page"><span aria-hidden="true">◎</span> Организм</button>
   <button data-view="development"><span aria-hidden="true">✦</span> Развитие</button>
   <button data-view="physiology"><span aria-hidden="true">∿</span> Физиология</button>
   <button data-view="history"><span aria-hidden="true">◷</span> Машина времени</button>
   <button data-view="scenarios"><span aria-hidden="true">◇</span> Сценарии <span id="pending-count" class="count" hidden></span></button>
   <button data-view="observe"><span aria-hidden="true">＋</span> Наблюдения</button>
   <button data-view="architect"><span aria-hidden="true">⌘</span> Архитектор</button>
   <p class="nav-note">Изменения проходят спринт и две независимые проверки. Оригинал остаётся неизменным.</p>
  </nav>
  <div class="content">
   <section id="view-organism" class="view" aria-labelledby="organism-title">
    <div class="view-title"><div><span class="kicker">Твой мир</span><h1 id="organism-title" tabindex="-1">Организм</h1></div><span id="mode" class="tag"></span></div>
    <div class="timeline panel"><div class="timeline-head"><div><span class="kicker">Время и состояние</span><strong id="snapshot-time"></strong></div><div class="time-controls"><button id="previous" class="secondary" type="button" aria-label="Предыдущий снимок">←</button><button id="next" class="secondary" type="button" aria-label="Следующий снимок">→</button></div></div>
     <label for="history" class="sr">Снимок времени</label><select id="history"></select><div id="timeline-track" class="timeline-track" aria-label="Хронология наблюдений"></div>
     <div class="timeline-foot"><span id="detail"></span><button id="all-history" class="text-button" type="button">Вся история →</button></div></div>
    <div id="development-shortcut" class="panel growth-shortcut"><div><span class="kicker">Путь развития</span><strong id="development-shortcut-title"></strong></div><button id="open-development" class="primary" type="button">Открыть этап →</button></div>
    <div class="body-layout">
     <section class="panel atlas"><div class="section-heading"><div><h2>Карта организма</h2><p>Выбери модель, чтобы узнать о ней больше.</p></div><span id="node-count" class="tag"></span></div>
      <div class="body-map"><img src="/game/body.webp" alt="Условный анатомический ориентир; фактические модели отмечены кнопками." width="768" height="1152">
       <div id="hotspots" class="hotspots"></div>
      </div><div class="legend"><span><i class="dot active"></i> Модель есть</span><span><i class="dot"></i> Можно добавить</span></div>
      <p class="fine">Изображение — ориентир, а не визуализация возраста или текущего состояния человека.</p>
      <div class="section-heading"><h2>Модели в снимке</h2><button id="add-model" class="secondary" type="button">＋ Добавить</button></div><div id="organ-grid" class="organ-grid"></div>
     </section>
     <section class="panel inspector"><div class="section-heading"><h2>Выбранная модель</h2></div><div id="organ-detail"></div>
      <div id="editor" hidden><div class="section-heading"><h3 id="edit-title">Предложить изменение</h3><button id="cancel-edit" class="quiet" type="button">Отмена</button></div>
       <p class="muted">Изменится только новый сценарий после двух проверок.</p>
       <form id="edit">
        <label for="model">Тип модели</label><select id="model"><option value="genome">Геном</option><option value="heart">Сердце</option><option value="lung">Лёгкие</option><option value="neural">Нервная система</option><option value="liver">Печень</option><option value="kidney">Почки</option><option value="support">Опорная система</option></select>
        <details id="node-details"><summary>Идентификатор модели</summary><label for="node">Узел</label><input id="node" required pattern="[a-z0-9][a-z0-9_-]{0,62}" value="genome" spellcheck="false"></details>
        <label for="level">Условный сигнал прежней модели (0–1)</label><div class="value-row"><input id="level-slider" aria-label="Исходный сигнал, ползунок" type="range" min="0" max="1" step="0.01" value="0.5"><input id="level" type="number" min="0" max="1" step="0.01" value="0.5" required></div>
        <label for="gain">Влияние связей (0–1)</label><div class="value-row"><input id="gain-slider" aria-label="Влияние связей, ползунок" type="range" min="0" max="1" step="0.01" value="0.5"><input id="gain" type="number" min="0" max="1" step="0.01" value="0.5" required></div>
        <label for="input-node">Добавить входящий сигнал от</label><select id="input-node"><option value="">Не добавлять</option></select>
        <label for="time">Логическое время (UTC)</label><div class="date-row"><input id="time" required aria-describedby="time-help" spellcheck="false"><button id="day" type="button" class="secondary">+ 1 день</button></div><small id="time-help">ISO 8601, не раньше выбранного снимка.</small>
        <button class="primary">Передать агентам <span aria-hidden="true">→</span></button>
       </form>
      </div>
      <div class="connections"><h3>Связи моделей</h3><div id="links"></div></div>
     </section>
    </div>
   </section>
   <section id="view-development" class="view" hidden aria-labelledby="development-title">
    <div class="view-title"><div><span class="kicker">Один организм · много состояний</span><h1 id="development-title" tabindex="-1">Развитие</h1></div><span class="tag">Учебная модель</span></div>
    <div class="panel life-hero"><div id="development-art" role="img" aria-label="Иллюстрация этапа" class="life-art life-cell"></div>
     <div class="life-summary"><span id="development-progress" class="kicker"></span><h2 id="development-current"></h2><p id="development-description"></p><div id="development-counts" class="metrics"></div>
      <p class="fine">Рисунки и логический возраст условны. Не медицинский прогноз.</p><button id="development-models" class="secondary" type="button">Посмотреть модели организма</button></div></div>
    <div class="panel"><h2>Машина развития</h2><p class="muted">Открывай сохранённые этапы. Новый этап появляется только после выполнения спринта и двух независимых проверок.</p><div id="development-roadmap" class="life-roadmap"></div></div>
    <div class="panel" id="development-plan"><h2>Следующий этап</h2><div id="development-preview"></div><p id="development-status" role="status"></p><button id="development-next" class="primary" type="button" disabled>Развить дальше →</button></div>
   </section>
   <section id="view-physiology" class="view" hidden aria-labelledby="physiology-title">
    <div class="view-title"><div><h1 id="physiology-title" tabindex="-1">Как работает организм</h1><p id="physiology-stage" class="muted"></p></div><span class="tag">Научно ориентированная учебная модель</span></div>
    <div class="panel"><h2>Лаборатория</h2><p id="physiology-scope"></p><p class="fine">Результаты относятся к вымышленному учебному примеру. Они не оценивают здоровье, не предсказывают болезни и не являются медицинскими данными.</p>
      <form id="physiology-form" hidden><label for="physiology-profile">Учебный эксперимент взрослого организма</label><select id="physiology-profile"><option value="rest">Покой</option><option value="activity">Движение</option><option value="warm-room">Теплообмен</option><option value="absorption">Всасывание питательных веществ</option></select><button class="primary">Передать эксперимент агентам →</button></form>
      <p id="physiology-path" class="notice"></p></div>
    <div id="physiology-models"></div>
    <details class="panel"><summary>Источники из 18 учебных PDF</summary><div id="physiology-sources"></div></details>
   </section>
   <section id="view-history" class="view" hidden aria-labelledby="history-title"><div class="view-title"><div><span class="kicker">Время и состояние</span><h1 id="history-title" tabindex="-1">Машина времени</h1></div></div>
    <div class="panel"><h2>История оригинала</h2><p class="muted">Снимки, записанные в журнале. Выбор не изменяет оригинал.</p><div id="history-list"></div><p id="history-limit" class="fine"></p></div>
    <div class="panel"><h2>Сохранённые симуляции</h2><div id="simulation-list"></div></div>
    <div class="panel"><h2>Сравнить два снимка</h2><p class="muted">Сравнение параметров и связей, а не медицинское заключение.</p><form id="compare-form"><label for="compare-a">Первый снимок</label><select id="compare-a"></select><label for="compare-b">Второй снимок</label><select id="compare-b"></select><button class="primary">Сравнить</button></form><div id="compare-result" aria-live="polite"></div></div>
   </section>
   <section id="view-scenarios" class="view" hidden aria-labelledby="scenarios-title"><div class="view-title"><div><span class="kicker">Работа агентов</span><h1 id="scenarios-title" tabindex="-1">Сценарии и проверки</h1></div></div>
    <div class="panel"><div class="review-flow"><span>1. Предложение</span><span>2. Спринт и Review ×2</span><span>3. Новый сценарий</span></div><p class="muted">Если результат отклонён, Runtime отправляет его на доработку. Здесь показаны только состояния, опубликованные сервером.</p><div id="scenarios"></div></div>
   </section>
   <section id="view-observe" class="view" hidden aria-labelledby="observe-title"><div class="view-title"><div><span class="kicker">Связь с оригиналом</span><h1 id="observe-title" tabindex="-1">Новое наблюдение</h1></div></div>
    <div class="panel narrow"><h2>Передай учебный сигнал</h2><p class="muted">Наблюдение записывается в отдельную историю оригинала. В этой игре используются только синтетические числа, а не персональные или медицинские данные.</p>
     <form id="observe"><label for="source-token">Ключ источника</label><input id="source-token" type="password" required autocomplete="off">
      <label for="source-node">Модель</label><select id="source-node"></select>
      <label for="signal">Сигнал (0–1)</label><div class="value-row"><input id="signal-slider" aria-label="Сигнал, ползунок" type="range" min="0" max="1" step="0.01" value="0.6"><input id="signal" type="number" min="0" max="1" step="0.01" required value="0.6"></div>
      <label for="observed-at">Время наблюдения (UTC)</label><input id="observed-at" required spellcheck="false"><button class="primary">Передать наблюдение <span aria-hidden="true">→</span></button>
     </form></div>
   </section>
   <section id="view-architect" class="view" hidden aria-labelledby="architect-title"><div class="view-title"><div><span class="kicker">Технический режим</span><h1 id="architect-title" tabindex="-1">Архитектор</h1></div></div>
    <div class="panel"><h2>Текущий снимок</h2><dl id="technical"></dl><h3>Граф компонентов</h3><pre id="technical-graph"></pre></div>
    <div class="panel"><h2>Git · Review · Kubernetes</h2><p class="muted">Git-квитанция требует прав администратора; план доступен администратору или оператору. Ключ вводится для одного запроса и не сохраняется.</p><form id="architecture"><label for="admin-token">Ключ администратора или оператора</label><input id="admin-token" type="password" required autocomplete="off"><label for="technical-scenario">Проверенный сценарий (необязательно)</label><select id="technical-scenario"><option value="">Только план оператора</option></select><button class="primary">Показать технические сведения</button></form><div id="architecture-result" aria-live="polite"></div></div>
   </section>
  </div>
 </div>
</section>
<footer>Учебная математическая симуляция · Не для медицинских решений</footer>
</main><script src="/game/app.js" defer></script></body></html>"""

CSS = """*{box-sizing:border-box} [hidden]{display:none!important} :root{color-scheme:light;--text:#182d3b;--muted:#526b7a;--teal:#086e68;--line:#dbe6e9;--paper:#fff;--background:#f1f5f7;--navy:#091b2b}
body{margin:0;background:var(--background);color:var(--text);font:15px/1.5 system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}button,input,select{font:inherit}button{cursor:pointer}button:disabled{cursor:not-allowed;opacity:.45}button:focus-visible,input:focus-visible,select:focus-visible,summary:focus-visible,a:focus-visible{outline:3px solid #f0a53a;outline-offset:3px}
.app{max-width:1540px;margin:0 auto;padding:0 32px 24px}.top{height:78px;display:flex;align-items:center;justify-content:space-between;gap:16px;border-bottom:1px solid var(--line)}.brand{display:flex;gap:12px;align-items:center;color:inherit;text-decoration:none;font-weight:750;font-size:17px}.brand small{display:block;color:var(--muted);font-size:11px;font-weight:500}.brand-mark{background:var(--teal);color:white;border-radius:14px;width:40px;height:40px;display:grid;place-items:center;font-size:25px}.tag{color:#285a59;background:#e3efed;border:1px solid #c5dbd7;padding:5px 10px;border-radius:999px;font-size:12px;font-weight:650;white-space:nowrap}.kicker{font-size:12px;letter-spacing:.08em;text-transform:uppercase;color:var(--teal);font-weight:750}h1{font-size:clamp(29px,3.4vw,43px);line-height:1.1;letter-spacing:-.04em;margin:4px 0 0}h2{font-size:19px;line-height:1.3;margin:0 0 10px}h3{font-size:15px;margin:0 0 10px}p{margin:0 0 12px}small,.fine{font-size:12px;color:var(--muted)}.muted{color:var(--muted)}.notice{background:#eff6f5;border-radius:10px;padding:14px;color:#345651;font-size:13px}
.login{display:grid;grid-template-columns:1.1fr 1fr;max-width:1050px;margin:36px auto;min-height:510px;border:1px solid var(--line);border-radius:22px;overflow:hidden;background:white;box-shadow:0 18px 50px #12333c0b}.login-intro{background:var(--navy);color:#fff;padding:37px;position:relative;min-height:510px;overflow:hidden}.login-intro h1{font-size:clamp(38px,5vw,61px);position:relative;z-index:1}.login-intro p{max-width:260px;position:relative;z-index:1;color:#d4e9ee;margin-top:16px}.login-intro .kicker{color:#8ee4d8;position:relative;z-index:1}.login-intro img{position:absolute;bottom:-35px;right:-35px;height:89%;width:auto;max-width:65%;object-fit:contain;opacity:.8}.login-card{align-self:center;padding:45px;max-width:480px}.login-card h2{font-size:30px;letter-spacing:-.04em}.login-card form{margin:22px 0}.login-card .notice{margin:0}
form{display:grid;gap:8px;min-width:0}label{font-size:13px;font-weight:700;margin-top:5px}input,select{min-width:0;width:100%;padding:10px 12px;background:white;color:var(--text);border:1px solid #b7cbd2;border-radius:9px;min-height:42px}input[type=range]{padding:0;border:0;accent-color:var(--teal)}button{min-height:40px;border:1px solid transparent;border-radius:9px;padding:9px 13px;font-weight:650;color:var(--text);background:white}.primary{display:flex;align-items:center;justify-content:center;gap:12px;background:var(--teal);color:white;border-color:var(--teal);margin-top:10px;padding:12px}.primary:hover{background:#095651}.secondary{background:#edf5f5;color:#185e5a;border-color:#d4e5e3}.quiet,.text-button{background:transparent;color:var(--teal);border-color:transparent}.quiet:hover,.text-button:hover{background:#eaf3f3}.text-button{padding:3px 5px;min-height:34px;font-size:13px;white-space:nowrap}
#status:not(:empty){padding:10px 14px;margin:12px 0;background:#e5f2ed;border:1px solid #b6d9ca;border-radius:9px;color:#145a45;overflow-wrap:anywhere}#status.error{background:#fff0ed;border-color:#f0bfb4;color:#842f22}#status[aria-busy=true]{color:#3d5a69;background:#e8eef1}
.session{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:18px 0}.session strong{display:block;overflow-wrap:anywhere}.session-actions{display:flex;gap:6px;flex-shrink:0}.layout{display:grid;grid-template-columns:190px minmax(0,1fr);gap:24px}.nav{display:flex;flex-direction:column;align-self:start;gap:5px;position:sticky;top:12px}.nav button{text-align:left;background:transparent;color:var(--muted);display:flex;gap:10px;align-items:center;min-height:45px}.nav button[aria-current=page]{background:#dcecea;color:#075f59;border-color:#c8dfda}.nav button:hover{background:#e7eff1}.nav button span:first-child{font-size:21px;line-height:1}.nav .count{margin-left:auto;min-width:23px;text-align:center;background:#d1e3e0;border-radius:20px;font-size:12px;padding:1px 5px}.nav-note{border-top:1px solid var(--line);padding:17px 7px;margin-top:17px;color:var(--muted);font-size:12px}.content{min-width:0}.view-title{display:flex;align-items:center;justify-content:space-between;gap:12px;margin:7px 0 19px}.panel{border:1px solid var(--line);border-radius:15px;background:white;padding:20px;min-width:0;box-shadow:0 3px 12px #12333c06}.view>.panel+.panel{margin-top:14px}.timeline{margin-bottom:16px;padding:16px 20px}.timeline-head,.timeline-foot,.section-heading{display:flex;align-items:center;justify-content:space-between;gap:10px}.timeline-head strong{display:block;font-size:18px;font-variant-numeric:tabular-nums}.time-controls{display:flex;gap:8px}.time-controls button{min-width:42px}.timeline select{margin-top:12px}.timeline-track{display:flex;align-items:center;gap:6px;overflow:auto;padding:9px 2px;min-height:36px}.timeline-track button{flex:1 0 18px;min-height:16px;height:16px;padding:0;border-radius:3px;background:#d1e1e4;border:1px solid #bacdd1}.timeline-track button[aria-pressed=true]{background:#087d73;border-color:#087d73}.timeline-foot{font-size:12px;color:var(--muted)}
.body-layout{display:grid;grid-template-columns:minmax(0,1.3fr) minmax(265px,1fr);gap:16px;align-items:start}.section-heading{margin-bottom:10px}.section-heading h2,.section-heading h3{margin:0}.section-heading p{margin:4px 0 0;font-size:13px;color:var(--muted)}.body-map{position:relative;width:100%;max-width:370px;margin:0 auto;background:var(--navy);border-radius:14px;overflow:hidden;aspect-ratio:2/3}.body-map img{display:block;width:100%;height:100%;object-fit:contain}.hotspots{position:absolute;inset:0}.hotspot{position:absolute;transform:translate(-50%,-50%);display:grid;place-items:center;width:auto;min-width:43px;padding:6px 8px;min-height:40px;border-radius:999px;white-space:nowrap;border:2px dashed #a8c1d2;background:#102b40df;color:#d8eaf3;font-size:12px;box-shadow:0 0 0 3px #091b2b80}.hotspot.present{background:#07786f;border:2px solid #9af5de;color:white}.hotspot[aria-pressed=true]{outline:3px solid #f4bb60;outline-offset:3px}.hotspot:hover{filter:brightness(1.2)}.hotspot.genome{left:15%;top:8%}.hotspot.neural{left:50%;top:8%}.hotspot.lung{left:73%;top:23%}.hotspot.heart{left:38%;top:29%}.hotspot.liver{left:32%;top:38%}.hotspot.kidney{left:69%;top:44%}.hotspot.support{left:51%;top:72%}.legend{display:flex;flex-wrap:wrap;gap:12px;margin:12px 0 4px;font-size:12px;color:var(--muted)}.dot{display:inline-block;width:11px;height:11px;border:1px dashed #617f8c;border-radius:50%;vertical-align:-1px;margin-right:3px}.dot.active{background:var(--teal);border:1px solid var(--teal)}.organ-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(115px,1fr));gap:8px}.organ{background:#f5f9f9;border:1px solid #dce9e9;border-radius:10px;text-align:left;min-width:0;padding:10px;overflow-wrap:anywhere}.organ[aria-pressed=true]{background:#e0f2ed;border:2px solid var(--teal);padding:9px}.organ strong,.organ small{display:block}.organ strong{font-size:14px}.organ .organ-symbol{font-size:19px;color:var(--teal)}.inspector h2{font-size:18px}.organ-head{display:flex;align-items:center;gap:10px;margin:10px 0 12px}.organ-icon{display:grid;place-items:center;width:48px;height:48px;border-radius:12px;background:#e2f0ee;color:var(--teal);font-size:25px;flex-shrink:0}.organ-head h3{font-size:21px;margin:0}.metrics{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;margin:12px 0}.metric{background:#eff5f6;border-radius:9px;padding:11px;min-width:0}.metric strong{display:block;font-size:22px;line-height:1.3;font-variant-numeric:tabular-nums}.metric small{display:block}.meter{display:block;width:100%;height:8px;accent-color:var(--teal);margin:6px 0 14px}.ticks{display:flex;gap:4px;align-items:end;height:48px;margin:5px 0 8px}.tick{flex:1;min-width:0;height:100%;background:var(--teal);border-radius:3px}.tick-cell{display:flex;flex:1;height:100%;flex-direction:column;align-items:center;justify-content:center;min-width:0}.ticks progress{width:100%;height:9px;accent-color:var(--teal)}.connections,#editor{border-top:1px solid var(--line);padding-top:16px;margin-top:16px}.connection{padding:7px 0;overflow-wrap:anywhere;font-size:13px;border-bottom:1px solid #e9f0f1}.value-row,.date-row{display:grid;grid-template-columns:minmax(0,1fr) 76px;gap:8px;align-items:center}.date-row{grid-template-columns:minmax(0,1fr) auto}.date-row button{font-size:12px}.narrow{max-width:650px}details{padding:7px 0;color:var(--muted)}summary{cursor:pointer;font-size:13px;font-weight:650}details label{display:block}article.record{border-top:1px solid var(--line);padding:14px 0;display:flex;gap:12px;align-items:center;justify-content:space-between;flex-wrap:wrap}article.record>div:first-child{flex:1;min-width:0;overflow-wrap:anywhere}article.record h3{margin:0 0 3px}.record-actions{display:flex;gap:7px;flex-wrap:wrap}.record .tag{display:inline-block}.review-flow{display:flex;gap:8px;flex-wrap:wrap;margin-bottom:14px}.review-flow span{flex:1;min-width:125px;background:#eaf3f3;color:#225752;border-radius:10px;padding:12px;font-size:13px;font-weight:650}.state-pending,.state-submitted{background:#fff3d9;color:#705117;border-color:#eedbac}.state-blocked{background:#fee9e6;color:#88352f;border-color:#f1c6c0}.difference{margin:12px 0;border-top:1px solid var(--line);padding-top:12px}.difference ul{padding-left:20px;overflow-wrap:anywhere}dl{display:grid;grid-template-columns:minmax(105px,.35fr) minmax(0,1fr);gap:8px 14px;margin:12px 0}dt{color:var(--muted);font-size:13px}dd{margin:0;overflow-wrap:anywhere;font-size:13px;font-family:ui-monospace,monospace}pre{background:#eef4f5;padding:12px;border-radius:8px;white-space:pre-wrap;overflow-wrap:anywhere;max-height:360px;overflow:auto;font-size:12px}.sr{position:absolute;width:1px;height:1px;padding:0;margin:-1px;overflow:hidden;clip:rect(0,0,0,0);white-space:nowrap;border:0}footer{text-align:center;color:var(--muted);font-size:12px;padding:25px 0 0}
@media(max-width:1120px){.app{padding:0 22px 22px}.layout{grid-template-columns:156px minmax(0,1fr);gap:14px}.nav button{padding:8px;gap:6px;font-size:13px}.panel{padding:16px}.body-layout{gap:12px;grid-template-columns:minmax(0,1fr) minmax(245px,1fr)}.body-map{max-width:335px}}
@media(max-width:850px){.layout{display:block}.nav{position:static;display:flex;flex-direction:row;overflow-x:auto;padding:0 0 8px;gap:6px}.nav button{white-space:nowrap;min-height:42px}.nav-note{display:none}.body-layout{grid-template-columns:minmax(0,1fr) minmax(240px,1fr)}.login-card{padding:30px}.login-intro{padding:24px}.login-intro img{right:-20px}}
@media(max-width:620px){.app{padding:0 12px 18px}.top{height:66px}.brand{font-size:14px}.brand-mark{width:32px;height:32px;border-radius:10px}.brand small{font-size:10px}.top>.tag{font-size:10px;white-space:normal;text-align:center}.login{display:block;margin:18px 0}.login-intro{min-height:250px;padding:24px}.login-intro h1{font-size:42px}.login-intro p{max-width:58%;font-size:13px}.login-intro img{height:100%;right:0;bottom:-12px;opacity:.6}.login-card{padding:24px;max-width:none}.body-layout{display:block}.inspector{margin-top:12px}.body-map{max-width:320px}.view-title{margin:10px 0 12px;flex-wrap:wrap}.view-title>.tag{white-space:normal;overflow-wrap:anywhere;max-width:100%}.view-title h1{font-size:29px}.panel{padding:14px}.timeline-foot{align-items:flex-start;flex-wrap:wrap}.session{padding:12px 0}.session-actions button{padding:8px;font-size:12px}.session .kicker{font-size:10px}.timeline-head strong{font-size:15px}.nav button{min-height:44px}.hotspot{min-width:44px;min-height:44px}.record-actions{width:100%}dl{grid-template-columns:1fr;gap:3px}dd{margin-bottom:6px}}
.growth-shortcut{display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:16px}.growth-shortcut strong{display:block;font-size:19px}.growth-shortcut .primary{margin:0}.life-hero{display:grid;grid-template-columns:minmax(180px,0.85fr) minmax(0,1fr);gap:22px;align-items:center}.life-art{aspect-ratio:1;max-width:340px;width:100%;margin:auto;border-radius:14px;background:#091b2b url("/game/development.webp") no-repeat;background-size:300% 200%}.life-cell{background-position:0 0}.life-division{background-position:50% 0}.life-embryo{background-position:100% 0}.life-fetus{background-position:0 100%}.life-newborn{background-position:50% 100%}.life-child{background-position:100% 100%}.life-adult{background-image:url("/game/body.webp");background-size:contain;background-position:center}.life-summary h2{font-size:clamp(25px,3vw,34px);margin:8px 0 14px}.life-roadmap{display:grid;grid-template-columns:repeat(auto-fit,minmax(145px,1fr));gap:8px}.life-step{display:flex;flex-direction:column;align-items:flex-start;text-align:left;background:#f3f7f7;border:1px solid #dbe6e9;min-height:90px;padding:12px;gap:4px}.life-step.done{background:#e0f2ed;border-color:#b3d9cf}.life-step[aria-current=step]{border:2px solid var(--teal);padding:11px}.life-step:disabled{opacity:1;color:#566f78;background:#f1f5f7;cursor:default}.life-step small{font-weight:500}.life-chips{display:flex;gap:6px;flex-wrap:wrap;margin:8px 0 16px}.life-chips .tag{white-space:normal}.life-links{max-height:220px;overflow:auto;padding:0 0 0 20px;font-size:13px}.life-preview-head{font-size:21px;margin-bottom:6px}#development-status{font-weight:650;margin:12px 0}.life-preview-counts{display:flex;gap:12px;flex-wrap:wrap;color:var(--muted);font-size:13px}.life-retired{background:#fcebe6;color:#8c3025;border-color:#e7c7be}.life-roadmap button:not(:disabled):hover{border-color:var(--teal)}
@media(max-width:850px){.nav{flex-wrap:wrap;overflow:visible}.nav button{flex:0 1 auto}.nav-note{display:none}}
@media(max-width:620px){.life-hero{grid-template-columns:1fr;gap:12px}.life-art{max-width:240px}.growth-shortcut{flex-wrap:wrap}.growth-shortcut .primary{width:100%}.life-roadmap{grid-template-columns:repeat(2,minmax(0,1fr))}.life-step{min-height:80px}.nav button{font-size:12px;padding:6px 8px}}
@media(prefers-reduced-motion:reduce){*{scroll-behavior:auto!important;animation:none!important;transition:none!important}}"""

JS = r"""'use strict';
const q=id=>document.getElementById(id);
const models={
 genome:['Геном','✳','Исходная информация модели. В учебном движке задаёт базовый сигнал.'],
 neural:['Нервная система','⌘','Преобразует входящий сигнал по условной квадратичной функции.'],
 lung:['Лёгкие','◈','Смешивает условный входящий сигнал с исходным уровнем.'],
 heart:['Сердце','♥','Преобразует сигнал по нелинейной функции учебной модели.'],
 liver:['Печень','◆','Сглаживает сигнал по условной функции насыщения.'],
 kidney:['Почки','◐','Ослабляет условный сигнал в зависимости от параметра связи.'],
 support:['Опорная система','▥','Усредняет входящий и внутренний сигналы.'],
 cellular:['Группа клеток','✣','Условная модель роста группы клеток.'],
 placenta:['Плацентарная связь','◉','Временная модель поддержки до рождения.'],
 circulation:['Кровообращение','↔','Модель обмена сигналами между компонентами.'],
 digestive:['Пищеварительная система','◈','Условная модель преобразования входа.'],
 skin:['Кожа','◇','Условная модель барьера.'],
 muscle:['Мышцы','◆','Условная модель реакции на движение.'],
 immune:['Иммунная система','✚','Условная модель обратной связи защиты.'],
 endocrine:['Эндокринная система','✧','Условная модель регуляции сигналов.'],
 sensory:['Органы чувств','◉','Условная модель восприятия входящих сигналов.'],
 reproductive:['Репродуктивная система','◌','Условная модель взаимодействия с регуляцией.']
};
const pinNames={genome:'ДНК',neural:'Мозг',lung:'Лёгкие',heart:'Сердце',liver:'Печень',kidney:'Почки',support:'Опора'};
const labels={pending:'Ожидает спринт',submitted:'Спринт и Review',applied:'Проверено и сохранено',blocked:'Заблокировано'};
let localAI=false,authorDraft=null;
let twin='',token='',selected=null,development=null,stageDraft=null,physiologyDraft=null,physiologyCatalog=null,scenarios=[],history=[],choices=[],selectedNode=null,selectedModel='genome',view='organism',busy=false,editingId=null,draftId=null,observationId=null;
const root=()=>'/v1/twins/'+encodeURIComponent(twin)+'/game';
const status=(s,err=false)=>{q('status').textContent=s;q('status').classList.toggle('error',err);};
const element=(tag,text,cls)=>{const e=document.createElement(tag);if(text!==undefined)e.textContent=text;if(cls)e.className=cls;return e;};
function option(select,value,label){const o=element('option',label);o.value=value;select.append(o);}
function button(text,fn,cls='secondary'){const b=element('button',text,cls);b.type='button';b.onclick=wrapped(fn);return b;}
function modelName(module){return models[module]?.[0]||module;}
for(const [module,[label]] of Object.entries(models))if(!Array.from(q('model').options).some(o=>o.value===module))option(q('model'),module,label);
function nodeName(id,node){return modelName(node.module)+(id===node.module?'':' · '+id);}
function snapshotLabel(s){return (s.mode==='observed'?'Наблюдение':'Симуляция')+' · '+formatTime(s.time);}
function formatTime(s){const date=new Date(s);return Number.isNaN(+date)?s:date.toLocaleString('ru-RU',{timeZone:'UTC',dateStyle:'medium',timeStyle:'short'})+' UTC';}
function fraction(v){return typeof v==='number'&&Number.isFinite(v)?v.toFixed(2):'—';}
function addDay(s){const date=new Date(s);if(Number.isNaN(+date))throw Error('INVALID_TIME');date.setUTCDate(date.getUTCDate()+1);return date.toISOString();}
const diagnostic={DEVELOPMENT_ALREADY_REQUESTED:'Этот этап уже передан агентам. Обнови состояние.',DEVELOPMENT_BASE_REQUIRED:'Выбери начальную клетку или проверенный этап курса.',DEVELOPMENT_COMPLETE:'Все этапы курса пройдены.',DEVELOPMENT_TIME_PAST:'Время исправления вышло за границы следующего этапа.',UNAUTHORIZED:'Ключ отсутствует, отозван или недействителен.',FORBIDDEN:'Этому ключу не разрешён запрошенный доступ.',INVALID_TIME:'Проверь дату и время UTC.',INVALID_SCENARIO_BASE:'Выбери время не раньше исходного снимка.',OBSERVATION_OUTSIDE_SCOPE:'Ключ источника не разрешает эту модель.',SCENARIO_NOT_APPLIED:'Сценарий ещё не прошёл проверки.',GAME_SCENARIO_QUOTA:'Достигнут лимит сценариев.',NO_REVIEWED_SCENARIO:'Пока нет утверждённого сценария.',SYNTHETIC_NODE_ID_REQUIRED:'Идентификатор должен соответствовать типу модели.',UNAPPROVED_ORGAN:'Эта модель не поддерживает игровые изменения.',UNAPPROVED_ORGAN_LINK:'Эта связь не поддерживается в учебной модели.',SESSION_FAILED:'Не удалось открыть двойника. Проверь ключ и идентификатор.',NETWORK_ERROR:'Связь с сервером прервана. Можно повторить запрос.'};
async function call(path,method='GET',body=null,credential=token){
 let r;try{r=await fetch(path,{method,headers:{Authorization:'Bearer '+credential,...(body?{'Content-Type':'application/json'}:{})},...(body?{body:JSON.stringify(body)}:{}),cache:'no-store',redirect:'error'});}catch(e){throw Error('NETWORK_ERROR');}
 let data;try{data=await r.json();}catch(e){throw Error('REQUEST_FAILED');}
 if(!r.ok)throw Error(data.error||'HTTP_'+r.status);return data;
}
const wrapped=fn=>async e=>{e?.preventDefault();if(busy)return;busy=true;q('status').setAttribute('aria-busy','true');try{await fn();}catch(err){status('Операция остановлена: '+(diagnostic[err.message]||err.message),true);}finally{busy=false;q('status').setAttribute('aria-busy','false');}};
function showView(name,focus=true){
 view=name;for(const panel of document.querySelectorAll('.view'))panel.hidden=panel.id!=='view-'+name;
 for(const b of document.querySelectorAll('.nav button')){if(b.dataset.view===name)b.setAttribute('aria-current','page');else b.removeAttribute('aria-current');}
 if(name!=='architect'){q('admin-token').value='';q('architecture-result').replaceChildren();}
 if(focus)q('view-'+name).querySelector('h1').focus();
}
for(const b of document.querySelectorAll('.nav button'))b.onclick=wrapped(()=>showView(b.dataset.view));
function resetSession(){
 twin='';token='';selected=null;development=null;stageDraft=null;physiologyDraft=null;physiologyCatalog=null;scenarios=[];history=[];choices=[];selectedNode=null;selectedModel='genome';editingId=null;draftId=null;observationId=null;
 localAI=false;authorDraft=null;q('local-runtime-status').hidden=true;q('local-runtime-status').textContent='';q('workspace').hidden=true;q('login').hidden=false;q('twin').value='synthetic-person';q('token').value='';q('source-token').value='';q('admin-token').value='';
 for(const id of ['physiology-models','physiology-sources','organ-grid','hotspots','organ-detail','links','scenarios','history-list','simulation-list','compare-result','technical','technical-graph','architecture-result','timeline-track','development-roadmap','development-preview','development-counts','history','compare-a','compare-b','source-node','input-node','technical-scenario'])q(id).replaceChildren();
 for(const id of ['physiology-stage','physiology-scope','physiology-path','session-name','snapshot-time','detail','mode','node-count','pending-count','history-limit','development-current','development-description','development-status','development-progress','development-shortcut-title'])q(id).textContent='';
 q('physiology-form').reset();q('physiology-form').hidden=true;q('edit').reset();q('observe').reset();q('architecture').reset();q('editor').hidden=true;q('node-details').open=false;
}
function setValuePair(id,value){q(id).value=value;q(id+'-slider').value=value;}
for(const id of ['gain','level','signal']){
 q(id).oninput=()=>{if(q(id).validity.valid&&q(id).value!=='')q(id+'-slider').value=q(id).value;};
 q(id+'-slider').oninput=()=>q(id).value=q(id+'-slider').value;
}
function nextId(module){if(!selected.graph.nodes[module])return module;for(let i=1;i<=99;i++)if(!selected.graph.nodes[module+'-'+i])return module+'-'+i;throw Error('ORGAN_LIMIT');}
function requireClosedEditor(){if(!q('editor').hidden)throw Error('Сначала отправь или отмени открытое изменение.');}
function selectModel(module,node=null,origin=null){
 requireClosedEditor(); selectedModel=module;selectedNode=node; q('editor').hidden=true;renderOrgan();renderMap();renderOrganList();
 if(origin)q(origin).querySelector('[aria-pressed=true]')?.focus();
}
function startEdit(module,ident=null){
 if(!models[module])throw Error('UNAPPROVED_ORGAN');
 const source=ident?selected.graph.nodes[ident]:null;editingId=ident;
 q('editor').hidden=false;q('edit-title').textContent=source?'Предложить исправление':'Добавить модель';
 q('model').disabled=Boolean(source);q('model').value=module;q('node').value=source?ident:nextId(module);q('node').readOnly=Boolean(source);
 q('node-details').open=false;setValuePair('level',source?.params.level??0.5);setValuePair('gain',source?.params.gain??0.5);
 q('input-node').value='';q('time').value=development?.current&&source?selected.time:addDay(selected.time);(source?q('level'):q('model')).focus();
}
q('model').onchange=()=>{if(!q('model').disabled&&selected)q('node').value=nextId(q('model').value);};
q('cancel-edit').onclick=wrapped(()=>{q('editor').hidden=true;q('organ-detail').querySelector('button')?.focus();});
q('add-model').onclick=wrapped(()=>{const module=Object.keys(models).find(m=>!Object.values(selected.graph.nodes).some(n=>n.module===m))||'heart';selectModel(module);startEdit(module);});
q('day').onclick=wrapped(()=>{q('time').value=addDay(q('time').value);});
function renderMap(){
 const box=q('hotspots');box.replaceChildren();
 for(const module of Object.keys(pinNames)){
  const name=models[module][0];
  const ids=Object.keys(selected.graph.nodes).filter(id=>selected.graph.nodes[id].module===module);
  const b=button(pinNames[module],()=>selectModel(module,ids.includes(selectedNode)?selectedNode:ids[0]||null,'hotspots'),'hotspot '+module+(ids.length?' present':''));
  b.title=name+(ids.length?' · '+ids.length+' модель(и)':' · можно добавить');b.setAttribute('aria-label',name+(ids.length?' — модель есть':' — можно добавить'));b.setAttribute('aria-pressed',String(selectedModel===module));box.append(b);
 }
}
function renderOrganList(){
 const box=q('organ-grid');box.replaceChildren();
 for(const [id,node] of Object.entries(selected.graph.nodes)){
  const b=button('',()=>selectModel(node.module,id,'organ-grid'),'organ');b.setAttribute('aria-pressed',String(selectedNode===id));
  b.append(element('span',models[node.module]?.[1]||'◇','organ-symbol'),element('strong',nodeName(id,node)),element('small',id));box.append(b);
 }
}
function renderOrgan(){
 const box=q('organ-detail');box.replaceChildren();
 const n=selectedNode?selected.graph.nodes[selectedNode]:null;const model=models[selectedModel];
 const title=element('div',undefined,'organ-head');title.append(element('span',model?.[1]||'◇','organ-icon'),element('h3',n?nodeName(selectedNode,n):modelName(selectedModel)));box.append(title);
 const knowledge=n&&selected.physiology?.nodes?.[selectedNode];
 box.append(element('p',knowledge?.mechanism||model?.[2]||'Сохранённый компонент прежнего формата.','muted'));
 if(knowledge){box.append(physiologyMetrics(knowledge),button('Открыть физиологию',()=>showView('physiology')));}
 if(!n){box.append(element('p','В этом снимке модель ещё не существует.','notice'),button('＋ Добавить эту модель',()=>startEdit(selectedModel),'primary'));return;}
 const values=selected.simulation?.ticks;const last=values?.[values.length-1]?.[selectedNode];
 const metrics=element('div',undefined,'metrics');
 for(const [key,value] of [['Исходный сигнал',n.params?.level],['Влияние связей',n.params?.gain]]){
  const m=element('div',undefined,'metric');m.append(element('small',key),element('strong',fraction(value)));metrics.append(m);
 }
 const legacy=element('details');legacy.append(element('summary','Прежняя модель условных сигналов'),metrics);box.append(legacy);
 if(typeof last==='number'){
  legacy.append(element('h3','Расчётный сигнал: '+fraction(last)));const meter=element('progress',undefined,'meter');meter.max=1;meter.value=last;meter.setAttribute('aria-label','Расчётный сигнал');legacy.append(meter);
  const ticks=element('div',undefined,'ticks');for(const [i,row] of values.entries()){const cell=element('div',undefined,'tick-cell');const bar=element('progress');bar.max=1;bar.value=row[selectedNode];bar.title='Шаг '+i+': '+fraction(row[selectedNode]);bar.setAttribute('aria-label',bar.title);cell.append(element('small',fraction(row[selectedNode])),bar);ticks.append(cell);}legacy.append(ticks,element('small','Условные шаги расчёта · без медицинских единиц.'));
 }else legacy.append(element('p','Расчётный сигнал недоступен для этого снимка.','muted'));
 if(model&&n.kind==='organ-model')box.append(button('Предложить исправление',()=>startEdit(selectedModel,selectedNode),'primary'));
 if(localAI&&development?.current&&n.kind==='organ-model'){
  const ai=button('Поручить ИИ изменение модели',async()=>{
   requireClosedEditor();const body={base:selected.id,node:selectedNode};
   authorDraft=retryId(authorDraft,body);status('ИИ выбирает новый учебный параметр…');
   const answer=await call('/local-runtime/author','POST',{...body,request_id:authorDraft.id});
   authorDraft=null;await refresh();showView('scenarios');
   status('ИИ предложил '+Object.entries(answer.patch).map(([k,v])=>k+' = '+v).join(', ')+'. Сценарий передан двум Review-агентам.');
  });ai.id='ai-author';box.append(ai);
 }
}
const physLabels={heart_rate:'Частота сокращений',stroke_volume:'Объём одного сокращения',cardiac_output:'Объём крови за минуту',ejection_fraction:'Доля изгнания',mean_pressure:'Среднее давление в модели',arterial_oxygen_content:'Содержание кислорода в артериальной крови',oxygen_delivery:'Доставка кислорода',venous_oxygen_content:'Содержание кислорода в венозной крови',oxygen_extraction:'Доля извлечённого кислорода',minute_ventilation:'Минутная вентиляция',alveolar_ventilation:'Альвеолярная вентиляция',renal_plasma_flow:'Поток плазмы через почки',filtration:'Фильтрация',water_return:'Обратное всасывание воды',urine_flow:'Поток мочи в модели',water_balance:'Баланс воды в модели',initial_nutrient:'Количество вещества в кишечнике',absorbed:'Всосавшееся вещество',remaining_in_gut:'Осталось в кишечнике',stored_glucose_equivalent:'Условное хранение глюкозного эквивалента',released_glucose_equivalent:'Условный выход глюкозного эквивалента',illustrative_regulatory_drive:'Условная обратная связь',illustrative_tissue_transfer:'Условный перенос в ткани',reference_pool_remaining:'Осталось в условном резервуаре',skin_heat_loss:'Теплоотдача кожи',net_heat:'Баланс тепла',reference_force:'Сила',joint_moment:'Момент силы',reference_section_stress:'Напряжение в условном сечении'};
Object.assign(physLabels,{gene_expression_index:'Условная активность генов',cell_growth_index:'Индекс роста клеток',cell_activity_index:'Индекс активности клеток',placental_exchange_index:'Индекс плацентарного обмена',pump_index:'Индекс насосной функции',transport_index:'Индекс переноса',air_ventilation_index:'Индекс воздушной вентиляции',filtration_index:'Индекс фильтрации',reabsorption_index:'Индекс обратного всасывания',outflow_index:'Индекс выхода',absorption_index:'Индекс всасывания',unabsorbed_index:'Невсосавшаяся условная доля',storage_index:'Индекс накопления',release_index:'Индекс высвобождения',feedback_index:'Индекс обратной связи',signal_processing_index:'Индекс обработки сигналов',transduction_index:'Индекс преобразования стимула',barrier_index:'Индекс барьера',exchange_index:'Индекс обмена',contraction_index:'Индекс сокращения',support_index:'Индекс опоры',innate_filter_index:'Условный врождённый фильтр',adaptive_filter_index:'Условный адаптивный фильтр',unfiltered_index:'Нефильтрованная условная доля',regulation_index:'Индекс регуляции'});
Object.assign(physLabels,{coupled_expression:'Активность экспрессии',coupled_growth:'Сигнал роста',coupled_neural:'Нервная регуляция',coupled_sensory:'Сенсорный сигнал',coupled_endocrine:'Регуляция водного баланса',coupled_reproductive:'Репродуктивная регуляция',coupled_barrier:'Кожный барьер',coupled_muscle:'Механическое возбуждение',coupled_support:'Опорная нагрузка',coupled_innate:'Врождённое удаление воздействия',coupled_adaptive:'Адаптивное удаление воздействия',coupled_pump:'Суммарный поток насоса',coupled_pulmonary_flow:'Лёгочный поток',coupled_fetal_bypass:'Условный внутриутробный шунт',coupled_placental_flow:'Плацентарный поток',coupled_filtration:'Фильтрация воды',coupled_reabsorbed:'Возврат воды',coupled_water_out:'Выведение воды',coupled_ventilation:'Воздушная вентиляция',coupled_exchange:'Плацентарный обмен',pool_oxygen:'Резервуар кислорода',pool_co2:'Резервуар CO₂',pool_water:'Резервуар воды',pool_nutrient:'Резервуар питательных веществ',pool_challenge:'Условное воздействие',pool_blood:'Резервуар кровотока',coupled_inactive:'Нет активного обмена'});
Object.assign(physLabels,{coupled_oxygen_supply:'Поступление кислорода',coupled_co2_removed:'Удаление CO₂',coupled_oxygen_distributed:'Передача кислорода тканям',coupled_absorbed:'Всасывание вещества',coupled_unabsorbed:'Невсосавшееся вещество',coupled_portal_input:'Поступление через воротную связь',coupled_nutrient_release:'Высвобождение вещества',coupled_water_loss:'Потеря воды',coupled_barrier_clearance:'Барьерное удаление воздействия',coupled_exposure_received:'Поступившее воздействие',coupled_oxygen_used:'Использование кислорода',coupled_visual:'Условный зрительный сигнал',coupled_auditory:'Условный слуховой сигнал',coupled_vestibular:'Условный сигнал равновесия',coupled_attention:'Условная обработка внимания',coupled_memory:'Условное удержание сигнала',pool_heat:'Резервуар модельного тепла',coupled_heat_loss:'Отвод модельного тепла'});
const physProfiles={rest:'Покой',activity:'Движение','warm-room':'Теплообмен',absorption:'Всасывание питательных веществ'};
function physiologyMetrics(node){
 const block=element('div');const rows=Object.entries(node.quantities||{});
 if(!rows.length){block.append(element('p','Качественный механизм: численная модель для этого состояния пока не валидирована.','fine'));return block;}
 const render=(subset)=>{const grid=element('div',undefined,'metrics');for(const [key,qv] of subset){const item=element('div',undefined,'metric');item.append(element('small',physLabels[key]||key),element('strong',Number(qv.value).toLocaleString('ru-RU',{maximumFractionDigits:4})+' '+qv.unit));grid.append(item);}block.append(grid);};if(node.coupled_proof){const v3=rows.filter(([k])=>k.startsWith('coupled_')||k.startsWith('pool_'));const legacy=rows.filter(([k])=>!k.startsWith('coupled_')&&!k.startsWith('pool_'));block.append(element('p','Связанный расчёт V3','fine'));render(v3);if(legacy.length){block.append(element('p','Отдельный взрослый эталон V1','fine'));render(legacy);}}else render(rows);return block;
}
function renderPhysiology(){
 const report=selected.physiology;const box=q('physiology-models');box.replaceChildren();q('physiology-sources').replaceChildren();
 q('physiology-stage').textContent=development?.current?.title||'Свободная симуляция';
 q('physiology-form').hidden=development?.current?.id!=='adult';
 if(!report){q('physiology-scope').textContent='Физиологический отчёт недоступен.';q('physiology-path').textContent='';return;}
 q('physiology-scope').textContent=report.profile?'Учебный эксперимент: '+physProfiles[report.profile]+'. '+(report.provenance==='reviewed-artifact'?'Артефакт проверен и сохранён.':'Предпросмотр.'):report.scope==='development-reference-lab'?'Учебные безразмерные индексы этапа (не возрастные медицинские нормы). '+(report.provenance==='reviewed-artifact'?'Артефакт проверен и сохранён.':'Предпросмотр.'):'Механизмы соответствуют текущему этапу. Численные взрослые параметры здесь не применяются.';
 if(report.profile&&Object.hasOwn(physProfiles,report.profile))q('physiology-profile').value=report.profile;
 if(report.coupled_contract){q('physiology-scope').textContent=(report.profile?'Учебный эксперимент: '+physProfiles[report.profile]+'. ':'')+' V3: связанная модель, шесть условных вычислительных шагов; не медицинские величины. '+(report.provenance==='reviewed-artifact'?'Артефакт проверен и сохранён.':'Предпросмотр.');if(report.profile)q('physiology-scope').textContent+=' Взрослая лаборатория V1 показана отдельно как прежний эталон.';}
 if(report.development_contract&&report.profile)q('physiology-scope').textContent+=' Дополнительные индексы — условные доли.';
 q('physiology-path').textContent=report.oxygen_path==='placental'?'Источник обмена газов в учебном графе: плацентарная связь.':report.oxygen_path==='pulmonary'?'Источник обмена газов в учебном графе: лёгкие.':'До формирования системы газообмена или вне определённого этапа.';
 for(const [id,node] of Object.entries(report.nodes||{})){const article=element('section',undefined,'panel');article.append(element('h2',modelName(node.module)),element('p',node.mechanism),physiologyMetrics(node));const src=element('details');src.append(element('summary','Основание и уравнения'));for(const key of node.sources||[]){const item=physiologyCatalog?.sources?.[key];if(item){const v3=report.coupled_contract?physiologyCatalog?.coupled_evidence?.[key]:null;src.append(element('p',item.file+' · стр. '+(v3?.pages||item.mechanism_pages),'fine'));}}if(node.development_inputs&&report.development_contract)src.append(element('p',report.development_contract.formula+'; scale='+report.development_contract.course_scale+'; level='+node.development_inputs.level+'; gain='+node.development_inputs.gain+'; signal='+node.development_inputs.signal,'fine'));for(const [key,v] of Object.entries(node.quantities||{}))src.append(element('p',(physLabels[key]||key)+': '+v.formula,'fine'));article.append(src);box.append(article);}
 if(report.coupled_contract){const ledger=element('section',undefined,'panel');ledger.append(element('h2','Баланс связанных резервуаров V3'),element('p','Начало + поступление = остаток + выход. Внутренние передачи не создают вещество.','fine'));for(const [resource,row] of Object.entries(report.coupled_contract.totals)){ledger.append(element('p',resource+': '+(row[0]+row[1])+' = '+(row[4]+row[5])+' (целые тысячные модельных единиц)','fine'));}const routes=element('details');routes.append(element('summary','Физические маршруты учебной модели'));for(const [a,b,r,v] of report.coupled_contract.routes)routes.append(element('p',modelName(a)+' → '+modelName(b)+': '+r+' '+(v/1000),'fine'));ledger.append(routes);box.prepend(ledger);}
 for(const item of Object.values(physiologyCatalog?.sources||{}))q('physiology-sources').append(element('p',item.file+' · '+item.pages+' стр.','fine'));
}
q('physiology-form').onsubmit=wrapped(async()=>{
 requireClosedEditor();if(development?.current?.id!=='adult')throw Error('PHYSIOLOGY_ADULT_REQUIRED');
 const parent=scenarios.find(s=>s.result?.snapshot===selected.id&&s.status==='applied');if(!parent)throw Error('SCENARIO_NOT_APPLIED');
 const graph={nodes:Object.entries(selected.graph.nodes).map(([key,n])=>({id:key,kind:n.kind,module:n.module,params:n.params})),edges:[...selected.graph.edges]};
 const body={base:selected.id,graph,time:selected.time,parent:parent.id,physiology_profile:q('physiology-profile').value};
 physiologyDraft=retryId(physiologyDraft,body);await call(root()+'/scenarios','POST',{...body,request_id:physiologyDraft.id});physiologyDraft=null;await refresh();showView('scenarios');status('Учебный эксперимент передан агентам.');
});
function renderLinks(){const box=q('links');box.replaceChildren();if(!selected.graph.edges.length){box.append(element('p','Связей пока нет. Их можно добавить вместе с новой моделью.','muted'));return;}
 for(const edge of selected.graph.edges){const a=selected.graph.nodes[edge.from],b=selected.graph.nodes[edge.to];box.append(element('div',nodeName(edge.from,a)+' → '+nodeName(edge.to,b),'connection'));}}
function renderTechnical(){
 const box=q('technical');box.replaceChildren();
 const pairs=[['Двойник',twin],['Снимок',selected.id],['Ветка',selected.branch],['Режим',selected.mode],['Родитель',selected.parent||'—'],['Время',selected.time]];
 for(const [k,v] of pairs)box.append(element('dt',k),element('dd',v));
 q('technical-graph').textContent=JSON.stringify(selected.graph,null,2);q('architecture-result').replaceChildren();
}
async function loadSnapshot(id){
 requireClosedEditor(); const [snap,life]=await Promise.all([call(root()+'/snapshots/'+encodeURIComponent(id)),call(root()+'/development/'+encodeURIComponent(id))]);selected=snap;development=life;
 q('history').value=id;q('snapshot-time').textContent=formatTime(snap.time);q('mode').textContent=snap.mode==='observed'?'Оригинал · наблюдение':'Отдельная симуляция';
 q('detail').textContent=snap.mode==='observed'?'Наблюдаемое состояние':'Проверенный сценарий';
 q('node-count').textContent='Моделей: '+Object.keys(snap.graph.nodes).length;
 const nodes=snap.graph.nodes;
 if(!selectedNode||!nodes[selectedNode])selectedNode=Object.keys(nodes)[0]||null;
 selectedModel=selectedNode?nodes[selectedNode].module:'genome';q('editor').hidden=true;
 q('input-node').replaceChildren();option(q('input-node'),'','Не добавлять');
 for(const [key,node] of Object.entries(nodes))option(q('input-node'),key,nodeName(key,node));
 renderMap();renderOrganList();renderOrgan();renderLinks();renderTechnical();renderTimeline();renderDevelopment();renderPhysiology();
}
const stageLabels={cell:'Одна клетка',division:'Деление клеток',embryo:'Ранний эмбрион',organs:'Формирование органов',fetus:'Развитие плода',birth:'Рождение',infancy:'Младенчество',child:'Детство',teen:'Подростковый этап',adult:'Взрослый организм'};
function stageAge(day){const years=Math.round((day-266)/365);return day===0?'Старт':day<266?'Учебный день '+day:day===266?'Рождение':'≈ '+years+(years===1?' год':' лет')+' после рождения';}
function renderDevelopment(){
 const current=development.current, next=development.next, list=q('development-roadmap'), preview=q('development-preview');
 list.replaceChildren();preview.replaceChildren();q('development-counts').replaceChildren();
 q('development-shortcut-title').textContent=current?current.title:'Свободная симуляция';
 q('development-current').textContent=current?current.title:'Свободная симуляция';
 q('development-description').textContent=current?current.summary:'Выбери исходный снимок с одной клеткой в Машине времени, чтобы начать последовательное развитие.';
 q('development-progress').textContent=current?'Этап '+(development.stages.findIndex(s=>s.id===current.id)+1)+' из '+development.stages.length:'Вне учебного курса';
 const art=current?.illustration; q('development-art').className='life-art life-'+(['cell','division','embryo','fetus','newborn','child','adult'].includes(art)?art:'adult');
 q('development-art').setAttribute('aria-label',current?'Учебный рисунок: '+current.title:'Условный анатомический ориентир');
 for(const [label,value] of [['Моделей',Object.keys(selected.graph.nodes).length],['Связей',selected.graph.edges.length]]){
  const m=element('div',undefined,'metric');m.append(element('small',label),element('strong',String(value)));q('development-counts').append(m);
 }
 for(const [i,s] of development.stages.entries()){
  const saved=development.lineage.find(l=>l.stage===s.id);
  const b=button('',async()=>{if(saved){await loadSnapshot(saved.snapshot);showView('development',false);}},'life-step'+(saved?' done':''));
  b.disabled=!saved; b.append(element('small',(i+1)+'. '+stageAge(s.day)),element('strong',s.title),element('small',saved?'Сохранён':'Запланирован'));
  if(current?.id===s.id)b.setAttribute('aria-current','step');list.append(b);
 }
 const action=q('development-next');action.disabled=true;action.textContent='Развить дальше →';
 if(!current){q('development-status').textContent='Для этого снимка автоматический курс недоступен.';return;}
 if(!next){q('development-status').textContent='Взрослый этап сохранён. Все этапы курса пройдены.';action.textContent='Курс завершён';return;}
 preview.append(element('h3',next.title,'life-preview-head'),element('p',next.summary),element('p',stageAge(next.day)+' · '+formatTime(next.time),'muted'));
 const count=element('div',undefined,'life-preview-counts');count.append(element('span','Моделей: '+next.models),element('span','Связей: '+next.links));preview.append(count);
 for(const [title,ids,cls] of [['Новые модели',next.added,''],['Уходящие модели',next.retired,'life-retired']]){
  if(ids.length){preview.append(element('h3',title));const chips=element('div',undefined,'life-chips');for(const id of ids)chips.append(element('span',modelName(id),'tag '+cls));preview.append(chips);}
 }
 if(next.links_added.length||next.links_retired.length){
  const details=element('details');details.append(element('summary','Изменения связей: +'+next.links_added.length+' / −'+next.links_retired.length));const edges=element('ul',undefined,'life-links');
  for(const [a,b] of next.links_added)edges.append(element('li','+ '+modelName(a)+' → '+modelName(b)));
  for(const [a,b] of next.links_retired)edges.append(element('li','− '+modelName(a)+' → '+modelName(b)));
  details.append(edges);preview.append(details);
 }
 const messages={ready:'Готов к передаче агентам.',pending:'Ожидает спринт. Нажми «Обновить», чтобы проверить статус.',submitted:'Спринт и две проверки ещё выполняются.',applied:'Этап проверен и сохранён.',blocked:'Этап заблокирован. Можно повторить после устранения причины.'};
 q('development-status').textContent=(messages[next.status]||next.status)+(next.error?' · '+next.error:'');
 if(next.status==='applied'){action.disabled=false;action.textContent='Открыть следующий этап →';}
 if(next.status==='ready'||next.status==='blocked'){action.disabled=false;action.textContent=next.status==='blocked'?'Повторить этап →':'Развить дальше →';}
}
q('open-development').onclick=wrapped(()=>showView('development'));
q('development-models').onclick=wrapped(()=>showView('organism'));
q('development-next').onclick=wrapped(async()=>{
 requireClosedEditor();const next=development.next;if(!next)return;
 if(next.status==='applied'){const id=next.result.snapshot;await refresh();await loadSnapshot(id);showView('development',false);status('Открыт проверенный этап.');return;}
 if(!['ready','blocked'].includes(next.status))return;
 const body={base:selected.id};if(next.status==='blocked')stageDraft=null;stageDraft=retryId(stageDraft,body);
 await call(root()+'/development','POST',{...body,request_id:stageDraft.id});stageDraft=null;
 await refresh();showView('development',false);status('Следующий этап передан агентам.');
});
function renderTimeline(){
 const track=q('timeline-track');track.replaceChildren();const actual=[...history].reverse();
 const index=actual.findIndex(s=>s.id===selected?.id);
 q('previous').disabled=index<=0;q('next').disabled=index<0||index===actual.length-1;
 for(const s of actual){const b=button('',()=>loadSnapshot(s.id));b.title=snapshotLabel(s);b.setAttribute('aria-label',b.title);b.setAttribute('aria-pressed',String(s.id===selected?.id));track.append(b);}
}
function navigateTime(offset){const actual=[...history].reverse();const i=actual.findIndex(s=>s.id===selected?.id)+offset;if(i>=0&&i<actual.length)return loadSnapshot(actual[i].id);}
q('previous').onclick=wrapped(()=>navigateTime(-1));q('next').onclick=wrapped(()=>navigateTime(1));q('all-history').onclick=wrapped(()=>showView('history'));
function openHistory(id){return loadSnapshot(id).then(()=>showView('organism'));}
function record(title,subtitle,actions,tag=null){
 const a=element('article',undefined,'record');const info=element('div');info.append(element('h3',title),element('small',subtitle));if(tag)info.append(element('p',tag[0],'tag '+tag[1]));const controls=element('div',undefined,'record-actions');for(const [label,fn] of actions)controls.append(button(label,fn));a.append(info,controls);return a;
}
function renderRecords(){
 const data=q('history-list'),sim=q('simulation-list'),box=q('scenarios');data.replaceChildren();sim.replaceChildren();box.replaceChildren();
 for(const snap of history)data.append(record(snapshotLabel(snap),'Снимок '+snap.id.slice(0,12),[['Открыть снимок',()=>openHistory(snap.id)]]));
 const applied=scenarios.filter(s=>s.status==='applied'&&s.result);
 q('pending-count').textContent=scenarios.filter(s=>['pending','submitted'].includes(s.status)).length;
 q('pending-count').hidden=q('pending-count').textContent==='0';
 for(const s of applied)sim.append(record((s.development?stageLabels[s.development.stage]+' · ':'Сценарий ')+s.id.slice(0,8),'Сохранён отдельно от оригинала',[['Открыть снимок',()=>openHistory(s.result.snapshot)]]));
 if(!applied.length)sim.append(element('p','Пока нет проверенных симуляций.','muted'));
 for(const s of scenarios){
  const actions=s.result&&s.status==='applied'?[['Открыть историю',()=>openHistory(s.result.snapshot)],['Запустить сценарий',async()=>{await call(root()+'/scenarios/'+s.id+'/select','POST',{});status('Сценарий выбран для оператора.');}]]:[];
  const note=s.error?(diagnostic[s.error]||s.error):s.status==='pending'?'Ожидает передачи в Runtime.':s.status==='submitted'?'Решение двух проверяющих ещё не опубликовано.':s.status==='applied'?'Две проверки подтверждены. Сценарий сохранён.':'Проверь диагностику.';
  box.append(record((s.development?stageLabels[s.development.stage]+' · ':'Сценарий ')+s.id.slice(0,8),note,actions,[labels[s.status]||s.status,'state-'+s.status]));
 }
 if(!scenarios.length)box.append(element('p','Пока нет предложений. Выбери модель на карте и предложи изменение.','muted'));
}
async function localRuntimeStatus(){
 const label=q('local-runtime-status');
 try{
  const r=await fetch('/local-runtime/status',{cache:'no-store'});
  if(!r.ok){label.hidden=true;return;}
  const d=await r.json();if(d.mode!=='reference'&&d.mode!=='llm'){label.hidden=true;return;}
  label.textContent=(d.mode==='llm'?'Локальная LLM · отдельные роли':'Учебные автоматические исполнители · без LLM')+
    (d.last_error?' · Ожидает настройки или проверки':' · Runtime подключён');
  label.hidden=false;localAI=d.mode==='llm';if(selected)renderOrgan();
 }catch{label.hidden=true;localAI=false;}
}
async function refresh({forceLatest=false}={}){
 const [data,rows]=await Promise.all([call(root()+'/history'),call(root()+'/scenarios')]);
 if(!data.snapshots.length)throw Error('NO_SNAPSHOT');
 history=data.snapshots;scenarios=rows;
 choices=[...history.map(s=>[s.id,snapshotLabel(s)]),...rows.filter(s=>s.status==='applied'&&s.result).map(s=>[s.result.snapshot,(s.development?stageLabels[s.development.stage]+' · ':'Проверенный сценарий ')+s.id.slice(0,8)])];
 const old=selected?.id;
 for(const id of ['history','compare-a','compare-b']){const select=q(id);select.replaceChildren();for(const [v,l] of choices)option(select,v,l);}
 q('compare-b').value=choices[choices.length-1][0];q('compare-result').replaceChildren();
 q('history-limit').textContent=data.next_before?'Показаны последние 100 снимков по ограничению игрового API.':'';
 q('technical-scenario').replaceChildren();option(q('technical-scenario'),'','Только план оператора');for(const s of rows)if(s.status==='applied'&&s.result)option(q('technical-scenario'),s.id,'Сценарий '+s.id.slice(0,8));
 const target=!forceLatest&&choices.some(c=>c[0]===old)?old:history[0].id;
 await loadSnapshot(target);
 const actual=target===history[0].id?selected:await call(root()+'/snapshots/'+encodeURIComponent(history[0].id));
 q('source-node').replaceChildren();for(const [id,node] of Object.entries(actual.graph.nodes))option(q('source-node'),id,nodeName(id,node));
 q('observed-at').value=new Date().toISOString();renderRecords();await localRuntimeStatus();
}
// Login takes an ephemeral copy before resetting any existing session.
q('connect').onsubmit=wrapped(async()=>{
 const name=q('twin').value,credential=q('token').value;resetSession();twin=name;token=credential;
 try{physiologyCatalog=await call(root()+'/physiology/catalog');await refresh({forceLatest:true});}catch(e){resetSession();q('twin').value=name;throw Error('SESSION_FAILED');}
 q('session-name').textContent=twin;q('login').hidden=true;q('workspace').hidden=false;showView('organism');status('Двойник подключён.');
});
q('disconnect').onclick=wrapped(()=>{resetSession();status('Сеанс завершён. Ключи удалены из памяти страницы.');q('token').focus();});
q('refresh').onclick=wrapped(async()=>{if(!q('editor').hidden)throw Error('Сначала отправь или отмени открытое изменение.');await refresh();status('Состояние обновлено.');});
q('history').onchange=wrapped(async()=>{if(selected&&q('history').value!==selected.id){const target=q('history').value;q('history').value=selected.id;await loadSnapshot(target);}});
function retryId(old,payload){const fingerprint=JSON.stringify(payload);return old?.fingerprint===fingerprint?old:{fingerprint,id:crypto.randomUUID()};}
q('edit').onsubmit=wrapped(async()=>{
 if(!selected)throw Error('NO_SNAPSHOT');
 const id=q('node').value, module=q('model').value, existing=selected.graph.nodes[id];
 if(existing&&id!==editingId)throw Error('Модель с этим идентификатором уже существует.');
 const graph={nodes:Object.entries(selected.graph.nodes).map(([key,n])=>({id:key,kind:n.kind,module:n.module,params:n.params})),edges:[...selected.graph.edges]};
 const node={id,kind:'organ-model',module,params:{level:Number(q('level').value),gain:Number(q('gain').value)}};
 graph.nodes=graph.nodes.filter(n=>n.id!==id);graph.nodes.push(node);
 if(q('input-node').value&&!graph.edges.some(e=>e.from===q('input-node').value&&e.to===id))graph.edges.push({from:q('input-node').value,to:id,relation:'signal'});
 const parent=scenarios.find(s=>s.result?.snapshot===selected.id);
 const body={base:selected.id,graph,time:q('time').value,...(parent?{parent:parent.id}:{})};
 draftId=retryId(draftId,body);const response=await call(root()+'/scenarios','POST',{...body,request_id:draftId.id});draftId=null;q('editor').hidden=true;
 status('Сценарий принят: '+response.id.slice(0,12));await refresh();showView('scenarios');
});
q('observe').onsubmit=wrapped(async()=>{
 requireClosedEditor(); const credential=q('source-token').value;q('source-token').value='';
 const body={observed_at:q('observed-at').value,node:q('source-node').value,measurements:{progress:{value:Number(q('signal').value),unit:'synthetic-unit'}}};
 observationId=retryId(observationId,body);
 await call('/v1/twins/'+encodeURIComponent(twin)+'/observations','POST',{...body,event_id:observationId.id},credential);
 observationId=null;await refresh({forceLatest:true});showView('organism');status('Наблюдение получено.');
});
q('compare-form').onsubmit=wrapped(async()=>{
 const [a,b]=await Promise.all(['compare-a','compare-b'].map(id=>call(root()+'/snapshots/'+encodeURIComponent(q(id).value))));
 const box=q('compare-result');box.replaceChildren();const result=element('div',undefined,'difference');const na=a.graph.nodes, nb=b.graph.nodes;
 const diff=[];for(const id of Object.keys(na))if(!nb[id])diff.push('Удалена: '+nodeName(id,na[id]));
 for(const [id,n] of Object.entries(nb)){const before=na[id];if(!before)diff.push('Добавлена: '+nodeName(id,n));else if(before.module!==n.module||before.kind!==n.kind||JSON.stringify(before.params)!==JSON.stringify(n.params))diff.push('Изменена: '+nodeName(id,n)+' · '+JSON.stringify(before.params)+' → '+JSON.stringify(n.params));}
 const key=e=>JSON.stringify([e.from,e.to,e.relation]);const ea=new Set(a.graph.edges.map(key)),eb=new Set(b.graph.edges.map(key));
 for(const e of b.graph.edges)if(!ea.has(key(e)))diff.push('Новая связь: '+e.from+' → '+e.to+' ('+e.relation+')');
 for(const e of a.graph.edges)if(!eb.has(key(e)))diff.push('Удалена связь: '+e.from+' → '+e.to+' ('+e.relation+')');
 result.append(element('h3',formatTime(a.time)+' → '+formatTime(b.time)),element('p',diff.length?'Изменений: '+diff.length:'Различий в моделях, параметрах и связях нет.'));
 const list=element('ul');for(const d of diff)list.append(element('li',d));result.append(list);box.append(result);
});
q('architecture').onsubmit=wrapped(async()=>{
 const credential=q('admin-token').value;q('admin-token').value='';const box=q('architecture-result');box.replaceChildren();
 const scenario=scenarios.find(s=>s.id===q('technical-scenario').value&&s.status==='applied');let proof=null,plan=null;
 if(scenario)proof=await call(root()+'/artifacts/'+encodeURIComponent(scenario.result.proof),'GET',null,credential);
 try{plan=await call(root()+'/plan','GET',null,credential);}catch(e){if(e.message!=='NO_REVIEWED_SCENARIO')throw e;}
 if(proof){
  box.append(element('h3','Подтверждённая Git-квитанция'));const dl=element('dl');
  for(const [k,v] of [['Проект',proof.binding.project],['Спринт',proof.binding.sprint],['Исходный коммит',proof.binding.source_commit],['Коммит результата',proof.commit],['Bundle SHA-256',proof.bundle],['Review ID',proof.reviewers.join(', ')]])dl.append(element('dt',k),element('dd',v));box.append(dl,element('p','Телефоны и активные назначения остаются в штатном управляющем интерфейсе Runtime.','fine'));
 }
 box.append(element('h3','Желаемый план Kubernetes'));
 if(plan)box.append(element('pre',JSON.stringify(plan,null,2)),element('p','Это план оператора, не текущий статус запущенных Pod.','fine'));else box.append(element('p','Пока нет утверждённого сценария.','muted'));
});
"""
