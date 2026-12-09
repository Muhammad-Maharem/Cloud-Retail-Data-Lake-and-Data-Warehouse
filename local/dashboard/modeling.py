"""The Modeling tab: an animated, hoverable picture of the data's journey and of the star schema.

build_html() returns one self-contained HTML page (no outside files) that the dashboard shows
with st.components.v1.html. Hovering a table lights up its keys and the joins it takes part in.
"""
import json

# The star schema as dbt builds it (local/dbt_project/models/marts/schema.yml). Rows and types are
# those of the physical model in docs/documentation.md.
FACT = {
    "name": "fact_order_items", "rows": "40,025", "grain": "one row per order item",
    "keys": [("order_item_id", "PK", "BIGINT")],
    "fks": [("order_date_key", "dim_date"), ("order_time_key", "dim_time"), ("product_key", "dim_product"),
            ("traffic_key", "dim_traffic"), ("device_key", "dim_device")],
    "degenerate": ["order_id", "website_session_id", "user_id", "is_primary_item"],
    "measures": ["items_qty", "price_usd", "cogs_usd", "gross_margin_usd", "refund_amount_usd",
                 "net_revenue_usd", "net_profit_after_refunds_usd"],
    "build": "incremental · delete+insert on order_item_id",
}
DIMS = [
    {"name": "dim_date", "rows": "1,092", "pk": "date_key", "type": "INTEGER yyyymmdd", "pos": "nw",
     "cols": ["date_day", "year", "quarter", "month", "month_name", "day_of_week", "day_name", "is_weekend"],
     "build": "table"},
    {"name": "dim_time", "rows": "1,440", "pk": "time_key", "type": "INTEGER hhmm", "pos": "ne",
     "cols": ["hour_24", "minute", "time_label", "day_part"], "build": "table · one row per minute"},
    {"name": "dim_product", "rows": "4", "pk": "product_key", "type": "BIGINT", "pos": "w",
     "cols": ["product_id", "product_name", "product_created_at"], "build": "table"},
    {"name": "dim_traffic", "rows": "9", "pk": "traffic_key", "type": "BIGINT surrogate", "pos": "sw",
     "cols": ["utm_source", "utm_campaign", "utm_content", "http_referer"], "build": "incremental · append-only"},
    {"name": "dim_device", "rows": "2", "pk": "device_key", "type": "BIGINT surrogate", "pos": "se",
     "cols": ["device_type"], "build": "incremental · append-only"},
]


# Conceptual model: business entities and how they relate (no keys, no types)
CONCEPT = [
    [("Visitor", "a user on the site"), ("Session", "one visit, from a channel, on a device"),
     ("Pageview", "each page seen in the visit")],
    [("Session", "may place one"), ("Order", "contains one or more"), ("Order item", "is one"), ("Product", "4 toys")],
    [("Order item", "may receive one"), ("Refund", "part or full amount back")],
]
CONCEPT_LINKS = ["starts", "has", "places", "contains", "is a", "may get"]

# Physical model: what dbt builds in DuckDB (schema main_dwh) and the Fabric Warehouse
PHYSICAL = [
    ("fact_order_items", 40025, "order_item_id BIGINT", "incremental · delete+insert on order_item_id", "fact"),
    ("dim_date", 1092, "date_key INTEGER (yyyymmdd)", "table", "dim"),
    ("dim_time", 1440, "time_key INTEGER (hhmm)", "table · one row per minute", "dim"),
    ("dim_product", 4, "product_key BIGINT", "table", "dim"),
    ("dim_traffic", 9, "traffic_key BIGINT surrogate", "incremental · append-only, keys never change", "dim"),
    ("dim_device", 2, "device_key BIGINT surrogate", "incremental · append-only", "dim"),
    ("mart_customer_rfm", 31696, "user_id BIGINT", "table · one row per customer, RFM scores and segment", "mart"),
    ("snap_products", 4, "dbt_scd_id (product_id + version)", "dbt snapshot · SCD Type 2, check on product_name", "snap"),
]


def build_html(theme: dict, colors: dict, layers: list) -> str:
    """theme: bg/card/line/text/muted; colors: c1..c5 accents; layers: list of (title, sub, detail) for the journey."""
    data = json.dumps({"fact": FACT, "dims": DIMS, "layers": layers, "concept": CONCEPT, "physical": PHYSICAL})
    t, c = theme, colors
    return f"""<!DOCTYPE html><html><head><meta charset="utf-8">
<style>
@import url('https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@500;700&family=Inter:wght@400;600&family=JetBrains+Mono:wght@400;600&display=swap');
:root{{--bg:{t['card']};--line:{t['line']};--text:{t['text']};--muted:{t['muted']};--c1:{c['c1']};--c2:{c['c2']};--c3:{c['c3']};
--c4:{c['c4']};--c5:{c['c5']};--glow:{c['glow']};}}
*{{box-sizing:border-box}} body{{margin:0;font-family:Inter,Arial,sans-serif;color:var(--text);background:transparent}}
.wrap{{background:var(--bg);border:1px solid var(--line);border-radius:18px;padding:22px 24px;margin-bottom:18px;position:relative}}
.k{{font-size:12px;font-weight:700;letter-spacing:.16em;text-transform:uppercase;color:var(--c2)}}
.t{{font-family:'Space Grotesk',Arial,sans-serif;font-size:22px;font-weight:700;margin:2px 0 4px}}
.d{{color:var(--muted);font-size:13.5px;margin-bottom:16px}}
/* journey */
.journey{{position:relative;display:grid;margin-top:8px;grid-template-columns:repeat({len(layers)},1fr);gap:14px;padding:10px 0 4px}}
.journey svg{{position:absolute;inset:0;width:100%;height:100%;pointer-events:none;overflow:visible}}
.step{{position:relative;z-index:1;border:1px solid var(--line);border-radius:14px;padding:14px 12px;background:rgba(255,255,255,.02);
  text-align:center;cursor:default;opacity:0;animation:rise .6s ease-out forwards;transition:transform .2s,box-shadow .2s,border-color .2s}}
.step:hover{{transform:translateY(-4px) scale(1.03);border-color:var(--c1);box-shadow:0 0 22px var(--glow)}}
.step .n{{width:34px;height:34px;margin:0 auto 8px;border-radius:50%;display:grid;place-items:center;font-weight:700;font-size:14px;
  color:var(--c1);border:1.5px solid var(--c1);box-shadow:0 0 12px var(--glow)}}
.step b{{display:block;font-family:'Space Grotesk',Arial,sans-serif;font-size:15px}}
.step span{{display:block;color:var(--muted);font-size:12px;margin-top:4px;line-height:1.35}}
.step .tip{{position:absolute;left:50%;bottom:calc(100% + 10px);transform:translateX(-50%) translateY(-6px);width:230px;padding:10px 12px;
  border-radius:12px;background:var(--bg);border:1px solid var(--c1);box-shadow:0 0 24px var(--glow);font-size:12.5px;text-align:left;
  opacity:0;pointer-events:none;transition:all .2s;z-index:5;color:var(--text)}}
.step:hover .tip{{opacity:1;transform:translateX(-50%) translateY(0)}}
/* star */
.star{{position:relative;display:grid;grid-template-columns:1fr 1.45fr 1fr;grid-template-rows:auto auto auto;gap:26px 46px;padding:6px 4px 4px}}
.star svg{{position:absolute;inset:0;width:100%;height:100%;pointer-events:none;overflow:visible}}
.tbl{{position:relative;z-index:1;border:1px solid var(--line);border-radius:14px;background:rgba(255,255,255,.025);overflow:hidden;
  opacity:0;animation:rise .6s ease-out forwards;transition:transform .2s,box-shadow .25s,border-color .25s,opacity .25s;cursor:default}}
.tbl .hd{{padding:10px 14px;display:flex;justify-content:space-between;align-items:center;border-bottom:1px solid var(--line)}}
.tbl .hd b{{font-family:'JetBrains Mono',monospace;font-size:13.5px;color:var(--c3)}}
.tbl .hd i{{font-style:normal;font-size:11px;color:var(--muted);border:1px solid var(--line);border-radius:999px;padding:2px 8px}}
.tbl ul{{list-style:none;margin:0;padding:8px 14px 10px;font-family:'JetBrains Mono',monospace;font-size:12px}}
.tbl li{{padding:2.5px 0;color:var(--muted);display:flex;justify-content:space-between;gap:8px;transition:color .2s}}
.tbl li .tag{{font-size:10px;border-radius:5px;padding:0 5px;border:1px solid currentColor}}
.tbl li.pk{{color:var(--c2)}} .tbl li.fk{{color:var(--c1)}} .tbl li.ms{{color:var(--text)}}
.tbl .ft{{padding:7px 14px;border-top:1px dashed var(--line);font-size:11px;color:var(--muted)}}
.fact{{grid-column:2;grid-row:1/4;align-self:center;border-color:var(--c1);box-shadow:0 0 26px var(--glow)}}
.fact .hd{{background:linear-gradient(90deg,rgba(0,0,0,0),var(--glow))}}
.fact .hd b{{color:var(--c1);font-size:15px}}
.sec{{font-size:10.5px;letter-spacing:.14em;text-transform:uppercase;color:var(--muted);margin:6px 0 2px;font-family:Inter,sans-serif}}
.nw{{grid-column:1;grid-row:1}} .ne{{grid-column:3;grid-row:1}} .w{{grid-column:1;grid-row:2}} .sw{{grid-column:1;grid-row:3}} .se{{grid-column:3;grid-row:3}}
.legend{{grid-column:3;grid-row:2;align-self:center;font-size:12.5px;color:var(--muted);line-height:1.9;z-index:1}}
.legend b{{color:var(--text)}} .dot{{display:inline-block;width:10px;height:10px;border-radius:3px;margin-right:6px;vertical-align:middle}}
.star.focus .tbl{{opacity:.28}} .star.focus .tbl.on{{opacity:1;transform:scale(1.03);border-color:var(--c1);box-shadow:0 0 26px var(--glow)}}
.star.focus li.hot{{color:var(--c2)!important;text-shadow:0 0 10px var(--glow)}}
path.link{{fill:none;stroke:var(--line);stroke-width:2;transition:stroke .25s,stroke-width .25s,opacity .25s}}
path.flow{{fill:none;stroke:var(--c1);stroke-width:2;stroke-dasharray:4 12;animation:dash 1.4s linear infinite;opacity:.65;transition:opacity .25s}}
.star.focus path.link,.star.focus path.flow{{opacity:.12}} .star.focus path.on{{opacity:1;stroke:var(--c2);stroke-width:3}}
.card-row{{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-top:4px}}
.mini{{border:1px solid var(--line);border-radius:14px;padding:12px 14px;opacity:0;animation:rise .6s ease-out forwards;transition:all .2s}}
.mini:hover{{border-color:var(--c3);box-shadow:0 0 18px var(--glow);transform:translateY(-3px)}}
.mini b{{font-family:'Space Grotesk',sans-serif;font-size:15px;color:var(--c3)}} .mini p{{margin:5px 0 0;font-size:12.5px;color:var(--muted);line-height:1.45}}
/* model level switch */
.levels{{display:flex;gap:8px;margin:0 0 14px}}
.levels button{{font:600 13px Inter,sans-serif;letter-spacing:.06em;padding:8px 16px;border-radius:999px;cursor:pointer;
  color:var(--muted);background:transparent;border:1px solid var(--line);transition:all .2s}}
.levels button.on{{color:#04111F;background:linear-gradient(90deg,var(--c1),var(--c4));border-color:transparent;box-shadow:0 0 16px var(--glow)}}
.level{{display:none}} .level.on{{display:block;animation:rise .5s ease-out}}
/* conceptual */
.chain{{display:flex;align-items:center;gap:10px;margin:12px 0;flex-wrap:wrap}}
.ent{{flex:1;min-width:150px;border:1px solid var(--line);border-radius:14px;padding:14px 16px;background:rgba(255,255,255,.025);
  opacity:0;animation:rise .55s ease-out forwards;transition:all .2s;cursor:default}}
.ent b{{font-family:'Space Grotesk',sans-serif;font-size:17px;display:block}} .ent span{{color:var(--muted);font-size:12.5px}}
.ent.key{{border-color:var(--c1);box-shadow:0 0 18px var(--glow)}} .ent.key b{{color:var(--c1)}}
.ent:hover{{transform:translateY(-3px);border-color:var(--c2)}}
.concept.focus .ent{{opacity:.3!important}} .concept.focus .ent.same{{opacity:1!important;border-color:var(--c2);box-shadow:0 0 18px var(--glow)}}
.arrow{{position:relative;width:46px;height:2px;background:var(--line);flex:0 0 46px;overflow:visible}}
.arrow:after{{content:"";position:absolute;right:-1px;top:-4px;border-left:8px solid var(--c1);border-top:5px solid transparent;border-bottom:5px solid transparent}}
.arrow i{{position:absolute;top:-1px;left:0;width:8px;height:4px;border-radius:2px;background:var(--c1);box-shadow:0 0 8px var(--c1);animation:move 1.3s linear infinite}}
@keyframes move{{from{{left:0}}to{{left:38px}}}}
.measure{{margin-top:14px;padding:12px 16px;border-left:3px solid var(--c2);border-radius:8px;background:rgba(255,255,255,.03);font-size:14px}}
/* physical */
.ptab{{width:100%;border-collapse:separate;border-spacing:0 6px;font-size:13px}}
.ptab th{{text-align:left;color:var(--muted);font-weight:600;font-size:11.5px;letter-spacing:.1em;text-transform:uppercase;padding:4px 10px}}
.ptab td{{padding:10px;background:rgba(255,255,255,.025);border-top:1px solid var(--line);border-bottom:1px solid var(--line)}}
.ptab td:first-child{{border-left:1px solid var(--line);border-radius:10px 0 0 10px;font-family:'JetBrains Mono',monospace;color:var(--c3)}}
.ptab td:last-child{{border-right:1px solid var(--line);border-radius:0 10px 10px 0}}
.ptab tr{{opacity:0;animation:rise .5s ease-out forwards;transition:transform .2s}} .ptab tr:hover td{{border-color:var(--c1);background:rgba(34,211,238,.06)}}
.ptab .mono{{font-family:'JetBrains Mono',monospace;font-size:12px}}
.bar{{height:8px;border-radius:4px;background:linear-gradient(90deg,var(--c1),var(--c4));box-shadow:0 0 10px var(--glow);width:0;
  animation:grow 1.1s ease-out forwards}}
@keyframes grow{{to{{width:var(--w)}}}}
.kind{{font-size:10.5px;font-weight:700;letter-spacing:.08em;text-transform:uppercase;border-radius:6px;padding:2px 7px;border:1px solid currentColor}}
.kind.fact{{color:var(--c1)}} .kind.dim{{color:var(--c3)}} .kind.mart{{color:var(--c2)}} .kind.snap{{color:var(--c4)}}
.facts3{{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-top:12px}}
@keyframes rise{{from{{opacity:0;transform:translateY(14px)}}to{{opacity:1;transform:none}}}}
@keyframes dash{{to{{stroke-dashoffset:-32}}}}
@media (max-width:900px){{.journey{{grid-template-columns:repeat(2,1fr)}} .card-row{{grid-template-columns:1fr 1fr}}
 .star{{grid-template-columns:1fr}} .star>*{{grid-column:1!important;grid-row:auto!important}} .star svg{{display:none}}}}
</style></head><body>
<div class="wrap"><div class="k">Data journey</div><div class="t">From six CSV files to the star schema</div>
<div class="d">The dots show rows moving through the layers. Hover a step to see what happens there.</div>
<div class="journey" id="journey"><svg id="jsvg"></svg></div></div>

<div class="wrap"><div class="k">Data modeling</div><div class="t">Conceptual → logical → physical</div>
<div class="d">The same model at three levels: what the business means, how the tables relate, and how they are stored.</div>
<div class="levels"><button data-l="concept">1 · Conceptual</button><button data-l="logical" class="on">2 · Logical (star schema)</button>
<button data-l="physical">3 · Physical</button></div>

<div class="level concept" id="lv-concept"><div class="concept" id="concept"></div>
<div class="measure">The thing we measure is the <b>order item</b>: what was sold, for how much, through which channel,
and whether it came back. No keys or types here: only the business entities and how they relate, agreed with the
business questions before any SQL. Hover an entity to follow it across the chains.</div></div>

<div class="level physical" id="lv-physical"><table class="ptab" id="ptab"><tr><th>Table</th><th>Kind</th><th>Rows</th><th></th>
<th>Key</th><th>Built as (dbt)</th></tr></table>
<div class="facts3"><div class="mini"><b>Money</b><p>DECIMAL(12,2), never float, so totals match to the cent.</p></div>
<div class="mini"><b>Where it lives</b><p>DuckDB schema main_dwh locally; Delta tables in the Fabric Warehouse wh_toystore in the cloud.</p></div>
<div class="mini"><b>Lineage columns</b><p>_run_id, _source_file and _loaded_at (UTC) on every loaded row.</p></div></div></div>

<div class="level logical on" id="lv-logical">
<div class="d" style="margin-bottom:8px">One fact at the grain of one order item, five dimensions. Hover a table: its key, the matching
foreign key in the fact and the join between them light up.</div>
<div class="star" id="star"><svg id="ssvg"></svg>
<div class="legend"><div><span class="dot" style="background:var(--c2)"></span><b>PK</b> primary key</div>
<div><span class="dot" style="background:var(--c1)"></span><b>FK</b> foreign key to a dimension</div>
<div><span class="dot" style="background:var(--text)"></span><b>Measures</b> money is DECIMAL(12,2)</div>
<div><span class="dot" style="background:var(--muted)"></span>degenerate keys and attributes</div></div></div></div></div>

<div class="wrap"><div class="k">Why this shape</div><div class="t">Modeling decisions</div>
<div class="card-row">
<div class="mini" style="animation-delay:.05s"><b>Star, not snowflake</b><p>Every question is a measure sliced by time, channel, device or product: one join per slice, simple for Power BI and SQL.</p></div>
<div class="mini" style="animation-delay:.15s"><b>Grain: order item</b><p>The lowest level the business sells at, so orders, items, refunds and margin all add up from it.</p></div>
<div class="mini" style="animation-delay:.25s"><b>Refunds folded in</b><p>Refund amount and net revenue live on the fact row, so net numbers need no extra join.</p></div>
<div class="mini" style="animation-delay:.35s"><b>Incremental by key</b><p>delete+insert on order_item_id rebuilds an item when a late refund arrives, without duplicates.</p></div>
</div></div>

<script>
const D={data};
// ---------- journey ----------
const J=document.getElementById('journey');
D.layers.forEach((l,i)=>{{const s=document.createElement('div');s.className='step';s.style.animationDelay=(i*0.09)+'s';
 s.innerHTML=`<div class="n">${{i+1}}</div><b>${{l[0]}}</b><span>${{l[1]}}</span><div class="tip">${{l[2]}}</div>`;J.appendChild(s);}});
function drawJourney(){{const svg=document.getElementById('jsvg');const box=J.getBoundingClientRect();svg.innerHTML='';
 const steps=[...J.querySelectorAll('.step')];if(getComputedStyle(J).gridTemplateColumns.split(' ').length<steps.length)return;
 for(let i=0;i<steps.length-1;i++){{const a=steps[i].getBoundingClientRect(),b=steps[i+1].getBoundingClientRect();
  const y=a.top+a.height/2-box.top,x1=a.right-box.left,x2=b.left-box.left;
  const p=document.createElementNS('http://www.w3.org/2000/svg','path');p.setAttribute('d',`M${{x1}},${{y}} L${{x2}},${{y}}`);
  p.setAttribute('class','link');svg.appendChild(p);
  for(let k=0;k<2;k++){{const c=document.createElementNS('http://www.w3.org/2000/svg','circle');c.setAttribute('r','3.2');
   c.setAttribute('fill',k?'var(--c2)':'var(--c1)');c.style.filter='drop-shadow(0 0 6px var(--c1))';
   const m=document.createElementNS('http://www.w3.org/2000/svg','animateMotion');m.setAttribute('dur','1.6s');
   m.setAttribute('begin',(k*0.8+i*0.2)+'s');m.setAttribute('repeatCount','indefinite');m.setAttribute('path',`M${{x1}},${{y}} L${{x2}},${{y}}`);
   c.appendChild(m);svg.appendChild(c);}}}}}}
// ---------- star ----------
const S=document.getElementById('star');
const f=D.fact;
const fact=document.createElement('div');fact.className='tbl fact';fact.dataset.name=f.name;fact.style.animationDelay='.1s';
fact.innerHTML=`<div class="hd"><b>${{f.name}}</b><i>${{f.rows}} rows</i></div><ul>
<li class="pk" data-col="${{f.keys[0][0]}}"><span>${{f.keys[0][0]}}</span><span class="tag">PK</span></li>
<div class="sec">foreign keys</div>${{f.fks.map(k=>`<li class="fk" data-ref="${{k[1]}}"><span>${{k[0]}}</span><span class="tag">FK</span></li>`).join('')}}
<div class="sec">degenerate</div>${{f.degenerate.map(c=>`<li><span>${{c}}</span></li>`).join('')}}
<div class="sec">measures</div>${{f.measures.map(c=>`<li class="ms"><span>${{c}}</span></li>`).join('')}}</ul>
<div class="ft">${{f.grain}} · ${{f.build}}</div>`;S.appendChild(fact);
D.dims.forEach((d,i)=>{{const e=document.createElement('div');e.className='tbl '+d.pos;e.dataset.name=d.name;e.style.animationDelay=(0.2+i*0.1)+'s';
 e.innerHTML=`<div class="hd"><b>${{d.name}}</b><i>${{d.rows}} rows</i></div><ul>
 <li class="pk"><span>${{d.pk}}</span><span class="tag">PK</span></li>${{d.cols.map(c=>`<li><span>${{c}}</span></li>`).join('')}}</ul>
 <div class="ft">${{d.type}} · ${{d.build}}</div>`;S.appendChild(e);}});
function drawStar(){{const svg=document.getElementById('ssvg');svg.innerHTML='';const box=S.getBoundingClientRect();
 if(getComputedStyle(S).gridTemplateColumns.split(' ').length<3)return;
 const fr=fact.getBoundingClientRect();
 D.dims.forEach(d=>{{const el=S.querySelector(`.tbl[data-name="${{d.name}}"]`);const r=el.getBoundingClientRect();
  const li=fact.querySelector(`li[data-ref="${{d.name}}"]`).getBoundingClientRect();
  const left=r.right<fr.left;const x1=left?r.right-box.left:r.left-box.left;const y1=r.top+r.height/2-box.top;
  const x2=left?fr.left-box.left:fr.right-box.left;const y2=li.top+li.height/2-box.top;const mx=(x1+x2)/2;
  const dstr=`M${{x1}},${{y1}} C${{mx}},${{y1}} ${{mx}},${{y2}} ${{x2}},${{y2}}`;
  ['link','flow'].forEach(cls=>{{const p=document.createElementNS('http://www.w3.org/2000/svg','path');p.setAttribute('d',dstr);
   p.setAttribute('class',cls);p.dataset.dim=d.name;svg.appendChild(p);}});
  [[x1,y1],[x2,y2]].forEach(([x,y])=>{{const c=document.createElementNS('http://www.w3.org/2000/svg','circle');c.setAttribute('cx',x);c.setAttribute('cy',y);
   c.setAttribute('r','4');c.setAttribute('fill','var(--c1)');c.dataset.dim=d.name;c.setAttribute('class','link');svg.appendChild(c);}});}});}}
function focus(names){{S.classList.add('focus');S.querySelectorAll('.tbl').forEach(t=>t.classList.toggle('on',names.includes(t.dataset.name)));
 S.querySelectorAll('svg [data-dim]').forEach(p=>p.classList.toggle('on',names.includes(p.dataset.dim)));
 S.querySelectorAll('li').forEach(l=>l.classList.remove('hot'));
 names.forEach(n=>{{const li=fact.querySelector(`li[data-ref="${{n}}"]`);if(li)li.classList.add('hot');
  const t=S.querySelector(`.tbl[data-name="${{n}}"] li.pk`);if(t&&n!==f.name)t.classList.add('hot');}});}}
function clear(){{S.classList.remove('focus');S.querySelectorAll('.on,.hot').forEach(e=>e.classList.remove('on','hot'));}}
S.querySelectorAll('.tbl').forEach(t=>{{t.addEventListener('mouseenter',()=>{{const n=t.dataset.name;
 focus(n===f.name?[f.name,...D.dims.map(d=>d.name)]:[f.name,n]);}});t.addEventListener('mouseleave',clear);}});
fact.querySelectorAll('li.fk').forEach(li=>{{li.addEventListener('mouseenter',e=>{{e.stopPropagation();focus([f.name,li.dataset.ref]);}});}});
// ---------- conceptual ----------
const C=document.getElementById('concept');let n=0;
D.concept.forEach(chain=>{{const row=document.createElement('div');row.className='chain';
 chain.forEach((e,i)=>{{if(i){{const a=document.createElement('div');a.className='arrow';a.innerHTML='<i></i>';row.appendChild(a);}}
  const el=document.createElement('div');el.className='ent'+(['Order item','Order','Session'].includes(e[0])?' key':'');
  el.dataset.name=e[0];el.style.animationDelay=(n++*0.07)+'s';el.innerHTML=`<b>${{e[0]}}</b><span>${{e[1]}}</span>`;row.appendChild(el);}});
 C.appendChild(row);}});
C.querySelectorAll('.ent').forEach(el=>{{el.addEventListener('mouseenter',()=>{{C.classList.add('focus');
 C.querySelectorAll('.ent').forEach(o=>o.classList.toggle('same',o.dataset.name===el.dataset.name));}});
 el.addEventListener('mouseleave',()=>{{C.classList.remove('focus');C.querySelectorAll('.same').forEach(o=>o.classList.remove('same'));}});}});
// ---------- physical ----------
const PT=document.getElementById('ptab');const maxLog=Math.log10(Math.max(...D.physical.map(r=>r[1])));
D.physical.forEach((r,i)=>{{const tr=document.createElement('tr');tr.style.animationDelay=(i*0.07)+'s';
 const w=Math.max(4,Math.log10(Math.max(r[1],1))/maxLog*100);
 tr.innerHTML=`<td>${{r[0]}}</td><td><span class="kind ${{r[4]}}">${{r[4]}}</span></td><td>${{r[1].toLocaleString('en-US')}}</td>
 <td style="width:170px"><div class="bar" style="--w:${{w}}%;animation-delay:${{0.3+i*0.07}}s"></div></td>
 <td class="mono">${{r[2]}}</td><td>${{r[3]}}</td>`;PT.appendChild(tr);}});
// ---------- level switch ----------
document.querySelectorAll('.levels button').forEach(b=>b.addEventListener('click',()=>{{
 document.querySelectorAll('.levels button').forEach(x=>x.classList.toggle('on',x===b));
 document.querySelectorAll('.level').forEach(l=>l.classList.toggle('on',l.id==='lv-'+b.dataset.l));
 if(b.dataset.l==='logical')setTimeout(drawStar,60);}}));
function draw(){{drawJourney();drawStar();}}
window.addEventListener('resize',draw);setTimeout(draw,700);setTimeout(draw,1500);
</script></body></html>"""
