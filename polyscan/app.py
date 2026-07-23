#!/usr/bin/env python3
"""
app.py — POLYSCAN web arayüzü (Flask).
VPS'te çalistir, tarayicidan izle. Bir taramayi arka planda yürütür,
canli ilerleme + siralanabilir/filtrelenebilir sonuç tablosu gösterir.

Çalistirma:
    pip install flask
    python3 app.py                      # http://127.0.0.1:8900
    PORT=8900 POLYSCAN_TOKEN=gizli python3 app.py
"""

import json
import os
import threading
import time
from pathlib import Path

from flask import Flask, jsonify, request, Response

import scanner

app = Flask(__name__)

STATE_LOCK = threading.Lock()
RESULTS_FILE = Path(__file__).parent / "results.json"
TOKEN = os.environ.get("POLYSCAN_TOKEN", "")

STATE = {
    "running": False,
    "phase": "idle",          # idle | discovering | analyzing | done | stopped | error
    "done": 0,
    "total": 0,
    "message": "Hazir. Taramayi baslat.",
    "started_at": None,
    "finished_at": None,
    "results": [],            # analiz edilen tüm cüzdanlar (ham metrikler)
}
STOP_FLAG = threading.Event()


def _load():
    if RESULTS_FILE.exists():
        try:
            data = json.loads(RESULTS_FILE.read_text())
            STATE["results"] = data.get("results", [])
            STATE["finished_at"] = data.get("finished_at")
            if STATE["results"]:
                STATE["message"] = f"Son tarama yüklendi — {len(STATE['results'])} cüzdan."
                STATE["phase"] = "done"
        except Exception:
            pass


def _persist():
    try:
        RESULTS_FILE.write_text(json.dumps({
            "results": STATE["results"],
            "finished_at": STATE["finished_at"],
        }))
    except Exception:
        pass


def run_scan(limit, pause, markets=300):
    try:
        with STATE_LOCK:
            STATE.update(running=True, phase="discovering", done=0, total=0,
                         results=[], started_at=time.time(), finished_at=None,
                         message="Kapanmis marketler taraniyor...")

        def disc_progress(done, total, msg):
            with STATE_LOCK:
                STATE.update(done=done, total=total, message=msg)

        cands = scanner.discover_from_markets(
            max_markets=markets, pause=pause, progress=disc_progress)
        if not cands:
            with STATE_LOCK:
                STATE.update(running=False, phase='error',
                             message='Hic cuzdan bulunamadi - market/holder '
                                     'ucu cevap vermedi.')
            return
        addrs = list(cands.keys())
        if limit:
            addrs = addrs[:limit]

        with STATE_LOCK:
            STATE.update(phase="analyzing", done=0, total=len(addrs),
                         message=f"{len(addrs)} cüzdan analiz ediliyor...")

        for i, addr in enumerate(addrs, 1):
            if STOP_FLAG.is_set():
                with STATE_LOCK:
                    STATE.update(phase="stopped", running=False,
                                 message=f"Durduruldu — {len(STATE['results'])} cüzdan analiz edildi.")
                _persist()
                return
            pos = scanner.fetch_positions(addr, pause=pause)
            m = scanner.analyze(addr, pos)
            with STATE_LOCK:
                if m:
                    m["name"] = cands.get(addr, {}).get("name", "")
                    STATE["results"].append(m)
                STATE.update(done=i, message=f"{i}/{len(addrs)} — {len(STATE['results'])} geçerli cüzdan")

        with STATE_LOCK:
            STATE["results"].sort(key=lambda x: x["score"], reverse=True)
            STATE.update(running=False, phase="done", finished_at=time.time(),
                         message=f"Tamamlandi — {len(STATE['results'])} cüzdan.")
        _persist()
    except Exception as e:
        with STATE_LOCK:
            STATE.update(running=False, phase="error", message=f"Hata: {e}")


# --------------------------------------------------------------------------- #
# Auth (opsiyonel token)
# --------------------------------------------------------------------------- #
@app.before_request
def _auth():
    if not TOKEN:
        return
    if request.path.startswith("/api"):
        sent = request.args.get("token") or request.headers.get("X-Token", "")
        if sent != TOKEN:
            return jsonify({"error": "unauthorized"}), 401


# --------------------------------------------------------------------------- #
# API
# --------------------------------------------------------------------------- #
@app.post("/api/scan")
def api_scan():
    with STATE_LOCK:
        if STATE["running"]:
            return jsonify({"error": "zaten calisiyor"}), 409
    body = request.get_json(silent=True) or {}
    limit = int(body.get("limit", 0) or 0)
    pause = float(body.get("pause", 0.3) or 0.3)
    markets = int(body.get("markets", 300) or 300)
    STOP_FLAG.clear()
    threading.Thread(target=run_scan, args=(limit, pause, markets),
                     daemon=True).start()
    return jsonify({"ok": True})


@app.post("/api/scan/stop")
def api_stop():
    STOP_FLAG.set()
    return jsonify({"ok": True})


@app.get("/api/status")
def api_status():
    with STATE_LOCK:
        return jsonify({k: STATE[k] for k in
                        ("running", "phase", "done", "total", "message",
                         "started_at", "finished_at")} | {"count": len(STATE["results"])})


@app.get("/api/results")
def api_results():
    with STATE_LOCK:
        return jsonify(STATE["results"])


@app.get("/")
def index():
    return Response(HTML, mimetype="text/html")


# --------------------------------------------------------------------------- #
# UI
# --------------------------------------------------------------------------- #
HTML = r"""<!DOCTYPE html>
<html lang="tr">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>POLYSCAN — istikrarli cüzdan avcisi</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@400;500;600;700&family=IBM+Plex+Mono:wght@400;500;600&display=swap" rel="stylesheet">
<style>
  :root{
    --ink:#0E1420; --slate:#18202E; --slate2:#1F2938; --line:#2A3548;
    --fog:#8A97A8; --chalk:#E8EDF3; --dim:#5C6B80;
    --gain:#35C4A0; --loss:#E86A6A; --signal:#E0A44A;
    --mono:'IBM Plex Mono',ui-monospace,Menlo,monospace;
    --disp:'Space Grotesk',system-ui,sans-serif;
  }
  *{box-sizing:border-box}
  body{margin:0;background:var(--ink);color:var(--chalk);
       font-family:var(--disp);font-size:14px;line-height:1.4;
       -webkit-font-smoothing:antialiased}
  a{color:inherit}
  .wrap{max-width:1240px;margin:0 auto;padding:22px 20px 60px}

  header{display:flex;align-items:flex-end;justify-content:space-between;
         gap:20px;flex-wrap:wrap;border-bottom:1px solid var(--line);
         padding-bottom:16px;margin-bottom:20px}
  .brand h1{font-size:26px;font-weight:700;letter-spacing:2px;margin:0}
  .brand h1 span{color:var(--signal)}
  .brand p{margin:4px 0 0;color:var(--fog);font-size:12.5px;max-width:560px}
  .clock{font-family:var(--mono);font-size:11px;color:var(--dim);text-align:right}

  .panel{background:var(--slate);border:1px solid var(--line);border-radius:12px;
         padding:16px 18px;margin-bottom:16px}
  .row{display:flex;gap:20px;flex-wrap:wrap;align-items:flex-end}
  .field{display:flex;flex-direction:column;gap:5px}
  .field label{font-size:10.5px;letter-spacing:1px;text-transform:uppercase;color:var(--fog)}
  input[type=number],input[type=text]{background:var(--ink);border:1px solid var(--line);
       color:var(--chalk);border-radius:7px;padding:8px 10px;font-family:var(--mono);
       font-size:13px;width:120px}
  input[type=range]{width:150px;accent-color:var(--signal)}
  input:focus{outline:2px solid var(--signal);outline-offset:1px}
  .rangeval{font-family:var(--mono);font-size:12px;color:var(--signal);min-width:46px}
  .toggle{display:flex;align-items:center;gap:8px;font-size:12.5px;color:var(--fog);cursor:pointer}

  button{font-family:var(--disp);font-weight:600;font-size:13px;border-radius:8px;
         padding:9px 18px;border:1px solid transparent;cursor:pointer;transition:.15s}
  .btn-go{background:var(--signal);color:#1a1206}
  .btn-go:hover{filter:brightness(1.08)}
  .btn-stop{background:transparent;border-color:var(--loss);color:var(--loss)}
  .btn-stop:hover{background:rgba(232,106,106,.1)}
  button:disabled{opacity:.4;cursor:not-allowed}

  .prog{margin-top:14px}
  .bar{height:6px;background:var(--ink);border-radius:99px;overflow:hidden}
  .bar > i{display:block;height:100%;width:0;background:linear-gradient(90deg,var(--gain),var(--signal));
           transition:width .4s ease}
  .prog .meta{display:flex;justify-content:space-between;font-family:var(--mono);
              font-size:11px;color:var(--fog);margin-top:7px}
  .dot{display:inline-block;width:7px;height:7px;border-radius:99px;background:var(--dim);margin-right:6px}
  .dot.live{background:var(--gain);animation:pulse 1.1s infinite}
  @keyframes pulse{0%,100%{opacity:1}50%{opacity:.3}}
  @media (prefers-reduced-motion){.dot.live{animation:none}.bar>i{transition:none}}

  .strip{display:flex;gap:14px;flex-wrap:wrap;margin-bottom:16px}
  .stat{flex:1;min-width:130px;background:var(--slate);border:1px solid var(--line);
        border-radius:10px;padding:12px 14px}
  .stat .k{font-size:10px;letter-spacing:1px;text-transform:uppercase;color:var(--fog)}
  .stat .v{font-family:var(--mono);font-size:22px;font-weight:600;margin-top:3px}

  table{width:100%;border-collapse:collapse;font-family:var(--mono);font-size:12.5px}
  thead th{position:sticky;top:0;background:var(--ink);text-align:right;
           padding:10px 10px;color:var(--fog);font-weight:500;font-size:10.5px;
           letter-spacing:.5px;text-transform:uppercase;cursor:pointer;
           border-bottom:1px solid var(--line);white-space:nowrap;user-select:none}
  thead th:first-child,thead th.l{text-align:left}
  thead th:hover{color:var(--chalk)}
  thead th .ar{color:var(--signal)}
  tbody td{padding:11px 10px;text-align:right;border-bottom:1px solid var(--slate2);white-space:nowrap}
  tbody td.l{text-align:left}
  tbody tr{transition:background .12s}
  tbody tr:hover{background:var(--slate)}
  .rank{color:var(--dim)}
  .score{color:var(--signal);font-weight:600;font-size:14px}
  .addr{color:var(--chalk);text-decoration:none;border-bottom:1px dotted var(--dim)}
  .addr:hover{border-color:var(--signal)}
  .name{color:var(--fog);font-family:var(--disp);font-size:12px}
  .pos{color:var(--gain)} .neg{color:var(--loss)}
  .mm{font-size:9.5px;letter-spacing:.5px;color:var(--signal);border:1px solid var(--signal);
      border-radius:4px;padding:1px 5px;margin-left:6px;opacity:.85}

  /* SIGNATURE: kâr yogunlasma çubugu */
  .conc{display:inline-flex;align-items:center;gap:8px;justify-content:flex-end}
  .conc .track{width:74px;height:9px;background:var(--ink);border-radius:3px;overflow:hidden;
               border:1px solid var(--line)}
  .conc .track > i{display:block;height:100%}
  .conc .pct{width:34px;text-align:right}

  .empty{text-align:center;color:var(--dim);padding:60px 20px;font-family:var(--mono);font-size:13px}
  .legend{color:var(--dim);font-size:11px;font-family:var(--mono);margin-top:14px;line-height:1.7}
  .legend b{color:var(--fog);font-weight:500}
</style>
</head>
<body>
<div class="wrap">

  <header>
    <div class="brand">
      <h1>POLY<span>SCAN</span></h1>
      <p>Leaderboard'un "tek vurgun" gürültüsünü degil, kârini yüzlerce trade'e
         yaymis <b style="color:var(--chalk)">istikrarli</b> cüzdanlari bulur — clone-trade için.</p>
    </div>
    <div class="clock" id="clock"></div>
  </header>

  <!-- KONTROL -->
  <div class="panel">
    <div class="row">
      <div class="field">
        <label>Aday limiti (0 = hepsi)</label>
        <input type="number" id="limit" value="150" min="0" step="10">
      </div>
      <div class="field">
        <label>Taranacak market</label>
        <input type="number" id="markets" value="300" min="20" step="50">
      </div>
      <div class="field">
        <label>Istekler arasi (sn)</label>
        <input type="number" id="pause" value="0.3" min="0" step="0.1">
      </div>
      <div class="field">
        <button class="btn-go" id="go">Taramayi baslat</button>
      </div>
      <div class="field">
        <button class="btn-stop" id="stop" disabled>Durdur</button>
      </div>
    </div>
    <div class="prog">
      <div class="bar"><i id="barfill"></i></div>
      <div class="meta">
        <span><span class="dot" id="dot"></span><span id="msg">Hazir.</span></span>
        <span id="count">0 / 0</span>
      </div>
    </div>
  </div>

  <!-- FILTRE -->
  <div class="panel">
    <div class="row">
      <div class="field">
        <label>Min kapanmis market</label>
        <div style="display:flex;align-items:center;gap:8px">
          <input type="range" id="fMarkets" min="0" max="200" value="30">
          <span class="rangeval" id="fMarketsV">30</span>
        </div>
      </div>
      <div class="field">
        <label>Min ROI</label>
        <div style="display:flex;align-items:center;gap:8px">
          <input type="range" id="fRoi" min="0" max="50" value="2">
          <span class="rangeval" id="fRoiV">2%</span>
        </div>
      </div>
      <div class="field">
        <label>Max tek-poz. kâr payi</label>
        <div style="display:flex;align-items:center;gap:8px">
          <input type="range" id="fTop1" min="10" max="100" value="60">
          <span class="rangeval" id="fTop1V">60%</span>
        </div>
      </div>
      <div class="field">
        <label>Ara (adres / isim)</label>
        <input type="text" id="fSearch" placeholder="0x... veya isim" style="width:170px">
      </div>
      <div class="field">
        <label>Market maker</label>
        <label class="toggle"><input type="checkbox" id="fExMM" checked> gizle</label>
      </div>
    </div>
  </div>

  <!-- ÖZET -->
  <div class="strip">
    <div class="stat"><div class="k">Analiz edilen</div><div class="v" id="sAll">0</div></div>
    <div class="stat"><div class="k">Filtreden geçen</div><div class="v" id="sPass">0</div></div>
    <div class="stat"><div class="k">En yüksek skor</div><div class="v" id="sTop" style="color:var(--signal)">—</div></div>
    <div class="stat"><div class="k">Medyan ROI (geçen)</div><div class="v" id="sRoi">—</div></div>
  </div>

  <!-- TABLO -->
  <div class="panel" style="padding:6px 8px;overflow-x:auto">
    <table>
      <thead><tr id="head"></tr></thead>
      <tbody id="body"></tbody>
    </table>
    <div class="empty" id="empty">Henüz veri yok. Taramayi baslat, sonuçlar dolarken canli akar.</div>
  </div>

  <div class="legend">
    <div><b>YOGUNLASMA çubugu</b> = kârin yüzde kaçi tek pozisyondan geldigi.
      <span style="color:var(--gain)">yesil/dar</span> = kâr yayilmis, istikrarli •
      <span style="color:var(--signal)">amber</span> = riskli •
      <span style="color:var(--loss)">kirmizi/dolu</span> = tek vurgun, KOPYALAMA.</div>
    <div><b>Tuzak:</b> yüksek WIN% + yüksek yogunlasma = favori bahisçisi; tek kayip her seyi siler.</div>
    <div>Skor bir filtredir, karar degil. Kisa listeyi Polymarket profilinden tek tek dogrula.</div>
  </div>

</div>

<script>
const TOKEN = new URLSearchParams(location.search).get("token") || "";
const q = s => "&token="+encodeURIComponent(TOKEN);
const $ = id => document.getElementById(id);
let RAW = [], sortKey = "score", sortDir = -1;

const COLS = [
  {k:"rank",  t:"#",        l:true,  fmt:(m,i)=>`<span class="rank">${i+1}</span>`},
  {k:"score", t:"Skor",     fmt:m=>`<span class="score">${m.score.toFixed(1)}</span>`},
  {k:"address",t:"Cüzdan",  l:true,  fmt:m=>{
      const a=m.address;
      return `<a class="addr" target="_blank" rel="noopener"
              href="https://polymarket.com/profile/${a}">${a.slice(0,6)}…${a.slice(-4)}</a>`
             + (m.name?` <span class="name">${esc(m.name)}</span>`:"")
             + (m.market_maker?` <span class="mm">MM</span>`:"");}},
  {k:"net_pnl",t:"Net PnL", fmt:m=>colored(m.net_pnl,"$"+fmtNum(m.net_pnl))},
  {k:"roi",   t:"ROI",      fmt:m=>colored(m.roi,(m.roi*100).toFixed(1)+"%")},
  {k:"closed_markets",t:"Mkt", fmt:m=>m.closed_markets},
  {k:"win_rate",t:"Win%",   fmt:m=>(m.win_rate*100).toFixed(0)+"%"},
  {k:"profit_factor",t:"PF", fmt:m=>m.profit_factor>=999?"∞":m.profit_factor.toFixed(2)},
  {k:"top1_share",t:"Yogunlasma", fmt:m=>concBar(m.top1_share)},
];

function esc(s){return (s+"").replace(/[<>&]/g,c=>({"<":"&lt;",">":"&gt;","&":"&amp;"}[c]))}
function fmtNum(n){const a=Math.abs(n);
  if(a>=1e6)return (n/1e6).toFixed(2)+"M"; if(a>=1e3)return (n/1e3).toFixed(1)+"k";
  return n.toFixed(0);}
function colored(v,txt){return `<span class="${v>=0?'pos':'neg'}">${txt}</span>`}
function concBar(s){
  const pct=Math.round(s*100);
  let c=s<=0.35?"var(--gain)":s<=0.6?"var(--signal)":"var(--loss)";
  return `<span class="conc"><span class="track"><i style="width:${pct}%;background:${c}"></i></span>
          <span class="pct" style="color:${c}">${pct}%</span></span>`;
}

function renderHead(){
  $("head").innerHTML = COLS.map(c=>{
    const ar = sortKey===c.k ? `<span class="ar">${sortDir<0?"▾":"▴"}</span>` : "";
    return `<th class="${c.l?'l':''}" data-k="${c.k}">${c.t} ${ar}</th>`;
  }).join("");
  $("head").querySelectorAll("th").forEach(th=>th.onclick=()=>{
    const k=th.dataset.k; if(k==="rank")return;
    if(sortKey===k) sortDir*=-1; else {sortKey=k; sortDir=-1;}
    render();
  });
}

function filtered(){
  const mM=+$("fMarkets").value, mR=+$("fRoi").value/100, mT=+$("fTop1").value/100;
  const ex=$("fExMM").checked, s=$("fSearch").value.trim().toLowerCase();
  return RAW.filter(m=>
    m.closed_markets>=mM && m.roi>=mR && m.net_pnl>0 &&
    m.top1_share<=mT && (!ex || !m.market_maker) &&
    (!s || m.address.includes(s) || (m.name||"").toLowerCase().includes(s))
  );
}

function render(){
  let rows = filtered();
  if(sortKey!=="rank")
    rows.sort((a,b)=>(a[sortKey]-b[sortKey])*sortDir || 0);
  renderHead();
  $("body").innerHTML = rows.map((m,i)=>
    "<tr>"+COLS.map(c=>`<td class="${c.l?'l':''}">${c.fmt(m,i)}</td>`).join("")+"</tr>"
  ).join("");
  $("empty").style.display = rows.length ? "none":"block";
  // özet
  $("sAll").textContent = RAW.length;
  $("sPass").textContent = rows.length;
  $("sTop").textContent = rows.length ? rows.reduce((a,b)=>b.score>a?b.score:a,0).toFixed(1):"—";
  if(rows.length){const rr=rows.map(m=>m.roi).sort((a,b)=>a-b);
    $("sRoi").textContent=(rr[Math.floor(rr.length/2)]*100).toFixed(1)+"%";}
  else $("sRoi").textContent="—";
}

async function pull(){
  try{
    const st = await (await fetch("/api/status?"+q())).json();
    const pct = st.total? Math.round(st.done/st.total*100):0;
    $("barfill").style.width = pct+"%";
    $("msg").textContent = st.message;
    $("count").textContent = st.done+" / "+st.total;
    const live = st.running;
    $("dot").className = "dot"+(live?" live":"");
    $("go").disabled = live; $("stop").disabled = !live;
    // sonuçlari canli çek (tarama sirasinda da)
    const data = await (await fetch("/api/results?"+q())).json();
    if(data.length !== RAW.length || !live){ RAW = data; render(); }
  }catch(e){ $("msg").textContent = "Baglanti hatasi — sunucu ayakta mi?"; }
}

$("go").onclick = async ()=>{
  $("go").disabled=true;
  await fetch("/api/scan?"+q(),{method:"POST",headers:{"Content-Type":"application/json"},
    body:JSON.stringify({limit:+$("limit").value, pause:+$("pause").value,
                         markets:+$("markets").value})});
  pull();
};
$("stop").onclick = ()=>fetch("/api/scan/stop?"+q(),{method:"POST"});

// filtre olaylari
["fMarkets","fRoi","fTop1"].forEach(id=>{
  $(id).oninput = ()=>{
    $("fMarketsV").textContent=$("fMarkets").value;
    $("fRoiV").textContent=$("fRoi").value+"%";
    $("fTop1V").textContent=$("fTop1").value+"%";
    render();
  };
});
["fExMM"].forEach(id=>$(id).onchange=render);
$("fSearch").oninput=render;

function clock(){const d=new Date();
  $("clock").textContent = d.toISOString().slice(0,19).replace("T"," ")+" UTC";}
setInterval(clock,1000); clock();

renderHead(); pull(); setInterval(pull, 1500);
</script>
</body>
</html>"""


_load()

if __name__ == "__main__":
    # Varsayilan: sadece loopback. Panel disari açilmaz; VPS'te SSH tüneliyle eris:
    #   ssh -L 8900:127.0.0.1:8900 kullanici@vps  ->  http://127.0.0.1:8900
    # Bilerek disari açacaksan HOST=0.0.0.0 ver ve POLYSCAN_TOKEN set et.
    host = os.environ.get("HOST", "127.0.0.1")
    port = int(os.environ.get("PORT", "8900"))
    if host != "127.0.0.1" and not TOKEN:
        print("UYARI: panel disari açik ve POLYSCAN_TOKEN bos — token set et.")
    app.run(host=host, port=port, threaded=True)
