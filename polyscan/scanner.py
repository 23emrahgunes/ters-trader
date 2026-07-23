"""
scanner.py — Polymarket istikrarli-cüzdan tarama çekirdegi.
CLI ve web arayüzü ikisi de bunu kullanir. Bagimlilik yok (stdlib).
"""

import json
import math
import time
import urllib.error
import urllib.parse
import urllib.request

DATA_API = "https://data-api.polymarket.com"
GAMMA_API = "https://gamma-api.polymarket.com"
HEADERS = {"User-Agent": "polyscan/1.0"}

WINDOWS = ["weekly", "monthly", "all"]
CATEGORIES = ["", "politics", "crypto", "sports"]


def api_get(url, max_retries=3, pause=0.0):
    for attempt in range(max_retries + 1):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode())
            if pause:
                time.sleep(pause)
            return data
        except (urllib.error.HTTPError, urllib.error.URLError,
                TimeoutError, json.JSONDecodeError):
            if attempt < max_retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            return None
    return None


def _f(val, default=0.0):
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def discover_candidates(windows=WINDOWS, categories=CATEGORIES,
                        per_call=200, pause=0.4, progress=None):
    """Leaderboard'lari tara, benzersiz adres -> {name} döndür."""
    found = {}
    combos = [(w, c) for w in windows for c in categories]
    for i, (window, cat) in enumerate(combos):
        params = {"window": window, "limit": per_call}
        if cat:
            params["category"] = cat
        url = f"{GAMMA_API}/leaderboard?" + urllib.parse.urlencode(params)
        rows = api_get(url, pause=pause)
        if isinstance(rows, dict):
            rows = rows.get("data") or rows.get("leaderboard") or []
        if rows:
            for r in rows:
                addr = (r.get("proxyWallet") or r.get("wallet")
                        or r.get("address") or r.get("user") or "")
                addr = addr.lower().strip()
                if addr.startswith("0x") and len(addr) == 42 and addr not in found:
                    found[addr] = {"name": r.get("name") or r.get("pseudonym") or ""}
        if progress:
            progress(i + 1, len(combos), f"{window}/{cat or 'genel'} — {len(found)} aday")
    return found


def fetch_positions(address, pause=0.3):
    address = address.lower()
    out, offset, limit = [], 0, 100
    while True:
        url = f"{DATA_API}/positions?user={address}&limit={limit}&offset={offset}"
        data = api_get(url, pause=pause)
        if not data:
            break
        out.extend(data)
        if len(data) < limit:
            break
        offset += limit
        if offset > 5000:
            break
    return out


def analyze(address, positions):
    n = len(positions)
    if n == 0:
        return None

    pnls_closed, invested_closed = [], 0.0
    wins = losses = open_cnt = tiny_cnt = 0
    total_invested = 0.0

    for p in positions:
        cash = _f(p.get("cashPnl"))
        realized = _f(p.get("realizedPnl"))
        init = _f(p.get("initialValue"))
        cur_price = _f(p.get("curPrice"), default=-1)
        cur_val = _f(p.get("currentValue"))
        total_invested += init
        if init < 5:
            tiny_cnt += 1
        resolved = (cur_price in (0.0, 1.0)) or (abs(realized) > 1e-9 and cur_val < 1e-6)
        if resolved:
            pnl = cash if cash else realized
            pnls_closed.append(pnl)
            invested_closed += init
            if pnl > 0:
                wins += 1
            elif pnl < 0:
                losses += 1
        else:
            open_cnt += 1

    closed = len(pnls_closed)
    if closed == 0:
        return None

    net_pnl = sum(pnls_closed)
    gross_win = sum(x for x in pnls_closed if x > 0)
    gross_loss = -sum(x for x in pnls_closed if x < 0)
    win_rate = wins / closed
    roi = net_pnl / invested_closed if invested_closed > 0 else 0.0
    pf = gross_win / gross_loss if gross_loss > 1e-9 else 999.0

    pos_pnls = sorted((x for x in pnls_closed if x > 0), reverse=True)
    if pos_pnls:
        top1 = pos_pnls[0] / sum(pos_pnls)
        top3 = sum(pos_pnls[:3]) / sum(pos_pnls)
    else:
        top1 = top3 = 1.0

    tiny_ratio = tiny_cnt / n
    mm_flag = (n > 400 and tiny_ratio > 0.5) or (n > 1000)

    m = {
        "address": address,
        "net_pnl": round(net_pnl, 2),
        "roi": round(roi, 4),
        "closed_markets": closed,
        "open_positions": open_cnt,
        "total_positions": n,
        "win_rate": round(win_rate, 4),
        "profit_factor": round(min(pf, 999), 2),
        "top1_share": round(top1, 3),
        "top3_share": round(top3, 3),
        "invested": round(invested_closed, 2),
        "tiny_ratio": round(tiny_ratio, 3),
        "market_maker": mm_flag,
    }
    m["score"] = score(m)
    return m


def score(m):
    if m["net_pnl"] <= 0 or m["roi"] <= 0:
        return 0.0
    roi_c = min(m["roi"], 1.0)
    pf_c = min(m["profit_factor"], 5.0) / 5.0
    sample_c = min(math.log10(m["closed_markets"] + 1) / 2.5, 1.0)
    diversity = max(1.0 - m["top3_share"], 0.0)
    s = 0.30 * roi_c + 0.25 * pf_c + 0.25 * sample_c + 0.20 * diversity
    if m["market_maker"]:
        s *= 0.3
    return round(s * 100, 2)

MARKETS_URL = f"{GAMMA_API}/markets"
HOLDERS_URL = f"{DATA_API}/holders"


def fetch_closed_markets(max_markets=400, pause=0.3, progress=None):
    out, offset, limit = [], 0, 100
    while len(out) < max_markets:
        params = {"closed": "true", "limit": limit, "offset": offset,
                  "order": "volumeNum", "ascending": "false"}
        url = f"{MARKETS_URL}?" + urllib.parse.urlencode(params)
        rows = api_get(url, pause=pause)
        if isinstance(rows, dict):
            rows = rows.get("data") or []
        if not rows:
            break
        for m in rows:
            if isinstance(m, dict):
                cid = m.get("conditionId") or m.get("condition_id")
                if cid:
                    out.append(cid)
        if len(rows) < limit:
            break
        offset += limit
    return out[:max_markets]


def fetch_market_holders(condition_id, limit=50, pause=0.3):
    url = f"{HOLDERS_URL}?" + urllib.parse.urlencode(
        {"market": condition_id, "limit": limit})
    payload = api_get(url, pause=pause)
    if payload is None:
        return []
    groups = payload if isinstance(payload, list) else [payload]
    addrs = []
    for grp in groups:
        if not isinstance(grp, dict):
            continue
        for h in (grp.get("holders") or grp.get("data") or []):
            if not isinstance(h, dict):
                continue
            x = str(h.get("proxyWallet") or h.get("address") or "").lower().strip()
            if x.startswith("0x") and len(x) == 42:
                addrs.append(x)
    return addrs


def discover_from_markets(max_markets=300, holders_per_market=50,
                          max_wallets=0, pause=0.3, progress=None):
    if progress:
        progress(0, 1, "Kapanmis marketler listeleniyor...")
    markets = fetch_closed_markets(max_markets=max_markets, pause=pause)
    if not markets:
        return {}
    found = {}
    for i, cid in enumerate(markets, 1):
        for x in fetch_market_holders(cid, limit=holders_per_market, pause=pause):
            if x in found:
                found[x]["seen"] += 1
            else:
                found[x] = {"name": "", "seen": 1}
        if progress:
            progress(i, len(markets),
                     f"{i}/{len(markets)} market - {len(found)} benzersiz cuzdan")
        if max_wallets and len(found) >= max_wallets:
            break
    return dict(sorted(found.items(), key=lambda kv: kv[1]["seen"], reverse=True))
