"""Polymarket 5dk BTC "Fast Market" reversal tarama botu (tek-parca, asenkron).

Amac: EMIR ACMAZ. Binance spot mikroyapisindan (OBI + balina duvari + kusursuz
USD parite) Polymarket CLOB defterinin 1.5-3 sn gecikmesinden ONCE anlik terse
donus (reversal) sinyali uretir ve canli bir web dashboard'da gosterir.

Mimari:
    * Tek Binance combined WebSocket -> btcusdt@ticker + usdcusdt@ticker +
      btcusdt@depth20@100ms (uc akim birbirini bloklamaz).
    * Kusursuz USD parite:  Clean_BTC_USD = BTC_USDT / USDC_USDT.
    * OBI = (Sum_bids - Sum_asks) / (Sum_bids + Sum_asks)  (ilk 10 kademe).
    * Balina duvari: tek fiyatta >= WHALE_WALL_BTC yigilma -> anlik uyari.
    * Polymarket data-api holders -> arka planda top-5 cuzdan (opsiyonel/graceful).
    * Web dashboard: stdlib asyncio HTTP sunucusu (ek bagimlilik yok), tarayici
      /state JSON'unu ~750ms'de bir cekip canli gunceller.

Calistir:  python reversal_scanner.py   ->  http://127.0.0.1:8899
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

import requests
from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

# --------------------------------------------------------------------------- #
# Config — tumu ortam degiskeniyle (env) gecersiz kilinabilir; VPS'te .env /
# systemd EnvironmentFile ile ayarlanir. Deger verilmezse guvenli varsayilan.
# --------------------------------------------------------------------------- #
def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def _env_f(name: str, default: float) -> float:
    try:
        return float(os.environ[name])
    except (KeyError, ValueError):
        return default


def _env_i(name: str, default: int) -> int:
    try:
        return int(os.environ[name])
    except (KeyError, ValueError):
        return default


def _env_b(name: str, default: bool) -> bool:
    val = os.environ.get(name)
    if val is None:
        return default
    return val.strip().lower() in ("1", "true", "yes", "on", "evet")


OBI_THRESHOLD: float = _env_f("OBI_THRESHOLD", 0.65)      # +/- reversal alarm esigi
WHALE_WALL_BTC: float = _env_f("WHALE_WALL_BTC", 50.0)    # tek fiyatta balina duvari (BTC)
DEPTH_LEVELS: int = _env_i("DEPTH_LEVELS", 10)            # OBI icin ilk N kademe
ALARM_DEBOUNCE_SEC: float = _env_f("ALARM_DEBOUNCE_SEC", 10.0)

# --- Paper trade (guclu sinyal -> sanal "cagri"; GERCEK EMIR YOK) ----------- #
# MODEL: 5dk pencere BASINA TEK cagri. Guclu sinyalde (|OBI|>=esik) o pencere icin
# bir yon secilir ve PENCERE KAPANISINDA gercek market cozumune gore puanlanir:
#   market UP cozer  <=> kapanis > acilis(price-to-beat);  DOWN cozer <=> tersi.
# Acilis/kapanis: RTDS Chainlink (VPS'te canli, gercek Polymarket sonucu) ya da
# yoksa Binance kusursuz fiyat (pencere-hizali yedek). Ayni markette YES ve NO
# ayni sonucun iki yuzu -> ikisi birden kaybedemez. Olcut: ISABET (%).
# Yon haritasi:
#   reversal (varsayilan): +OBI (asiri alici, tepe) -> NO/asagi; -OBI -> YES/yukari
#   momentum: +OBI -> YES/yukari; -OBI -> NO/asagi (spec metni)
PAPER_ENABLED: bool = _env_b("PAPER_ENABLED", True)
STRONG_OBI_THRESHOLD: float = _env_f("STRONG_OBI_THRESHOLD", 0.80)
PAPER_DIRECTION: str = _env("PAPER_DIRECTION", "reversal").lower()  # reversal | momentum
PAPER_INVERT: bool = _env_b("PAPER_INVERT", False)   # True: son yonu TERSINE cevir (sinyal down->up)
# Giris fiyat filtresi (kontrat 0..1). Alacagimiz tarafin fiyati bu araligin
# disindaysa GIRME. Varsayilan: yalniz < 0.70 (pahali kontrati alma). Fiyat
# bilinmiyorsa (gamma yok) filtre uygulanmaz, giris serbest.
PAPER_MAX_ENTRY_PRICE: float = _env_f("PAPER_MAX_ENTRY_PRICE", 0.70)  # >= bu ise girme (0=kapali)
PAPER_MIN_ENTRY_PRICE: float = _env_f("PAPER_MIN_ENTRY_PRICE", 0.0)   # < bu ise girme (0=kapali)
PAPER_REQUIRE_WHALE: bool = _env_b("PAPER_REQUIRE_WHALE", False)
WHALE_CONFIRM_SEC: float = _env_f("WHALE_CONFIRM_SEC", 5.0)
# Giris SON DAKIKAYA birakilir + son dakikada "donus istatistigi" yeterli olmali.
# Donus istatistigi = son REVERSAL_LOOKBACK_SEC icinde |OBI|>=guclu esik olan tick'lerin
# DOMINANT taraftaki orani (0..1). Yuksek = surekli tek-yonlu asiri baski birikmis
# (yay gerilmis) -> reversal olgun. Sadece bu oran >= REVERSAL_STAT_MIN ise girilir.
ENTRY_WINDOW_SEC: float = _env_f("ENTRY_WINDOW_SEC", 60.0)            # yalniz pencerenin son N sn'si
REVERSAL_LOOKBACK_SEC: float = _env_f("REVERSAL_LOOKBACK_SEC", 60.0)  # istatistik penceresi
REVERSAL_STAT_MIN: float = _env_f("REVERSAL_STAT_MIN", 0.5)           # giris icin min oran (0..1)
# Net PnL: her cagri icin varsayimsal $ notional; giris fiyati = o anki gamma
# outcome fiyati (canli). Kazanan $1'e cozer. Fiyat yoksa o cagri PnL'e katilmaz.
PAPER_STAKE_USDC: float = _env_f("PAPER_STAKE_USDC", 1.0)
PRICE_POLL_SEC: float = _env_f("PRICE_POLL_SEC", 10.0)                # gamma fiyat yoklama araligi
# Alarm-sayisi tetikleyicisi: bu pencerede >= bu kadar reversal alarmi olduysa
# son dakikada paper giris acilabilir. VARSAYILAN 0 = KAPALI (denendi, negatif
# sonuc verdi; istenirse env ile acilir). Alarm sayaci + listesi her pencere
# sifirlanir (market kapaninca "alarmlar kapanir").
ALARM_ENTRY_MIN: int = _env_i("ALARM_ENTRY_MIN", 0)
# Balina AGRESIF ISLEM AKISI (USD) — 3. paper tetikleyici. Her aggTrade'i USD'ye
# cevirir ($=fiyat×miktar), >= WHALE_MIN_USD olanlari "balina" sayar, son
# WHALE_FLOW_SEC'te net akisi (alim−satim USD) hesaplar. Fiyat price-to-beat'in
# TERS tarafindayken (or. altinda) balinalar mesafeyi kapatacak yonde (alim)
# WHALE_NET_MIN_USD'den fazla vuruyorsa -> o yone (YES) reversal girisi.
WHALE_FLOW_SEC: float = _env_f("WHALE_FLOW_SEC", 30.0)
WHALE_MIN_USD: float = _env_f("WHALE_MIN_USD", 10000.0)
WHALE_NET_MIN_USD: float = _env_f("WHALE_NET_MIN_USD", 50000.0)
WHALE_GAP_MAX_USD: float = _env_f("WHALE_GAP_MAX_USD", 0.0)   # |gap| ust siniri (0=sinirsiz)
WHALE_TIERS: tuple = (10000.0, 20000.0, 50000.0, 100000.0)    # USD kademe kenarlari

# Derin defter (REST) — OBI ve balina duvari artik TOUCH degil, mid ±BAND$ icindeki
# GERCEK likiditeden hesaplanir. depth20 (touch snapshot ~$2, toz) yerine tam defter.
DEPTH_BAND_USD: float = _env_f("DEPTH_BAND_USD", 50.0)        # mid ±$ bandi (OBI + duvar)
DEPTH_POLL_SEC: float = _env_f("DEPTH_POLL_SEC", 1.5)         # REST yoklama araligi
DEPTH_LIMIT: int = _env_i("DEPTH_LIMIT", 1000)               # REST kademe sayisi (weight~50)
DEPTH_REST_URL: str = _env("DEPTH_REST_URL", "https://api.binance.com/api/v3/depth")

HOLDERS_POLL_SEC: float = _env_f("HOLDERS_POLL_SEC", 60.0)
HOLDERS_ENABLED: bool = _env_b("HOLDERS_ENABLED", True)
# Bos birakilirsa aktif 5dk market'in conditionId'si gamma-api'den OTOMATIK cozulur.
POLY_CONDITION_ID: str = _env("POLY_CONDITION_ID", "")
LOG_LEVEL: str = _env("LOG_LEVEL", "INFO").upper()

# Dashboard. VPS'te varsayilan 127.0.0.1'de kalir (guvenli) -> tarayici icin SSH
# tuneli onerilir: ssh -L 8899:127.0.0.1:8899 user@vps. Herkese acmak icin
# DASH_HOST=0.0.0.0 + guvenlik duvari kurali (README).
DASH_HOST: str = _env("DASH_HOST", "127.0.0.1")
DASH_PORT: int = _env_i("DASH_PORT", 8899)

# Combined stream: ticker + parite + aggTrade (balina akisi). Derinlik artik
# REST'ten (derin defter, band-bazli) — depth20 touch-noise'u kaldirildi.
BINANCE_WS_URL: str = _env(
    "BINANCE_WS_URL",
    "wss://stream.binance.com:9443/stream"
    "?streams=btcusdt@ticker/usdcusdt@ticker/btcusdt@aggTrade",
)

# DIKKAT: Spec'teki "https://polymarket.com{condition_id}&limit=5" hatalidir.
# Dogru holder endpoint'i data-api'dir:
HOLDERS_URL: str = "https://data-api.polymarket.com/holders"
GAMMA_URL: str = "https://gamma-api.polymarket.com/markets?slug="
HTTP_HEADERS: dict[str, str] = {"User-Agent": "Mozilla/5.0 reversal-scanner"}

WS_BACKOFF_SEC: float = 2.0          # yeniden baglanma bekleme suresi
WS_OPEN_TIMEOUT_SEC: float = 10.0

# Polymarket RTDS — 5dk marketlerin RESOLVE oldugu birebir Chainlink BTC/USD fiyati.
# DIKKAT: polymarket.com alt alani -> Turkiye'de DNS engelli; ev aginda baglanmaz
# (graceful bekler, cokmez). VPS'te canli gelir.
RTDS_WS_URL: str = _env("RTDS_WS_URL", "wss://ws-live-data.polymarket.com")
RTDS_SUB: str = json.dumps(
    {
        "action": "subscribe",
        "subscriptions": [
            {"topic": "crypto_prices_chainlink", "type": "*",
             "filters": '{"symbol":"btc/usd"}'},
        ],
    }
)
RTDS_KEEPALIVE_SEC: float = 5.0      # RTDS "PING" keepalive araligi
P2B_MAX_BEFORE_SEC: float = 3.0      # price-to-beat sinir toleransi (first_after/last_before)
WINDOW_SEC: int = 300               # 5dk market penceresi

log = logging.getLogger("reversal")


# --------------------------------------------------------------------------- #
# Paylasilan durum
# --------------------------------------------------------------------------- #
@dataclass
class ScannerState:
    """Tum gorevlerin okudugu/yazdigi anlik piyasa durumu (dashboard buradan okur)."""

    btc_usdt: float = 0.0
    usdc_usdt: float = 0.0
    last_obi: float = 0.0
    last_obi_ts: float = 0.0
    connected: bool = False
    # Son gorulen balina duvari: (taraf, fiyat, miktar, epoch)
    last_whale: Optional[tuple[str, float, float, float]] = None
    holders: list[dict] = field(default_factory=list)
    holders_status: str = "baslatiliyor"
    holders_market: str = ""             # aktif takip edilen conditionId
    # Polymarket RTDS (Chainlink) canli fiyat + price-to-beat
    poly_btc: float = 0.0
    poly_btc_ts: float = 0.0
    poly_connected: bool = False
    poly_status: str = "baslatiliyor"
    price_to_beat: Optional[float] = None
    p2b_source: str = ""
    window_ts_cur: int = 0
    # Canli Polymarket kontrat fiyatlari (gamma outcomePrices) — net PnL girisi
    up_price: Optional[float] = None
    down_price: Optional[float] = None
    price_window_ts: int = 0
    # Binance-tabanli pencere acilisi (RTDS yoksa yedek "price-to-beat")
    win_open_binance: Optional[float] = None
    win_open_ts: int = 0
    # Rolling gecmis (dashboard tablolari)
    alarms: deque = field(default_factory=lambda: deque(maxlen=25))
    whales: deque = field(default_factory=lambda: deque(maxlen=25))
    # Pencere-bazli alarm sayaci (her pencere sifirlanir -> "market kapaninca kapan")
    alarm_window_ts: int = 0
    window_alarm_count: int = 0
    window_alarm_yes: int = 0
    window_alarm_no: int = 0
    # OBI zaman serisi (son dakika donus istatistigi icin): (ts, obi)
    obi_hist: deque = field(default_factory=lambda: deque(maxlen=2000))
    # Balina agresif islem akisi: (ts, usd, is_buy) — yalniz >= WHALE_MIN_USD
    whale_trades: deque = field(default_factory=lambda: deque(maxlen=5000))
    # Derin defter band ozeti (mid ±DEPTH_BAND_USD)
    depth_ok: bool = False
    depth_ts: float = 0.0
    band_bid_btc: float = 0.0
    band_ask_btc: float = 0.0
    band_bid_usd: float = 0.0
    band_ask_usd: float = 0.0
    wall_last: dict = field(default_factory=dict)   # duvar dedup: side -> (price, ts)
    # Paper trade (pencere-cozumu): pencere basina tek "cagri" + kapali gecmis
    paper_open: Optional[dict] = None
    paper_trades: deque = field(default_factory=lambda: deque(maxlen=25))
    paper_seq: int = 0
    paper_last_window: int = 0            # cagri acilan son pencere (tekrar acmayi engeller)
    # Yon basina son alarm zamani (debounce): {"YES": ts, "NO": ts}
    _last_alarm: dict[str, float] = field(default_factory=dict)

    @property
    def clean_btc_usd(self) -> Optional[float]:
        """Parite sapmasindan aritilmis net BTC/USD. Veri yoksa None."""
        if self.btc_usdt <= 0.0 or self.usdc_usdt <= 0.0:
            return None
        return self.btc_usdt / self.usdc_usdt

    def alarm_allowed(self, direction: str, now: float) -> bool:
        """Ayni yon icin debounce penceresi gectiyse True."""
        last = self._last_alarm.get(direction, 0.0)
        if now - last >= ALARM_DEBOUNCE_SEC:
            self._last_alarm[direction] = now
            return True
        return False

    def roll_alarm_window(self, now: float) -> None:
        """Pencere degistiyse alarm sayac VE listesini sifirla (market kapaninca kapan)."""
        win = window_ts(now)
        if win != self.alarm_window_ts:
            self.alarm_window_ts = win
            self.window_alarm_count = 0
            self.window_alarm_yes = 0
            self.window_alarm_no = 0
            self.alarms.clear()  # yeni market -> alarm listesi de temizlenir

    def record_alarm(self, direction: str, obi: float, now: float) -> None:
        self.roll_alarm_window(now)
        self.window_alarm_count += 1
        if direction == "YES":
            self.window_alarm_yes += 1
        else:
            self.window_alarm_no += 1
        clean = self.clean_btc_usd
        self.alarms.appendleft(
            {"ts": now, "dir": direction, "obi": round(obi, 3),
             "price": round(clean, 2) if clean is not None else None}
        )

    def record_whale(self, side: str, price: float, qty: float, now: float) -> None:
        self.last_whale = (side, price, qty, now)
        self.whales.appendleft(
            {"ts": now, "side": side, "price": round(price, 2), "qty": round(qty, 2)}
        )

    # --- Paper trade (pencere-cozumu) --------------------------------------- #
    def _whale_fresh(self, now: float) -> bool:
        """Son balina duvari WHALE_CONFIRM_SEC icinde mi (taze onay)."""
        if self.last_whale is None:
            return False
        return (now - self.last_whale[3]) <= WHALE_CONFIRM_SEC

    def update_window_open(self, now: float) -> None:
        """Her pencerenin ilk kusursuz fiyatini Binance-tabanli acilis olarak yakalar
        (RTDS yoksa price-to-beat yedegi)."""
        clean = self.clean_btc_usd
        if clean is None:
            return
        win = window_ts(now)
        if win != self.win_open_ts:
            self.win_open_ts = win
            self.win_open_binance = clean

    def _window_open(self, win: int) -> tuple[Optional[float], str]:
        """Verilen pencerenin acilis fiyati: RTDS price-to-beat (gercek) yoksa Binance."""
        if self.price_to_beat and self.window_ts_cur == win:
            return self.price_to_beat, "chainlink"
        if self.win_open_binance and self.win_open_ts == win:
            return self.win_open_binance, "binance"
        return None, ""

    def _window_close(self, source: str) -> Optional[float]:
        """Pencere kapanis fiyati (acilisla ayni kaynaktan)."""
        if source == "chainlink":
            return self.poly_btc or None
        return self.clean_btc_usd

    def current_resolution(self) -> Optional[dict]:
        """Aktif pencerenin ANLIK cozumu: su an kapansa market hangi tarafi cozer.

        resolved = YES (yukari) ise kapanis > acilis(price-to-beat). Balinalarin
        kazanip kaybettigini bununla kiyaslariz. Acilis/kapanis yoksa None.
        """
        now = time.time()
        win = window_ts(now)
        open_price, source = self._window_open(win)
        if open_price is None:
            return None
        close_price = self._window_close(source)
        if close_price is None:
            return None
        resolved = "YES" if close_price > open_price else "NO"
        return {
            "resolved": resolved,
            "open": round(open_price, 2),
            "close": round(close_price, 2),
            "margin": round(close_price - open_price, 2),
            "source": source,
            "sec_left": round(max(0.0, win + WINDOW_SEC - now), 1),
        }

    def push_obi(self, obi: float, now: float) -> None:
        """OBI'yi zaman serisine ekler (son dakika donus istatistigi icin)."""
        self.obi_hist.append((now, obi))

    def reversal_stat(self, now: float) -> tuple[float, Optional[str]]:
        """Son REVERSAL_LOOKBACK_SEC penceresinde donus istatistigi.

        Doner: (oran, dominant_taraf). oran = |OBI|>=guclu esik olan tick'lerin
        DOMINANT taraftaki orani (0..1). Yetersiz veri -> (0.0, None).
        """
        lb = now - REVERSAL_LOOKBACK_SEC
        recent = [o for (t, o) in self.obi_hist if t >= lb]
        if len(recent) < 5:
            return 0.0, None
        strong = [o for o in recent if abs(o) >= STRONG_OBI_THRESHOLD]
        if not strong:
            return 0.0, None
        pos = sum(1 for o in strong if o > 0)
        neg = len(strong) - pos
        dom = "+" if pos >= neg else "-"
        same_side = pos if dom == "+" else neg
        return same_side / len(recent), dom

    # --- Balina agresif islem akisi (USD) ----------------------------------- #
    def push_trade(self, usd: float, is_buy: bool, now: float) -> None:
        """Balina buyuklugundeki bir agresif islemi akisa ekler."""
        if usd >= WHALE_MIN_USD:
            self.whale_trades.append((now, usd, is_buy))

    def whale_flow(self, now: float) -> dict:
        """Son WHALE_FLOW_SEC'te balina akisi: net (alim−satim), kademe kirilimi."""
        cutoff = now - WHALE_FLOW_SEC
        buy = sell = 0.0
        n = 0
        # kademeler: [10-20k],[20-50k],[50-100k],[100k+]
        bands = [{"lo": WHALE_TIERS[0], "hi": WHALE_TIERS[1], "buy": 0.0, "sell": 0.0},
                 {"lo": WHALE_TIERS[1], "hi": WHALE_TIERS[2], "buy": 0.0, "sell": 0.0},
                 {"lo": WHALE_TIERS[2], "hi": WHALE_TIERS[3], "buy": 0.0, "sell": 0.0},
                 {"lo": WHALE_TIERS[3], "hi": None, "buy": 0.0, "sell": 0.0}]
        for ts, usd, is_buy in self.whale_trades:
            if ts < cutoff:
                continue
            n += 1
            if usd >= WHALE_TIERS[3]:
                bi = 3
            elif usd >= WHALE_TIERS[2]:
                bi = 2
            elif usd >= WHALE_TIERS[1]:
                bi = 1
            else:
                bi = 0
            if is_buy:
                buy += usd
                bands[bi]["buy"] += usd
            else:
                sell += usd
                bands[bi]["sell"] += usd
        for b in bands:
            b["buy"] = round(b["buy"], 0)
            b["sell"] = round(b["sell"], 0)
        return {"net": round(buy - sell, 0), "buy": round(buy, 0),
                "sell": round(sell, 0), "bands": bands, "n": n}

    def whale_gap_signal(self, now: float) -> Optional[dict]:
        """Fiyat p2b'nin ters tarafindayken balinalar mesafeyi kapatacak yonde
        vuruyorsa (net akis) reversal tarafini dondurur; yoksa side=None."""
        flow = self.whale_flow(now)
        net = flow["net"]
        price = self.poly_btc or self.clean_btc_usd
        p2b = self.price_to_beat or self.win_open_binance
        if not price or not p2b:
            return {"side": None, "net": net, "gap": None, "flow": flow}
        gap = price - p2b
        side = None
        if gap < 0 and net >= WHALE_NET_MIN_USD:      # acilis ALTINDA + balina ALIM -> yukari
            side = "YES"
        elif gap > 0 and net <= -WHALE_NET_MIN_USD:   # acilis USTUNDE + balina SATIM -> asagi
            side = "NO"
        if side and WHALE_GAP_MAX_USD > 0 and abs(gap) > WHALE_GAP_MAX_USD:
            side = None  # mesafe kapanamayacak kadar buyuk
        return {"side": side, "net": net, "gap": round(gap, 2), "flow": flow}

    def whale_summary(self, now: float) -> dict:
        """Dashboard icin balina akisi + gap + tetik + canli tape (son islemler)."""
        sig = self.whale_gap_signal(now)
        f = sig["flow"]
        # Canli tape: son 12 balina islemi (en yeni ustte), ms damgali.
        recent = [{"ts": ts, "usd": round(usd, 0), "buy": is_buy}
                  for ts, usd, is_buy in list(self.whale_trades)[-12:][::-1]]
        return {
            "net": f["net"], "buy": f["buy"], "sell": f["sell"],
            "bands": f["bands"], "n": f["n"],
            "gap": sig["gap"], "side": sig["side"],
            "min_usd": WHALE_MIN_USD, "net_min": WHALE_NET_MIN_USD,
            "window_sec": WHALE_FLOW_SEC,
            "recent": recent,
        }

    def maybe_open_paper(self, obi: float, now: float) -> None:
        """SON DAKIKADA + donus istatistigi yeterliyse pencere icin TEK cagri acar."""
        if not PAPER_ENABLED or self.paper_open is not None:
            return
        win = window_ts(now)
        if win == self.paper_last_window:
            return  # bu pencerede zaten cagri acildi (tek pozisyon/market)
        sec_left = win + WINDOW_SEC - now
        if sec_left > ENTRY_WINDOW_SEC:
            return  # henuz son dakikaya girilmedi
        # Uc tetikleyici: (1) donus istatistigi, (2) pencere alarm sayisi,
        # (3) balina+gap (agresif balina akisi mesafeyi kapatiyor).
        stat, dom = self.reversal_stat(now)
        trig_stat = dom is not None and stat >= REVERSAL_STAT_MIN
        alarm_ct = self.window_alarm_count
        trig_alarm = ALARM_ENTRY_MIN > 0 and alarm_ct >= ALARM_ENTRY_MIN
        wsig = self.whale_gap_signal(now)
        trig_whale = wsig["side"] is not None
        if not (trig_stat or trig_alarm or trig_whale):
            return  # hicbir tetikleyici yeterli degil
        if PAPER_REQUIRE_WHALE and not self._whale_fresh(now):
            return
        open_price, source = self._window_open(win)
        if open_price is None:
            return  # pencere acilisi bilinmiyor (gec katilim) -> puanlanamaz, acma
        # Yon secimi: balina tetigi BALINANIN ittigi tarafi verir (takip); stat/alarm
        # ise reversal (dominant baskinin tersi). Oncelik: balina > stat > alarm.
        if trig_whale:
            side = wsig["side"]
            trigger = "whale"
        else:
            if not trig_stat:
                dom = "+" if self.window_alarm_yes >= self.window_alarm_no else "-"
            trigger = "stat+alarm" if (trig_stat and trig_alarm) else ("stat" if trig_stat else "alarm")
            if PAPER_DIRECTION == "momentum":
                side = "YES" if dom == "+" else "NO"
            else:  # reversal (varsayilan)
                side = "NO" if dom == "+" else "YES"
        # TERS mod: sinyalin verdigi yonu cevir (sinyal down -> up).
        if PAPER_INVERT:
            side = "NO" if side == "YES" else "YES"
            trigger += "+ters"
        # Giris kontrat fiyati (o anki gamma outcome fiyati) -> net PnL girisi.
        cprice = None
        if self.price_window_ts == win:
            cprice = self.up_price if side == "YES" else self.down_price
        # Giris fiyat filtresi: pahali (>= max) ya da cok ucuz (< min) ise girme.
        if cprice is not None:
            if PAPER_MAX_ENTRY_PRICE > 0 and cprice >= PAPER_MAX_ENTRY_PRICE:
                return
            if PAPER_MIN_ENTRY_PRICE > 0 and cprice < PAPER_MIN_ENTRY_PRICE:
                return
        self.paper_seq += 1
        self.paper_last_window = win
        self.paper_open = {
            "id": self.paper_seq,
            "window_ts": win,
            "side": side,
            "dir_mode": PAPER_DIRECTION,
            "entry_obi": round(obi, 3),
            "entry_stat": round(stat, 3),
            "dom": dom,
            "entry_ts": now,
            "sec_left_at_entry": round(sec_left, 1),
            "open_price": round(open_price, 2),
            "source": source,
            "entry_cprice": round(cprice, 4) if cprice else None,
            "trigger": trigger,
            "inverted": PAPER_INVERT,
            "entry_alarms": alarm_ct,
            "entry_whale_net": wsig["net"],
            "entry_gap": wsig["gap"],
        }
        log.warning(
            "\U0001F4BC [PAPER CAGRI #%d] pencere %d | son %.0fsn | tetik=%s (ist=%.2f alarm=%d "
            "balina_net=%.0f$ gap=%s) -> %s @ %s | acilis %.2f (%s)",
            self.paper_seq, win, sec_left, trigger, stat, alarm_ct, wsig["net"],
            f"{wsig['gap']:+.1f}" if wsig["gap"] is not None else "?", side,
            f"{cprice:.3f}c" if cprice else "fiyat yok", open_price, source,
        )

    def settle_paper_if_due(self, now: float) -> None:
        """Pencere kapandiginda cagriyi gercek market cozumune gore puanlar."""
        p = self.paper_open
        if p is None or now < p["window_ts"] + WINDOW_SEC:
            return
        close_price = self._window_close(p["source"])
        if close_price is None:
            return  # kapanis fiyati yok -> sonraki tick'te dene
        open_price = p["open_price"]
        resolved = "YES" if close_price > open_price else "NO"  # UP=YES / DOWN=NO
        win = p["side"] == resolved
        margin = round(close_price - open_price, 2)  # +: market yukari cozdu
        # Net PnL: stake/giris_fiyati kadar pay al; kazanan $1'e cozer.
        pnl = None
        ep = p.get("entry_cprice")
        if ep and ep > 0:
            shares = PAPER_STAKE_USDC / ep
            pnl = round(shares * ((1.0 if win else 0.0) - ep), 2)
        trade = {**p, "close_price": round(close_price, 2), "resolved": resolved,
                 "margin": margin, "win": win, "pnl": pnl, "settled_ts": now}
        self.paper_trades.appendleft(trade)
        self.paper_open = None
        log.warning(
            "\U0001F4BC [PAPER SONUC #%d] cagri %s @ %s | market %s cozdu | marj %+.2f | %s | PnL %s",
            trade["id"], p["side"], f"{ep:.3f}c" if ep else "fiyatsiz", resolved, margin,
            "ISABET" if win else "ISKA", f"{pnl:+.2f}$" if pnl is not None else "—",
        )

    def paper_summary(self) -> dict:
        """Dashboard icin paper ozeti (acik cagri + isabet istatistigi + gecmis)."""
        trades = list(self.paper_trades)
        n = len(trades)
        wins = sum(1 for t in trades if t["win"])
        op: Optional[dict] = None
        if self.paper_open is not None:
            p = self.paper_open
            close_now = self._window_close(p["source"])
            prov = None  # su an kapansa ne cozerdi (provizyonel)
            if close_now is not None:
                resolved_now = "YES" if close_now > p["open_price"] else "NO"
                prov = {"resolved": resolved_now, "win": p["side"] == resolved_now,
                        "margin": round(close_now - p["open_price"], 2)}
            op = {
                **p,
                "sec_left": round(max(0.0, p["window_ts"] + WINDOW_SEC - time.time()), 1),
                "prov": prov,
            }
        stat, dom = self.reversal_stat(time.time())
        pnls = [t["pnl"] for t in trades if t.get("pnl") is not None]
        net_pnl = round(sum(pnls), 2) if pnls else None
        return {
            "enabled": PAPER_ENABLED,
            "strong_threshold": STRONG_OBI_THRESHOLD,
            "direction": PAPER_DIRECTION,
            "inverted": PAPER_INVERT,
            "entry_window_sec": ENTRY_WINDOW_SEC,
            "stat_min": REVERSAL_STAT_MIN,
            "lookback_sec": REVERSAL_LOOKBACK_SEC,
            "rev_stat": round(stat, 3),
            "rev_side": dom,
            "stake": PAPER_STAKE_USDC,
            "net_pnl": net_pnl,
            "priced_n": len(pnls),
            "up_price": self.up_price,
            "down_price": self.down_price,
            "open": op,
            "n": n,
            "wins": wins,
            "hit_rate": round(100.0 * wins / n, 1) if n else None,
            "trades": trades,
        }

    def snapshot(self) -> dict:
        """Dashboard'in /state uc noktasina donen JSON-uyumlu goruntu."""
        clean = self.clean_btc_usd
        gap = None
        if self.price_to_beat and self.poly_btc:
            gap = round(self.poly_btc - self.price_to_beat, 2)
        basis = None
        if clean is not None and self.poly_btc:
            basis = round(clean - self.poly_btc, 2)
        sec_left = None
        if self.window_ts_cur:
            sec_left = max(0.0, self.window_ts_cur + WINDOW_SEC - time.time())
        return {
            "connected": self.connected,
            "btc_usdt": self.btc_usdt or None,
            "usdc_usdt": self.usdc_usdt or None,
            "clean_btc_usd": round(clean, 2) if clean is not None else None,
            "obi": round(self.last_obi, 4),
            "obi_ts": self.last_obi_ts,
            "obi_threshold": OBI_THRESHOLD,
            "whale_threshold": WHALE_WALL_BTC,
            # Derin defter band ozeti (mid ±DEPTH_BAND_USD)
            "depth_ok": self.depth_ok,
            "depth_band_usd": DEPTH_BAND_USD,
            "band_bid_btc": self.band_bid_btc,
            "band_ask_btc": self.band_ask_btc,
            "band_bid_usd": self.band_bid_usd,
            "band_ask_usd": self.band_ask_usd,
            # Polymarket RTDS (Chainlink) + price-to-beat
            "poly_btc": round(self.poly_btc, 2) if self.poly_btc else None,
            "poly_btc_ts": self.poly_btc_ts,
            "poly_connected": self.poly_connected,
            "poly_status": self.poly_status,
            "price_to_beat": round(self.price_to_beat, 2) if self.price_to_beat else None,
            "p2b_source": self.p2b_source,
            "window_ts": self.window_ts_cur,
            "sec_left": round(sec_left, 1) if sec_left is not None else None,
            "gap": gap,
            "basis": basis,
            "alarms": list(self.alarms),
            "whales": list(self.whales),
            "paper": self.paper_summary(),
            "holders": self.holders,
            "holders_status": self.holders_status,
            "holders_market": self.holders_market,
            "market_now": self.current_resolution(),
            "up_price": self.up_price,
            "down_price": self.down_price,
            "window_alarms": {
                "count": self.window_alarm_count,
                "yes": self.window_alarm_yes,
                "no": self.window_alarm_no,
                "min": ALARM_ENTRY_MIN,
            },
            "whale_flow": self.whale_summary(time.time()),
            "server_time": time.time(),
        }


# --------------------------------------------------------------------------- #
# Binance akim ayristirma (saf fonksiyonlar)
# --------------------------------------------------------------------------- #
def parse_combined(raw: str) -> Optional[tuple[str, dict]]:
    """Combined stream zarfini coz: {"stream": "...", "data": {...}}."""
    try:
        obj = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return None
    if not isinstance(obj, dict):
        return None
    stream = obj.get("stream")
    data = obj.get("data")
    if isinstance(stream, str) and isinstance(data, dict):
        return stream, data
    return None


# --------------------------------------------------------------------------- #
# Reversal sinyal matrisi
# --------------------------------------------------------------------------- #
def evaluate_reversal(state: ScannerState, obi: float) -> None:
    """OBI esigi asilirsa terse donus alarmi uretir (debounce'lu)."""
    now = time.time()
    state.push_obi(obi, now)  # son dakika donus istatistigi icin zaman serisi
    state.roll_alarm_window(now)  # pencere degistiyse alarm sayaclarini sifirla
    clean = state.clean_btc_usd
    price_txt = f"{clean:,.2f} USD" if clean is not None else "parite bekliyor"

    if obi >= OBI_THRESHOLD:
        # Asiri ALICI baskisi: spot yukari kosuyor, poly balinalari henuz gormedi.
        if state.alarm_allowed("YES", now):
            state.record_alarm("YES", obi, now)
            log.warning(
                "\U0001F6A8 [TERS DONUS ALARMI] Binance'te asiri ALICI baskisi! "
                "OBI=%+.3f | BTC=%s | Polymarket balinalari paniklemeden once "
                "'YUKARI (YES)' kontrati topla",
                obi, price_txt,
            )
    elif obi <= -OBI_THRESHOLD:
        # Asiri SATICI baskisi: spot asagi kosuyor.
        if state.alarm_allowed("NO", now):
            state.record_alarm("NO", obi, now)
            log.warning(
                "\U0001F6A8 [TERS DONUS ALARMI] Binance'te asiri SATICI baskisi! "
                "OBI=%+.3f | BTC=%s | Polymarket balinalari mal bosaltmadan once "
                "'ASAGI (NO)' kontratina gec",
                obi, price_txt,
            )

    # Guclu sinyalde sanal pozisyon ac (tek pozisyon; PAPER_ENABLED ise).
    state.maybe_open_paper(obi, now)


def _fetch_depth() -> Optional[tuple[list, list]]:
    """REST'ten tam derin defter (limit kademe). (asyncio.to_thread icinde)."""
    resp = requests.get(
        DEPTH_REST_URL,
        params={"symbol": "BTCUSDT", "limit": DEPTH_LIMIT},
        headers=HTTP_HEADERS,
        timeout=3,
    )
    resp.raise_for_status()
    d = resp.json()
    try:
        bids = [(float(p), float(q)) for p, q in d["bids"]]
        asks = [(float(p), float(q)) for p, q in d["asks"]]
    except (KeyError, TypeError, ValueError):
        return None
    if not bids or not asks:
        return None
    return bids, asks


def _maybe_record_wall(state: ScannerState, side: str, price: float,
                       qty: float, now: float) -> None:
    """Bant icindeki en buyuk duvari kaydet (ayni fiyatta 10sn dedup)."""
    prev = state.wall_last.get(side)
    if prev and abs(prev[0] - price) < 1.0 and (now - prev[1]) < 10.0:
        return
    state.wall_last[side] = (price, now)
    state.record_whale(side, price, qty, now)
    log.info("\U0001F40B [BALINA DUVARI] %s %.1f BTC @ %.2f (mid ±$%.0f bandi)",
             side, qty, price, DEPTH_BAND_USD)


def _process_depth_book(state: ScannerState, bids: list, asks: list) -> None:
    """mid ±DEPTH_BAND_USD bandindaki GERCEK likiditeden OBI + balina duvari."""
    best_bid, best_ask = bids[0][0], asks[0][0]
    if best_bid <= 0 or best_ask <= 0:
        return
    mid = (best_bid + best_ask) / 2.0
    lo, hi = mid - DEPTH_BAND_USD, mid + DEPTH_BAND_USD
    now = time.time()

    bid_btc = bid_usd = 0.0
    bid_wall = (0.0, 0.0)
    for p, q in bids:            # bids fiyat AZALAN -> lo altina inince dur
        if p < lo:
            break
        bid_btc += q
        bid_usd += p * q
        if q > bid_wall[1]:
            bid_wall = (p, q)
    ask_btc = ask_usd = 0.0
    ask_wall = (0.0, 0.0)
    for p, q in asks:            # asks fiyat ARTAN -> hi ustune cikinca dur
        if p > hi:
            break
        ask_btc += q
        ask_usd += p * q
        if q > ask_wall[1]:
            ask_wall = (p, q)

    state.band_bid_btc = round(bid_btc, 3)
    state.band_ask_btc = round(ask_btc, 3)
    state.band_bid_usd = round(bid_usd, 0)
    state.band_ask_usd = round(ask_usd, 0)
    state.depth_ok = True
    state.depth_ts = now

    if bid_wall[1] >= WHALE_WALL_BTC:
        _maybe_record_wall(state, "BID/ALIS", bid_wall[0], bid_wall[1], now)
    if ask_wall[1] >= WHALE_WALL_BTC:
        _maybe_record_wall(state, "ASK/SATIS", ask_wall[0], ask_wall[1], now)

    denom = bid_btc + ask_btc
    if denom > 0:
        obi = (bid_btc - ask_btc) / denom
        state.last_obi = obi
        state.last_obi_ts = now
        evaluate_reversal(state, obi)


async def depth_poll_loop(state: ScannerState, stop: asyncio.Event) -> None:
    """Her DEPTH_POLL_SEC'te tam derin defteri REST'ten ceker; band OBI/duvar hesaplar."""
    while not stop.is_set():
        try:
            snap = await asyncio.to_thread(_fetch_depth)
            if snap is not None:
                _process_depth_book(state, snap[0], snap[1])
        except requests.exceptions.RequestException as exc:
            state.depth_ok = False
            log.warning("Derin defter REST hatasi (graceful): %s", exc)
        except Exception:
            log.exception("Derin defter dongusunde beklenmeyen hata")
        try:
            await asyncio.wait_for(stop.wait(), timeout=DEPTH_POLL_SEC)
            return
        except asyncio.TimeoutError:
            pass


def _handle_ticker(state: ScannerState, stream: str, data: dict) -> None:
    """ticker: son fiyat + parite; ayrica pencere-acilis yakalama ve paper settle."""
    try:
        last = float(data["c"])
    except (KeyError, TypeError, ValueError):
        return
    if last <= 0.0:
        return
    if stream.startswith("btcusdt"):
        state.btc_usdt = last
    elif stream.startswith("usdcusdt"):
        state.usdc_usdt = last
    now = time.time()
    state.update_window_open(now)      # pencere acilis fiyatini yakala (Binance yedegi)
    state.settle_paper_if_due(now)     # kapanan pencerenin paper cagrisini coz


def _handle_trade(state: ScannerState, data: dict) -> None:
    """aggTrade -> USD buyuklugu + taraf (taker) -> balina akisina ekle.

    m=is_buyer_maker: False ise alici taker (AGRESIF ALIM), True ise satici taker.
    """
    try:
        price = float(data["p"])
        qty = float(data["q"])
    except (KeyError, TypeError, ValueError):
        return
    if price <= 0.0 or qty <= 0.0:
        return
    is_buy = not bool(data.get("m", False))
    state.push_trade(price * qty, is_buy, time.time())


# --------------------------------------------------------------------------- #
# Gorev 1 — Binance WebSocket dongusu (reconnect + backoff)
# --------------------------------------------------------------------------- #
async def binance_ws_loop(state: ScannerState, stop: asyncio.Event) -> None:
    """Tek combined sokette uc akimi dinler; kopunca yeniden baglanir."""
    first = True
    while not stop.is_set():
        if not first:
            try:
                await asyncio.wait_for(stop.wait(), timeout=WS_BACKOFF_SEC)
                return
            except asyncio.TimeoutError:
                pass
        first = False
        try:
            async with connect(
                BINANCE_WS_URL, open_timeout=WS_OPEN_TIMEOUT_SEC, max_queue=512
            ) as ws:
                state.connected = True
                log.info("Binance combined stream'e baglanildi.")
                async for raw in ws:
                    if isinstance(raw, (bytes, bytearray)):
                        raw = raw.decode("utf-8", "ignore")
                    parsed = parse_combined(raw)
                    if parsed is None:
                        continue
                    stream, data = parsed
                    try:
                        if "aggTrade" in stream:
                            _handle_trade(state, data)
                        elif "ticker" in stream:
                            _handle_ticker(state, stream, data)
                    except Exception:
                        log.exception("Binance mesaj isleme hatasi")
                    if stop.is_set():
                        break
        except asyncio.CancelledError:
            raise
        except (WebSocketException, OSError, asyncio.TimeoutError) as exc:
            log.warning("Binance baglanti hatasi: %s -> %.1fs sonra yeniden",
                        exc, WS_BACKOFF_SEC)
        except Exception:
            log.exception("Binance dongusunde beklenmeyen hata")
        finally:
            state.connected = False


# --------------------------------------------------------------------------- #
# Gorev 3 — Polymarket RTDS (Chainlink) canli BTC + price-to-beat
# (reversal-trading/chainlink_feed.py portu). RESOLVE fiyati budur.
# --------------------------------------------------------------------------- #
def window_ts(now: float) -> int:
    """Aktif 5dk pencere baslangici (epoch sn)."""
    return int(now // WINDOW_SEC) * WINDOW_SEC


def parse_rtds(raw: str) -> Optional[tuple[float, int]]:
    """RTDS canli tick -> (price, cl_ts_ms). PONG/snapshot/farkli sembol -> None."""
    if not raw or raw[0] not in "{[":
        return None  # PONG vb. text frame
    try:
        obj = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return None
    if not isinstance(obj, dict):
        return None
    payload = obj.get("payload")
    if not isinstance(payload, dict):
        return None
    if payload.get("symbol") != "btc/usd":
        return None  # ilk snapshot {"payload":{"data":[...]}} burada elenir
    try:
        price = float(payload["value"])
        cl_ts = int(payload["timestamp"])
    except (KeyError, TypeError, ValueError):
        return None
    if price <= 0:
        return None
    return price, cl_ts


class PriceToBeatTracker:
    """Pencere donusunde price-to-beat'i yakalayan saf durum makinesi.

    Esas yol: sinir SONRASI ilk tick (first_after) — Polymarket'in resmi
    openPrice'iyla bit-bit ayni. Yedek: sinirdan az once gelen son tick.
    """

    def __init__(self, max_before_sec: float = P2B_MAX_BEFORE_SEC) -> None:
        self.max_before_ms = max_before_sec * 1000.0
        self.window_ts = 0
        self.p2b: Optional[float] = None
        self._prev_price: Optional[float] = None
        self._prev_ts = 0

    def on_tick(self, price: float, cl_ts_ms: int) -> Optional[dict]:
        win = window_ts(cl_ts_ms / 1000.0)
        event: Optional[dict] = None
        if win != self.window_ts:
            boundary_ms = win * 1000.0
            first_after: Optional[float] = None
            last_before: Optional[float] = None
            if cl_ts_ms - boundary_ms <= self.max_before_ms:
                first_after = price
            if self._prev_price is not None and boundary_ms - self._prev_ts <= self.max_before_ms:
                last_before = self._prev_price
            if first_after is not None:
                p2b, source = first_after, "first_after"
            elif last_before is not None:
                p2b, source = last_before, "last_before"
            else:
                p2b, source = None, ""
            self.window_ts = win
            self.p2b = p2b
            if p2b is not None:
                event = {"window_ts": win, "price_to_beat": p2b, "source": source}
        self._prev_price = price
        self._prev_ts = cl_ts_ms
        return event


async def rtds_ws_loop(state: ScannerState, stop: asyncio.Event) -> None:
    """RTDS Chainlink akisini dinler; canli poly_btc + price-to-beat gunceller."""
    tracker = PriceToBeatTracker(P2B_MAX_BEFORE_SEC)
    first = True
    while not stop.is_set():
        if not first:
            try:
                await asyncio.wait_for(stop.wait(), timeout=WS_BACKOFF_SEC)
                return
            except asyncio.TimeoutError:
                pass
        first = False
        ka_task: Optional[asyncio.Task] = None
        try:
            async with connect(
                RTDS_WS_URL, open_timeout=WS_OPEN_TIMEOUT_SEC, max_queue=256
            ) as ws:
                await ws.send(RTDS_SUB)
                state.poly_connected = True
                state.poly_status = "canli"
                log.info("Polymarket RTDS (Chainlink) stream'e baglanildi.")

                async def _keepalive() -> None:
                    try:
                        while True:
                            await asyncio.sleep(RTDS_KEEPALIVE_SEC)
                            await ws.send("PING")
                    except asyncio.CancelledError:
                        pass
                    except Exception:
                        pass  # recv zaten kopmayi gorecek

                ka_task = asyncio.ensure_future(_keepalive())
                async for raw in ws:
                    if isinstance(raw, (bytes, bytearray)):
                        raw = raw.decode("utf-8", "ignore")
                    parsed = parse_rtds(raw)
                    if parsed is None:
                        continue
                    price, cl_ts = parsed
                    state.poly_btc = price
                    state.poly_btc_ts = time.time()
                    event = tracker.on_tick(price, cl_ts)
                    state.window_ts_cur = tracker.window_ts
                    state.price_to_beat = tracker.p2b
                    if event is not None:
                        state.p2b_source = event["source"]
                        log.info("price-to-beat=%.2f (pencere %d, kaynak=%s)",
                                 event["price_to_beat"], event["window_ts"], event["source"])
                    if stop.is_set():
                        break
        except asyncio.CancelledError:
            raise
        except (WebSocketException, OSError, asyncio.TimeoutError) as exc:
            state.poly_status = "engelli/erisilemez (graceful)"
            log.warning("Polymarket RTDS baglanti hatasi (graceful): %s -> %.1fs sonra yeniden",
                        exc, WS_BACKOFF_SEC)
        except Exception:
            state.poly_status = "hata"
            log.exception("RTDS dongusunde beklenmeyen hata")
        finally:
            if ka_task is not None:
                ka_task.cancel()
            state.poly_connected = False


# --------------------------------------------------------------------------- #
# Gorev 4 — Polymarket holder takibi (opsiyonel / graceful)
# --------------------------------------------------------------------------- #
def _side_label(outcome_index: int, outcomes: Optional[list]) -> tuple[str, str]:
    """outcomeIndex -> (etiket, YES/NO). outcomes ["Up","Down"] tarzi; yoksa index'e gore."""
    if outcomes and 0 <= outcome_index < len(outcomes):
        label = str(outcomes[outcome_index])
    else:
        label = "Up" if outcome_index == 0 else "Down"
    up = label.strip().lower() in ("up", "yes", "yukari", "yukarı", "evet")
    return label, ("YES" if up else "NO")


def _fetch_holders(condition_id: str, outcomes: Optional[list]) -> list[dict]:
    """Holder'lari CUZDAN bazinda birlestirir: her cuzdanin YES ve NO payini
    toplar, ikisi de >0 ise 'iki taraf' (hedge/MM) isaretler, toplam paya gore
    siralar, top-5 doner. (asyncio.to_thread icinde calisir.)"""
    resp = requests.get(
        HOLDERS_URL,
        params={"market": condition_id, "limit": 50},
        headers=HTTP_HEADERS,
        timeout=3,
    )
    resp.raise_for_status()
    payload = resp.json()
    groups = payload if isinstance(payload, list) else [payload]
    agg: dict[str, dict] = {}
    for grp in groups:
        if not isinstance(grp, dict):
            continue
        for h in grp.get("holders") or grp.get("data") or []:
            if not isinstance(h, dict):
                continue
            try:
                amount = float(h.get("amount") or h.get("balance") or h.get("shares"))
            except (TypeError, ValueError):
                continue
            try:
                idx = int(h.get("outcomeIndex", 0))
            except (TypeError, ValueError):
                idx = 0
            _, side = _side_label(idx, outcomes)
            addr = str(h.get("proxyWallet") or h.get("address") or "?")
            entry = agg.setdefault(addr, {"address": addr, "name": "", "yes": 0.0, "no": 0.0})
            entry["yes" if side == "YES" else "no"] += amount
            if not entry["name"]:
                entry["name"] = str(h.get("pseudonym") or h.get("name") or "")
    rows: list[dict] = []
    for entry in agg.values():
        yes, no = entry["yes"], entry["no"]
        both = yes > 0 and no > 0
        net_side = "BOTH" if both else ("YES" if yes >= no else "NO")
        rows.append({
            "address": entry["address"],
            "name": entry["name"],
            "yes": round(yes, 2),
            "no": round(no, 2),
            "total": round(yes + no, 2),
            "net": round(yes - no, 2),
            "both": both,
            "side": net_side,
        })
    rows.sort(key=lambda x: x["total"], reverse=True)
    return rows[:5]


def _resolve_market(win_ts: int) -> tuple[Optional[str], Optional[list]]:
    """Aktif 5dk market: (conditionId, outcomes[]) gamma-api slug'indan."""
    slug = f"btc-updown-5m-{win_ts}"
    resp = requests.get(GAMMA_URL + slug, headers=HTTP_HEADERS, timeout=3)
    resp.raise_for_status()
    markets = resp.json()
    if isinstance(markets, list) and markets and isinstance(markets[0], dict):
        m = markets[0]
        cid = m.get("conditionId") or m.get("condition_id")
        outcomes = m.get("outcomes")
        if isinstance(outcomes, str):
            try:
                outcomes = json.loads(outcomes)
            except (json.JSONDecodeError, TypeError):
                outcomes = None
        if cid:
            return str(cid), (outcomes if isinstance(outcomes, list) else None)
    return None, None


def _fetch_outcome_prices(win_ts: int) -> tuple[Optional[float], Optional[float]]:
    """Aktif market'in canli (up_price, down_price) degerlerini gamma'dan ceker.

    Once outcomePrices (["0.55","0.45"] tarzi), yoksa bestBid/bestAsk ortasi.
    outcomes sirasi [Up, Down] -> index 0 up, 1 down.
    """
    slug = f"btc-updown-5m-{win_ts}"
    resp = requests.get(GAMMA_URL + slug, headers=HTTP_HEADERS, timeout=3)
    resp.raise_for_status()
    markets = resp.json()
    if not (isinstance(markets, list) and markets and isinstance(markets[0], dict)):
        return None, None
    m = markets[0]
    prices = m.get("outcomePrices")
    if isinstance(prices, str):
        try:
            prices = json.loads(prices)
        except (json.JSONDecodeError, TypeError):
            prices = None
    if isinstance(prices, list) and len(prices) >= 2:
        try:
            return float(prices[0]), float(prices[1])
        except (TypeError, ValueError):
            pass
    # yedek: bestBid/bestAsk ortasi (tek fiyat -> up; down = 1-up)
    try:
        bid, ask = float(m.get("bestBid")), float(m.get("bestAsk"))
        up = (bid + ask) / 2.0
        if 0.0 < up < 1.0:
            return up, round(1.0 - up, 4)
    except (TypeError, ValueError):
        pass
    return None, None


async def poly_price_loop(state: ScannerState, stop: asyncio.Event) -> None:
    """Aktif market'in canli YES/NO fiyatini periyodik ceker (net PnL girisi)."""
    if POLY_CONDITION_ID:
        return  # sabit conditionId modunda slug bilinmez; fiyat feed'i atlanir
    while not stop.is_set():
        try:
            win = window_ts(time.time())
            up, down = await asyncio.to_thread(_fetch_outcome_prices, win)
            if up is not None:
                state.up_price, state.down_price, state.price_window_ts = up, down, win
        except requests.exceptions.RequestException:
            pass  # graceful — fiyat gelmezse PnL o cagri icin bos kalir
        except Exception:
            log.exception("poly fiyat dongusunde beklenmeyen hata")
        try:
            await asyncio.wait_for(stop.wait(), timeout=PRICE_POLL_SEC)
            return
        except asyncio.TimeoutError:
            pass


async def poly_holders_loop(state: ScannerState, stop: asyncio.Event) -> None:
    """Her HOLDERS_POLL_SEC'te aktif market'in top-5 holder'ini arka planda listeler.

    POLY_CONDITION_ID verilmisse onu sabit kullanir; bos ise aktif 5dk pencerenin
    conditionId'sini gamma-api'den OTOMATIK cozer (VPS'te elle girmeye gerek yok).
    """
    if not HOLDERS_ENABLED:
        state.holders_status = "kapali"
        log.info("Polymarket holder takibi kapali (HOLDERS_ENABLED=False).")
        return
    while not stop.is_set():
        try:
            cid = POLY_CONDITION_ID
            outcomes: Optional[list] = None
            if not cid:
                win = window_ts(time.time())
                cid, outcomes = await asyncio.to_thread(_resolve_market, win)
            if not cid:
                state.holders_market = ""
                state.holders_status = "market cozulemedi"
                log.info("[POLY BALINALARI] aktif market conditionId cozulemedi.")
            else:
                state.holders_market = cid
                holders = await asyncio.to_thread(_fetch_holders, cid, outcomes)
                if holders:
                    state.holders = holders
                    state.holders_status = "canli"
                    log.info("[POLY BALINALARI] top-%d (iki taraf birlesik) %s:",
                             len(holders), cid[:12])
                    for i, h in enumerate(holders, 1):
                        log.info("   %d. [%s] %s | YES %s / NO %s%s",
                                 i, h["side"], h["address"], h["yes"], h["no"],
                                 "  <- IKI TARAF" if h["both"] else "")
                else:
                    state.holders_status = "bos"
                    log.info("[POLY BALINALARI] holder verisi bos (%s).", cid[:12])
        except requests.exceptions.RequestException as exc:
            # DNS engeli / timeout / HTTP hatasi -> cokme YOK, sadece uyari.
            state.holders_status = "engelli/erisilemez (graceful)"
            log.warning("Polymarket holder/gamma sorgusu basarisiz (graceful): %s", exc)
        except (ValueError, KeyError, TypeError) as exc:
            state.holders_status = "ayristirilamadi"
            log.warning("Polymarket holder yaniti ayristirilamadi: %s", exc)
        except Exception:
            state.holders_status = "hata"
            log.exception("Polymarket holder dongusunde beklenmeyen hata")

        try:
            await asyncio.wait_for(stop.wait(), timeout=HOLDERS_POLL_SEC)
            return
        except asyncio.TimeoutError:
            pass


# --------------------------------------------------------------------------- #
# Gorev 2 — Web dashboard (stdlib asyncio HTTP sunucusu, ek bagimlilik yok)
# --------------------------------------------------------------------------- #
async def _handle_http(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Tek istek/tek yanit HTTP 1.1: GET / -> HTML, GET /state -> JSON."""
    try:
        request_line = await asyncio.wait_for(reader.readline(), timeout=5.0)
        if not request_line:
            return
        parts = request_line.decode("latin1", "ignore").split()
        path = parts[1] if len(parts) > 1 else "/"
        # Header'lari bosalt (govde yok, basitce satir sonuna kadar oku).
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=5.0)
            if line in (b"\r\n", b"\n", b""):
                break
        if path.startswith("/state"):
            body = json.dumps(STATE.snapshot()).encode("utf-8")
            ctype = "application/json; charset=utf-8"
        else:
            body = DASHBOARD_HTML.encode("utf-8")
            ctype = "text/html; charset=utf-8"
        header = (
            "HTTP/1.1 200 OK\r\n"
            f"Content-Type: {ctype}\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Cache-Control: no-store\r\n"
            "Connection: close\r\n\r\n"
        ).encode("utf-8")
        writer.write(header + body)
        await writer.drain()
    except (asyncio.TimeoutError, ConnectionError, OSError):
        pass
    except Exception:
        log.exception("dashboard istek hatasi")
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def dashboard_server(stop: asyncio.Event) -> None:
    """DASH_HOST:DASH_PORT'ta dashboard'i yayinlar."""
    try:
        server = await asyncio.start_server(_handle_http, DASH_HOST, DASH_PORT)
    except OSError as exc:
        log.warning("Dashboard baslatilamadi (%s:%d): %s", DASH_HOST, DASH_PORT, exc)
        return
    log.info("Dashboard hazir -> http://%s:%d", DASH_HOST, DASH_PORT)
    try:
        async with server:
            await stop.wait()
    except asyncio.CancelledError:
        pass
    log.info("Dashboard kapandi.")


DASHBOARD_HTML: str = """<!doctype html>
<html lang="tr">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Reversal Scanner — BTC 5dk</title>
<style>
  :root{--bg:#0a0e17;--panel:#131a29;--panel2:#0f1522;--line:#22304a;
        --txt:#e6edf7;--mut:#7d8ba5;--up:#22c55e;--down:#ef4444;--acc:#38bdf8;--warn:#f59e0b}
  *{box-sizing:border-box}
  body{margin:0;background:var(--bg);color:var(--txt);
       font-family:'Segoe UI',system-ui,-apple-system,sans-serif;font-size:14px}
  header{display:flex;align-items:center;gap:14px;padding:16px 22px;
         border-bottom:1px solid var(--line);background:var(--panel2)}
  header h1{font-size:17px;margin:0;letter-spacing:.3px}
  .pill{font-size:12px;padding:4px 11px;border-radius:999px;font-weight:600}
  .on{background:rgba(34,197,94,.15);color:var(--up);border:1px solid rgba(34,197,94,.4)}
  .off{background:rgba(239,68,68,.15);color:var(--down);border:1px solid rgba(239,68,68,.4)}
  main{padding:22px;max-width:1180px;margin:0 auto;
       display:grid;grid-template-columns:repeat(12,1fr);gap:16px}
  .card{background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:18px}
  .card h2{font-size:11px;text-transform:uppercase;letter-spacing:1.2px;
           color:var(--mut);margin:0 0 12px}
  .span3{grid-column:span 3}.span4{grid-column:span 4}.span6{grid-column:span 6}
  .span8{grid-column:span 8}.span12{grid-column:span 12}
  .big{font-size:30px;font-weight:700;font-variant-numeric:tabular-nums}
  .sub{color:var(--mut);font-size:12px;margin-top:4px}
  .mono{font-variant-numeric:tabular-nums}
  /* OBI gauge */
  .gauge{position:relative;height:26px;border-radius:8px;overflow:hidden;
         background:linear-gradient(90deg,rgba(239,68,68,.22),rgba(125,139,165,.12) 50%,rgba(34,197,94,.22));
         border:1px solid var(--line)}
  .gmid{position:absolute;left:50%;top:0;bottom:0;width:1px;background:var(--mut)}
  .gthr{position:absolute;top:0;bottom:0;width:2px;background:var(--warn);opacity:.8}
  .gfill{position:absolute;top:0;bottom:0;left:50%;width:0;transition:all .25s ease}
  .banner{border-radius:12px;padding:16px 18px;font-weight:600;font-size:15px;
          border:1px solid var(--line);background:var(--panel2);color:var(--mut)}
  .banner.yes{background:rgba(34,197,94,.12);border-color:rgba(34,197,94,.5);color:var(--up)}
  .banner.no{background:rgba(239,68,68,.12);border-color:rgba(239,68,68,.5);color:var(--down)}
  table{width:100%;border-collapse:collapse;font-size:13px}
  th{text-align:left;color:var(--mut);font-weight:600;font-size:11px;
     text-transform:uppercase;letter-spacing:.6px;padding:6px 8px;border-bottom:1px solid var(--line)}
  td{padding:7px 8px;border-bottom:1px solid rgba(34,48,74,.5);font-variant-numeric:tabular-nums}
  tr:last-child td{border-bottom:none}
  .tag{font-size:11px;font-weight:700;padding:2px 8px;border-radius:6px}
  .tup{background:rgba(34,197,94,.18);color:var(--up)}
  .tdn{background:rgba(239,68,68,.18);color:var(--down)}
  .twoside{background:rgba(245,158,11,.18);color:var(--warn)}
  .addr{font-family:ui-monospace,Consolas,monospace;font-size:12px}
  .empty{color:var(--mut);padding:14px 8px;text-align:center}
  footer{color:var(--mut);font-size:12px;text-align:center;padding:8px 0 24px}
</style>
</head>
<body>
<header>
  <h1>\U0001F52D REVERSAL SCANNER · BTC Polymarket 5dk</h1>
  <span id="conn" class="pill off">baglanti bekleniyor</span>
  <span style="flex:1"></span>
  <span class="sub" id="clock"></span>
</header>
<main>
  <div class="card span4">
    <h2>Binance Kusursuz BTC/USD (parite)</h2>
    <div class="big" id="clean">—</div>
    <div class="sub" id="pair">BTC/USDT · USDC/USDT</div>
  </div>
  <div class="card span4">
    <h2>Polymarket BTC · Chainlink (resolve)</h2>
    <div class="big" id="polybtc">—</div>
    <div class="sub"><span id="polystat" class="pill off">bekliyor</span> &middot; basis <span id="basis" class="mono">—</span></div>
  </div>
  <div class="card span4">
    <h2>Price-to-Beat (pencere acilisi)</h2>
    <div class="big mono" id="p2b">—</div>
    <div class="sub">Gap <span id="gap" class="mono">—</span> &middot; <span id="secleft">pencere bekliyor</span></div>
  </div>
  <div class="card span12">
    <h2>Order Book Imbalance · derin defter (mid ±$<span id="obiBand">50</span> bandı) · <span id="obiDepth" class="sub"></span></h2>
    <div class="big mono" id="obiVal">—</div>
    <div class="gauge" id="gauge">
      <div class="gmid"></div>
      <div class="gthr" id="thrL"></div>
      <div class="gthr" id="thrR"></div>
      <div class="gfill" id="gfill"></div>
    </div>
    <div class="sub">Bant likiditesi: alış <span id="obiBidBtc" style="color:var(--up)">—</span> · satış <span id="obiAskBtc" style="color:var(--down)">—</span> &nbsp;|&nbsp; Eşik: OBI &ge; +<span id="thrTxt">0.65</span> → YES · &le; -<span id="thrTxt2">0.65</span> → NO</div>
  </div>
  <div class="card span12">
    <div class="banner" id="banner">Sinyal bekleniyor — OBI esik dahilinde.</div>
  </div>
  <div class="card span12">
    <h2>\U0001F4BC Paper Trade — pencere cozumu · son <span id="entWin">60</span>sn girisi · |OBI| &ge; <span id="strTxt">0.80</span> · <span id="pDir">reversal</span> · sanal</h2>
    <div class="banner" id="paperOpen">acik cagri yok — son dakika donus sinyali bekleniyor</div>
    <div style="display:flex;gap:34px;margin:14px 2px 6px;flex-wrap:wrap">
      <div><div class="sub">Cagri</div><div class="big mono" id="pN">0</div></div>
      <div><div class="sub">Isabet</div><div class="big mono" id="pHit">—</div></div>
      <div><div class="sub">Net PnL (stake $<span id="pStake">10</span>/cagri)</div><div class="big mono" id="pPnl">—</div></div>
      <div><div class="sub">Son 60sn donus ist. (esik <span id="statMin">50</span>%)</div><div class="big mono" id="pStat">—</div></div>
    </div>
    <table><thead><tr><th>Saat</th><th>Cagri</th><th>Market</th><th>Giris ¢</th><th>Isabet</th><th>PnL ($)</th></tr></thead>
    <tbody id="paperTrades"><tr><td colspan="6" class="empty">henüz cagri yok</td></tr></tbody></table>
  </div>
  <div class="card span12">
    <h2>\U0001F40B Balina Akisi (agresif işlem, USD, son <span id="wfSec">30</span>sn) · <span id="wfGap" class="sub"></span></h2>
    <div style="display:flex;gap:34px;margin:4px 2px 12px;flex-wrap:wrap;align-items:flex-end">
      <div><div class="sub">Net (alım−satım)</div><div class="big mono" id="wfNet">—</div></div>
      <div><div class="sub">Alım $</div><div class="big mono" id="wfBuy">—</div></div>
      <div><div class="sub">Satım $</div><div class="big mono" id="wfSell">—</div></div>
      <div><div class="sub">Tetik (yön)</div><div class="big mono" id="wfSig">—</div></div>
    </div>
    <div style="display:flex;gap:16px;flex-wrap:wrap">
      <table style="flex:1;min-width:280px"><thead><tr><th>Kademe (USD)</th><th>Alım $</th><th>Satım $</th><th>Net $</th></tr></thead>
      <tbody id="wfBands"><tr><td colspan="4" class="empty">akış bekleniyor</td></tr></tbody></table>
      <table style="flex:1;min-width:280px"><thead><tr><th colspan="3">Canlı tape (her balina işlemi · ms)</th></tr>
        <tr><th>Zaman</th><th>Yön</th><th>USD</th></tr></thead>
      <tbody id="wfTape"><tr><td colspan="3" class="empty">balina bekleniyor</td></tr></tbody></table>
    </div>
  </div>
  <div class="card span6">
    <h2>\U0001F6A8 Son Ters Donus Alarmlari · <span id="almCt" class="sub"></span></h2>
    <table><thead><tr><th>Saat</th><th>Yon</th><th>OBI</th><th>BTC/USD</th></tr></thead>
    <tbody id="alarms"><tr><td colspan="4" class="empty">henüz alarm yok</td></tr></tbody></table>
  </div>
  <div class="card span6">
    <h2>\U0001F40B Son Balina Duvarlari (&ge; <span id="whTxt">50</span> BTC)</h2>
    <table><thead><tr><th>Saat</th><th>Taraf</th><th>Fiyat</th><th>Miktar (BTC)</th></tr></thead>
    <tbody id="whales"><tr><td colspan="4" class="empty">henüz duvar yok</td></tr></tbody></table>
  </div>
  <div class="card span12">
    <h2>Polymarket Balinalari (top-5 holder) · <span id="hstat" class="sub"></span> <span id="hmkt" class="sub"></span></h2>
    <table><thead><tr><th>#</th><th>Yön</th><th>Cüzdan</th><th>İsim</th><th>YES pay (~$ değer)</th><th>NO pay (~$ değer)</th><th>Durum (kapanışa göre)</th></tr></thead>
    <tbody id="holders"><tr><td colspan="6" class="empty">veri bekleniyor</td></tr></tbody></table>
  </div>
</main>
<footer>Yalniz izleme / arastirma araci — emir acmaz. Veri: Binance spot + Polymarket data-api.</footer>
<script>
const fmt=(n,d=2)=>n==null?'—':Number(n).toLocaleString('en-US',{minimumFractionDigits:d,maximumFractionDigits:d});
const hhmmss=t=>new Date(t*1000).toLocaleTimeString('tr-TR');
const hhmmssms=t=>{const d=new Date(t*1000);return d.toLocaleTimeString('tr-TR')+'.'+String(d.getMilliseconds()).padStart(3,'0');};
const tierOf=u=>u>=100000?'100k+':u>=50000?'50-100k':u>=20000?'20-50k':'10-20k';
async function tick(){
  let s;
  try{ s=await (await fetch('/state',{cache:'no-store'})).json(); }
  catch(e){ document.getElementById('conn').className='pill off';
            document.getElementById('conn').textContent='sunucu yok'; return; }
  const conn=document.getElementById('conn');
  conn.className='pill '+(s.connected?'on':'off');
  conn.textContent=s.connected?'Binance CANLI':'baglanti kopuk';
  document.getElementById('clock').textContent=hhmmss(s.server_time);
  document.getElementById('clean').textContent=s.clean_btc_usd==null?'—':('$'+fmt(s.clean_btc_usd));
  document.getElementById('pair').textContent='BTC/USDT '+fmt(s.btc_usdt)+'  ·  USDC/USDT '+fmt(s.usdc_usdt,4);

  // Polymarket Chainlink (RTDS) canli + basis
  const ps=document.getElementById('polystat');
  ps.className='pill '+(s.poly_connected?'on':'off');
  ps.textContent=s.poly_connected?'RTDS CANLI':(s.poly_status||'bekliyor');
  document.getElementById('polybtc').textContent=s.poly_btc==null?'—':('$'+fmt(s.poly_btc));
  const bEl=document.getElementById('basis');
  bEl.textContent=s.basis==null?'—':((s.basis>=0?'+':'')+fmt(s.basis)+' $');
  bEl.title='Binance kusursuz − Chainlink';

  // Price-to-Beat + gap (canli − acilis)
  document.getElementById('p2b').textContent=s.price_to_beat==null?'—':('$'+fmt(s.price_to_beat));
  const gEl=document.getElementById('gap');
  if(s.gap==null){gEl.textContent='—';gEl.style.color='var(--mut)';}
  else{gEl.textContent=(s.gap>=0?'▲ +':'▼ ')+fmt(s.gap)+' $';
       gEl.style.color=s.gap>=0?'var(--up)':'var(--down)';}
  document.getElementById('secleft').textContent=s.sec_left==null?'pencere bekliyor':('pencere '+Math.round(s.sec_left)+' sn kaldi');
  document.getElementById('thrTxt').textContent=s.obi_threshold;
  document.getElementById('thrTxt2').textContent=s.obi_threshold;
  document.getElementById('whTxt').textContent=s.whale_threshold;
  document.getElementById('whTxt2')&&(document.getElementById('whTxt2').textContent=s.whale_threshold);
  // Derin defter band
  document.getElementById('obiBand').textContent=fmt(s.depth_band_usd||50,0);
  const obiDepth=document.getElementById('obiDepth');
  obiDepth.textContent=s.depth_ok?'REST derin defter · canlı':'defter bekleniyor';
  obiDepth.style.color=s.depth_ok?'var(--up)':'var(--mut)';
  document.getElementById('obiBidBtc').textContent=(s.band_bid_btc==null)?'—':(fmt(s.band_bid_btc,2)+' BTC ($'+fmt(s.band_bid_usd,0)+')');
  document.getElementById('obiAskBtc').textContent=(s.band_ask_btc==null)?'—':(fmt(s.band_ask_btc,2)+' BTC ($'+fmt(s.band_ask_usd,0)+')');

  // OBI value + gauge
  const obi=s.obi||0, thr=s.obi_threshold;
  const ov=document.getElementById('obiVal');
  ov.textContent=(obi>=0?'+':'')+fmt(obi,3);
  ov.style.color=obi>=thr?'var(--up)':obi<=-thr?'var(--down)':'var(--txt)';
  const f=document.getElementById('gfill');
  const pct=Math.max(-1,Math.min(1,obi))*50; // yariyi merkez al
  if(pct>=0){f.style.left='50%';f.style.width=pct+'%';f.style.background='rgba(34,197,94,.55)';}
  else{f.style.left=(50+pct)+'%';f.style.width=(-pct)+'%';f.style.background='rgba(239,68,68,.55)';}
  document.getElementById('thrL').style.left=(50-thr*50)+'%';
  document.getElementById('thrR').style.left=(50+thr*50)+'%';

  // Banner (en son alarm)
  const b=document.getElementById('banner');
  const a0=(s.alarms&&s.alarms[0])||null;
  if(obi>=thr){b.className='banner yes';
    b.textContent="\U0001F6A8 [TERS DONUS] Asiri ALICI baskisi (OBI "+fmt(obi,3)+") → 'YUKARI (YES)' kontrati topla";}
  else if(obi<=-thr){b.className='banner no';
    b.textContent="\U0001F6A8 [TERS DONUS] Asiri SATICI baskisi (OBI "+fmt(obi,3)+") → 'ASAGI (NO)' kontratina gec";}
  else{b.className='banner';
    b.textContent='Sinyal bekleniyor — OBI esik dahilinde ('+fmt(obi,3)+').';}

  // Paper trade (pencere cozumu)
  const P=s.paper||{};
  document.getElementById('strTxt').textContent=P.strong_threshold;
  document.getElementById('pDir').textContent=(P.direction||'')+(P.inverted?' · TERS ⇄':'');
  document.getElementById('entWin').textContent=Math.round(P.entry_window_sec||60);
  document.getElementById('statMin').textContent=Math.round((P.stat_min||0)*100);
  const po=document.getElementById('paperOpen');
  if(P.open){
    const o=P.open, pr=o.prov;
    po.className='banner '+(pr?(pr.win?'yes':'no'):(o.side==='YES'?'yes':'no'));
    po.innerHTML=`AÇIK ÇAĞRI: <b>${o.side}</b> (pencere ${o.window_ts}, dönüş ist. ${Math.round((o.entry_stat||0)*100)}%, OBI ${(o.entry_obi>=0?'+':'')+fmt(o.entry_obi,3)}) · `+
      `açılış $${fmt(o.open_price)} (${o.source}) · `+
      (pr?`şu an <b>${pr.resolved}</b> çözer → ${pr.win?'✅ isabet':'❌ ıska'} (marj ${(pr.margin>=0?'+':'')+fmt(pr.margin)} $) · `:'')+
      `kapanışa ${Math.round(o.sec_left)} sn`;
  } else { po.className='banner'; po.textContent='açık çağrı yok — son dakika dönüş sinyali bekleniyor'; }
  document.getElementById('pN').textContent=P.n||0;
  document.getElementById('pHit').textContent=P.hit_rate==null?'—':(P.hit_rate+'%');
  document.getElementById('pStake').textContent=fmt(P.stake||10,0);
  const pPnl=document.getElementById('pPnl');
  if(P.net_pnl==null){pPnl.textContent='—';pPnl.style.color='var(--mut)';}
  else{pPnl.textContent=(P.net_pnl>=0?'+':'')+fmt(P.net_pnl)+' $';
       pPnl.style.color=P.net_pnl>=0?'var(--up)':'var(--down)';}
  const pStat=document.getElementById('pStat');
  const rv=P.rev_stat;
  pStat.textContent=(rv==null)?'—':(Math.round(rv*100)+'%'+(P.rev_side?(' '+(P.rev_side==='+'?'alıcı':'satıcı')):''));
  pStat.style.color=(rv!=null&&rv>=(P.stat_min||0))?'var(--up)':'var(--mut)';
  const pt=document.getElementById('paperTrades');
  pt.innerHTML=(P.trades&&P.trades.length)?P.trades.map(t=>
    `<tr><td>${hhmmss(t.settled_ts)}</td>`+
    `<td><span class="tag ${t.side==='YES'?'tup':'tdn'}">${t.side}</span></td>`+
    `<td><span class="tag ${t.resolved==='YES'?'tup':'tdn'}">${t.resolved}</span></td>`+
    `<td>${t.entry_cprice==null?'—':(Math.round(t.entry_cprice*100)+'¢')}</td>`+
    `<td>${t.win?'✅ ISABET':'❌ ISKA'}</td>`+
    `<td style="color:${(t.pnl||0)>=0?'var(--up)':'var(--down)'}">${t.pnl==null?'—':((t.pnl>=0?'+':'')+fmt(t.pnl))}</td></tr>`).join('')
    :'<tr><td colspan="6" class="empty">henüz çağrı yok</td></tr>';

  // Balina akisi (agresif, USD)
  const W=s.whale_flow||{};
  document.getElementById('wfSec').textContent=Math.round(W.window_sec||30);
  const wfNet=document.getElementById('wfNet');
  wfNet.textContent=(W.net==null)?'—':((W.net>=0?'+':'')+'$'+fmt(W.net,0));
  wfNet.style.color=(W.net||0)>=0?'var(--up)':'var(--down)';
  document.getElementById('wfBuy').textContent=W.buy==null?'—':('$'+fmt(W.buy,0));
  document.getElementById('wfBuy').style.color='var(--up)';
  document.getElementById('wfSell').textContent=W.sell==null?'—':('$'+fmt(W.sell,0));
  document.getElementById('wfSell').style.color='var(--down)';
  const wfGap=document.getElementById('wfGap');
  wfGap.textContent=(W.gap==null)?'gap bekleniyor (p2b yok)':('p2b mesafesi '+(W.gap>=0?'+':'')+fmt(W.gap)+' $');
  wfGap.style.color=(W.gap==null)?'var(--mut)':(W.gap>=0?'var(--up)':'var(--down)');
  const wfSig=document.getElementById('wfSig');
  if(W.side){wfSig.textContent=(W.side==='YES'?'▲ YUKARI (YES)':'▼ AŞAĞI (NO)');wfSig.style.color=W.side==='YES'?'var(--up)':'var(--down)';}
  else{wfSig.textContent='—';wfSig.style.color='var(--mut)';}
  const wb=document.getElementById('wfBands');
  wb.innerHTML=(W.bands&&W.bands.length)?W.bands.map(b=>{
    const lbl=b.hi==null?('$'+fmt(b.lo/1000,0)+'k+'):('$'+fmt(b.lo/1000,0)+'–'+fmt(b.hi/1000,0)+'k');
    const net=(b.buy||0)-(b.sell||0);
    return `<tr><td>${lbl}</td>`+
      `<td style="color:var(--up)">${b.buy>0?'$'+fmt(b.buy,0):'—'}</td>`+
      `<td style="color:var(--down)">${b.sell>0?'$'+fmt(b.sell,0):'—'}</td>`+
      `<td style="color:${net>=0?'var(--up)':'var(--down)'}">${(net>=0?'+':'')+'$'+fmt(net,0)}</td></tr>`;
  }).join(''):'<tr><td colspan="4" class="empty">akış bekleniyor</td></tr>';
  const tape=W.recent||[];
  document.getElementById('wfTape').innerHTML=tape.length?tape.map(t=>
    `<tr><td class="mono">${hhmmssms(t.ts)}</td>`+
    `<td style="color:${t.buy?'var(--up)':'var(--down)'}">${t.buy?'▲ ALIM':'▼ SATIM'}</td>`+
    `<td>$${fmt(t.usd,0)} <span style="color:var(--mut)">${tierOf(t.usd)}</span></td></tr>`).join('')
    :'<tr><td colspan="3" class="empty">balina bekleniyor</td></tr>';

  // Alarmlar
  const wa=s.window_alarms||{};
  const almCt=document.getElementById('almCt');
  if(almCt){
    almCt.textContent='bu pencerede '+(wa.count||0)+' alarm'+(wa.min>0?(' (giriş eşiği '+wa.min+')'):'');
    almCt.style.color=(wa.min>0&&(wa.count||0)>=wa.min)?'var(--up)':'var(--mut)';
  }
  const at=document.getElementById('alarms');
  at.innerHTML=(s.alarms&&s.alarms.length)?s.alarms.map(x=>
    `<tr><td>${hhmmss(x.ts)}</td><td><span class="tag ${x.dir==='YES'?'tup':'tdn'}">${x.dir}</span></td>`+
    `<td>${(x.obi>=0?'+':'')+fmt(x.obi,3)}</td><td>${x.price==null?'—':'$'+fmt(x.price)}</td></tr>`).join('')
    :'<tr><td colspan="4" class="empty">henüz alarm yok</td></tr>';

  // Balinalar
  const wt=document.getElementById('whales');
  wt.innerHTML=(s.whales&&s.whales.length)?s.whales.map(x=>
    `<tr><td>${hhmmss(x.ts)}</td><td>${x.side}</td><td>$${fmt(x.price)}</td><td>${fmt(x.qty,1)}</td></tr>`).join('')
    :'<tr><td colspan="4" class="empty">henüz duvar yok</td></tr>';

  // Holders
  const mkt=s.market_now;
  document.getElementById('hstat').textContent=(s.holders_status||'')+
    (s.holders_market?(' · '+s.holders_market.slice(0,10)+'…'):'');
  const hmkt=document.getElementById('hmkt');
  if(mkt){
    hmkt.textContent='· market şu an '+(mkt.resolved==='YES'?'▲ YUKARI':'▼ AŞAĞI')+' çözüyor ('+Math.round(mkt.sec_left)+' sn)';
    hmkt.style.color=mkt.resolved==='YES'?'var(--up)':'var(--down)';
  } else { hmkt.textContent='· market yönü bekleniyor'; hmkt.style.color='var(--mut)'; }
  const res=mkt?mkt.resolved:null;
  const up=s.up_price, dp=s.down_price;
  const payCell=(sh,pr)=> sh>0 ? (fmt(sh,0)+' pay'+(pr!=null?(' <span style="color:var(--mut)">~$'+fmt(sh*pr,0)+'</span>'):'')) : '—';
  const ht=document.getElementById('holders');
  ht.innerHTML=(s.holders&&s.holders.length)?s.holders.map((h,i)=>{
    const cls=h.side==='BOTH'?'twoside':(h.side==='YES'?'tup':'tdn');
    const lbl=h.side==='BOTH'?'⚌ İKİ TARAF':(h.side==='YES'?'YUKARI':'AŞAĞI');
    const y=payCell(h.yes,up), n=payCell(h.no,dp);
    const eff=h.yes>=h.no?'YES':'NO';  // etkin (buyuk) taraf
    let st='—', sc='var(--mut)';
    if(res){const w=eff===res; sc=w?'var(--up)':'var(--down)';
      st=h.side==='BOTH'?(w?'net kazanıyor':'net kaybediyor'):(w?'✅ kazanıyor':'❌ kaybediyor');}
    return `<tr><td>${i+1}</td><td><span class="tag ${cls}">${lbl}</span></td>`+
      `<td class="addr">${h.address}</td><td>${h.name||''}</td>`+
      `<td style="color:var(--up)">${y}</td><td style="color:var(--down)">${n}</td>`+
      `<td style="color:${sc}">${st}</td></tr>`;
  }).join('')
    :'<tr><td colspan="7" class="empty">veri yok (DNS engeli olabilir — bkz. README)</td></tr>';
}
tick();setInterval(tick,750);
</script>
</body>
</html>
"""


# --------------------------------------------------------------------------- #
# Gorev orkestrasyonu
# --------------------------------------------------------------------------- #
async def main() -> None:
    """Tum gorevleri paralel yurutur; SIGINT/SIGTERM'de temiz kapanir."""
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _request_stop() -> None:
        log.info("Kapanis sinyali alindi, gorevler durduruluyor...")
        stop.set()

    for sig in (signal.SIGINT, getattr(signal, "SIGTERM", signal.SIGINT)):
        try:
            loop.add_signal_handler(sig, _request_stop)
        except (NotImplementedError, ValueError, RuntimeError):
            pass  # Windows: KeyboardInterrupt'a birak

    log.info(
        "Reversal scanner basliyor | OBI +/-%.2f | guclu %.2f | balina %.0f BTC | "
        "paper=%s | dashboard http://%s:%d",
        OBI_THRESHOLD, STRONG_OBI_THRESHOLD, WHALE_WALL_BTC,
        "acik" if PAPER_ENABLED else "kapali", DASH_HOST, DASH_PORT,
    )
    try:
        await asyncio.gather(
            binance_ws_loop(state=STATE, stop=stop),
            depth_poll_loop(state=STATE, stop=stop),
            rtds_ws_loop(state=STATE, stop=stop),
            poly_price_loop(state=STATE, stop=stop),
            poly_holders_loop(state=STATE, stop=stop),
            dashboard_server(stop=stop),
        )
    except asyncio.CancelledError:
        pass
    finally:
        log.info("Bot durdu.")


# Global durum (gorevler + dashboard paylasir).
STATE = ScannerState()


if __name__ == "__main__":
    logging.basicConfig(
        level=getattr(logging, LOG_LEVEL, logging.INFO),
        format="%(asctime)s.%(msecs)03d %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )
    # Aktif market'in conditionId'si POLY_CONDITION_ID bos ise otomatik cozulur;
    # tum ayarlar ortam degiskeniyle verilir (bkz. .env.example / README).
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Klavyeden durduruldu (Ctrl+C).")
