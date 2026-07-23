# Reversal Scanner — Polymarket 5dk BTC Fast Market

Tek-parça, asenkron **araştırma/tarama** botu. **Emir açmaz.** Binance spot
mikroyapısından reversal sinyali üretir; Polymarket CLOB defterinin 1.5–3 sn
gecikmesinden önce uyarır.

## Ne yapar

1. **Kusursuz USD parite** — Binance `btcusdt@ticker` ve `usdcusdt@ticker`
   akımlarından `Clean_BTC_USD = BTC_USDT / USDC_USDT`. Parite sapmasından
   kaynaklı false-positive'leri eler.
2. **OBI (Order Book Imbalance) — derin defter** — REST'ten tam defter
   (`/api/v3/depth`, 1000 kademe) her `DEPTH_POLL_SEC` (1.5) sn'de çekilir; OBI
   **mid ±`DEPTH_BAND_USD` ($50)** bandındaki **gerçek likiditeden** hesaplanır:
   `OBI = (Σbid_BTC − Σask_BTC) / (…)`. (Eski `depth20` touch'u ~$2'lik toz kademe
   olduğu ve ters işaret verebildiği için bırakıldı.)
3. **🐋 Balina duvarı** — mid ±$50 bandındaki **derin defterde** tek fiyatta
   `≥ WHALE_WALL_BTC` (50) yığılma yakalanır (touch değil, gerçek duvarların olduğu yer).
4. **🚨 Ters dönüş alarmı** — `OBI ≥ +0.65` → `YUKARI (YES)`; `OBI ≤ −0.65` →
   `AŞAĞI (NO)` (aynı yön için 10 sn debounce).
5. **Polymarket BTC · Chainlink (resolve fiyatı)** — RTDS akışından
   (`wss://ws-live-data.polymarket.com`, `crypto_prices_chainlink`) 5dk
   marketlerin **resolve olduğu birebir** Chainlink BTC/USD fiyatı. Binance
   kusursuz fiyatla farkı **basis** olarak gösterilir.
6. **Price-to-Beat (pencere açılışı)** — her 5dk pencerenin açılış fiyatı,
   RTDS akışından pencere sınırından sonraki ilk tick (`first_after`) ile
   yakalanır — Polymarket'in resmi `openPrice`'ıyla bit-bit aynı. Canlı fiyat −
   açılış = **gap** (▲ yukarı / ▼ aşağı), pencerede kalan süreyle birlikte.
7. **💼 Paper trade (pencere çözümü · son dakika girişi · SANAL)** — giriş
   **pencerenin son `ENTRY_WINDOW_SEC` (60) saniyesine** bırakılır ve ancak o an
   **dönüş istatistiği** (son 60 sn'de `|OBI| ≥ güçlü eşik` olan tick'lerin
   dominant taraftaki oranı) `REVERSAL_STAT_MIN`'i aşarsa açılır. Aktif 5dk
   market için **pencere başına TEK çağrı**; **pencere kapanışında gerçek market
   çözümüne** göre puanlanır (market UP ⇔ kapanış > açılış/price-to-beat). Yön
   `reversal` (varsayılan: dominant +OBI→NO, −OBI→YES) ya da `momentum`. Ölçüt:
   **isabet (%)**. Aynı markette YES/NO aynı sonucun iki yüzü. **Gerçek emir yok.**
8. **Polymarket balinaları** — data-api'den top-5 holder her 60 sn arka planda,
   cüzdan bazında YES/NO payıyla, **iki taraf** (hedge/MM) işaretli. Ayrıca
   markete ait **anlık çözüme** göre her balina **kazanıyor/kaybediyor** etiketi
   (kapanış > açılış ⇒ YUKARI). (Opsiyonel; hata/engel botu çökertmez.)

Tüm akımlar (Binance combined + RTDS) ayrı WebSocket'lerde asenkron dinlenir ve
birbirini bloklamaz.

## Hızlı çalıştırma (lokal)

```bash
pip install -r requirements.txt
python reversal_scanner.py
```

Ardından tarayıcıda **canlı web dashboard**: <http://127.0.0.1:8899>
(`DASH_PORT` ile değiştirilebilir). `Ctrl+C` ile temiz kapanır.

## 🚀 VPS'te çalıştırma (canlı Polymarket verisiyle)

VPS'te Polymarket engelli değildir → RTDS Chainlink fiyatı, price-to-beat ve
holder panelleri **canlı** dolar. Aktif market'in `conditionId`'si her pencere
için gamma-api'den **otomatik çözülür** — elle girmeye gerek yok.

**systemd (önerilen):**
```bash
# Depoyu /opt/ters-trader'a koy
python3 -m venv /opt/ters-trader/.venv
/opt/ters-trader/.venv/bin/pip install -r /opt/ters-trader/requirements.txt
cp /opt/ters-trader/.env.example /opt/ters-trader/.env   # (opsiyonel) düzenle
cp /opt/ters-trader/ters-trader.service /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now ters-trader
journalctl -u ters-trader -f                              # loglar
```

**tmux/nohup (hızlı):** `tmux new -s rev './run.sh'`

**Dashboard'a erişim (güvenli):** dashboard varsayılan `127.0.0.1`'de dinler.
Kendi tarayıcından görmek için SSH tüneli:
```bash
ssh -L 8899:127.0.0.1:8899 kullanici@vps    # sonra http://127.0.0.1:8899
```
Dashboard'ı herkese açmak **önerilmez**; gerekiyorsa `DASH_HOST=0.0.0.0` + güvenlik
duvarında yalnız kendi IP'ne izin ver.

## Ayarlar — hepsi ortam değişkeni (env) ile

Tümü opsiyoneldir; verilmezse güvenli varsayılan kullanılır. `.env.example`'ı
kopyalayıp düzenle (systemd `EnvironmentFile` veya `run.sh` otomatik yükler).

| Env | Varsayılan | Anlamı |
|-----|-----------|--------|
| `OBI_THRESHOLD` | `0.65` | Reversal alarm eşiği (±) |
| `STRONG_OBI_THRESHOLD` | `0.80` | Paper pozisyon açan "güçlü sinyal" eşiği |
| `WHALE_WALL_BTC` | `50.0` | Balina duvarı BTC eşiği (band içinde) |
| `DEPTH_BAND_USD` | `50` | OBI/duvar için mid ±$ bandı (derin defter) |
| `DEPTH_POLL_SEC` | `1.5` | Derin defter REST yoklama aralığı |
| `DEPTH_LIMIT` | `1000` | REST derinlik kademe sayısı |
| `ALARM_DEBOUNCE_SEC` | `10.0` | Aynı yön için tekrar alarm bekleme |
| `PAPER_ENABLED` | `true` | Paper trade katmanını aç/kapat |
| `PAPER_DIRECTION` | `reversal` | `reversal` (+OBI→NO) veya `momentum` (+OBI→YES) |
| `PAPER_INVERT` | `false` | `true`: sinyalin verdiği yönü tersine çevir (down↔up) |
| `PAPER_MAX_ENTRY_PRICE` | `0.70` | Kontrat fiyatı ≥ bu ise girme (pahalı; 0=kapalı) |
| `PAPER_MIN_ENTRY_PRICE` | `0.0` | Kontrat fiyatı < bu ise girme (çok ucuz; 0=kapalı) |
| `ENTRY_WINDOW_SEC` | `60` | Yalnız pencerenin son N saniyesinde giriş |
| `REVERSAL_STAT_MIN` | `0.5` | Giriş için min dönüş istatistiği (0..1) |
| `REVERSAL_LOOKBACK_SEC` | `60` | Dönüş istatistiği hesap penceresi |
| `PAPER_STAKE_USDC` | `1` | Net PnL için çağrı başına varsayımsal $ notional |
| `PRICE_POLL_SEC` | `10` | Canlı YES/NO (gamma) fiyat yoklama aralığı |
| `ALARM_ENTRY_MIN` | `0` | Alarm-sayısı giriş tetiği (0=kapalı/varsayılan; negatif sonuç verdi) |
| `WHALE_FLOW_SEC` | `30` | Balina akış penceresi (sn) |
| `WHALE_MIN_USD` | `10000` | Bir işlemin "balina" sayılma USD eşiği |
| `WHALE_NET_MIN_USD` | `50000` | Balina tetiği için gereken net akış ($) |
| `WHALE_GAP_MAX_USD` | `0` | \|gap\| üst sınırı, $ (0=sınırsız) |
| `PAPER_REQUIRE_WHALE` | `false` | `true`: güçlü sinyal için taze balina duvarı şartı |
| `HOLDERS_ENABLED` | `true` | Holder takibini aç/kapat |
| `HOLDERS_POLL_SEC` | `60.0` | Holder + market çözüm aralığı |
| `POLY_CONDITION_ID` | *(boş)* | Boş → aktif market otomatik çözülür; sabit izlemek için conditionId yaz |
| `DASH_HOST` | `127.0.0.1` | Dashboard bind adresi (SSH tüneli için 127.0.0.1 bırak) |
| `DASH_PORT` | `8899` | Web dashboard portu |
| `LOG_LEVEL` | `INFO` | Log seviyesi |

## ⚠️ Türkiye DNS engeli

`polymarket.com` alt alanları BTK tarafından **DNS katmanında** engelli
(doğrulandı: SNI/DPI filtresi yok, yalnız DNS). Ev bağlantısında hem **holder
sorgusu** (`data-api.polymarket.com`) hem **RTDS Chainlink akışı**
(`ws-live-data.polymarket.com`) başarısız olur — bot çökmez, ilgili paneller
`engelli/erisilemez (graceful)` durumunda "bekliyor" kalır, Binance sinyalleri
kesintisiz sürer.

Polymarket panellerini (Chainlink canlı BTC + price-to-beat + holder) doldurmak için:
- **Ev:** sistem DNS'ini `1.1.1.1` / `8.8.8.8` + DoH yap, veya
- **Canlı:** botu VPS'te çalıştır (kardeş projelerde VPS→Polymarket erişimi kanıtlı).

Binance akımları (spot) engelli değildir; bot ana işlevini (OBI + balina duvarı
+ reversal alarmı + kusursuz parite) engelsiz görür.

## 💼 Paper trade — "pencere çözümü" modeli

Amaç, sinyalin **market yönünü doğru bilme isabetini** ölçmektir (¢ bazlı gerçek
fill değil — bunun için CLOB fiyat feed'i gerekir, kardeş
`reversal-trading/paper_executor.py` bunu yapıyor).

**Model:**
- **Giriş son dakikada** (`ENTRY_WINDOW_SEC`, 60 sn) ve iki tetikleyiciden
  **biri** sağlanınca açılır:
  1. **Dönüş istatistiği** — son `REVERSAL_LOOKBACK_SEC` (60) sn'de `|OBI| ≥
     STRONG_OBI_THRESHOLD` olan tick'lerin **dominant taraftaki oranı** ≥
     `REVERSAL_STAT_MIN` (0.5). "Yay gerildi" mantığı.
  2. **Alarm sayısı** *(varsayılan KAPALI, `ALARM_ENTRY_MIN=0`)* — bu pencerede
     biriken reversal alarmı sayısı ≥ eşik. Denendi, negatif sonuç verdiği için
     kapatıldı; istenirse env ile açılır. **Alarm sayacı ve listesi her pencere
     sıfırlanır** (market kapanınca alarmlar kapanır).
  3. **🐋 Balina akışı + gap** — `btcusdt@aggTrade` akışından her agresif işlem
     USD'ye çevrilir (`$=fiyat×miktar`), `≥ WHALE_MIN_USD` olanlar **balina**
     sayılır, son `WHALE_FLOW_SEC` (30) sn'de **net akış** (alım−satım $) hesaplanır
     ve $10k/$20k/$50k/$100k kademelere ayrılır. Fiyat price-to-beat'in **ters
     tarafındayken** balinalar mesafeyi kapatacak yönde ≥ `WHALE_NET_MIN_USD`
     vuruyorsa → **balinanın ittiği yöne** giriş (altta+alım → YUKARI/YES).
  Yön: 1–2 için dominant baskının **tersi** (contrarian reversal); 3 için
  **balinayı takip** (mesafeyi kapatan taraf). Öncelik: balina > istatistik > alarm.
- Aktif 5dk market için **pencere başına tek çağrı** (`window_ts` dedup — aynı
  markette ikinci/zıt çağrı yok).
- Yön: `PAPER_DIRECTION=reversal` (varsayılan) → baskının **tersi** (+OBI aşırı
  alıcı = tepe → `NO`/aşağı; −OBI → `YES`/yukarı). `momentum` → baskı yönü.
- **Pencere kapanışında gerçek market çözümüne** göre puanlanır: market `YES` (UP)
  çözer ⇔ `kapanış > açılış`. Açılış = RTDS Chainlink **price-to-beat** (VPS'te
  canlı → gerçek Polymarket sonucu), yoksa Binance pencere-açılışı (yedek).
- İsabet = çağrı == market sonucu. **Aynı markette YES ve NO aynı sonucun iki
  yüzüdür → ikisi birden kaybedemez** (önceki "yön-proxy"in kusuru buydu).

**Net PnL:** Her çağrı için varsayımsal `PAPER_STAKE_USDC` ($10) notional. Giriş
fiyatı = o anki **canlı gamma outcome fiyatı** (`shares = stake / fiyat`).
Pencere kapanışında kazanan taraf $1'e çözer: **kazanç → `+shares·(1−fiyat)`**,
kayıp → `−stake`. Böylece ucuz tarafı (ör. 30¢) alıp kazanmak, stake'in katı
kâr verir — reversal'ın "ucuz kontratı topla" avantajını ölçer. Fiyat o an
gamma'dan gelmezse o çağrı **hit-rate'e sayılır ama net PnL'e katılmaz**.

Ölçütler: **isabet (%)** ve **net PnL ($)**. Kararsız kaldığında (pencere açılışı
yakalanamadıysa, ör. bot pencere ortasında başladıysa) o pencerede çağrı açılmaz.

## Kapsam dışı

- **Gerçek emir / on-chain execution yok** — paper trade tamamen sanaldır.
- `reversal-trading` modüler sistemine (gerçek CLOB paper/live execution) entegre değildir.

## Yan araç: `polyscan/` — istikrarlı cüzdan paneli

Bu depoda ana bottan bağımsız çalışan ikinci bir araç var: **`polyscan/`**.
Polymarket leaderboard'unun "tek vurgun" gürültüsünü eleyip, kârını yüzlerce
trade'e yaymış **istikrarlı** cüzdanları bulur (clone-trade araştırması için).
Winrate yerine ROI, örneklem büyüklüğü, profit factor ve **kâr yoğunlaşması**
(kârın yüzde kaçı tek pozisyondan geldiği) üzerinden sıralar; market maker'ları
işaretler. Ana bot gibi **emir açmaz.**

Kendi `.venv`'i, kendi `requirements.txt`'i ve kendi systemd birimi vardır; ana
botun bağımlılıklarına dokunmaz. Panel varsayılan olarak sadece `127.0.0.1:8900`
dinler (ana bot 8899, çakışmaz) — SSH tüneliyle erişilir.

```bash
cd polyscan && ./run.sh
ssh -L 8900:127.0.0.1:8900 kullanici@vps   ->   http://127.0.0.1:8900
```

Ayrıntı: [`polyscan/README.md`](polyscan/README.md)
