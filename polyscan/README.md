# Polyscan — istikrarlı cüzdan tarama paneli

`reversal_scanner.py`'nin yanında duran ayrı bir araç: **emir açmaz, tarar.**
Polymarket leaderboard'unun "tek vurgun" gürültüsünü değil, kârını yüzlerce
trade'e yaymış **istikrarlı** cüzdanları bulur — clone-trade araştırması için.

Ana bot gibi tek dosya + web paneli; kendi `.venv`'i ve kendi servisi var, ana
botun bağımlılıklarına dokunmaz.

## Neden winrate değil

Winrate tek başına kopya-trade için en yanıltıcı metrik. Sürekli 0.90 fiyatlı
"kesin gibi" bahis oynayan bir cüzdan %90 kazanır ama tek kayıp 9 kazancını
siler. Panel bunun yerine şunlara bakar:

| Metrik | Ne söyler |
|---|---|
| **Net PnL (kapanmış)** | Sadece resolve olmuş pozisyonlar; açık pozisyon "kâr" sayılmaz |
| **ROI** | Yatırılan sermayeye göre getiri — mutlak PnL büyüklüğü yanıltır |
| **Kapanmış market sayısı** | Örneklem. 12 trade'lik %95 winrate gürültüdür, 200 trade değil |
| **Profit factor** | Toplam kazanç / toplam kayıp |
| **Yoğunlaşma (top1_share)** | **İşin kalbi:** kârın yüzde kaçı tek pozisyondan geldi |

**Yoğunlaşma çubuğu** panelin imzası: yeşil/dar = kâr yayılmış (istikrarlı),
kırmızı/dolu = tek vurgun (kopyalama). Yüksek WIN% + yüksek yoğunlaşma =
favori bahisçisi tuzağı.

Market maker'lar da işaretlenir (`MM` rozeti): devasa hacim, sıfıra yakın
yönsel kâr — paralarını ödüllerden kazanırlar, kopyalanamazlar.

## Çalıştırma

```bash
cd polyscan
./run.sh                 # .venv'i kurar, paneli açar
```

Panel **varsayılan olarak sadece 127.0.0.1**'e bağlanır. VPS'ten izlemek için
ana bottaki dashboard ile aynı yöntem — SSH tüneli:

```bash
ssh -L 8900:127.0.0.1:8900 kullanici@vps
# sonra yerel tarayıcıda http://127.0.0.1:8900
```

Bilerek dışarı açacaksan `HOST=0.0.0.0` **ve mutlaka** `POLYSCAN_TOKEN=...`
ver; token'sız `/api/*` uçları 401 döner. Erişim `?token=...` ile.

Kalıcı çalıştırma için `polyscan.service` (kurulum adımları dosyanın başında).

## Ayarlar

| Değişken | Varsayılan | Not |
|---|---|---|
| `HOST` | `127.0.0.1` | Dışarı açmak için `0.0.0.0` |
| `PORT` | `8900` | Ana bot 8899 kullanıyor, çakışmaz |
| `POLYSCAN_TOKEN` | *(boş)* | Dışarı açıksan zorunlu |

## Kullanım notları

- **Aday limiti:** ilk denemede 100–150 tut. Tam havuz (~1000+ cüzdan) taraması
  20–40 dk sürer; her cüzdanın tüm pozisyonları tek tek çekilir.
- **İstekler arası (sn):** rate limit yersen 0.5–1.0'a çıkar. 429'da otomatik
  backoff var ama yavaşlatmak en garantisi.
- **Filtreler client-side:** kaydıraçları oynatınca yeniden tarama gerekmez.
- **Sonuçlar kalıcı:** `results.json`'a yazılır, yeniden başlatınca yüklenir.
  (`.gitignore`'da — commit edilmez.)
- Cüzdana tıklayınca Polymarket profili açılır; geçmişi kendi gözünle doğrula.

## Sınırlar

Bu bir **analiz aracıdır, finansal tavsiye değil.** Skor bir filtredir, karar
değil — kısa listeyi tek tek doğrula. En yüksek ROI'li cüzdanlar çoğu zaman
**kopyalanamaz** (insider / arbitraj / hız avantajı); gerçekten kopyalanabilir
olan orta ROI'li ama çok markette tutarlı olandır. Kopya-trade'in kendi
riskleri (gecikme, slippage, resolve'a kadar kilitli sermaye) sende kalır.
