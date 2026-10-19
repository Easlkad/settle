# NOTES — settle

## Durum (2026-10-19) — BURADA KALDIK
Aşama 1 (Defter) ve Aşama 2 (Ödeme API'si) bitti, commit edildi. Push yok.

Sıradaki: **Aşama 3 (Saga + banka)**. Başlamadan kullanıcıya sorulacak alt kararlar (öneriler):
- Ödeme defter akışı: hold `customer → bank` (pending) → banka onayı → post; sonra `bank → merchant` (tutar − ücret) + `bank → fees`. Ya da daha basit: hold doğrudan `customer → merchant`, ücret ayrı transfer.
- Ücret oranı (öneri %2,9 değil, gerçek bir şirkete benzemeyen sabit oran, örn. %2 + 0 sabit).
- Banka zaman aşımında saga: N kez "durum sorgula", sonuç hâlâ yoksa? (öneri: sorgu cevap verene kadar backoff ile retry; banka sorguda her zaman kesin cevap verir).
- İade: banka iadesi + defterde ters transfer (`merchant → customer`), tüccar bakiyesi yetmezse? (öneri: iade reddedilir, `failure_code=insufficient_merchant_balance`).
- conveyor `go 1.27` ister: settle'ın go.mod'u da 1.27'ye çıkacak.

Komutlar: dev DB `wsl -e bash -c 'cd /mnt/d/Personal/settle && docker compose up -d'` (port 55435, settle/settle/settle). Testler Windows'tan: `DATABASE_URL=postgres://settle:settle@127.0.0.1:55435/settle?sslmode=disable go test ./...`. gofmt+vet+race: `wsl -e bash -c 'cd /mnt/d/Personal/settle && ./scripts/verify.sh'` (Windows'ta 64-bit gcc yok, race yalnız Docker'da).

## Aşama 2 (Ödeme API'si), 2026-10-19
Alt kararlar (kullanıcı onayı): confirm akışı + `"confirm": true` kısayolu; key `settle_test_<32>`, yalnız SHA-256 tutulur; idempotency API key başına, yalnız POST, `method+path+gövde` özeti; oturuma müşteri (10.000,00) + tüccar hesabı, `bank`/`fees` global; hata biçimi `{"error":{type,code,message,param}}`, tutar 1..100.000.000 minor unit.
- Paketler: `payment` (durumlar, tek yönlü geçişler, senaryolar, limitler, ID), `store` (Postgres; `settle_` tabloları: sessions, payments, timeline, events, idempotency; bakiye kolonu yok), `sandbox` (oturum aç: satır `opening` → defterde hesaplar + fonlama → `active`; kapat: `closing` → bakiyeleri bankaya süpür + `Purge(ses_x:)` tek batch → satırı sil), `api` (`/v1/...`), `cmd/settle` (`-addr :8089 -ledger 1=url,...`, `DATABASE_URL`, `SETTLE_LEDGER_TOKEN`, açılışta migrate, `/healthz`, 30 sn'de bir oturum süpürme).
- Rotalar: `POST /v1/sessions` (auth yok), `GET /v1/session`, `GET|POST /v1/payments`, `GET /v1/payments/{id}` (zaman çizelgesiyle), `POST .../confirm`, `POST .../refund`, `GET /v1/balance` (defterden linearizable), `GET /v1/events?after=`. JSON 404/405.
- **Idempotency tasarımı**: anahtar satırı isteğin etkileriyle **aynı transaction'da** yazılır (INSERT … ON CONFLICT DO NOTHING); ikinci istek ilkinin commit edilmemiş satırında bekler (`lock_timeout` = 2 sn → 409 `idempotency_in_progress`). Sonuç: kayıtlı yanıt ancak etkiler varsa var. `*Error` (4xx) yanıtları SAVEPOINT'e geri dönülüp saklanır; 5xx hiçbir şey saklamaz (retry güvenli). Tekrarda `Idempotent-Replayed: true`. Kart verisi reddi ve geçersiz anahtar saklanmaz.
- Eşzamanlılık: her mutasyon oturum satırını `FOR NO KEY UPDATE` kilitler (kapanışla yarışmaz, süresi dolmuşsa 401), ödeme satırı `FOR UPDATE`; `Transition` ayrıca `WHERE status = from` ile korunur. Oturum başına limit atomik `UPDATE … payments < max`; global 500 oturum advisory lock + count.
- `api.Saga` arayüzü (`StartPayment/StartRefund(ctx, tx, p)`): confirm/refund transaction'ı içinde çağrılır (Aşama 3'te conveyor `StartWorkflowTx`). Şimdilik `nil` → ödeme `processing`'de bekler.
- Durumlar `requires_confirmation → processing → succeeded|failed`, `succeeded → refunded`; iade sürerken `refund_requested_at` dolu (ayrı durum yok). `succeeded/failed/refunded` geçişleri `settle_events`'e olay yazar (Aşama 4'te relay outbox'ı).
- Kart verisi: gövdede Luhn'u geçen 13–19 haneli dizi (boşluk/tire arası) ya da kart alanı adı (`*card*`, `pan`, `cvc`, `number`, `exp_month`…) → 400 `card_data_rejected`; gövde loglanmaz, yanıtta yankılanmaz. Bilinmeyen alanlar reddedilir.
- Kapanış koşulu: süresi `Grace` (1 dk) önce dolmuş ya da o kadar süredir `opening`, ve `processing`/iade süren ödemesi yok.
- **Testler** (gerçek Postgres + gerçek 3 düğümlü ledger): yaşam döngüsü, auth/izolasyon, doğrulama tablosu (kart verisi dahil), idempotency (replay, 422, oturuma özel, hata yanıtı saklama, 5xx sonrası retry tek ödeme), aynı anahtarla 10 eşzamanlı istek (tek iş, 9 replay), bekleme süresi aşımı (409, sonra replay), 10 eşzamanlı confirm (1 OK, 9 409, saga 1), limitler (12 eşzamanlı istekten tam 5), oturum kapanışı (defter purge, banka bakiyesi 0'a döner, borç = alacak, uçuşta ödemesi olan kapanmaz). Fuzz: `FuzzParseCreate`, `FuzzIdempotencyKey`. Race temiz (Docker). Mutasyon denemeleri yakalandı: idempotency beklemesi yok, satır kilitleri yok, kapanışta uçuş kontrolü yok. Elle smoke: gerçek 3 quorum düğümü + `settle.exe` + curl.

## Kararlar (2026-10-18, kullanıcı onayı)
1. Ledger quorum'da: `cluster` genel bir durum makinesi arayüzüne açılır (kv ve ledger uygular), ledger quorum'da ayrı paket.
2. Transfer modeli: pending/post/void (TigerBeetle tarzı).
3. Eşzamanlı aynı Idempotency-Key: ikincisi kısa süre (~2 sn) bekler, bitmezse 409.
4. API key rate limit: gateway'de, `Authorization` başlığına göre politika.
5. Sandbox: oturum 1 saat, oturum başına 50 ödeme, global 500 aktif oturum.
6. Para: tek sahte birim ("kredi"), tam sayı minor unit; gerçek para gibi görünmeyen sunum.

## Aşama 1 (Defter), 2026-10-18
- **quorum tarafı** (ayrıntı: quorum NOTES → "Aşama 6"): yeni `rsm/` paketi (genel replike durum makinesi: oturumlar, ReadIndex, snapshot); `kv/` onun üstüne taşındı (dış API aynı, disk formatı değişti → showcase'te quorum volume'ları sıfırlanmalı). `cluster.Config.Service` (`KV`/`Ledger`), genel `POST /rsm`, `Client.Call`, `ErrRejected`; binary `quorum -service ledger`. Yeni `ledger/` paketi: hesaplar + bayraklar, tek adımlı / pending→post/void transferler, atomik batch, ID ile idempotency (`Exists`), `Purge(prefix)`, sorgular, `Check()` değişmezleri.
- **Defter modeli kararları** (benim; ileride değişebilir): zaman/timeout yok (takılı hold'u mutabakat bırakır); post/void tam tutar (kısmi capture yok); `Exists` başarı sayılır, batch'i bozmaz; `Purge` yalnız kapanmış hesap + açık transfer yoksa (oturum bitince settle önce bakiyeyi bankaya süpürür, sonra purge); ID karakterleri `[A-Za-z0-9_.:-]`, ≤64. Limitler: 50k hesap, 200k transfer, tutar ≤ 1e12, batch ≤ 32.
- **settle tarafı**: modül `github.com/Easlkad/settle` (`replace ../quorum`), git init edildi. `ledger/`: istemci (oturum havuzu; `Write` → nil = hepsi OK/Exists, `*RefusedError` = hiçbiri olmadı, diğer hata = belirsiz, aynı ID'lerle yeniden yolla), `Query/Accounts/Transfers/Sums/Nodes`, olay kurucuları (`NewAccount/NewTransfer/Post/Void/Purge`), `Balance/Available`. `internal/ledgertest`: testlerde gerçek 3 düğümlü ledger kümesi (HTTP, düğüm durdur/başlat, `Leader`, `Converged`).
- **Testler**: quorum'da ledger birim testleri + deterministik simülasyonda kaos (3/5 düğüm; çökme, bölünme, kayıp, kopya, izole lider, sıkıştırma) + lincheck + her tikte değişmezler + replikalar bayt bayt aynı; varsayılan tohumlarla (50/100/50/50) geçti, QUORUM_SEEDS=500 koşusu da geçti (2026-10-19, ~28 dk; `-timeout 0` şart). Mutasyon denemesi (oturum ayıklama kapalı, ReadIndex'siz okuma) yakalandı. settle'da `TestPaymentsSurviveLeaderStops`: 6 eşzamanlı müşteri hold→capture/release yaparken lider 4 kez durdurulup başlatılıyor; 150 ms denemelerle ~20 yazma belirsiz kalıp yeniden gönderiliyor. Sonuç: çift tahsilat yok, hold sızıntısı yok, bakiyeler beklenen, borç = alacak; her yazmadan sonra başka oturumdan okuma da güncel (linearizable).

## Bilinen sınırlar
- rsm oturumları silinmez: settle her açılışta havuz kadar yeni oturum açar (oturum başına onlarca bayt, sorun değil).
- quorum'un snapshot gönderimi tam snapshot'ı her heartbeat'te yeniden yollar (quorum NOTES). Ledger snapshot'ı purge sayesinde sınırlı kalmalı; Aşama 6'da ölçülecek.
- Oturum `opening`'de kalırsa (defter yanıt vermedi) süpürücü 1 dk sonra kapatır; zaman aşımına uğramış bir hesap açma komutu purge'dan *sonra* uygulanırsa yetim hesap kalabilir (pratikte çok düşük olasılık; Aşama 4 mutabakatı yetim `ses_` hesaplarını da raporlamalı).
