# settle — Kendi motorları üzerinde çalışan sandbox ödeme platformu

> Bu dosya projenin tek kaynak belgesidir. Her oturumda önce bunu, sonra `NOTES.md`'yi oku ve kaldığın yerden devam et.

## Sıra ve bağlam
Vitrin (`D:\Personal\showcase`, lab.easlkad.live) için ikinci proje grubunun **3.'sü** ve **birleştirici projesi**. gateway ve pulse 2026-10-18'de yerelde bitti.

Şimdiye kadarki motorlar (conveyor, relay, throttle, quorum, gateway, pulse) ayrı ayrı demolar. settle, bunların hepsini **gerçek bir ürünün altyapısı** olarak kullanan ürün. Hiçbir motor süs için orada değil, her birinin ödeme akışında doğal bir görevi var. Motorlar yeniden yazılmaz. Bir motorda eksik çıkarsa o repoya küçük, testli bir ekleme yapılır ve orada ayrı commit atılır (relay'e pulse için producer API eklendiği gibi).

**Yerel kalır:** push, GitHub repo ve Coolify/deploy kullanıcıdadır. Bitti kriteri yerelde sağlanır.

## Amaç
Ödeme API'lerinin arkasındaki zor problemleri küçük ölçekte çözen bir sandbox: idempotency, çift tahsilatın önlenmesi, sonucu belirsiz dış çağrılar, saga ile telafi, çift taraflı (double-entry) defter, güvenilir webhook ve mutabakat (reconciliation).

Mülakat cümlesi: "Bir ödeme API'si yazdım. Altındaki iş kuyruğu, Raft tabanlı defter, webhook teslimi, rate limiter, gateway ve durum sayfası da benim. Demoda istediğiniz hatayı enjekte edin: lideri öldürün, isteği iki kez yollayın, banka zaman aşımına düşsün. Para kaybolmuyor ve çift tahsilat olmuyor."

## Motorların görevleri
| Motor | settle'daki görevi |
|---|---|
| **gateway** | Public API girişi. Sandbox API'si ve panel gateway arkasında. |
| **throttle** | API key başına rate limit (gateway'de ya da settle'da; bkz. Kararlar). 429'da `Retry-After`. |
| **conveyor** | Her ödeme bir **saga** workflow'u: yetkilendir (defterde hold) → sahte banka çağrısı → tahsil (hold'u kesinleştir). Hata olursa telafi edilir (hold'u bırak, iade). Ayrıca mutabakat cron'u. |
| **quorum** | **Defter (ledger)**: quorum'un `raft` çekirdeği üzerinde ayrı bir durum makinesi (KV değil). Hesaplar, iki aşamalı transferler (pending → post/void), transfer ID ile idempotency, değişmezler (borç = alacak, bakiye negatife düşmez). TigerBeetle'ın yaklaşımının küçük hali. |
| **relay** | `payment.succeeded / failed / refunded` olayları ziyaretçinin webhook kutusuna imzalı olarak teslim edilir. Alıcı bozulursa retry'lar görünür. |
| **pulse** | settle API'si ve ledger düğümleri durum sayfasında izlenir. |

## Kapsam (ilk sürüm)
- **Sandbox oturumu:** ziyaretçiye oturuma özel test API key'i (`sk_test_...` biçiminde **değil**, kendine özgü bir önek, örn. `settle_test_...`) ve sahte para birimiyle bir test hesabı verilir. Hesap/kayıt yok. Oturum verisi süre sonunda silinir.
- **Ödeme API'si** (JSON/HTTP): `POST /v1/payments` (tutar, sahte kart **senaryosu**: `ok`, `declined`, `insufficient_funds`, `bank_timeout`, `bank_slow`...), `GET /v1/payments/{id}`, `POST /v1/payments/{id}/refund`, `GET /v1/balance`, `GET /v1/events`. Hatalar tutarlı bir biçimde döner.
- **Idempotency:** `Idempotency-Key` başlığı. Aynı anahtar ve aynı gövde ile gelen istek aynı yanıtı alır. Aynı anahtar farklı bir gövdeyle gelirse 422 döner. Eşzamanlı iki aynı istekten yalnız biri işlenir, diğeri bekler ya da 409 alır (bkz. Kararlar).
- **Ödeme durum makinesi:** `requires_confirmation → processing → succeeded | failed`, `succeeded → refunded`. Geçişler tek yönlü ve kayıtlı, her ödemenin zaman çizelgesi tutulur.
- **Sahte banka (acquirer):** settle'ın içinde, senaryoya göre onaylayan, reddeden, gecikmeli yanıt veren ya da **yanıt vermeden zaman aşımına düşen** bir servis. Zaman aşımında sonuç belirsizdir: banka işlemi yapmış da olabilir, yapmamış da. Bu durumu çözmek için bankanın kendi tarafında idempotent bir "durum sorgula" uç noktası vardır ve saga bu sorguyla ilerler. Kısacası çift tahsilatın en klasik kaynağı burada bilerek modellenir.
- **Defter (ledger):** hesap türleri (müşteri, tüccar, banka takas hesabı, ücret). Her ödeme çift taraflı kayıtlarla ilerler. Bakiye sorgusu linearizable olmalı (ReadIndex). Defterin toplamı her zaman sıfırdır ve bu değer demoda canlı gösterilir.
- **Mutabakat:** conveyor cron'u periyodik olarak ödeme kayıtlarını (Postgres), defteri (quorum) ve sahte bankanın kayıtlarını karşılaştırır. Uyuşmazlık bulursa raporlar, otomatik düzeltilebilir olanları düzeltir (ör. takılmış hold'u bırakır).
- **Webhook:** relay üzerinden imzalı teslim. Ziyaretçinin webhook kutusu settle içindeki dahili bir alıcıdır (relay demosundaki gibi, dışarı istek yok). Ziyaretçi alıcıyı "bozabilir" ve retry'ları izleyebilir.

## Mimari
- Go modülü `github.com/Easlkad/settle`, `D:\Personal\settle`. conveyor, relay ve quorum'a `replace ../<ad>` ile bağlanır.
- Paketler (öneri): `api` (HTTP, idempotency, auth), `payment` (durum makinesi), `saga` (conveyor adımları + telafiler), `bank` (sahte acquirer), `ledger` (istemci; durum makinesi quorum tarafında ya da burada, bkz. Kararlar), `reconcile`, `web` (sandbox paneli), `cmd/settle`.
- Veri: ödemeler, idempotency kayıtları ve oturumlar showcase Postgres'inde ayrı şema/rol (relay ve pulse'taki gibi). Bakiyeler **yalnız** defterde tutulur, Postgres'te bakiye kolonu yok.
- Defter kümesi: 3 düğüm, quorum demosundaki gibi supervisor + volume. Ama quorum demosunun kümesinden **ayrı**: ziyaretçi quorum demosunda lider öldürünce ödemeler etkilenmemeli. settle'ın kendi "defter liderini öldür" butonu ayrıdır.
- Panel: Go `html/template` + küçük vanilla JS, showcase temasıyla uyumlu, CSP sıkı.
- Testler:
  - Ledger durum makinesi: quorum'un deterministik simülasyonunda çok tohumlu kaos (çökme, bölünme, kayıp), `lincheck` ile linearizability ve her adımda defter değişmezleri (toplam sıfır, negatif bakiye yok, aynı transfer ID iki kez uygulanmaz).
  - Ödeme akışı: gerçek Postgres + gerçek conveyor ile uçtan uca, her banka senaryosu ve her adımda çökme (adımdan önce ve sonra). Beklenen: çift tahsilat yok, hold sızıntısı yok, mutabakat temiz.
  - API: idempotency tablo testleri, eşzamanlı aynı istekler (race), fuzz (JSON gövde, başlıklar).

## Kararlar (plan aşamasında kullanıcıya sor)
1. **Ledger durum makinesinin yeri:** quorum'un `cluster` paketi şu an `kv.Server`'a bağlı. Öneri: quorum'da `cluster`'ı genel bir durum makinesi arayüzüne açmak (kv ve ledger ikisi de onu uygular) ve ledger'ı quorum reposunda `ledger` paketi olarak yazmak. Alternatif: settle kendi küme kodunu yazar ve yalnız `raft` + `storage` paketlerini kullanır (daha az değişiklik, daha çok kopya kod).
2. **İki aşamalı transfer modeli:** TigerBeetle tarzı pending/post/void transferler ya da yalnız tek adımlı transferler + ayrı hold hesapları. Öneri: pending/post/void, çünkü saga ile birebir örtüşüyor.
3. **Idempotency'de eşzamanlı aynı istek:** ikinci istek ilki bitene kadar bekler (Stripe davranışı) ya da hemen 409 alır. Öneri: kısa bir süre bekler, süre dolarsa 409.
4. **API key limiti nerede:** gateway'de `Authorization` başlığına göre route politikası (gateway config'ine küçük bir ekleme) ya da settle'ın içinde throttle middleware. Öneri: gateway'de, böylece gateway'in "ürün API'si önündeki kapı" rolü gerçekten kullanılmış olur.
5. **Sandbox ömrü:** oturum süresi (öneri 1 saat), oturum başına ödeme sayısı limiti, global ödeme limiti.
6. **Para birimi:** tek sahte birim ("kredi") ya da gerçek ISO kodları + minor unit (kuruş) tam sayıları. Öneri: tek sahte birim + tam sayı minor unit; ama gerçek ödeme gibi görünmeyecek bir sunumla.

## Güvenlik ve dürüst sunum (zorunlu)
- **Gerçek kart verisi asla istenmez ve kabul edilmez.** Arayüzde kart numarası, son kullanma tarihi ya da CVV alanı **yoktur**; yalnız senaryo seçimi vardır. API kart numarasına benzeyen bir alan gelirse reddeder (ve loglamaz).
- Sayfanın her yerinde "sandbox, sahte para, gerçek ödeme yok" ibaresi bulunur. Hiçbir gerçek şirketin (Stripe vb.) adı, logosu, renkleri ya da anahtar önekleri kullanılmaz. README'de yalnızca "esinlenilen problemler" olarak anılabilirler.
- Dışarıya hiç istek gidilmez: banka da webhook alıcısı da dahilidir. İnternete erişim yok.

## Vitrin demosu
- `settle.easlkad.live` (deploy kullanıcıda). Sandbox paneli, sırayla:
  1. **API konsolu:** hazır istek şablonları (curl karşılığı gösterilir). Ziyaretçi ödeme oluşturur, aynı isteği aynı `Idempotency-Key` ile tekrar yollar ve aynı yanıtı aldığını görür.
  2. **Ödeme zaman çizelgesi:** saga adımları canlı (conveyor işleri, retry'lar, telafiler).
  3. **Defter görünümü:** hesap bakiyeleri, kayıtlar, "toplam = 0" göstergesi, ledger kümesinin lideri ve term'i.
  4. **Webhook kutusu:** relay'den gelen imzalı olaylar ve imza doğrulama sonucu. "Alıcıyı boz" butonu.
  5. **Hata enjeksiyonu** (rate limitli, global cooldown): "banka zaman aşımı", "ödeme ortasında defter liderini öldür", "mutabakatı şimdi çalıştır". Sonuç her seferinde aynı: para kaybolmuyor, çift tahsilat olmuyor, mutabakat temiz.
- showcase compose'a eklenir: `settle` web/API + `settle-ledger1..3` düğümleri, `showcase-lab` internal ağ, `<<: *hardening`, CPU/bellek/pids limitli, internete erişim yok. Gateway arkasında, pulse hedeflerine eklenir. Ledger düğümlerine domain ve edge erişimi yok. Site kartı + proje sayfası. Yerel port **8089**.
- Site ana sayfasına (opsiyonel, son aşamada) **"Nasıl birleşiyor"** bölümü: settle'ın her motoru nasıl kullandığını gösteren küçük bir mimari diyagram ve her kutudan ilgili demoya link.

## Çalışma şekli
- Kodu agent yazar. Kullanıcı kod yazmaz ama kararlara hakim olmak ister. Önemli tasarım kararlarında kısa seçenek + öneri sun, **kullanıcının yanıtını bekle**.
- Her aşamanın sonunda kullanıcıya **Türkçe ve kısa** özet: ne yapıldı, kararlar ve nedenleri, nasıl test edildi.
- Her aşama sonunda `NOTES.md`'yi güncelle. Token tasarrufu önemli.
- Git: `D:\Personal` altında kimlik otomatik `Easlkad`. Yerel commit serbest; **push, remote ve deploy yalnız kullanıcı isterse**, sadece `git@github-personal:Easlkad/...`.
- **Sunucu (`barkan`) salt okunur** (bkz. showcase PROJECT.md). Deploy kullanıcıda.

## Aşamalar
1. **Defter:** ledger durum makinesi (hesaplar, pending/post/void, idempotency, değişmezler) + küme entegrasyonu (Karar 1). Deterministik simülasyonda kaos + lincheck + değişmez kontrolleri. Gerçek 3 düğümle istemci testi.
2. **Ödeme API'si:** sandbox oturumu ve API key, ödeme durum makinesi, idempotency (eşzamanlılık dahil), Postgres şeması, hata biçimi. Testler gerçek Postgres ile.
3. **Saga + banka:** sahte acquirer (senaryolar, belirsiz zaman aşımı, durum sorgusu), conveyor saga adımları ve telafileri, iade. Her adımda çökme testleri. Çift tahsilat ve hold sızıntısı olmamalı.
4. **Webhook + mutabakat:** relay entegrasyonu (olay tipleri, dahili alıcı, imza doğrulama), mutabakat cron'u ve raporu.
5. **Sandbox paneli:** API konsolu, zaman çizelgesi, defter görünümü, webhook kutusu, hata enjeksiyonu.
6. **Vitrin entegrasyonu:** compose (settle + ledger düğümleri, ayrı şema/rol), gateway route'u ve API key limiti (Karar 4), pulse hedefleri, izolasyon testleri, `check-settle.mjs`, site kartı/proje sayfası + opsiyonel "Nasıl birleşiyor" bölümü. Adımlar: showcase PROJECT.md → "Yeni demo ekleme (kontrol listesi)"; yerel port **8089**. Deploy notu NOTES.md'ye.
- **Bitti:** ziyaretçi yerelde sandbox'ta ödeme yapıp her hata senaryosunu tetikleyebiliyor. Her senaryodan sonra defter toplamı sıfır, çift tahsilat yok ve mutabakat temiz. Tüm motorlar gerçek görevleriyle kullanılıyor.

## Kapsam dışı
- Gerçek ödeme, gerçek kart verisi, gerçek banka/PSP entegrasyonu, PCI kapsamı.
- Kullanıcı hesapları, kalıcı ziyaretçi verisi, çoklu para birimi ve kur dönüşümü.
- Fatura, abonelik, payout, dispute akışları (ileride eklenebilir, ilk sürümde yok).
- Ledger kümesinde üyelik değişikliği (quorum'daki gibi sabit küme).
