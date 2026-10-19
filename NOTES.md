# NOTES — settle

## Durum (2026-10-19) — BURADA KALDIK
Aşama 1 (Defter) kodu ve testleri yazıldı, **henüz commit yok** (ne quorum'da ne settle'da). Son adım olarak 500 tohumlu ledger simülasyon testi başlatıldı, sonucu alınmadı.

Devam etmek için:
1. 500 tohumlu testi çalıştır (uzun sürer, ~15-20 dk; `-timeout 0` şart, yoksa Go 10 dk'da keser):
   `cd D:\Personal\quorum && QUORUM_SEEDS=500 go test -timeout 0 -count=1 -run TestLedger ./ledger/`
   Önceki iki deneme: biri canlılık eşiğine takıldı (ok<20; 10'a indirildi, doğruluk hatası değildi), diğeri 10 dk zaman aşımına takıldı. Varsayılan tohumlarla `go test ./...` quorum'da tamamen geçiyor; settle'da `go test ./...` geçiyor.
2. Geçerse aşağıdaki "Testler" satırındaki "SONUÇ BEKLENİYOR"u güncelle; quorum'u commit et (rsm + kv taşıma + cluster Service + sim Workload + ledger + `-service` bayrağı, tek commit yeterli), settle'ı ilk commit olarak commit et (`git init` yapıldı, branch `main`). Push yok.
3. Kullanıcıya Aşama 1 özetini ver, sonra Aşama 2'ye geç: Ödeme API'si (sandbox oturumu, API key, durum makinesi, idempotency, Postgres şeması).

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
- **Testler**: quorum'da ledger birim testleri + deterministik simülasyonda kaos (3/5 düğüm; çökme, bölünme, kayıp, kopya, izole lider, sıkıştırma) + lincheck + her tikte değişmezler + replikalar bayt bayt aynı; varsayılan tohumlarla (50/100/50/50) geçti, QUORUM_SEEDS=500 koşusu: SONUÇ BEKLENİYOR. Mutasyon denemesi (oturum ayıklama kapalı, ReadIndex'siz okuma) yakalandı. settle'da `TestPaymentsSurviveLeaderStops`: 6 eşzamanlı müşteri hold→capture/release yaparken lider 4 kez durdurulup başlatılıyor; 150 ms denemelerle ~20 yazma belirsiz kalıp yeniden gönderiliyor. Sonuç: çift tahsilat yok, hold sızıntısı yok, bakiyeler beklenen, borç = alacak; her yazmadan sonra başka oturumdan okuma da güncel (linearizable).

## Bilinen sınırlar
- rsm oturumları silinmez: settle her açılışta havuz kadar yeni oturum açar (oturum başına onlarca bayt, sorun değil).
- quorum'un snapshot gönderimi tam snapshot'ı her heartbeat'te yeniden yollar (quorum NOTES). Ledger snapshot'ı purge sayesinde sınırlı kalmalı; Aşama 6'da ölçülecek.
