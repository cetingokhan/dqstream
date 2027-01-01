# DQStream Proje Planı

## 1. Vizyon

DQStream, mevcut bir veri akışına üretici ve tüketicilerde hiçbir değişiklik gerektirmeden bağlanan, belleği verimli kullanan, açık kaynak bir veri kalitesi ve drift izleyicisidir.

Tek bir broker'a bağlı değildir. Çekirdek pencereleri, konumları ve kontrolleri bilir, hiçbir dış sistemi bilmez; her akış sistemi derlemeye dahil edilen bir provider'dır. İlk provider Apache Kafka'dır, Apache Iggy planlanmıştır; bilinen bir konumdan yeniden okunabilen her akış, her biri kendi provider crate'iyle eklenebilir.

Rust ile yazılır. Bellek kullanımı sınırlıdır; bunu **ölçüp yayınlarız**.

Uzun vadeli hedef: farklı kurumlardan katkıcıları olan bir topluluk.

## 2. Kullanıcı ve Problem

Mesajları tek tek geçerli olduğu halde zamanla bozulan (null oranı artan, dağılımı kayan, hacmi düşen) veriyle uğraşan ve bunu fark etmek için bir akış işleme kümesi işletmek istemeyen veri ve platform mühendisleri.

## 3. İlkeler

1. **Güvenilir sonuç.** Aynı girdi, yeniden başlatma sonrasında da aynı sonucu verir.
2. **Sınırlı bellek.** Bellek, pencere boyutuyla ya da mesaj hızıyla büyümez.
3. **10 dakikada ilk sonuç.** Tek binary ya da container, anlaşılır hatalar, üretilen konfigürasyon.
4. **Katkıya açıklık.** Yeni bir kontrol eklemek tek crate'e dokunur ve hiçbir broker bilgisi gerektirmez.
5. **Örnek niteliğinde Rust.** Kod okunmaya değer olmalı: `unsafe` yok, testler dışında `unwrap` yok,
   uyarıları hata sayan `clippy::pedantic`, tipli hatalar, kopyalamak yerine ödünç alma,
   sınırlı kuyruklarla geri basınç ve benchmark ile desteklenen hız iddiaları.

## 4. Kapsam

### v0.1 içinde
- Provider SDK: kaynak, kontrol, çıkış ve bildirim çekirdek değiştirilmeden eklenebilir; telemetri, motor kullanmaya başlayınca girer ([tasarım](design/providers.md)); provider'lar derlemeye dahil edilir, çalışırken yüklenmez ([kural](standards.md#extension-model))
- Kaynak ve sonuçlar için akış broker'ı provider'ları, ilki Kafka; JSON mesajlar
- Standart provider: yerleşik kontroller, dosya kaynağı, dosya çıkışı ve HTTP çıkışı ile bildirimi
- Şifreli ve kimlik doğrulamalı broker bağlantıları; Kafka için TLS ve SASL (PLAIN, SCRAM)
- Kurulum başına tek DQStream kopyası
- `json_root` ile alan çıkarma
- Kontroller: `null_ratio`, tip/şema, aralık ve küme, hacim ve tazelik, tekrar eden kayıt, okunamayan kayıt, metin deseni ve uzunluk, alanlar arası koşullar, referans ortalamasından sapma, PSI drift
- `profile` komutu: akışı örnekler, YAML önerir ve baseline dosyası yazar
- YAML konfigürasyonu, birbirinden yalıtılmış birden fazla pipeline
- Birden çok işlemci çekirdeği kullanabilsin diye bir pipeline için birkaç worker ([#201](https://github.com/cetingokhan/dqstream/issues/201))

### v0.1 dışında
Yukarıda olmayan her şey v0.1 sonrasını bekler, örneğin:

- `regex` ile çıkarma (v0.1 sonrasının ilk adayı)
- Avro, Protobuf, Schema Registry
- Apache Iggy, Redis Streams, Arrow Flight, Pub/Sub
- Birden fazla kopya ya da çok düğümlü küme çalıştırma
- Kayan pencereler ve akışlar arası join
- Kafka için SASL GSSAPI ve OAUTHBEARER
- Mesaj engelleme ya da yönlendirme: DQStream gözlemler ve raporlar
- Slack gibi belirli servislerin biçiminde bildirimler
- Prometheus metrikleri ([#50](https://github.com/cetingokhan/dqstream/issues/50)); zamanında hazır olursa girer, v0.1 onları beklemez
- Web arayüzü, ML tabanlı anomali tespiti, veri dönüştürme

## 5. Davranış Sözleşmesi

- **Pencereler lane bazındadır**; lane, akışın sıralı bir parçasıdır, Kafka'da bir partition. Pencere, kayıt sayısı dolunca, ayarlandıysa kayıt zaman damgalarıyla ölçülen süre dolunca da daha erken kapanır. Yanlış bir zaman damgası pencereyi açık tutamasın diye kayıt sayısı zorunludur. Veri gelmezse boşta kalma süresi pencereyi kapatır; yalnızca bu durum yeniden okumada farklılık gösterebilir.
- **Ham veri biriktirilmez.** Her kontrol, boyutunun sınırı baştan belli olan ve kayıt tutmayan bir toplayıcıyı günceller. Tek istisna pipeline dosyasında açıkça istenmelidir: kuralı bozan en çok `violations.max_records` kaydın konumu, `include_values` ile değeri de, sonuçları yayınlanana kadar tutulur.
- **Yayınladıktan sonra commit.** Konum, onu kapsayan sonuçlar yayınlanmadan commit edilmez. Teslimat "en az bir kez"dir; tüketiciler tekrarları ayıklayabilsin diye her sonucun deterministik bir kimliği vardır (pipeline, akış, lane, konum aralığı, alan, kontrol).
- **Yarım pencere saklanmaz.** Yeniden başlatmada ya da bir lane başka bir örneğe geçtiğinde son commit edilen konumdan yeniden oluşturulur. Bir örnek lane'in elinden alındığını öğrendikten sonra o lane için hiçbir şey yayınlamaz ve commit etmez.
- **Baseline açıkça tanımlıdır.** Sabit histogram aralıkları (sayısal) ya da, [yapıldığında](https://github.com/cetingokhan/dqstream/issues/38), en sık K kategori içeren sürümlü bir dosyadır. `profile` ile ya da elle üretilir, yalnızca istek üzerine değiştirilir. Baseline olmadan PSI kontrolü tanımlamak konfigürasyon hatasıdır.
- **Gürültüsüz alarm.** Bir kontrol, alarm vermeden önce art arda N pencerenin başarısız olmasını isteyebilir.
- **Veri akışı hiçbir zaman kesilmez.** DQStream üretici ile tüketicinin arasında durmaz. Başarısız bir
  kontrol sonuç üretir ve işleme devam eder.
- **Hata yayılmaz.** Bir pipeline'ın hatası diğerlerini durdurmaz. Kendi hataları şöyle ele alınır:

| Durum | Davranış |
|---|---|
| Kontrol başarısız | Sonucu yayınla, devam et |
| Bozuk mesaj | Say ve raporla, devam et |
| Kaynak ya da çıkışta geçici hata, örneğin erişilemeyen bir broker | Bekleyerek yeniden dene |
| Sonuçlar yayınlanamıyor | Okumayı duraklat, yeniden dene, hiçbir şey commit etme |
| Kalıcı hata (kimlik doğrulama, yetki, yok olan topic ya da akış) | O pipeline'ı durdur, logla ve giderek uzayan beklemelerle yeniden başlat |
| Çalışan pipeline kalmadı | Sıfırdan farklı kodla çık; böylece süreci yöneten araç yeniden başlatır ya da uyarır |
| Geçersiz konfigürasyon | Başlamayı reddet |

- **`info` ve üstü seviyede mesaj içeriği loglanmaz.**
- **Tek kopya.** v0.1 tek kopya çalışır; böylece yerel durum süreçler arasında bölünmez.
- **Sırlar loglanmaz** ve ortam değişkenleriyle verilebilir.

## 6. Mimari Kararlar

| Konu | Karar | Neden |
|---|---|---|
| Provider'lar | Her dış sistem, derlemeye dahil edilen bir provider crate'idir; çıkış ve bildirimler ayrı container da olabilir | Çekirdek değişmeden genişler, `unsafe` yok, çalışma zamanı maliyeti yok |
| Çekirdek kütüphane | Pencere, toplayıcı ve kontrollerin broker ya da async bağımlılığı yok; broker'lar adaptördür | Broker olmadan test edilir, her broker ile yeniden kullanılabilir |
| Kontrol API'si | Her kaydı yargılayan `observe`, pencere için sonra `finish()` | Hiçbir kontrol tüm pencereyi bellekte tutmayı gerektirmez |
| Kaynak API'si | Mesaj içeriği kopyalanmadan ödünç verilir | Mesaj başına kopya yok |
| Apache Arrow | Ana işleme yolunda yok | Artımlı toplayıcılar Arrow gerektirmiyor |
| Kurallar | Rust ile yazılmış hazır kontroller; biri kuralı ifade olarak alır (`rule`) | İfade kullanmayan bunun bedelini ödemez |
| Referans pencereleri | Toplamları motor tutar; yeniden başlatmada veri tekrar okunarak kurulur | Bunlar için durum dosyası ya da veritabanı gerekmez |
| Durum | `StateStore` trait'i, varsayılan olarak atomik dosya snapshot'ı | Daha hızlı derleme, daha kolay katkı; trait'in arkasına sonradan başka bir depo eklenebilir |
| librdkafka | Ön getirme (prefetch) sınırları açıkça ayarlanır | Varsayılanları bellek kullanımında baskın olur |

## 7. Bellek ve Performans Hedefleri

Referans yük: 1 pipeline, 3 partition, 5 alan, 1 KB mesaj, saniyede 100.000 mesaj.
27 Aralık 2026'da ölçüldü, bkz. [benchmark'lar](benchmarks.md).

| Hedef | Durum |
|---|---|
| En yüksek bellek kullanımı (RSS) 100 MB'ın altında | Doğrulandı: Linux'ta referans yükte 15 MiB, birikmiş veriyi işlerken 43 MiB |
| Pencere boyutu 100 kat büyüdüğünde bellek sabit kalır | Doğrulandı: 1.000 kayıtlık pencerede 16 MiB, 1.000.000'da 15 MiB |
| Sonuçlar kullanılan donanımla birlikte yayınlanır | Yapıldı |
| Ayarlanabilir bellek bütçesi | Yapıldı: [ayarlardan hesaplanan bir tahmin](running.md#memory-budget), zorlanan bir sınır değil |
| CI'da bellek regresyon kontrolü | Yapıldı: [smoke çalıştırması](development.md#the-smoke-benchmark-in-ci) ve [bellek testi](development.md#memory-held) |

## 8. Kilometre Taşları

### M0 - M2: temel, ilk dilim, güven
Tamamlandı. Çalışanlar [README](../README.md#what-works-today) dosyasında, değişiklikler
[değişiklik günlüğünde](../CHANGELOG.md).

### M3 - Kontroller ve drift
- [x] Tekrar eden kayıt kontrolü (`duplicate_ratio`)
- [x] Kurallar için temel: kurala uymayan kayıtlar raporlanır
- [x] Bir alanın tipi ve bir kaydın eksik ya da beklenmeyen alanları ([#30](https://github.com/cetingokhan/dqstream/issues/30), [#221](https://github.com/cetingokhan/dqstream/issues/221))
- [ ] Aralık, küme, hacim ve tazelik kontrolleri ([#31](https://github.com/cetingokhan/dqstream/issues/31), [#32](https://github.com/cetingokhan/dqstream/issues/32), [#33](https://github.com/cetingokhan/dqstream/issues/33), [#34](https://github.com/cetingokhan/dqstream/issues/34))
- [x] Bir kaydın alanları arasındaki kurallar; koşul ve karşılaştırma için yerleşik kontrol ([#81](https://github.com/cetingokhan/dqstream/issues/81), [#82](https://github.com/cetingokhan/dqstream/issues/82))
- [x] Okunamayan kayıt kontrolü ([#84](https://github.com/cetingokhan/dqstream/issues/84))
- [x] Metin deseni ve uzunluk kontrolü ([#85](https://github.com/cetingokhan/dqstream/issues/85))
- [x] Pencere sayısal istatistik kontrolü ([#86](https://github.com/cetingokhan/dqstream/issues/86))
- [ ] Kurallar için temel: motor referans penceresi üzerinden toplamları tutar ([#93](https://github.com/cetingokhan/dqstream/issues/93))
- [ ] Referans penceresinin ortalamasından sapma kontrolü ([#91](https://github.com/cetingokhan/dqstream/issues/91))
- [x] Sayısal alanlar için baseline formatı ve PSI ([#35](https://github.com/cetingokhan/dqstream/issues/35), [#37](https://github.com/cetingokhan/dqstream/issues/37))
- [ ] Kategorik alanlar için PSI ([#38](https://github.com/cetingokhan/dqstream/issues/38))
- [x] `profile` komutu ([#36](https://github.com/cetingokhan/dqstream/issues/36))

### M4 - v0.1.0 sürümü
- [x] Yayınlanmış benchmark sonuçları
- [x] Yazılı sürüm çıkarma süreci
- [x] Sürüm süreci: isim kontrolü ([#42](https://github.com/cetingokhan/dqstream/issues/42))
- [x] SDK'yı yayınla ve özel derlemeyi belgele ([#43](https://github.com/cetingokhan/dqstream/issues/43))
- [ ] Builder imajı: provider listesi girer, onları içeren imaj çıkar ([#44](https://github.com/cetingokhan/dqstream/issues/44))
- [x] Temel imajlar digest ile sabitlenir ve Dependabot PR'larıyla güncellenir ([#108](https://github.com/cetingokhan/dqstream/issues/108))
- [x] Yayınlanmış container imajı ve binary'ler ([#39](https://github.com/cetingokhan/dqstream/issues/39))
- [ ] 10 dakikalık başlangıç rehberi ([#40](https://github.com/cetingokhan/dqstream/issues/40))
- [ ] Dokümantasyon sitesi ve uçtan uca doküman yönetimi ([#60](https://github.com/cetingokhan/dqstream/issues/60))
- [ ] Benchmark'lar: doğrudan mod, sonlu akışların yeniden oynatılması ve enjekte edilen hatalar ([#73](https://github.com/cetingokhan/dqstream/issues/73), [#74](https://github.com/cetingokhan/dqstream/issues/74))

### v0.1 sonrası
JSON dışındaki [mesaj formatları](design/message-formats.md): `format` ayarı ([#169](https://github.com/cetingokhan/dqstream/issues/169)), ardından düz ve ayraçlı metin ([#170](https://github.com/cetingokhan/dqstream/issues/170), [#171](https://github.com/cetingokhan/dqstream/issues/171)), Avro ([#172](https://github.com/cetingokhan/dqstream/issues/172)), schema registry ([#173](https://github.com/cetingokhan/dqstream/issues/173)) ve Protobuf ([#174](https://github.com/cetingokhan/dqstream/issues/174)). MessagePack, CBOR ve AWS Glue ihtiyaç doğunca ([#175](https://github.com/cetingokhan/dqstream/issues/175), [#176](https://github.com/cetingokhan/dqstream/issues/176))

Redis Streams ([#219](https://github.com/cetingokhan/dqstream/issues/219)), Apache Iggy ([#45](https://github.com/cetingokhan/dqstream/issues/45), [#46](https://github.com/cetingokhan/dqstream/issues/46), [#47](https://github.com/cetingokhan/dqstream/issues/47), [#48](https://github.com/cetingokhan/dqstream/issues/48)) ve yeniden deneyen bildirim ([#49](https://github.com/cetingokhan/dqstream/issues/49)) provider'ları, Prometheus metrikleri ([#50](https://github.com/cetingokhan/dqstream/issues/50)), diğer kaynaklar, birden fazla kopya; farklı değer sayısı, sıra ve yüzdelik kontrolleri ([#87](https://github.com/cetingokhan/dqstream/issues/87), [#88](https://github.com/cetingokhan/dqstream/issues/88), [#89](https://github.com/cetingokhan/dqstream/issues/89)), ifadelerde referans penceresinin değerleri ([#95](https://github.com/cetingokhan/dqstream/issues/95)). Yüksek hacimli kurulumlar da bu listede ([#90](https://github.com/cetingokhan/dqstream/issues/90)).

İleride ekleyeceğimiz kalite kuralları için planda tutulanlar: **kayan pencereler** ([#76](https://github.com/cetingokhan/dqstream/issues/76)), **akışlar
arası join** ([#77](https://github.com/cetingokhan/dqstream/issues/77)) ve **çok düğümlü küme** ([#78](https://github.com/cetingokhan/dqstream/issues/78)) olarak çalışma. Her biri önce kendi tasarımını gerektirir:
join, anahtarları ya da kayıtları tutmak zorundadır; [davranış sözleşmesindeki](#5-davranış-sözleşmesi)
"ham veri biriktirilmez" kuralı bugün buna izin vermiyor. Nasıl ölçülecekleri
[benchmark tasarımında](design/benchmarking.md#later-joins-sliding-windows-and-clusters) yazılı.

## 9. Topluluk

1. **Projeyi aç:** herkese açık yol haritası, `good first issue` etiketleri, kontrol yazma rehberi, tasarım kararlarının issue'larda tartışılması.
2. **Kullanıcı ve katkıcı kazan:** düzenli sürümler, zamanında inceleme, katkıya göre yeni committer'lar.

## 10. v0.1 Başarı Kriterleri

- Yeni bir kullanıcı kendi akışından ilk sonucu 10 dakika içinde alır.
- Sürecin yeniden başlatılması hiçbir pencere sonucunu kaybettirmez ya da değiştirmez.
- Bellek hedefleri sağlanır ve başkaları tarafından tekrarlanabilir.
- Veri alma ve çıkış koduna dokunmadan yeni bir kontrol eklenebilir.
