# DQStream Proje Planı

## 1. Vizyon

DQStream, mevcut bir veri akışına üretici ve tüketicilerde hiçbir değişiklik gerektirmeden bağlanan, belleği verimli kullanan, açık kaynak bir veri kalitesi ve drift izleyicisidir.

Tek bir broker'a bağlı değildir. Çekirdek pencereleri, konumları ve kontrolleri bilir, hiçbir dış sistemi bilmez; her akış sistemi derlemeye dahil edilen bir provider'dır. İlk provider Kafka'dır, Apache Iggy planlanmıştır; bilinen bir konumdan yeniden okunabilen her akış, her biri kendi provider crate'iyle eklenebilir.

Rust ile yazılır. Sınırlı bellek kullanımı varsaydığımız değil, **ölçüp yayınladığımız** bir özelliktir.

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
- Provider SDK: kaynak, kontrol ve çıkış çekirdek değiştirilmeden eklenebilir; bildirim SDK'da, telemetri ise motor kullanmaya başlayınca girer ([tasarım](design/providers.md)); provider'lar derlemeye dahil edilir, çalışırken yüklenmez ([kural](standards.md#extension-model))
- Kafka provider'ı: kaynak ve sonuç çıkışı, JSON mesajlar
- Standart provider: yerleşik kontroller, dosya kaynağı, dosya çıkışı ve HTTP çıkışı ile bildirimi
- Kafka için TLS ve SASL (PLAIN, SCRAM)
- Kurulum başına tek DQStream kopyası
- `json_root` ile alan çıkarma
- Kontroller: `null_ratio`, tip/şema, aralık ve küme, hacim ve tazelik, tekrar eden kayıt, okunamayan kayıt, metin deseni ve uzunluk, alanlar arası koşullar, referans ortalamasından sapma, PSI drift
- `profile` komutu: topic'i örnekler, YAML önerir ve baseline dosyası yazar
- Sonuç topic'i
- YAML konfigürasyonu, birbirinden yalıtılmış birden fazla pipeline

### v0.1 dışında
- `regex` ile çıkarma (v0.1 sonrasının ilk adayı)
- İfade olarak yazılan kurallar
- Avro, Protobuf, Schema Registry
- Apache Iggy (bkz. 10. bölüm), Redis Streams, Arrow Flight, Pub/Sub
- Birden fazla kopya ya da çok düğümlü küme çalıştırma
- Kayan pencereler ve akışlar arası join
- SASL GSSAPI ve OAUTHBEARER
- Mesaj engelleme ya da yönlendirme: DQStream gözlemler ve raporlar
- Bildirim ve metrik (Prometheus) provider'ları; bunların bağlantı noktaları, motor kullanmaya başlayınca eklenir
- Web arayüzü, ML tabanlı anomali tespiti, veri dönüştürme

## 5. Davranış Sözleşmesi

- **Pencereler partition bazındadır.** Pencere, kayıt sayısı dolunca, ayarlandıysa kayıt zaman damgalarıyla ölçülen süre dolunca da daha erken kapanır. Yanlış bir zaman damgası pencereyi açık tutamasın diye kayıt sayısı zorunludur. Veri gelmezse boşta kalma süresi pencereyi kapatır; yalnızca bu durum yeniden okumada farklılık gösterebilir.
- **Ham veri biriktirilmez.** Her kontrol, mesaj başına sabit boyutlu bir toplayıcıyı günceller. Tek istisna pipeline dosyasında açıkça istenmelidir: kuralı bozan en çok `violations.max_records` kaydın konumu, `include_values` ile değeri de, sonuçları yayınlanana kadar tutulur.
- **Yayınladıktan sonra commit.** Offset, onu kapsayan sonuçlar yayınlanmadan commit edilmez. Teslimat "en az bir kez"dir; tüketiciler tekrarları ayıklayabilsin diye her sonucun deterministik bir kimliği vardır (pipeline, topic, partition, offset aralığı, alan, kontrol).
- **Yarım pencere saklanmaz.** Yeniden başlatmada ya da bir partition başka bir örneğe geçtiğinde commit edilmemiş offset'lerden yeniden oluşturulur. Bir örnek partition'ın elinden alındığını öğrendikten sonra o partition için hiçbir şey yayınlamaz ve commit etmez.
- **Baseline açıkça tanımlıdır.** Sabit histogram aralıkları (sayısal) ya da en sık K kategori içeren sürümlü bir dosyadır. `profile` ile üretilir, yalnızca istek üzerine değiştirilir. Baseline olmadan PSI kontrolü tanımlamak konfigürasyon hatasıdır.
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
| Kalıcı hata (kimlik doğrulama, yetki, yok olan topic ya da akış) | O pipeline'ı durdur ve logla |
| Çalışan pipeline kalmadı | Sıfırdan farklı kodla çık; böylece süreci yöneten araç yeniden başlatır ya da uyarır |
| Geçersiz konfigürasyon | Başlamayı reddet |

- **`info` ve üstü seviyede mesaj içeriği loglanmaz.**
- **Tek kopya.** v0.1 tek kopya çalışır; böylece yerel durum süreçler arasında bölünmez.
- **Sırlar loglanmaz** ve ortam değişkenleriyle verilebilir.

## 6. Mimari Kararlar

| Konu | Karar | Neden |
|---|---|---|
| Provider'lar | Her dış sistem, derlemeye dahil edilen bir provider crate'idir; çıkış ve bildirimler ayrı container da olabilir | Çekirdek değişmeden genişler, `unsafe` yok, çalışma zamanı maliyeti yok |
| Çekirdek kütüphane | Pencere, toplayıcı ve kontrollerin broker ya da async bağımlılığı yok; broker'lar adaptördür | Kafka olmadan test edilir, Apache Iggy'den yeniden kullanılabilir |
| Kontrol API'si | Her kaydı yargılayan `observe`, pencere için sonra `finish()` | Hiçbir kontrol tüm pencereyi bellekte tutmayı gerektirmez |
| Kaynak API'si | Mesaj içeriği kopyalanmadan ödünç verilir | Mesaj başına kopya yok |
| Apache Arrow | Ana işleme yolunda yok | Artımlı toplayıcılar Arrow gerektirmiyor |
| Kurallar | Önce Rust ile yazılmış hazır kontroller; ifade olarak yazılan kurallar sonra, kendi provider'ında | İfade kullanmayan bunun bedelini ödemez |
| Referans pencereleri | Toplamları motor tutar; yeniden başlatmada veri tekrar okunarak kurulur | Bunlar için durum dosyası ya da veritabanı gerekmez |
| Durum | `StateStore` trait'i, varsayılan olarak atomik dosya snapshot'ı | Daha hızlı derleme, daha kolay katkı; RocksDB sonradan opsiyonel özellik olabilir |
| librdkafka | Ön getirme (prefetch) sınırları açıkça ayarlanır | Varsayılanları bellek kullanımında baskın olur |

## 7. Bellek ve Performans Hedefleri

Referans yük: 1 pipeline, 3 partition, 5 alan, 1 KB mesaj, saniyede 100.000 mesaj.
19 Aralık 2026'da ölçüldü, bkz. [benchmark'lar](benchmarks.md).

| Hedef | Durum |
|---|---|
| En yüksek bellek kullanımı (RSS) 100 MB'ın altında | Doğrulandı: Linux'ta referans yükte 15 MiB, birikmiş veriyi işlerken 41 MiB |
| Pencere boyutu 100 kat büyüdüğünde bellek sabit kalır | Doğrulandı: 1.000 kayıtlık pencerede 16 MiB, 1.000.000'da 16 MiB |
| Sonuçlar kullanılan donanımla birlikte yayınlanır | Yapıldı |
| Ayarlanabilir bellek bütçesi | M2'de yapıldı: [ayarlardan hesaplanan bir tahmin](running.md#memory-budget), zorlanan bir sınır değil |
| CI'da bellek regresyon kontrolü | M2'de yapıldı: [smoke çalıştırması](development.md#the-smoke-benchmark-in-ci) ve [bellek testi](development.md#memory-held) |

## 8. Kilometre Taşları

### M0 - Katkıya hazır temel
- [x] `.gitignore` içindeki `.github` satırını kaldır
- [x] CI: format, clippy, test, bağımlılık lisans kontrolü
- [x] `cargo fmt --check` ve `cargo clippy -D warnings` geçsin
- [x] `DQSTREAM_PIPELINES_PATH` değişkeninin yok sayılmasını düzelt
- [x] Mesaj içeriğini loglamayı kaldır
- [x] README yalnızca var olanı anlatsın; örnek repo adresini düzelt
- [x] `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `SECURITY.md`, `NOTICE`, issue ve PR şablonları
- [x] Container tabanlı geliştirme ve test ortamı (`./dqdev`)
- [x] Genişletme modeli yazıldı ve zorunlu kılındı (`cargo xtask arch`, bağımlılık yasakları, başlatma reddi)
- [x] Tek yerde proje standartları ve Apache Magpie konfigürasyonu
- [x] Apache Magpie'yi benimse (kurulumunu bakımcı çalıştırır)

### M1 - Uçtan uca ince dilim
- [x] Açık sözleşmeler: sonuç mesajı şeması, konfigürasyon sürümü ([sözleşmeler](contracts.md))
- [x] Provider SDK'sı ve kayıt mekanizması
- [x] Broker bağımlılığı olmayan çekirdek kütüphane sınırı
- [x] Kafka'yı kendi provider'ına taşı
- [x] Dosya kaynağı ve çıkışı olan standart provider
- [x] Artımlı kontrol API'si
- [x] `json_root` ile çıkarma
- [x] Partition bazlı pencerelerle `null_ratio`
- [x] Kafka çıkışı ve sonuç topic'i
- [x] Yayından sonra offset commit
- [x] Gerçek Kafka broker'ı ile entegrasyon testi
- [x] Benchmark'lar ve ilk bellek/hız ölçümü

### M2 - Güven
- [x] Boş `targets` ya da `checks`, bilinmeyen çıkış türü ve geçersiz kuralları anlaşılır mesajlarla reddet
- [x] Süre sınırlı pencereler ve boşta kapanma
- [x] Rebalance yönetimi
- [x] Bekleyerek yeniden deneme, yayın başarısızken duraklatma, kalıcı hatada durdurma, pipeline kalmayınca hata koduyla çıkış
- [x] Kafka için TLS ve SASL (PLAIN, SCRAM)
- [x] Adlandırılmış bağlantılar
- [x] İstatistikler için property testleri, ayrıştırıcılar için fuzzing
- [x] `StateStore` ve art arda pencere alarmı
- [x] Yeniden başlatma ve yeniden okuma testleri
- [x] Kimlik doğrulayamayan Kafka çıkışı ve silinmiş topic yeniden denenmek yerine pipeline'ı durdursun ([#102](https://github.com/cetingokhan/dqstream/issues/102), [#104](https://github.com/cetingokhan/dqstream/issues/104))
- [x] Kafka yokluk kontrolünü sağlamlaştır ([#117](https://github.com/cetingokhan/dqstream/issues/117))
- [x] Pipeline dosyasındaki bilinmeyen üst düzey ayarlar reddedilsin ([#106](https://github.com/cetingokhan/dqstream/issues/106))
- [x] Dosya kaynağı: kısalan girdiyi bildir, konum dosyasını eşitle ([#107](https://github.com/cetingokhan/dqstream/issues/107))
- [x] Kafka çıkışı: büyük bir toplu işte gruplar arasında kapanma ve kaybedilen partition'lar, sınır olarak belgelendi ([#109](https://github.com/cetingokhan/dqstream/issues/109))
- [x] Tekrarlanan commit hataları sağlık durumunda görünsün ([#120](https://github.com/cetingokhan/dqstream/issues/120))
- [x] Aynı dosyaya yazan iki parça reddedilsin ([#124](https://github.com/cetingokhan/dqstream/issues/124))
- [x] Uyumluluk kiti: kaybedilen partition’lar ve Kafka’dan tekrarın geri okunması ([#131](https://github.com/cetingokhan/dqstream/issues/131))
- [x] SDK yayınlanmadan önce oturtulsun: tüm partition'lar tek seferde commit edilsin, bildirim ve telemetri uzantı noktaları kullanılsın ya da kaldırılsın ([#103](https://github.com/cetingokhan/dqstream/issues/103), [#110](https://github.com/cetingokhan/dqstream/issues/110))
- [x] Pipeline başına birden fazla çıkış, bildirim arayüzü ([#28](https://github.com/cetingokhan/dqstream/issues/28))
- [x] HTTP çıkışı ve bildirimi: sonuçları ve alarmları ayrı bir container alabilsin ([#29](https://github.com/cetingokhan/dqstream/issues/29))
- [x] Provider uyumluluk testleri ([#27](https://github.com/cetingokhan/dqstream/issues/27))
- [x] Kullanımdan kaldırılmış `serde_yaml` yerine `yaml_serde` ([#25](https://github.com/cetingokhan/dqstream/issues/25))
- [x] Pipeline dosyasını `oneyaml` ile oku, YAML yolunda `unsafe` kod kalmasın ([#135](https://github.com/cetingokhan/dqstream/issues/135))
- [x] Ayarlanabilir bellek bütçesi ve CI'da bellek regresyon kontrolü ([#41](https://github.com/cetingokhan/dqstream/issues/41))

### M3 - Kontroller ve drift
- [x] Tekrar eden kayıt kontrolü (`duplicate_ratio`)
- [x] Kurallar için temel: kurala uymayan kayıtlar raporlanır
- [ ] Tip/şema, aralık, küme, hacim ve tazelik kontrolleri ([#30](https://github.com/cetingokhan/dqstream/issues/30), [#31](https://github.com/cetingokhan/dqstream/issues/31), [#32](https://github.com/cetingokhan/dqstream/issues/32), [#33](https://github.com/cetingokhan/dqstream/issues/33), [#34](https://github.com/cetingokhan/dqstream/issues/34))
- [ ] Bir kaydın alanları arasındaki kurallar; koşul ve karşılaştırma için yerleşik kontrol ([#81](https://github.com/cetingokhan/dqstream/issues/81), [#82](https://github.com/cetingokhan/dqstream/issues/82))
- [ ] Okunamayan kayıt kontrolü ([#84](https://github.com/cetingokhan/dqstream/issues/84))
- [x] Metin deseni ve uzunluk kontrolü ([#85](https://github.com/cetingokhan/dqstream/issues/85))
- [x] Pencere sayısal istatistik kontrolü ([#86](https://github.com/cetingokhan/dqstream/issues/86))
- [ ] Kurallar için temel: motor referans penceresi üzerinden toplamları tutar ([#93](https://github.com/cetingokhan/dqstream/issues/93))
- [ ] Referans penceresinin ortalamasından sapma kontrolü ([#91](https://github.com/cetingokhan/dqstream/issues/91))
- [x] Sayısal alanlar için baseline formatı ve PSI ([#35](https://github.com/cetingokhan/dqstream/issues/35), [#37](https://github.com/cetingokhan/dqstream/issues/37))
- [ ] Kategorik alanlar için PSI ([#38](https://github.com/cetingokhan/dqstream/issues/38))
- [ ] `profile` komutu ([#36](https://github.com/cetingokhan/dqstream/issues/36))

### M4 - v0.1.0 sürümü
- [x] Yayınlanmış benchmark sonuçları
- [x] Yazılı sürüm çıkarma süreci
- [ ] Sürüm süreci: isim kontrolü ([#42](https://github.com/cetingokhan/dqstream/issues/42))
- [ ] SDK'yı yayınla ve özel derlemeyi belgele ([#43](https://github.com/cetingokhan/dqstream/issues/43))
- [ ] Builder imajı: provider listesi girer, onları içeren imaj çıkar ([#44](https://github.com/cetingokhan/dqstream/issues/44))
- [x] Temel imajlar digest ile sabitlenir ve Dependabot PR'larıyla güncellenir ([#108](https://github.com/cetingokhan/dqstream/issues/108))
- [ ] Yayınlanmış container imajı ve binary'ler ([#39](https://github.com/cetingokhan/dqstream/issues/39))
- [ ] 10 dakikalık başlangıç rehberi ([#40](https://github.com/cetingokhan/dqstream/issues/40))
- [ ] Dokümantasyon sitesi ve uçtan uca doküman yönetimi ([#60](https://github.com/cetingokhan/dqstream/issues/60))
- [ ] Benchmark'lar: doğrudan mod, sonlu akışların yeniden oynatılması ve enjekte edilen hatalar ([#73](https://github.com/cetingokhan/dqstream/issues/73), [#74](https://github.com/cetingokhan/dqstream/issues/74))

### v0.1 sonrası
JSON dışındaki [mesaj formatları](design/message-formats.md): `format` ayarı ([#169](https://github.com/cetingokhan/dqstream/issues/169)), ardından düz ve ayraçlı metin ([#170](https://github.com/cetingokhan/dqstream/issues/170), [#171](https://github.com/cetingokhan/dqstream/issues/171)), Avro ([#172](https://github.com/cetingokhan/dqstream/issues/172)), schema registry ([#173](https://github.com/cetingokhan/dqstream/issues/173)) ve Protobuf ([#174](https://github.com/cetingokhan/dqstream/issues/174)). MessagePack, CBOR ve AWS Glue ihtiyaç doğunca ([#175](https://github.com/cetingokhan/dqstream/issues/175), [#176](https://github.com/cetingokhan/dqstream/issues/176))

Apache Iggy ([#45](https://github.com/cetingokhan/dqstream/issues/45), [#46](https://github.com/cetingokhan/dqstream/issues/46), [#47](https://github.com/cetingokhan/dqstream/issues/47), [#48](https://github.com/cetingokhan/dqstream/issues/48)), webhook bildirimi ([#49](https://github.com/cetingokhan/dqstream/issues/49)) ve Prometheus ([#50](https://github.com/cetingokhan/dqstream/issues/50)) provider'ları, diğer kaynaklar, birden fazla kopya; farklı değer sayısı, sıra ve yüzdelik kontrolleri ([#87](https://github.com/cetingokhan/dqstream/issues/87), [#88](https://github.com/cetingokhan/dqstream/issues/88), [#89](https://github.com/cetingokhan/dqstream/issues/89)), ifade olarak yazılan kurallar için bir provider ([#94](https://github.com/cetingokhan/dqstream/issues/94), [#95](https://github.com/cetingokhan/dqstream/issues/95)). Yüksek hacimli kurulumlar için mimari bir öneri olarak açık ([#90](https://github.com/cetingokhan/dqstream/issues/90)); Deequ ve Stream DaQ için benchmark adaptörleri de bu listede ([#75](https://github.com/cetingokhan/dqstream/issues/75)).

İleride ekleyeceğimiz kalite kuralları için planda tutulanlar: **kayan pencereler** ([#76](https://github.com/cetingokhan/dqstream/issues/76)), **akışlar
arası join** ([#77](https://github.com/cetingokhan/dqstream/issues/77)) ve **çok düğümlü küme** ([#78](https://github.com/cetingokhan/dqstream/issues/78)) olarak çalışma. Her biri önce kendi tasarımını gerektirir:
join, anahtarları ya da kayıtları tutmak zorundadır; [davranış sözleşmesindeki](#5-davranış-sözleşmesi)
"ham veri biriktirilmez" kuralı bugün buna izin vermiyor. Nasıl ölçülecekleri
[benchmark tasarımında](design/benchmarking.md#later-joins-sliding-windows-and-clusters) yazılı.

## 9. Topluluk

1. **Projeyi aç:** M0, herkese açık yol haritası, `good first issue` etiketleri, kontrol yazma rehberi, tasarım kararlarının issue'larda tartışılması.
2. **Kullanıcı ve katkıcı kazan:** düzenli sürümler, zamanında inceleme, katkıya göre yeni committer'lar.

## 10. Apache Iggy

2026-12-16 tarihinde kontrol edildi; API'ler değişiyor, adaptörü tasarlamadan önce yeniden bakılmalı.

- [Apache Iggy connector'ları](https://github.com/apache/iggy-connectors) kaynak (source) ve hedef (sink)
  eklentileridir: connector runtime'ına yüklenen Rust paylaşımlı kütüphaneleri. Transform'lar runtime'ın içindedir.
- Sink, mesaj gruplarını sahipli (owned) olarak ve eklenti sınırında serileştirilmiş alır; dolayısıyla
  kopyasız (zero-copy) tüketimi gösteremez.
- Kodda, offset'i başarılı bir flush sonrasında saklayan "en az bir kez" modu var. Dokümanın bir kısmı
  hâlâ yalnızca okurken commit davranışını anlatıyor.
- Belgelenen sink API'sinde sonuçları bir stream'e geri yazmanın ya da durum saklamanın yolu yok;
  eklentinin ikisini de kendisi yapması gerekir.
- Connector reposunda henüz sürüm yok. Yeni özellikler önce onaylanmış bir issue ister; teslimat
  garantileri tasarım tartışması gerektirir.

**Karar (2026-12-17):** DQStream, broker'dan bağımsız bir çekirdeği olan ayrı bir projedir.
Önce Kafka çıkar; aynı çekirdek üzerine kurulu Iggy sink'i v0.1'den sonra gelir.
2026-12-17 itibarıyla `iggy_connector_sdk` crates.io'da yayınlanmamıştı.

## 11. v0.1 Başarı Kriterleri

- Yeni bir kullanıcı kendi topic'inden ilk sonucu 10 dakika içinde alır.
- Sürecin yeniden başlatılması hiçbir pencere sonucunu kaybettirmez ya da değiştirmez.
- Bellek hedefleri sağlanır ve başkaları tarafından tekrarlanabilir.
- Veri alma ve çıkış koduna dokunmadan yeni bir kontrol eklenebilir.

## 12. Riskler

| Risk | Azaltma |
|---|---|
| Talebin yetersiz olması | M3'ten önce 4-5 olası kullanıcıyla görüş |
| Kapsamın büyümesi | 4. bölüm dışındaki her şey v0.1 sonrasını bekler |
| Yanlış alarmların kullanıcıyı kaçırması | Açık baseline, art arda pencere kuralı, yeniden okuma testleri |
| Tek geliştirici | Katkıya uygun tasarım, yazılı kararlar |
| Mevcut araçların ihtiyacı karşılaması | Hafif drift izlemeye odaklan; her sürümden önce alternatifleri gözden geçir |
| Benzer projelerle isim karışıklığı | v0.1.0'dan önce ismi kontrol et |
