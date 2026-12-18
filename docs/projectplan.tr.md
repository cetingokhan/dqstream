# DQStream Proje Planı

## 1. Vizyon

DQStream, mevcut bir Kafka topic'ine üretici ve tüketicilerde hiçbir değişiklik gerektirmeden bağlanan, belleği verimli kullanan, açık kaynak bir veri kalitesi ve drift izleyicisidir.

Rust ile yazılır. Sınırlı bellek kullanımı varsaydığımız değil, **ölçüp yayınladığımız** bir özelliktir.

Uzun vadeli hedef: farklı kurumlardan katkıcıları olan bir topluluk.

## 2. Kullanıcı ve Problem

Mesajları tek tek geçerli olduğu halde zamanla bozulan (null oranı artan, dağılımı kayan, hacmi düşen) veriyle uğraşan ve bunu fark etmek için bir akış işleme kümesi işletmek istemeyen veri ve platform mühendisleri.

## 3. İlkeler

1. **Güvenilir sonuç.** Aynı girdi, yeniden başlatma sonrasında da aynı sonucu verir.
2. **Sınırlı bellek.** Bellek, pencere boyutuyla ya da mesaj hızıyla büyümez.
3. **10 dakikada ilk sonuç.** Tek binary ya da container, anlaşılır hatalar, üretilen konfigürasyon.
4. **Katkıya açıklık.** Yeni bir kontrol eklemek tek crate'e dokunur ve Kafka bilgisi gerektirmez.
5. **Örnek niteliğinde Rust.** Kod okunmaya değer olmalı: `unsafe` yok, testler dışında `unwrap` yok,
   uyarıları hata sayan `clippy::pedantic`, tipli hatalar, kopyalamak yerine ödünç alma,
   sınırlı kuyruklarla geri basınç ve benchmark ile desteklenen hız iddiaları.

## 4. Kapsam

### v0.1 içinde
- Provider SDK: kaynak, kontrol, çıkış, bildirim ve telemetri, çekirdek değiştirilmeden eklenebilir ([tasarım](design/providers.md)); provider'lar derlemeye dahil edilir, çalışırken yüklenmez ([kural](standards.md#extension-model))
- Kafka provider'ı: kaynak ve sonuç çıkışı, JSON mesajlar
- Standart provider: yerleşik kontroller, dosya kaynağı ve dosya çıkışı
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
- Bildirim ve metrik (Prometheus) provider'ları; bunların bağlantı noktaları v0.1'de hazır olur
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
| Geçici Kafka hatası | Bekleyerek yeniden dene |
| Sonuçlar yayınlanamıyor | Okumayı duraklat, yeniden dene, hiçbir şey commit etme |
| Kalıcı hata (kimlik doğrulama, yetki, yok olan topic) | O pipeline'ı durdur ve logla |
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
17 Aralık 2026'da ölçüldü, bkz. [benchmark'lar](benchmarks.md).

| Hedef | Durum |
|---|---|
| En yüksek bellek kullanımı (RSS) 100 MB'ın altında | Doğrulandı: Linux'ta referans yükte 16 MiB, birikmiş veriyi işlerken 40 MiB |
| Pencere boyutu 100 kat büyüdüğünde bellek sabit kalır | Doğrulandı: 1.000 kayıtlık pencerede 17 MiB, 1.000.000'da 12 MiB |
| Sonuçlar kullanılan donanımla birlikte yayınlanır | Yapıldı |
| Ayarlanabilir bellek bütçesi | Yapılmadı; M2'ye taşındı |
| CI'da bellek regresyon kontrolü | Yapılmadı; M2'ye taşındı |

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
- [ ] Bağlantı tanımları, pipeline başına birden fazla çıkış, bildirim arayüzü
- [ ] HTTP çıkışı ve bildirimi: sonuçları ve alarmları ayrı bir container alabilsin
- [ ] Provider uyumluluk testleri
- [ ] Kullanımdan kaldırılmış `serde_yaml` yerine başka kütüphane
- [x] İstatistikler için property testleri, ayrıştırıcılar için fuzzing
- [x] `StateStore` ve art arda pencere alarmı
- [x] Yeniden başlatma ve yeniden okuma testleri
- [ ] Ayarlanabilir bellek bütçesi ve CI'da bellek regresyon kontrolü

### M3 - Kontroller ve drift
- [ ] Tip/şema, aralık ve küme, hacim ve tazelik kontrolleri
- [ ] Bir kaydın alanları arasındaki kurallar; koşul ve karşılaştırma için yerleşik kontrol
- [x] Tekrar eden kayıt kontrolü (`duplicate_ratio`)
- [ ] Okunamayan kayıt ve metin deseni kontrolleri
- [x] Kurallar için temel: kurala uymayan kayıtlar raporlanır
- [ ] Kurallar için temel: motor referans penceresi üzerinden toplamları tutar
- [ ] Referans penceresinin ortalamasından sapma kontrolü
- [ ] `profile` komutu
- [ ] Baseline formatı ve PSI

### M4 - v0.1.0 sürümü
- [ ] SDK'yı yayınla ve özel derlemeyi belgele
- [ ] Builder imajı: provider listesi girer, onları içeren imaj çıkar
- [ ] Yayınlanmış container imajı ve binary'ler
- [ ] 10 dakikalık başlangıç rehberi
- [x] Yayınlanmış benchmark sonuçları
- [x] Yazılı sürüm çıkarma süreci

### v0.1 sonrası
`regex` ile çıkarma, Avro ve Protobuf, Apache Iggy, webhook bildirimi ve Prometheus provider'ları, diğer kaynaklar, birden fazla kopya; pencere istatistiği, farklı değer sayısı, sıra ve yüzdelik kontrolleri, ifade olarak yazılan kurallar için bir provider.

İleride ekleyeceğimiz kalite kuralları için planda tutulanlar: **kayan pencereler**, **akışlar
arası join** ve **çok düğümlü küme** olarak çalışma. Her biri önce kendi tasarımını gerektirir:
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
