# DQStream Proje Plani

## 1. Amac ve Kapsam
Bu proje, akisa dayali verilerde kalite kontrollerini gercek zamanli yurutmek icin tasarlanmistir. Sistem, birden fazla veri hattini (pipeline) ayni anda calistirir; her veri hatti farkli bir kaynaktan veri alabilir, birden fazla hedef alani kontrol edebilir ve sonuclari bir cikis noktasina iletebilir.

Kapsam:
- Konfigurasyon tabanli calisma
- Eszamanli coklu pipeline yurutumu
- Hedef alan bazli kalite kurallari
- Veri tipine gore ara donusum (structured, semi-structured, unstructured)
- Durum yonetimi ve surekli analiz
- Guvenli kapanis ve hata izolasyonu

## 2. Is Kurallari
- Tum pipeline tanimlari YAML dosyasindan okunur.
- Her pipeline en az bir hedef alan (`targets`) icermelidir.
- Her hedef alan en az bir kontrol (`checks`) icermelidir.
- Her hedef alan icin mesajdan alan cikarma kurali zorunludur.
- Alan cikarma kurali yalnizca standart bir ifade ile tanimlanir: `json_root` veya `regex`.
- Structured veri icin varsayilan yontem `json_root`, semi-structured ve unstructured veri icin varsayilan yontem `regex` kabul edilir.
- Alan cikarma basarisiz olursa ilgili mesaj kontrol disi birakilir, hata nedeni kayda alinir.
- Kontroller hedef alan bazinda uygulanir; ayni pipeline icinde farkli alanlar farkli kontrol setlerine sahip olabilir.
- Her pipeline birbirinden bagimsiz calisir; bir pipeline hatasi diger pipeline'lari durdurmaz.
- Ham veri bellekte kalici olarak tutulmaz; batch islemi tamamlaninca ham veri atilir.
- Cikarilan alanlar analiz icin sutunlu modele donusturulur.
- Sonuclar cikis katmanina standart bir sonuc yapisiyla aktarilir.
- Sistem kapanis sinyali aldiginda yeni is kabul etmez, aktif isleri kontrollu sekilde sonlandirir.

## 3. Calisma Sekli
1. Global ayarlar yuklenir.
2. Pipeline tanimlari YAML dosyasindan okunur ve dogrulanir.
3. Her pipeline icin ayrik bir calisma gorevi baslatilir.
4. Pipeline dongusu batch bazli veriyi ceker.
5. Gelen veri tipi belirlenir (structured, semi-structured, unstructured).
6. YAML kuralina gore alanlar mesajdan cikarilir (`json_root` veya `regex`).
7. Cikarilan alanlar sutunlu analiz formatina donusturulur.
8. Veri islenir ve hedef alanlara gore kalite kontrolleri paralel calistirilir.
9. Sonuclar birlestirilir, durum guncellenir ve cikis kanalina iletilir.
10. Kapanis sinyalinde tum gorevler kontrollu kapanir.

## 3.1 YAML Alan Cikarma Kurali Standardi
Her hedef alan, mesajdan veri cikarmak icin tek bir standart kuralla tanimlanir.

Kural alanlari:
- `extract.mode`: `json_root` veya `regex`
- `extract.rule`: secilen moda ait kural metni

Ornek:
```yaml
targets:
  - field: amount
    extract:
      mode: json_root
      rule: $.payload.amount
    checks:
      - kind: null_ratio
  - field: customer_segment
    extract:
      mode: regex
      rule: 'segment=([A-Za-z0-9_]+)'
    checks:
      - kind: schema
```

Kurallar:
- `json_root` yalnizca gecerli hiyerarsik veri yapilarinda kullanilir.
- `regex` tek bir hedef deger dondurecek sekilde tanimlanir.
- Ayni hedef alan icin birden fazla extract mode tanimlanamaz.

## 4. Moduller ve Yetenekleri

### 4.1 Ortak Katman
Yetenekler:
- Ortak veri tipleri ve sonuc modelleri
- Hata siniflandirma modeli
- Kaynak, cikis ve kontrol sozlesmeleri
- Moduller arasi uyumluluk icin ortak dil

### 4.2 Veri Alma Katmani
Yetenekler:
- Farkli kaynak turlerinden batch veri cekme
- Baglanti, offset ve teslimat semantiklerini yonetme
- Kaynak bazli commit/ack davranisini standartlastirma

### 4.3 Ara Convert Katmani
Yetenekler:
- Gelen mesaji veri tipine gore siniflandirma (structured, semi-structured, unstructured)
- Hedef alan bazli extract kurallarini yorumlama (`json_root` veya `regex`)
- Mesajdan alan cikarma ve tip normalizasyonu
- Cikarilan alanlari sutunlu analiz formatina donusturme
- Cikarma hatalarini hedef alan bazinda raporlama

### 4.4 Isleme Katmani
Yetenekler:
- Donusmus veriyi islenebilir bicime hazirlama
- Alan bazli ayrim, siralama ve ozetleme
- Bellek kullanimini sinirli tutan batch odakli isleme

### 4.5 Kalite Kontrol Katmani
Yetenekler:
- Hedef alan bazli kontrol yurutumu
- Kontrol sonuclarini standartlastirma
- Paralel kontrol calistirma modeli
- Yeni kontrol turlerinin eklenmesine uygun plug-in desen

### 4.6 Durum Katmani
Yetenekler:
- Gecmis ozetlerin saklanmasi
- Referans dagilimlarin okunmasi/guncellenmesi
- Batch gecislerinde surekli analiz icin gerekli kalici durum

### 4.7 Cikis Katmani
Yetenekler:
- Kontrol sonuclarini dis dunyaya yayinlama
- Cikis hedefi farkliliklarini ortak sozlesme ile soyutlama
- Basarisiz iletimlerde tekrar deneme ve dayanma stratejilerine altyapi

### 4.8 Orkestrasyon Katmani
Yetenekler:
- Pipeline'lari dogrulama ve baslatma
- Pipeline bazli yasam dongusu yonetimi
- Eszamanli calisma, gorev izleme ve guvenli kapanis

## 5. Kisitlar
- Bellek kisitli ortamlarda calisma zorunlulugu
- Ham verinin kalici bellekte biriktirilmemesi
- Yuksek hacimde dusuk gecikme beklentisi
- Pipeline bazli izolasyon ve hata yayiliminin engellenmesi
- Konfigurasyon degisikliklerinin kontrollu devreye alinmasi
- Extract kurallarinin belirsiz veya cok maliyetli olmamasi

## 6. Iyilestirme Alanlari
- Kontrol bazli performans profilleme ve otomatik darboz tespiti
- Hedef alan bazli dinamik onceliklendirme
- Pipeline saglik skoru ve erken uyari mekanizmalari
- Otomatik geri-basincli veri cekme stratejileri
- Kural versiyonlama ve geri alinabilir kontrol setleri
- Sonuc kalite guveni icin kapsayici test senaryolari
- Veri tipi siniflandirma dogrulugunu artiracak iyilestirmeler

## 7. Task Bazli Gelistirme Adimlari

### Faz 1 - Temel Dogrulama ve Konfigurasyon
- [ ] YAML sema dogrulama katmanini tamamla
- [ ] `targets`, `checks` ve `extract` icin zorunlu alan denetimleri ekle
- [ ] `extract.mode` yalnizca `json_root` veya `regex` kabul etsin
- [ ] Hatali konfigurasyonlarda acik ve eyleme donuk hata mesajlari uret
- [ ] Ornek konfigurasyon varyasyonlari olustur

### Faz 2 - Pipeline Motoru
- [ ] Pipeline olusturma/yikma yasam dongusunu netlestir
- [ ] Her pipeline icin bagimsiz gorev calisma modelini sabitle
- [ ] Kapanis sinyali ile kontrollu sonlandirma akisini tamamla
- [ ] Pipeline bazli metrik toplama noktalarini yerlestir

### Faz 3 - Ara Convert Katmani
- [ ] Mesaj veri tipi siniflandirma mekanizmasini tamamla
- [ ] `json_root` tabanli alan cikarmayi uygula
- [ ] `regex` tabanli alan cikarmayi uygula
- [ ] Cikarilan degerler icin tip normalizasyonu kurallarini uygula
- [ ] Cikarilan alanlari sutunlu analiz formatina donustur
- [ ] Cikarma hatalari icin hedef alan bazli telemetri ekle

### Faz 4 - Hedef Alan Bazli Kontrol Yurutumu
- [ ] Her pipeline icin coklu hedef alan yurutumunu tamamla
- [ ] Hedef alan + kontrol eslesmesini calisma zamaninda dogrula
- [ ] Kontrol sonuclarina hedef alan etiketi eklemeyi standartlastir
- [ ] Paralel kontrol sonuclarini birlestirme kurallarini netlestir

### Faz 5 - Durum ve Sureklilik
- [ ] Batch gecislerinde durum okuma/yazma akisini tamamla
- [ ] Referans ozet guncelleme stratejisini net kurallara bagla
- [ ] Durum bozulmasina karsi kurtarma akisi ekle
- [ ] Gecmis uyumluluk testlerini yaz

### Faz 6 - Dayaniklilik ve Isletim
- [ ] Tek pipeline hatasinda tum sistemi ayakta tutma davranisini test et
- [ ] Tekrar deneme, zaman asimi ve devre-koruma politikalarini belirle
- [ ] Yuk testleri ile kapasite sinirlarini olc
- [ ] Isletim runbook ve alarm kurallarini tamamla

## 8. Calisma Akisi (Mermaid)

```mermaid
flowchart TD
    A[Baslangic] --> B[Global ayarlari yukle]
    B --> C[Pipeline YAML dosyasini oku]
    C --> D{Konfigurasyon gecerli mi?}
    D -- Hayir --> E[Hata kaydet ve cikis]
    D -- Evet --> F[Pipeline'lari olustur]
    F --> G[Her pipeline'i bagimsiz gorev olarak baslat]

    G --> H[Kaynaktan batch veri cek]
    H --> I{Batch bos mu?}
    I -- Evet --> H
    I -- Hayir --> J[Mesaj veri tipini belirle]
    J --> K{Extract mode}
    K -- json_root --> L[Hedef alanlari json kok kuralina gore cikar]
    K -- regex --> M[Hedef alanlari regex kuralina gore cikar]
    L --> N[Cikarilan alanlari sutunlu formata donustur]
    M --> N
    N --> O[Veriyi isle ve ozetle]
    O --> P[Hedef alanlari sirayla ele al]

    P --> Q[Hedef alanin kontrollerini paralel calistir]
    Q --> R[Kontrol sonuclarini birlestir]
    R --> S[Durumu guncelle]
    S --> T[Sonuclari cikisa yayinla]
    T --> H

    G --> U{Kapanis sinyali alindi mi?}
    U -- Hayir --> G
    U -- Evet --> V[Yeni is alimni durdur]
    V --> W[Aktif isleri guvenli bitir]
    W --> X[Pipeline gorevlerini kapat]
    X --> Y[Sistem kapanisi]
```

## 9. Basari Kriterleri
- YAML ile tanimlanan coklu pipeline sorunsuz baslar.
- Her pipeline icinde birden fazla hedef alan icin kontroller dogru uygulanir.
- Her hedef alan icin extract kurali dogru calisir ve tekrarlanabilir sonuc uretir.
- Structured, semi-structured ve unstructured mesajlar ayni calisma modelinde islenir.
- Paralel kontrol yurutumu sonuc dogrulugunu bozmaz.
- Kapanis akisi veri kaybi olmadan tamamlanir.
- Tekil hata durumlari sistem geneline yayilmaz.

## 10. Riskler ve Azaltma Stratejileri
- Risk: Yanlis konfigurasyon nedeniyle baslatma hatasi.
  Azaltma: Sema dogrulama + zorunlu alan denetimi + acik hata raporu.
- Risk: Yanlis extract kurali nedeniyle hedef alanin bos gelmesi.
  Azaltma: Mode/rule dogrulamasi + ornek veri ile kural onizlemesi + hata metrikleri.
- Risk: Yuksek hacimde gecikme artisi.
  Azaltma: Batch boyutu optimizasyonu + hedef alan bazli paralellik ayari.
- Risk: Pipeline'lar arasi kaynak rekabeti.
  Azaltma: Izleme, sinirlama ve onceliklendirme politikasi.
- Risk: Durum tutarsizligi.
  Azaltma: Yazma atomikligi, geri kazanma adimlari, butunluk kontrolleri.
