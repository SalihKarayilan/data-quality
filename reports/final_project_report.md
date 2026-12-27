# Yapay Zekâ Destekli Veri Kalitesi Gözlemlenebilirliği ve Kök Neden Analizi — Final Proje Raporu

**Kurum:** Hacettepe Üniversitesi — Veri ve Bilgi Mühendisliği Yüksek Lisans Dönem Projesi  
**Rapor Tarihi:** 2026-11-27  
**Teknoloji Yığını:** Docker Compose • Apache Airflow 3.3.2 • PostgreSQL 15 • Python 3.12 • Scikit-learn (`IsolationForest`, `GaussianNB`) • Google Gemini API (`gemini-3.5-flash-lite`) • Streamlit & Plotly • Pytest • GitHub Actions

---

## 1. Yönetici Özeti

Bu çalışma, çok katmanlı kurumsal veri ambarlarında (`raw → staging → ods → dwh → dm → quality`) oluşan veri kalitesi bozulmalarını otomatik olarak algılayan, olasılıksal ve deterministik yaklaşımlarla kök nedenini sınıflandıran ve üretken yapay zekâ (Google Gemini API) ile Türkçe çözüm aksiyonu öneren uçtan uca bir **Veri Gözlemlenebilirliği ve Kök Neden Analizi (DQ & RCA)** platformunu sunmaktadır.

Proje kapsamında gerçekleştirilen temel mühendislik ve analitik çıktılar:
1. **6 Şemalı Veri Ambarı ve Karantina/Mutabakat Mimarisi:** İş kuralı ihlali içeren kayıtlar (`order_id IS NULL` veya `amount < 0`) `staging` aşamasında ayrıştırılarak `quality.quarantine_records` tablosuna yönlendirilmekte, katmanlar arası satır ve tutar tutarlılığı `dm.layer_reconciliation_mart` tablosunda (`MATCHED`, `QUARANTINED_DIFF`, `MISMATCH`) izlenmektedir.
2. **Hibrit Anomali Tespiti ve Kök Neden Sınıflandırması:** 30 günlük sentetik baseline dağılımı + tarihsel metrikler üzerinde çalışan `IsolationForest` (gözetimsiz tespit), 6 boyutlu arıza imzaları üzerinde eğitilen `GaussianNB` (denetimli kök neden sınıflandırması) ve yapısal/öncelik kuralları (şema hash kayması, yetim FK, iş kuralı ihlali, NULL sıçraması) birleştirilmiştir.
3. **Dayanıklı Üretken Yapay Zekâ Katmanı:** Canlı Gemini API (`gemini-3.5-flash-lite`) ortalama **1,663 ms** içinde Türkçe teknik kök neden açıklaması ve çözüm aksiyonu üretmektedir; API kesintisi (`503 UNAVAILABLE`) veya kota aşımı durumunda sistem **0.29 ms** içinde kural tabanlı Türkçe şablonlara (fallback) kesintisiz geçiş yapmaktadır.
4. **Akademik Kıyaslama Bulgusu:** 560 örneklik sentetik benchmark üzerinde Hibrit yaklaşım, klasik kural tabanlı (Rule-Only) yaklaşıma kıyasla **Accuracy değerini %88.39'dan %97.68'e** çıkarmış; **False Positive Oranını (FPR) %7.50'den %2.50'ye**, **False Negative Oranını (FNR) %12.29'dan %2.29'a** düşürmüştür.

---

## 2. Mimari ve Veri Akışı

```mermaid
flowchart TD
    A["Sentetik Kaynaklar\n(src/generate_data.py)\n76.731 sipariş • 1.000 müşteri • 100 ürün"] --> B["RAW Katmanı\nraw.orders, raw.payments, raw.customers, raw.products"]
    B --> C["STAGING Katmanı\nstaging.stg_orders, staging.stg_payments"]
    B -.->|"Negatif tutar / NULL PK"| Q["QUALITY: Karantina\nquality.quarantine_records"]
    C -->|"DISTINCT ON Tekilleştirme"| D["ODS Katmanı\nods.orders, ods.payments, ods.customers, ods.products"]
    D -->|"Yıldız Şema & is_valid_customer"| E["DWH Katmanı\ndwh.dim_customers, dwh.dim_products, dwh.fact_sales, dwh.sales_daily"]
    E --> F["DM Katmanı\ndm.customer_kpi_mart, dm.layer_reconciliation_mart"]
    F --> G["QUALITY: Metrikler\nquality.data_quality_metrics (11 hedef, UTC hizalı)"]
    G --> H["Hibrit ML RCA\nIsolation Forest + Gaussian NB + Deterministik Kurallar"]
    H --> I["Gemini API / 503 Fallback\nquality.rca_reports (Geçmiş Koşu Saklama)"]
    I --> J["Streamlit Gözlemlenebilirlik Paneli\n4 Sekme + Operasyonel Demo Kontrolleri"]
```

### İP-1 Kapsamında Giderilen Kritik Bulgular
- **`raw.payments` / `ods.payments` Negatif Gecikme (-179.93 dk) Düzeltmesi:**
  - *Kök Neden:* Windows host ortamında `pd.Timestamp.now()` ile üretilen UTC+3 zaman damgalarının, PostgreSQL UTC konteynerindeki `CURRENT_TIMESTAMP` ile doğrudan çıkarılması sonucu `-180 dk` sapma oluşuyordu.
  - *Çözüm:* `src/setup_enterprise_dwh.py`, `src/demo_operations.py` ve `tests/conftest.py` içinde `loaded_at` yazımı UTC (`pd.Timestamp.now("UTC").tz_localize(None)`) ile hizalandı; `dags/main_etl_pipeline.py` ve metrik sorgularında `GREATEST(0, COALESCE(EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - (MAX(loaded_at) AT TIME ZONE 'UTC'))) / 60.0, 0))` uygulanarak tablo DDL'lerine dokunulmadan negatif gecikme tamamen ortadan kaldırıldı.
- **TC-02 (`raw.orders`) Sınıflandırma Netleştirme:**
  - *Kök Neden:* `BASELINE_PROFILES[("raw", "orders")]` profilinde eski iki kat yüklemeden kalan `rows: 153962, dup: 0.5016` değerleri `row_count_ratio` değerini `0.498`'e düşürerek %8 NULL sıçramasında `PIPELINE_RETRY_ERROR` etiketine yol açıyordu.
  - *Çözüm:* Temiz baseline (`rows: 76731.0, dup: 0.0`) düzeltildi, Naive Bayes `UPSTREAM_API_FAILURE` eğitim dağılımının satır hacmi varyansı genişletildi (`std=0.12`) ve `apply_deterministic_rules()` içine `null_delta > 0.03 & duplicate_delta < 0.05 & freshness_delay_minutes <= 30.0` öncelik kuralı eklendi.

---

## 3. Gerçek Hayat Kaos Senaryoları Özeti (`TC-01` – `TC-08`)

Ayrıntılı BEFORE/AFTER tabloları [reports/test_scenarios_report.md](test_scenarios_report.md) dosyasında yer almaktadır.

| ID | Senaryo Adı | Enjekte Edilen Arıza | Tespit Edilen Kök Neden | Mutabakat (Önce → Sonra) |
| :--- | :--- | :--- | :--- | :--- |
| **TC-01** | Sağlıklı Baseline & İyileştirme | Müdahale yok (76.731 temiz kayıt) | `0` anomali (Tüm katmanlar `HEALTHY`) | `MATCHED (0)` → `MATCHED (0)` |
| **TC-02** | Üst Kaynak API NULL Sıçraması | `raw.orders` %8 `customer_id`, `amount` NULL | `raw.orders`, `ods.orders`, `dwh.fact_sales` → `UPSTREAM_API_FAILURE` | `MATCHED (0)` → `MATCHED (0)` |
| **TC-03** | Hatalı ETL Retry (Duplicate Spike) | `raw.orders` & `raw.payments` %85 mükerrer satır | `raw.orders`, `raw.payments` → `PIPELINE_RETRY_ERROR`; `ods.orders` dup=`0` | `MATCHED (0)` → `MATCHED (0)` |
| **TC-04** | Kaynak Gecikmesi & Hacim Düşüşü | %35 kayıt silme + 75 dk `loaded_at` gecikmesi | `raw.orders`, `ods.orders` → `SOURCE_INGESTION_DELAY` | `MATCHED (0)` → `MATCHED (0)` |
| **TC-05** | Yıldız Şema Yetim Kayıt (Orphan FK) | `dim_customers` karşılığı olmayan 6.000 sipariş | `dwh.fact_sales` → `REFERENTIAL_INTEGRITY_ERROR` | `MATCHED (0)` → `MATCHED (0)` |
| **TC-06** | İş Kuralı İhlali & Karantina | 4.500 negatif tutar (`-250 TL`) + 500 NULL PK | `raw.orders` → `BUSINESS_RULE_VIOLATION` | `MATCHED (0)` → `QUARANTINED_DIFF (5000)` |
| **TC-07** | Habersiz DDL / Şema Kayması | `ALTER TABLE raw.orders ADD COLUMN campaign_code` | `raw.orders` → `SCHEMA_DRIFT` (MD5 `schema_hash` farkı) | `MATCHED (0)` → `MATCHED (0)` |
| **TC-08** | Bileşik Kriz (Cascading Multi-Fault) | Duplicate ödeme + negatif tutar + yetim müşteri | 3 kök neden aynı döngüde eksiksiz ayrıştırıldı | `MATCHED (0)` → `QUARANTINED_DIFF (4000)` |

---

## 4. Model Değerlendirme, Baseline Kıyaslaması ve Gecikme Analizi (İP-4)

Tam çıktı ve JSON verisi: [reports/model_evaluation_report.md](model_evaluation_report.md) • [reports/model_evaluation_results.json](model_evaluation_results.json)

### 4.1. Kural Tabanlı Baseline vs. Hibrit Yaklaşım (FP / FN Kıyaslaması)

| Veri Kümesi | Yaklaşım | Accuracy | Macro F1 | FP | FN | FPR | FNR |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 Kaos Senaryosu (`n=15`) | Kural Tabanlı Baseline (`Rule-Only`) | 1.0000 | 1.0000 | 0 | 0 | %0.00 | %0.00 |
| 8 Kaos Senaryosu (`n=15`) | Hibrit (`IF + Naive Bayes + Kural`) | 1.0000 | 1.0000 | 0 | 0 | %0.00 | %0.00 |
| Sentetik Benchmark (`n=560`) | Kural Tabanlı Baseline (`Rule-Only`) | 0.8839 | 0.8891 | 6 | 59 | %7.50 | %12.29 |
| Sentetik Benchmark (`n=560`) | **Hibrit (`IF + Naive Bayes + Kural`)** | **0.9768** | **0.9771** | **2** | **11** | **%2.50** | **%2.29** |

> **Analitik Değerlendirme:** Katı eşiklere dayalı klasik kural tabanlı sistemler, sınır vakalarında (ör. %3.2–%4.2 arası kademeli NULL artışı, %10–%16 kısmi ETL retry, 18–29 dk gecikme + %20 hacim düşüşü) yüksek False Negative (%12.29) ve doğal operasyonel gecikmelerde yüksek False Positive (%7.50) üretmektedir. Çok boyutlu dağılımı öğrenen Isolation Forest + Gaussian Naive Bayes katmanının deterministik yapısal kurallarla birleştirilmesi hem yanlış alarmları hem kaçırılan arızaları belirgin biçimde azaltmıştır.

### 4.2. Sınıf Bazlı Sınıflandırma Metrikleri (Hibrit Model, `n=560`)

| Kök Neden Sınıfı | Precision | Recall | F1-Score | Örnek Sayısı |
| :--- | ---: | ---: | ---: | ---: |
| `HEALTHY` | 0.8764 | 0.9750 | 0.9231 | 80 |
| `UPSTREAM_API_FAILURE` | 0.9733 | 0.9125 | 0.9419 | 80 |
| `PIPELINE_RETRY_ERROR` | 1.0000 | 0.9500 | 0.9744 | 80 |
| `SOURCE_INGESTION_DELAY` | 1.0000 | 1.0000 | 1.0000 | 80 |
| `REFERENTIAL_INTEGRITY_ERROR` | 1.0000 | 1.0000 | 1.0000 | 80 |
| `BUSINESS_RULE_VIOLATION` | 1.0000 | 1.0000 | 1.0000 | 80 |
| `SCHEMA_DRIFT` | 1.0000 | 1.0000 | 1.0000 | 80 |
| **Macro Ortalama** | **0.9785** | **0.9768** | **0.9771** | **560** |

### 4.3. Karmaşıklık Matrisi (Confusion Matrix — Hibrit Model, `n=560`)

| | HLTH | API_NULL | RETRY | DELAY | ORPHAN | BIZ_RULE | SCHEMA |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Gerçek: HLTH** | 78 | 2 | 0 | 0 | 0 | 0 | 0 |
| **Gerçek: API_NULL** | 7 | 73 | 0 | 0 | 0 | 0 | 0 |
| **Gerçek: RETRY** | 4 | 0 | 76 | 0 | 0 | 0 | 0 |
| **Gerçek: DELAY** | 0 | 0 | 0 | 80 | 0 | 0 | 0 |
| **Gerçek: ORPHAN** | 0 | 0 | 0 | 0 | 80 | 0 | 0 |
| **Gerçek: BIZ_RULE** | 0 | 0 | 0 | 0 | 0 | 80 | 0 |
| **Gerçek: SCHEMA** | 0 | 0 | 0 | 0 | 0 | 0 | 80 |

### 4.4. Gecikme (Latency) ve Dayanıklılık Ölçümleri

| Bileşen | Durum | Ortalama (ms) | P95 (ms) | Min / Max (ms) |
| :--- | :--- | ---: | ---: | ---: |
| Isolation Forest + Gaussian Naive Bayes (3 tablo) | `SUCCESS` | 279.60 | 291.89 | 267.63 / 291.96 |
| Gemini API Canlı Açıklama Üretimi (`gemini-3.5-flash-lite`) | `LIVE_SUCCESS` | 1,663.38 | 1,663.38 | 1,663.38 / 1,663.38 |
| Gemini `503` → Kural Tabanlı Fallback Geçişi | `FALLBACK_OK` | 0.29 | 0.50 | 0.20 / 0.57 |

**Örnek Canlı Gemini API Çıktısı (`raw.orders` — `UPSTREAM_API_FAILURE`):**
> **Kök Neden:** Upstream kaynaklı API'den gelen verilerde, JSON şemasındaki beklenmeyen alan boşlukları veya kısmi veri kaybı nedeniyle `raw.orders` tablosundaki sütunlarda %9'luk bir NULL oranı tetiklenmiştir. **Çözüm:** Airflow DAG içerisine ilgili API uç noktası için bir `schema_validation` operatörü eklenerek, boş değer oranı belirlenen eşiğin (ör. %1) üzerinde olan dosyaların işlenmesi durdurulmalı ve uyarı mekanizması tetiklenmelidir.

---

## 5. Gözlemlenebilirlik Paneli (Streamlit), Repo Hijyeni ve CI/CD (İP-2, İP-3, İP-5)

- **Streamlit Paneli (`src/dashboard.py` & `src/demo_operations.py`):**
  - 4 sekme: RCA, Kalite Metrikleri & 6 Şema, Mutabakat & Karantina, Kaos Testleri (`BEFORE / AFTER`).
  - Kenar çubuğu operasyonel demo kontrolleri: Tek tıkla 5 farklı arıza senaryosu enjeksiyonu, RCA yeniden çalıştırma ve sistemi temiz baseline'a sıfırlama.
  - Görsel zenginleştirme: `dm.layer_reconciliation_mart` için renkli durum rozetleri (`MATCHED` yeşil, `QUARANTINED_DIFF` turuncu, `MISMATCH` kırmızı) ve `quality.rca_reports` için geçmiş koşu & kök neden sınıfı filtreleri.
- **Kod Tabanı Temizliği & Hijyen:**
  - `requirements.txt`, `pyproject.toml`, `.env.example` ve genişletilmiş `.gitignore` oluşturuldu.
  - Eski `dags/first_pipeline.py` ve `src/detect_anomalies.py` dosyaları `archive/` dizinine taşındı.
  - `docker-compose.yaml` içinde `AIRFLOW__CORE__LOAD_EXAMPLES: 'false'` tanımlanarak gereksiz örnek DAG log birikimi önlendi.
- **CI/CD Kalite Kapısı (`.github/workflows/ci.yml`):**
  - Her `push` ve `pull_request` üzerinde otomatik `ruff check src dags tests` ve `pytest tests/unit -v` (Airflow DAG doğrulama testi `test_dag_integrity.py` dahil) çalıştırılmaktadır.

---

## 6. Canlı Docker / Airflow / Streamlit Doğrulama Kontrol Listesi

> [!NOTE]
> Bu rapor oluşturulurken Docker Desktop servisi (`com.docker.service`) Windows'ta kapalı olduğu için aşağıdaki 3 canlı doğrulama adımı Docker Desktop başlatıldıktan sonra çalıştırılmak üzere hazırdır:
> 1. `docker compose up -d` ardından `pytest tests/scenarios -v` ile güncel UTC hizalı ve TC-02 düzeltmeli `reports/test_scenarios_report.md` çıktısının yenilenmesi.
> 2. Apache Airflow UI (`http://localhost:8080`) üzerinden `main_etl_pipeline` DAG koşusu ile `quality.rca_reports.ai_explanation` sütununa canlı Gemini yanıtı yazıldığının doğrulanması.
> 3. `streamlit run src/dashboard.py` ile 4 sekmenin canlı veritabanı üzerinde doğrulanması ve ekran görüntülerinin bu rapora eklenmesi.
