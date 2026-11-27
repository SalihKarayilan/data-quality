# Proje Bağlamı: Yapay Zekâ Destekli Veri Kalitesi ve Kök Neden Analizi

Hacettepe Üniversitesi Veri ve Bilgi Mühendisliği Yüksek Lisans Dönem Projesi.

**Amaç:** 6 şemalı kurumsal bir veri ambarı (`raw -> staging -> ods -> dwh -> dm -> quality`) üzerinde uçtan uca ETL, karantina yönetimi, katmanlar arası mutabakat ve veri kalitesi gözlemlenebilirliği sağlamak; veri hatalarını (NULL artışı, mükerrer kayıt, kaynak gecikmesi/hacim düşüşü, yetim FK kayıtları, iş kuralı ihlalleri, şema kayması ve mutabakat farkları) **Isolation Forest**, **Gaussian Naive Bayes**, deterministik kural kontrolleri ve **Gemini API** destekli açıklamalarla tespit edip kök neden analizi (RCA) yapmak.

## Teknoloji Yığını (Stack)

* **Altyapı:** Docker, Docker Compose (`postgres:16` + `redis:7.2-bookworm` Airflow altyapısı; `postgres:15` proje veri ambarı)
* **Orkestrasyon:** Apache Airflow 3.3.2 (`CeleryExecutor`, Web/API Server portu: `8080`, opsiyonel Flower portu: `5555`)
* **Veritabanı:** PostgreSQL 15 (`project-postgres` servisi; host portu: `5433`, container içi adres: `data-quality-project-postgres-1:5432`, veritabanı: `enterprise_dwh`, kullanıcı: `datauser`)
* **Dil & Kütüphaneler:** Python 3.11+, Pandas, NumPy, Scikit-learn (`IsolationForest`, `GaussianNB`), SQLAlchemy, psycopg2, python-dotenv, `google-genai`, Streamlit, Plotly, Pytest, Tabulate
* **LLM Entegrasyonu:** Google Gemini API (`google-genai` SDK). Model adı ve anahtar `.env` üzerinden (`GEMINI_MODEL`, varsayılan `gemini-flash-latest`; `GEMINI_API_KEY`) okunur. API erişilemediğinde (timeout/503) veya Pytest koşularında Türkçe kural tabanlı `FALLBACK_TEMPLATES` devreye girer.

## Mimari ve Katmanlar (6 Şemalı Kurumsal DWH)

Aktif kurumsal mimari `src/setup_enterprise_dwh.py` ile kurulur (`sql/init_schema.sql` yalnızca ilk başlangıç şemalarını içerir):

| Şema | Rol | Başlıca Tablolar |
| ----- | ----- | ----- |
| `raw` | Ham kaynak verileri | `customers`, `products`, `orders`, `payments` |
| `staging` | İş kurallarından geçen ara katman | `stg_orders`, `stg_payments` (NULL PK ve negatif tutarlar filtrelenir) |
| `ods` | Tekilleştirilmiş operasyonel katman | `customers`, `products`, `orders`, `payments` (`DISTINCT ON`) |
| `dwh` | Yıldız Şema (Star Schema) | `dim_customers`, `dim_products`, `fact_sales` (`is_valid_customer`), `sales_daily` |
| `dm` | Data Mart ve mutabakat özetleri | `customer_kpi_mart`, `layer_reconciliation_mart` (`MATCHED` / `QUARANTINED_DIFF` / `MISMATCH`) |
| `quality` | Gözlemlenebilirlik, RCA ve test kayıtları | `data_quality_metrics`, `injected_incidents`, `quarantine_records`, `rca_reports`, `test_execution_logs` |

### Airflow ETL Akışı (`dags/main_etl_pipeline.py`)

Ana DAG (`main_etl_pipeline`) 5 sıralı görevden oluşur:

1. `staging_and_quarantine`: `raw.orders` içindeki NULL birincil anahtar veya negatif tutarlı kayıtları `quality.quarantine_records` tablosuna yönlendirir; temiz kayıtları `staging.stg_orders` ve `staging.stg_payments` tablolarına aktarır.
2. `ods_and_dwh_transform`: `ods.*` tablolarında tekilleştirme yapar; `dwh.dim_customers`, `dwh.fact_sales` (yetim müşteri kontrolü dahil) ve `dwh.sales_daily` tablolarını günceller.
3. `dm_and_reconciliation`: `dm.customer_kpi_mart` ve katmanlar arası satır/tutar karşılaştırmasını yapan `dm.layer_reconciliation_mart` tablolarını doldurur.
4. `collect_quality_metrics`: 11 hedef (tablo/sütun kombinasyonu) için `row_count`, `null_ratio`, `duplicate_ratio`, `freshness_delay_minutes`, `orphan_ratio`, `rule_violation_ratio` ve MD5 `schema_hash` metriklerini `quality.data_quality_metrics` tablosuna kaydeder.
5. `root_cause_analysis`: `src/root_cause_analysis.py` içindeki `run_rca()` fonksiyonunu çağırarak hibrit ML + kural + Gemini RCA sürecini çalıştırır.

### Hibrit Anomali Tespiti ve RCA Motoru (`src/root_cause_analysis.py`)

* **Anomali Tespiti:** Her tablo/sütun için 30 günlük sentetik baseline + geçmiş metrikler üzerinde 6 özellikli `IsolationForest` (`n_estimators=100`, `contamination=0.02`, eşik `< -0.15`) ile birlikte deterministik eşik, kural ihlali (`orphan_ratio`, `rule_violation_ratio`) ve `schema_hash` (DDL drift) kontrolleri çalışır.
* **Kök Neden Sınıflandırması:** 6 özellikli (`NB_FEATURES`) sentetik arıza imzalarıyla eğitilen `GaussianNB` modeli ve deterministik öncelik kuralları şu sınıfları üretir:
  * `UPSTREAM_API_FAILURE` (NULL oranı sıçraması)
  * `PIPELINE_RETRY_ERROR` (Idempotency ihlali / mükerrer kayıt artışı)
  * `SOURCE_INGESTION_DELAY` (Kaynak sistem gecikmesi ve hacim düşüşü)
  * `REFERENTIAL_INTEGRITY_ERROR` (Yıldız şemada boyut karşılığı olmayan yetim kayıtlar)
  * `BUSINESS_RULE_VIOLATION` (Negatif tutar / NULL PK kaynaklı karantina)
  * `SCHEMA_DRIFT` (Beklenmeyen DDL değişikliği / `schema_hash` sapması)
  * `RECONCILIATION_MISMATCH` (Katmanlar arası satır veya tutar mutabakat sapması)
* **Çıktı:** Sonuçlar `quality.rca_reports` tablosuna kaydedilir ve `quality.injected_incidents` (Ground Truth) ile eşleştirilir.

## Dizin Yapısı

* `dags/`: Airflow pipeline tanımları (`main_etl_pipeline.py`, test amaçlı `first_pipeline.py`) — Docker içine `/opt/airflow/dags` olarak bağlıdır.
* `sql/`: Başlangıç veritabanı şema ve DDL betiği (`init_schema.sql`).
* `src/`: Uygulama, veri üretimi, ML ve görselleştirme betikleri — Docker içine `/opt/airflow/src` olarak bağlıdır:
  * `generate_data.py`: 90 günlük sentetik müşteri, ürün ve sipariş CSV verisi üretir (`RANDOM_SEED=42`).
  * `setup_enterprise_dwh.py`: 6 şemalı kurumsal DWH yapısını, `raw.payments` tablosunu, karantina ve metrik sütunlarını kurar ve ilk uçtan uca yüklemeyi çalıştırır.
  * `inject_anomalies.py`: Manuel hata enjeksiyonu (`NULL_SPIKE`, `DUPLICATE_ROWS`) yapar ve `quality.injected_incidents` tablosuna yazar.
  * `detect_anomalies.py`: 4 temel metrik üzerinden bağımsız Isolation Forest anomali tespiti çalıştırır.
  * `root_cause_analysis.py`: 6 boyutlu Isolation Forest + Gaussian Naive Bayes + deterministik kural + Gemini API RCA motoru.
  * `dashboard.py`: 4 sekmeli (RCA, Kalite Metrikleri & 6 Şema, Mutabakat & Karantina, Kaos Testleri BEFORE/AFTER) Streamlit + Plotly gözlemlenebilirlik paneli.
* `tests/`: Pytest test paketi:
  * `conftest.py`: `ScenarioHarness`, temiz baseline sıfırlama, ETL/metrik koşumu, `quality.test_execution_logs` kaydı ve oturum sonunda otomatik `reports/test_scenarios_report.md` üretimi.
  * `unit/test_ml_and_rules.py`: Isolation Forest false-positive, GaussianNB 6 sınıf ayrımı ve Gemini API 503 fallback birim testleri.
  * `scenarios/test_tc01_recovery.py` – `test_tc08_cascading_multi_fault.py`: 8 uçtan uca kaos senaryosu (`TC-01` – `TC-08`).
* `reports/`: Pytest oturumu sonunda otomatik üretilen BEFORE/AFTER kaos test raporu (`test_scenarios_report.md`).
* `data/generated/`: Sentetik CSV çıktıları (`customers.csv`, `products.csv`, `orders.csv`) — Docker içine `/opt/airflow/data` olarak bağlıdır.
* `config/`: Airflow yapılandırma dosyaları (`airflow.cfg`).

## Geliştirme Kuralları (Kesinlikle Uyulacak)

1. **Veri Gizliliği:** Asla gerçek şirket verisi kullanma. Testler için sadece `src/generate_data.py` (ve kurulumdaki sentetik ödeme üretimi) ile sentetik veri üretilecek.
2. **SQL ve Tablo Bütünlüğü:** Veritabanı performans iyileştirmesi veya hata ayıklama yaparken mevcut SQL sorgularının ana yapısını ve tablo tanımlarını (DDL) kesinlikle değiştirme.
3. **Airflow Uyarıları:** Otomatik e-posta veya hata bildirimleri için ekstra custom (özel) alert scriptleri yazma; sadece Airflow'un kendi yerleşik (built-in) alert mekanizmasını kullan.
4. **Kod Standartları:** Python betiklerinde PEP-8 standartlarına uy.
5. **Ortam ve API Güvenliği:** `GEMINI_API_KEY`, `GEMINI_MODEL`, `DB_URI` ve `AIRFLOW_UID` değerlerini `.env` üzerinden yönet; anahtarları kaynak koda gömme. Pytest koşularında canlı API yerine fallback davranışını koru.

## Sık Kullanılan Komutlar

* **Sanal Ortam Aktif Etme:** `.\.venv\Scripts\Activate.ps1`
* **Sistemi Başlat / Durdur:** `docker compose up -d` / `docker compose down`
* **Sentetik Veri Üretimi:** `python .\src\generate_data.py`
* **6 Şemalı Kurumsal DWH Kurulumu:** `python .\src\setup_enterprise_dwh.py`
* **Manuel Anomali Enjeksiyonu:** `python .\src\inject_anomalies.py`
* **Anomali Tespiti / Kök Neden Analizi (RCA):** `python .\src\detect_anomalies.py` / `python .\src\root_cause_analysis.py`
* **Gözlemlenebilirlik Panelini Başlatma:** `streamlit run .\src\dashboard.py`
* **Tüm Testleri Çalıştırma (Birim + Kaos Senaryoları ve Rapor Üretimi):** `pytest -v`
* **Sadece Birim veya Senaryo Testleri:** `pytest .\tests\unit -v` / `pytest .\tests\scenarios -v`
