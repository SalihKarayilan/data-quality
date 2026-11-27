# Yapay Zekâ Destekli Veri Kalitesi ve Kök Neden Analizi (DQ & RCA)

Hacettepe Üniversitesi Veri ve Bilgi Mühendisliği Yüksek Lisans Dönem Projesi kapsamında geliştirilmiş, **6 şemalı kurumsal veri ambarı** üzerinde uçtan uca veri kalitesi gözlemlenebilirliği, anomali tespiti ve hibrit kök neden analizi (RCA) sunan veri mühendisliği platformudur.

## Öne Çıkan Özellikler

* **6 Şemalı Kurumsal Veri Ambarı:** `raw -> staging -> ods -> dwh -> dm -> quality` akışı, Yıldız Şema (`dim_customers`, `dim_products`, `fact_sales`, `sales_daily`) ve Data Mart katmanı.
* **Karantina ve Katmanlar Arası Mutabakat:** İş kuralı ihlali (NULL birincil anahtar veya negatif tutar) içeren kayıtların `quality.quarantine_records` tablosuna yönlendirilmesi ve `dm.layer_reconciliation_mart` ile satır/tutar mutabakatı (`MATCHED`, `QUARANTINED_DIFF`, `MISMATCH`).
* **Airflow Orkestrasyonu:** Apache Airflow 3.3.2 (`CeleryExecutor`) üzerinde 5 aşamalı `main_etl_pipeline` DAG'i.
* **Hibrit ML + Kural Tabanlı RCA Motoru:**
  * 6 boyutlu `IsolationForest` + deterministik eşik/DDL (`schema_hash`) kontrolleri ile anomali tespiti.
  * `GaussianNB` sınıflandırıcısı + deterministik kural önceliği ile 7 kök neden sınıfı ayrımı (`UPSTREAM_API_FAILURE`, `PIPELINE_RETRY_ERROR`, `SOURCE_INGESTION_DELAY`, `REFERENTIAL_INTEGRITY_ERROR`, `BUSINESS_RULE_VIOLATION`, `SCHEMA_DRIFT`, `RECONCILIATION_MISMATCH`).
  * **Gemini API** (`google-genai`) ile Türkçe teknik kök neden açıklaması ve çözüm önerisi (API erişilemediğinde veya test sırasında otomatik kural tabanlı fallback).
* **Canlı Gözlemlenebilirlik Paneli:** Streamlit + Plotly tabanlı 4 sekmeli arayüz (RCA, Kalite Metrikleri & 6 Şema, Mutabakat & Karantina, Kaos Testleri BEFORE/AFTER).
* **Otomatik Kaos Testi Paketi:** 8 gerçek hayat senaryosunu (`TC-01` – `TC-08`) çalıştıran, `quality.test_execution_logs` tablosuna yazan ve `reports/test_scenarios_report.md` raporunu otomatik üreten Pytest altyapısı.

## Teknoloji Yığını

| Bileşen | Teknoloji |
| ----- | ----- |
| Altyapı | Docker, Docker Compose (`postgres:16`, `redis:7.2-bookworm`) |
| Orkestrasyon | Apache Airflow 3.3.2 (`CeleryExecutor`, port `8080`) |
| Veri Ambarı | PostgreSQL 15 (`project-postgres`, host portu `5433`, db: `enterprise_dwh`) |
| Veri & ML | Python 3.11+, Pandas, NumPy, Scikit-learn, SQLAlchemy, psycopg2 |
| LLM / XAI | Google Gemini API (`google-genai`, varsayılan: `gemini-flash-latest`) |
| Görselleştirme | Streamlit, Plotly |
| Test & Raporlama | Pytest, Tabulate |

## Mimari ve Katmanlar

| Şema | Amaç | Tablolar |
| ----- | ----- | ----- |
| `raw` | Ham kaynak verileri | `customers`, `products`, `orders`, `payments` |
| `staging` | Temizlenmiş ara katman | `stg_orders`, `stg_payments` |
| `ods` | Tekilleştirilmiş operasyonel katman | `customers`, `products`, `orders`, `payments` |
| `dwh` | Yıldız Şema (Star Schema) | `dim_customers`, `dim_products`, `fact_sales`, `sales_daily` |
| `dm` | Yönetici ve mutabakat martları | `customer_kpi_mart`, `layer_reconciliation_mart` |
| `quality` | Metrik, karantina, RCA ve test kayıtları | `data_quality_metrics`, `injected_incidents`, `quarantine_records`, `rca_reports`, `test_execution_logs` |

### Airflow Pipeline Akışı (`main_etl_pipeline`)

```text
staging_and_quarantine >> ods_and_dwh_transform >> dm_and_reconciliation >> collect_quality_metrics >> root_cause_analysis
```

## Proje Dizin Yapısı

```text
.
├── config/                 # Airflow yapılandırması (airflow.cfg)
├── dags/                   # Airflow DAG tanımları (main_etl_pipeline.py, first_pipeline.py)
├── data/generated/         # Sentetik CSV çıktıları (customers.csv, products.csv, orders.csv)
├── reports/                # Pytest sonrası üretilen BEFORE/AFTER kaos test raporu
├── sql/                    # Başlangıç DDL betiği (init_schema.sql)
├── src/
│   ├── generate_data.py        # 90 günlük sentetik müşteri, ürün ve sipariş üretimi
│   ├── setup_enterprise_dwh.py # 6 şemalı kurumsal DWH kurulumu ve ilk yükleme
│   ├── inject_anomalies.py     # Manuel hata enjeksiyonu (NULL spike, duplicate)
│   ├── detect_anomalies.py     # Bağımsız Isolation Forest anomali tespiti
│   ├── root_cause_analysis.py  # Hibrit ML + kural + Gemini API RCA motoru
│   └── dashboard.py            # 4 sekmeli Streamlit + Plotly gözlemlenebilirlik paneli
├── tests/
│   ├── conftest.py             # ScenarioHarness, baseline sıfırlama ve Markdown rapor üretici
│   ├── unit/                   # ML ve Gemini fallback birim testleri
│   └── scenarios/              # TC-01 – TC-08 gerçek hayat kaos senaryoları
├── docker-compose.yaml
├── .env.example
└── GEMINI.md
```

## Kurulum ve Çalıştırma

### 1. Ortam Değişkenlerini Hazırlama

`.env.example` dosyasını kopyalayarak `.env` oluşturun ve kendi `GEMINI_API_KEY` değerinizi girin:

```powershell
Copy-Item .env.example .env
```

### 2. Docker Servislerini Başlatma

```powershell
docker compose up -d
```

* **Airflow UI:** `http://localhost:8080` (varsayılan kullanıcı/şifre: `airflow` / `airflow`)
* **Proje PostgreSQL:** `localhost:5433` (`enterprise_dwh`, kullanıcı: `datauser`)

### 3. Sanal Ortam ve İlk Veri Kurulumu

```powershell
.\.venv\Scripts\Activate.ps1
python .\src\generate_data.py
python .\src\setup_enterprise_dwh.py
```

> Not: `sql/init_schema.sql` başlangıç tablolarını (`raw.*`, `ods.orders`, `dwh.sales_daily`, `quality.data_quality_metrics`, `quality.injected_incidents`) oluşturur; kurumsal 6 şemalı yapı `setup_enterprise_dwh.py` ile tamamlanır.

### 4. Pipeline, RCA ve Gözlemlenebilirlik Paneli

* Airflow UI üzerinden `main_etl_pipeline` DAG'ini tetikleyebilir veya CLI üzerinden tek tek çalıştırabilirsiniz:

```powershell
python .\src\inject_anomalies.py
python .\src\root_cause_analysis.py
streamlit run .\src\dashboard.py
```

## Test ve Kaos Senaryoları

Test paketi hem ML/kural birim testlerini hem de 8 uçtan uca kaos senaryosunu çalıştırır:

| Senaryo | Test Edilen Durum | Beklenen Kök Neden |
| ----- | ----- | ----- |
| `TC-01` | Sağlıklı baseline ve iyileştirme (False Positive kontrolü) | `HEALTHY` |
| `TC-02` | Üst kaynak API eksik veri sıçraması (%8 NULL) | `UPSTREAM_API_FAILURE` |
| `TC-03` | Hatalı ETL retry ve idempotency ihlali (%85 duplicate) | `PIPELINE_RETRY_ERROR` |
| `TC-04` | Kaynak sistem gecikmesi (75 dk) ve hacim düşüşü (%35) | `SOURCE_INGESTION_DELAY` |
| `TC-05` | Yıldız şemada yetim müşteri kayıtları (6.000 orphan FK) | `REFERENTIAL_INTEGRITY_ERROR` |
| `TC-06` | Negatif tutar ve NULL PK karantina yönlendirmesi (5.000 kayıt) | `BUSINESS_RULE_VIOLATION` |
| `TC-07` | Üst sistem habersiz DDL değişikliği (`schema_hash` sapması) | `SCHEMA_DRIFT` |
| `TC-08` | Bileşik kriz (duplicate + karantina + orphan eşzamanlı) | Çoklu kök neden ayrımı |

```powershell
# Tüm testler (oturum sonunda reports/test_scenarios_report.md otomatik güncellenir)
pytest -v

# Yalnızca birim testler veya senaryo testleri
pytest .\tests\unit -v
pytest .\tests\scenarios -v
```

## Güvenlik ve Gizlilik Notu

* Projede yalnızca `src/generate_data.py` ve `src/setup_enterprise_dwh.py` ile üretilen sentetik veriler kullanılır; gerçek şirket verisi yer almaz.
* `.env` dosyası `.gitignore` kapsamındadır; API anahtarları hiçbir zaman kaynak koduna gömülmez.
