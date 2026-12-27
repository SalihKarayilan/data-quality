# 🛡️ 6 Katmanlı Kurumsal Veri Ambarı — Yapay Zekâ Destekli Veri Kalitesi (DQ) ve Kök Neden Analizi (RCA)

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-6%20Schemas-4169E1?logo=postgresql&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-Orchestration-017CEE?logo=apacheairflow&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Observability%20UI-FF4B4B?logo=streamlit&logoColor=white)
![scikit-learn](https://img.shields.io/badge/ML-Isolation%20Forest%20%2B%20Naive%20Bayes-F7931E?logo=scikitlearn&logoColor=white)
![Gemini API](https://img.shields.io/badge/LLM-Gemini%20RCA-8E75B2?logo=googlegemini&logoColor=white)
![Tests](https://img.shields.io/badge/Pytest-17%2F17%20Passed-15803d)

Kurumsal ölçekli **6 katmanlı bir PostgreSQL veri ambarı (`raw → staging → ods → dwh → dm → quality`)** üzerinde uçtan uca çalışan; **otomatik karantina (quarantine)**, **katmanlar arası mutabakat (reconciliation)**, **hibrit makine öğrenmesi ile anomali tespiti ve kök neden sınıflandırması (Isolation Forest + Naive Bayes)**, **LLM destekli teknik aksiyon üretimi (Gemini API)** ve **kaos mühendisliği doğrulaması (Chaos Testing)** sunan veri gözlemlenebilirliği (Data Observability) platformudur.

---

## 📌 Öne Çıkan Özellikler

- **6 Katmanlı Kurumsal DWH Mimarisi:** Ham verinin alınmasından yıldız şema (`dim`/`fact`) ve mutabakat katmanına kadar ayrıştırılmış 6 PostgreSQL şeması.
- **Kural Tabanlı Karantina & Mutabakat:** İş kuralı ihlali veya eksik birincil anahtar (NULL PK) barındıran kayıtları `quality.quarantine_records` tablosuna izole eder; `dm.layer_reconciliation_mart` üzerinde `MATCHED`, `QUARANTINED_DIFF` ve `MISMATCH` durumlarını takip eder.
- **Hibrit ML + LLM RCA Motoru:** Denetimsiz anomali tespiti (**Isolation Forest**), çok sınıflı olasılıksal kök neden sınıflandırması (**Naive Bayes**) ve üretken yapay zekâ destekli Türkçe teknik açıklama & aksiyon önerisi (**Gemini API**).
- **Apache Airflow Orkestrasyonu:** 5 ardışık görevden oluşan (`main_etl_pipeline`) deterministik ve tekrarlanabilir ETL + DQ + RCA iş akışı.
- **Kaos Testi & Regresyon Paketi:** 8 farklı gerçek dünya arıza senaryosu (`TC-01`–`TC-08`) ve DAG bütünlük doğrulamaları dâhil toplam **17/17 geçen `pytest`** testi.
- **Etkileşimli Streamlit Paneli:** Canlı arıza enjeksiyonu, tek tıkla baseline kurtarma (recovery), geçmiş RCA koşu incelemesi ve `BEFORE / AFTER` test karşılaştırma ekranı.

---

## 🏗️ Sistem Mimarisi ve 6 Katmanlı DWH Tasarımı

```mermaid
flowchart LR
    A[("1. raw\nHam Kaynak Verisi")] --> B[("2. staging\nDoğrulama & Temizleme")]
    B -- Geçerli Kayıtlar --> C[("3. ods\nOperasyonel Veri Deposu")]
    B -- Hatalı / NULL PK --> Q[("6. quality\nQuarantine & DQ Metrikleri")]
    C --> D[("4. dwh\nYıldız Şema (dim / fact)")]
    D --> E[("5. dm\nReconciliation & Marts")]
    A & C & D & E --> Q
    Q --> ML["Hibrit RCA Motoru\nIsolation Forest + Naive Bayes + Gemini"]
    ML --> UI["Streamlit Observability Paneli"]
```

| Katman (Şema) | Rolü ve Sorumluluğu | Temel Tablolar / Çıktılar |
| :--- | :--- | :--- |
| **`raw`** | Üst kaynak sistemlerden gelen ham verinin dönüştürülmeden tutulduğu giriş katmanı | `raw.orders`, `raw.payments`, `raw.customers` |
| **`staging`** | Veri tipi, birincil anahtar (`PK`), tutar ve iş kuralı doğrulamalarının yapıldığı geçici alan | Geçici dönüştürme ve karantina yönlendirme katmanı |
| **`ods`** | Tekilleştirilmiş, temizlenmiş güncel operasyonel veri katmanı | `ods.orders`, `ods.payments` |
| **`dwh`** | Analitik raporlama için yıldız şema (Star Schema) boyut ve olgu tabloları | `dwh.dim_customers`, `dwh.fact_sales` |
| **`dm`** | Katmanlar arası satır sayısı ve tutar mutabakatı ile iş zekâsı özet katmanı | `dm.layer_reconciliation_mart` |
| **`quality`** | Gözlemlenebilirlik, metrik geçmişi, karantina, RCA raporları ve test logları | `data_quality_metrics`, `quarantine_records`, `rca_reports`, `test_execution_logs` |

---

## 🧠 Hibrit Anomali Tespiti ve Kök Neden Analizi (RCA)

Her ETL koşusunun ardından tüm izlenen katmanlardan **satır hacmi**, **NULL oranı**, **tekrar (duplicate) oranı**, **gecikme (freshness delay)**, **yetim kayıt (orphan FK) oranı**, **iş kuralı ihlali oranı** ve **şema özeti (`schema_hash`)** toplanır.

1. **Anomali Tespiti (Isolation Forest):** Çok boyutlu kalite metrik vektörlerini baseline dağılımına göre puanlayarak olağandışı sapmaları izole eder.
2. **Kök Neden Sınıflandırması (Naive Bayes):** Tespit edilen anomalileri olasılıksal güven skoruyla 6 kurumsal arıza sınıfından birine atar:
   - `UPSTREAM_API_FAILURE` — Üst kaynak API kaynaklı ani NULL sıçramaları
   - `PIPELINE_RETRY_ERROR` — Hatalı ETL yeniden denemesi / idempotency ihlali (duplicate sıçraması)
   - `SOURCE_INGESTION_DELAY` — Kaynak sistem gecikmesi ve veri hacmi düşüşü
   - `REFERENTIAL_INTEGRITY_ERROR` — Yıldız şema referans bütünlüğü bozulması (orphan FK)
   - `BUSINESS_RULE_VIOLATION` — Negatif tutar, geçersiz statü veya NULL PK kaynaklı iş kuralı ihlalleri
   - `SCHEMA_DRIFT` — Üst sistemde habersiz DDL değişikliği (`schema_hash` sapması)
3. **Otomatik Açıklama ve Aksiyon Üretimi (Gemini API):** Sınıflandırılan anomaliye ait metrik özetini kullanarak veri mühendisliği ekibi için doğrudan uygulanabilir Türkçe kök neden açıklaması ve çözüm adımları üretir.

---

## ⚙️ Apache Airflow Orkestrasyonu (`main_etl_pipeline`)

Tüm uçtan uca veri hattı, `dags/main_etl_pipeline.py` dosyasındaki 5 sıralı `PythonOperator` göreviyle orkestre edilir:

| Sıra | Görev (`Task ID`) | Sorumluluk | Örnek Koşu Süresi |
| :---: | :--- | :--- | :---: |
| 1 | `staging_and_quarantine` | Ham veriyi doğrular, hatalı kayıtları `quality.quarantine_records` tablosuna ayırır | `18.92 sn` |
| 2 | `ods_and_dwh_transform` | Temiz kayıtları `ods` ve yıldız şema (`dwh`) katmanlarına aktarır | `4.13 sn` |
| 3 | `dm_and_reconciliation` | Katmanlar arası satır ve tutar mutabakatını (`dm.layer_reconciliation_mart`) hesaplar | `0.37 sn` |
| 4 | `collect_quality_metrics` | Tüm izlenen tablolar için veri kalitesi metriklerini ve `schema_hash` değerlerini kaydeder | `0.84 sn` |
| 5 | `root_cause_analysis` | Isolation Forest + Naive Bayes + Gemini RCA hattını çalıştırıp raporları kaydeder | `33.15 sn` |

*Toplam uçtan uca DAG yürütme süresi: **~68 sn (`00:01:08`)**.*

![Airflow DAG Akışı ve Görev Süreleri](reports/figures/airflow_dag.png)

---

## 📊 Akademik Model Değerlendirme Sonuçları

`src/evaluate_models.py` betiği ile hibrit mimari, klasik kural tabanlı yaklaşımlara karşı doğruluk, F1 skoru ve gecikme (latency) eksenlerinde kıyaslanmıştır:

| Değerlendirme Metriği | Sonuç |
| :--- | :---: |
| **İkili Anomali Tespiti (Binary F1 Score)** | **`0.9863`** |
| **Çok Sınıflı Kök Neden Sınıflandırması (Macro F1 Score)** | **`0.9771`** |
| **Canlı Gemini API Açıklama Gecikmesi (Ortalama Latency)** | **`3.06 sn`** |
| **Otomatik Test Paketi Başarı Oranı (`pytest -v`)** | **`17 / 17` (`%100`)** |

<p align="center">
  <img src="reports/figures/baseline_vs_hybrid.png" alt="Baseline ve Hibrit Model Karşılaştırması" width="49%" />
  <img src="reports/figures/confusion_matrix.png" alt="Kök Neden Karışıklık Matrisi" width="49%" />
</p>

<p align="center">
  <img src="reports/figures/latency_benchmark.png" alt="Gecikme (Latency) Kıyaslaması" width="75%" />
</p>

---

## 🧪 Chaos Testing & Regresyon Senaryoları (`TC-01` – `TC-08`)

Sistem dayanıklılığı, `76.731` temiz sentetik sipariş/ödeme kaydı üzerinden yürütülen 8 uçtan uca kaos senaryosu ve DAG bütünlük testleriyle doğrulanmıştır:

| Senaryo | Test Adı | Enjekte Edilen Arıza | Beklenen / Doğrulanan Sonuç | Durum |
| :---: | :--- | :--- | :--- | :---: |
| **`TC-01`** | Sağlıklı Baseline & Recovery | Müdahale yok (`76.731` temiz kayıt) | `0` anomali, `MATCHED`, `0` karantina | ✅ PASSED |
| **`TC-02`** | NULL Spike | `raw.orders` kayıtlarının `%8`'inde `customer_id` ve `amount` NULL | `UPSTREAM_API_FAILURE` tespiti | ✅ PASSED |
| **`TC-03`** | Duplicate Spike (Retry İhlali) | `raw.orders` ve `raw.payments` tablolarına `%85` mükerrer kayıt | `PIPELINE_RETRY_ERROR` tespiti | ✅ PASSED |
| **`TC-04`** | Kaynak Gecikmesi & Hacim Düşüşü | `raw.orders` hacmi `%35` silindi, `loaded_at` 75 dk geriye çekildi | `SOURCE_INGESTION_DELAY` tespiti | ✅ PASSED |
| **`TC-05`** | Yetim Kayıt (Orphan FK) | `dim_customers` karşılığı olmayan `6.000` yetim sipariş | `REFERENTIAL_INTEGRITY_ERROR` tespiti | ✅ PASSED |
| **`TC-06`** | İş Kuralı İhlali & Karantina | `4.500` negatif tutar + `500` NULL PK kaydı (`5.000` hatalı satır) | `BUSINESS_RULE_VIOLATION` + `QUARANTINED_DIFF` | ✅ PASSED |
| **`TC-07`** | Şema Kayması (Schema Drift) | `ALTER TABLE raw.orders ADD COLUMN campaign_code VARCHAR(30)` | `schema_hash` değişimi ve `SCHEMA_DRIFT` | ✅ PASSED |
| **`TC-08`** | Bileşik Kriz (Cascading Multi-Fault) | Duplicate + negatif tutar + yetim müşteri eşzamanlı enjeksiyonu | 3 farklı kök nedenin eşzamanlı ayrıştırılması | ✅ PASSED |

---

## 🖥️ Streamlit Gözlemlenebilirlik Paneli

`src/dashboard.py` üzerinden çalışan panel dört ana sekme ve sol menüde canlı demo kontrolleri (`TC-02`–`TC-06` arıza enjeksiyonu, RCA yeniden çalıştırma, baseline'a sıfırlama) sunar:

### 1. Sağlıklı Baseline Durumu (`HEALTHY / MATCHED`)
![Sağlıklı Baseline Görünümü](reports/figures/dashboard_healthy.png)

### 2. Canlı Arıza Tespiti ve Gemini RCA Aksiyon Kartı (`TC-06`)
![Canlı RCA ve Gemini Açıklaması](reports/figures/dashboard_live_rca.png)

### 3. Katmanlar Arası Mutabakat ve Karantina İzolasyonu (`QUARANTINED_DIFF`)
![Reconciliation ve Quarantine Görünümü](reports/figures/dashboard_quarantine_recon.png)

### 4. Chaos Test Senaryoları ve `BEFORE / AFTER` İzleme
![Chaos Test Logları](reports/figures/dashboard_test_logs.png)

---

## 📁 Proje Dizin Yapısı

```text
data-quality/
├── dags/
│   └── main_etl_pipeline.py          # 5 görevli Apache Airflow DAG tanımı
├── data/                             # Sentetik ham veri çıktıları
├── reports/
│   ├── figures/                      # Değerlendirme grafikleri ve arayüz ekran görüntüleri (PNG)
│   ├── final_project_report.md       # Akademik / teknik proje final raporu
│   ├── model_evaluation_report.md    # ML & LLM benchmark özet raporu
│   ├── model_evaluation_results.json # Ham değerlendirme metrikleri
│   └── test_scenarios_report.md      # TC-01 – TC-08 BEFORE/AFTER senaryo raporu
├── sql/                              # 6 katmanlı DDL ve dönüşüm SQL betikleri
├── src/
│   ├── setup_enterprise_dwh.py       # 6 şema ve tablo kurulum betiği
│   ├── generate_data.py              # Faker tabanlı sentetik veri üretimi
│   ├── inject_anomalies.py           # Kaos senaryosu arıza enjeksiyon motoru
│   ├── root_cause_analysis.py        # Isolation Forest + Naive Bayes + Gemini RCA motoru
│   ├── evaluate_models.py            # Model validasyonu ve 300 DPI grafik üretimi
│   ├── demo_operations.py            # Panel içi canlı arıza ve baseline reset işlemleri
│   └── dashboard.py                  # Streamlit gözlemlenebilirlik arayüzü
├── tests/                            # Pytest kaos senaryoları ve DAG bütünlük testleri
├── .env.example                      # Ortam değişkeni şablonu
├── docker-compose.yaml               # PostgreSQL + Airflow konteyner orkestrasyonu
└── pyproject.toml                    # Proje yapılandırması ve bağımlılıklar
```

---

## 🚀 Kurulum ve Çalıştırma

### 1. Gereksinimler
- Docker & Docker Compose
- Python 3.12+
- Google Gemini API anahtarı (canlı LLM açıklamaları için; anahtar verilmezse deterministik yedek açıklama mekanizması devreye girer)

### 2. Ortam Değişkenlerini Hazırlama
`.env.example` dosyasını `.env` olarak kopyalayıp kendi bilgilerinle doldur:

```bash
cp .env.example .env
```

Örnek `.env` yapılandırması:
```env
DB_URI=postgresql+psycopg2://datauser:datapass@localhost:5433/enterprise_dwh
GEMINI_API_KEY=your_gemini_api_key_here
```

### 3. Altyapıyı (PostgreSQL + Airflow) Ayağa Kaldırma
```bash
docker compose up -d
```
- **Airflow UI:** `http://localhost:8080` (`main_etl_pipeline` DAG'ını tetikleyebilirsin)
- **PostgreSQL DWH:** `localhost:5433` (`enterprise_dwh`)

### 4. Python Sanal Ortamını Kurma

**Windows (PowerShell):**
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e .
```

> **Not:** Streamlit 1.38.x ile NumPy 2.x birlikte kullanıldığında ikili uyumluluk için `pandas>=2.2.2,<3` sürüm aralığının korunması önerilir.

### 5. Veri Ambarı Kurulumu, Testler ve Değerlendirme
```powershell
# 6 katmanlı şemaları ve temiz sentetik baseline verisini oluştur
python src/setup_enterprise_dwh.py
python src/generate_data.py

# Tüm kaos senaryolarını ve DAG bütünlük testlerini çalıştır (17/17)
pytest -v

# Akademik model değerlendirmesini ve 300 DPI grafikleri üret
python src/evaluate_models.py
```

### 6. Streamlit Gözlemlenebilirlik Panelini Başlatma
```powershell
streamlit run src/dashboard.py
```
Tarayıcıdan **`http://localhost:8501`** adresine giderek canlı gözlemlenebilirlik panelini ve sol menüdeki demo arıza senaryolarını kullanabilirsin.

---

## 📄 Teknik Raporlar ve Çıktılar

- [`reports/model_evaluation_report.md`](reports/model_evaluation_report.md) — İkili tespit, çok sınıflı RCA ve gecikme kıyaslama raporu
- [`reports/test_scenarios_report.md`](reports/test_scenarios_report.md) — `TC-01`–`TC-08` kaos testleri ve `BEFORE / AFTER` kanıtları
- [`reports/final_project_report.md`](reports/final_project_report.md) — Kapsamlı mimari, metodoloji ve bulgular raporu