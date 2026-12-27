# Kurumsal Veri Ambarı (6 Şema) — Gerçek Hayat Kaos ve Veri Kalitesi Test Raporu
**Rapor Oluşturma Tarihi:** 2026-12-20 16:53:27
**Mimari:** PostgreSQL (`raw -> staging -> ods -> dwh -> dm -> quality`) • Pytest • Isolation Forest • Gaussian Naive Bayes

---

## TC-01: Sağlıklı Baseline & İyileştirme (Recovery) Testi
- **Senaryo Açıklaması:** Tüm bozulmalar temizlendikten sonra ETL ve ML modellerinin yanlış alarm (False Positive) üretmeden tüm katmanları HEALTHY raporlamasını doğrular.
- **Enjekte Edilen Arıza:** `Müdahale yok (76.731 temiz sipariş ve ödeme kaydı)`
- **Beklenen Sonuç:** Aktif anomali = 0, mutabakat = MATCHED, karantina = 0
- **Gerçekleşen Sonuç:** Aktif anomali yok (Tüm katmanlar HEALTHY)
- **Mutabakat & Karantina (Önce → Sonra):** `MATCHED` (Karantina: `0`) → `MATCHED` (Karantina: `0`)
- **Teknik Kök Neden Açıklaması:** Tüm katmanlar sağlıklı; karantina ve mutabakat sapması yok.

### Test Öncesi Katman Durumu (BEFORE)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause   |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:------------------|
| raw.orders                   | -             |       76731 |         0.01 |                 0 |        0.08 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.08 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| ods.customers                | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | b26f9414 |    0.05 | HEALTHY           |
| ods.orders                   | -             |       76731 |         0.01 |                 0 |        0.08 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.08 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| dwh.fact_sales               | -             |       76731 |         0.01 |                 0 |        0    |              0 |           0 | f689f6f9 |    0.05 | HEALTHY           |
| dwh.sales_daily              | -             |          90 |         0    |                 0 |        0    |              0 |           0 | b405369c |    0.05 | HEALTHY           |
| dm.customer_kpi_mart         | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | 4a502c0e |    0.05 | HEALTHY           |
| dm.layer_reconciliation_mart | -             |           1 |         0    |                 0 |        0    |              0 |           0 | 742d7e31 |    0.05 | HEALTHY           |

### Test Sonrası Katman Durumu (AFTER)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause   |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:------------------|
| raw.orders                   | -             |       76731 |         0.01 |                 0 |        0.14 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.14 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.payments                 | -             |       76731 |         0    |                 0 |        0.06 |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| ods.customers                | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | b26f9414 |    0.05 | HEALTHY           |
| ods.orders                   | -             |       76731 |         0.01 |                 0 |        0.14 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.14 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.payments                 | -             |       76731 |         0    |                 0 |        0.06 |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| dwh.fact_sales               | -             |       76731 |         0.01 |                 0 |        0    |              0 |           0 | f689f6f9 |    0.05 | HEALTHY           |
| dwh.sales_daily              | -             |          90 |         0    |                 0 |        0    |              0 |           0 | b405369c |    0.05 | HEALTHY           |
| dm.customer_kpi_mart         | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | 4a502c0e |    0.05 | HEALTHY           |
| dm.layer_reconciliation_mart | -             |           1 |         0    |                 0 |        0    |              0 |           0 | 742d7e31 |    0.05 | HEALTHY           |

---

## TC-02: Üst Kaynak API Eksik Veri Sıçraması (NULL Spike)
- **Senaryo Açıklaması:** Kaynak sipariş servisinin versiyon geçişinde customer_id ve amount alanlarını %8 oranında NULL dönmesi ve hatanın katmanlara yayılmasını test eder.
- **Enjekte Edilen Arıza:** `raw.orders kayıtlarının %8'inde customer_id ve amount NULL yapıldı`
- **Beklenen Sonuç:** raw.orders, ods.orders ve dwh.fact_sales için UPSTREAM_API_FAILURE
- **Gerçekleşen Sonuç:** dwh.fact_sales(-) -> UPSTREAM_API_FAILURE [Skor:-0.0569]; ods.orders(-) -> UPSTREAM_API_FAILURE [Skor:-0.0631]; ods.orders(customer_id) -> UPSTREAM_API_FAILURE [Skor:-0.0692]; raw.orders(-) -> UPSTREAM_API_FAILURE [Skor:-0.1113]; raw.orders(customer_id) -> UPSTREAM_API_FAILURE [Skor:-0.0566]
- **Mutabakat & Karantina (Önce → Sonra):** `MATCHED` (Karantina: `0`) → `MATCHED` (Karantina: `0`)
- **Teknik Kök Neden Açıklaması:** [dwh.fact_sales | Güven: %100.0] Kaynak API veya üst katman veri aktarımında eksik alan (NULL) artışı tespit edildi; ilgili ETL görevindeki kaynak şema doğrulaması ve API yanıt kontrolleri gözden geçirilmelidir. | [ods.orders | Güven: %100.0] Kaynak API veya üst katman veri aktarımında eksik alan (NULL) artışı tespit edildi; ilgili ETL görevindeki kaynak şema doğrulaması ve API yanıt kontrolleri gözden geçirilmelidir. | [raw.orders | Güven: %100.0] Kaynak API veya üst katman veri aktarımında eksik alan (NULL) artışı tespit edildi; ilgili ETL görevindeki kaynak şema doğrulaması ve API yanıt kontrolleri gözden geçirilmelidir.

### Test Öncesi Katman Durumu (BEFORE)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause   |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:------------------|
| raw.orders                   | -             |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| ods.customers                | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | b26f9414 |    0.05 | HEALTHY           |
| ods.orders                   | -             |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| dwh.fact_sales               | -             |       76731 |         0.01 |                 0 |        0    |              0 |           0 | f689f6f9 |    0.05 | HEALTHY           |
| dwh.sales_daily              | -             |          90 |         0    |                 0 |        0    |              0 |           0 | b405369c |    0.05 | HEALTHY           |
| dm.customer_kpi_mart         | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | 4a502c0e |    0.05 | HEALTHY           |
| dm.layer_reconciliation_mart | -             |           1 |         0    |                 0 |        0    |              0 |           0 | 742d7e31 |    0.05 | HEALTHY           |

### Test Sonrası Katman Durumu (AFTER)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause      |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:---------------------|
| raw.orders                   | -             |       76731 |       0.0852 |                 0 |        0.09 |              0 |           0 | fe7fd420 | -0.1113 | UPSTREAM_API_FAILURE |
| raw.orders                   | customer_id   |       76731 |       0.0852 |                 0 |        0.09 |              0 |           0 | fe7fd420 | -0.0566 | UPSTREAM_API_FAILURE |
| raw.payments                 | -             |       76731 |       0      |                 0 |        0.04 |              0 |           0 | c31a7404 |  0.05   | HEALTHY              |
| ods.customers                | -             |        1000 |       0      |                 0 |        0    |              0 |           0 | b26f9414 |  0.05   | HEALTHY              |
| ods.orders                   | -             |       76731 |       0.0852 |                 0 |        0.09 |              0 |           0 | fe7fd420 | -0.0631 | UPSTREAM_API_FAILURE |
| ods.orders                   | customer_id   |       76731 |       0.0852 |                 0 |        0.09 |              0 |           0 | fe7fd420 | -0.0692 | UPSTREAM_API_FAILURE |
| ods.payments                 | -             |       76731 |       0      |                 0 |        0.04 |              0 |           0 | c31a7404 |  0.05   | HEALTHY              |
| dwh.fact_sales               | -             |       76731 |       0.0852 |                 0 |        0    |              0 |           0 | f689f6f9 | -0.0569 | UPSTREAM_API_FAILURE |
| dwh.sales_daily              | -             |          90 |       0      |                 0 |        0    |              0 |           0 | b405369c |  0.05   | HEALTHY              |
| dm.customer_kpi_mart         | -             |        1000 |       0      |                 0 |        0    |              0 |           0 | 4a502c0e |  0.05   | HEALTHY              |
| dm.layer_reconciliation_mart | -             |           1 |       0      |                 0 |        0    |              0 |           0 | 742d7e31 |  0.05   | HEALTHY              |

---

## TC-03: Hatalı ETL Retry & İdempotency İhlali (Duplicate Spike)
- **Senaryo Açıklaması:** Airflow görev retry mekanizmasının TRUNCATE yapmadan tekrar çalışması sonucu raw.orders ve raw.payments üzerinde mükerrer kayıt oluşmasını, ODS katmanının ise veriyi tekilleştirmesini test eder.
- **Enjekte Edilen Arıza:** `raw.orders ve raw.payments tablolarına %85 örnekleme ile mükerrer satır eklendi`
- **Beklenen Sonuç:** raw.orders ve raw.payments -> PIPELINE_RETRY_ERROR; ods.orders duplicate_ratio = 0
- **Gerçekleşen Sonuç:** raw.orders(-) -> PIPELINE_RETRY_ERROR [Skor:-0.142]; raw.orders(customer_id) -> PIPELINE_RETRY_ERROR [Skor:-0.0954]; raw.payments(-) -> PIPELINE_RETRY_ERROR [Skor:-0.1334]
- **Mutabakat & Karantina (Önce → Sonra):** `MATCHED` (Karantina: `0`) → `MATCHED` (Karantina: `0`)
- **Teknik Kök Neden Açıklaması:** [raw.orders | Güven: %100.0] Ham veri (raw) yükleme adımının mükerrer çalışması nedeniyle satır sayısı ve tekrar oranı yükseldi; yükleme görevine idempotency (TRUNCATE veya MERGE) kontrolü eklenmelidir. | [raw.payments | Güven: %100.0] Ham veri (raw) yükleme adımının mükerrer çalışması nedeniyle satır sayısı ve tekrar oranı yükseldi; yükleme görevine idempotency (TRUNCATE veya MERGE) kontrolü eklenmelidir.

### Test Öncesi Katman Durumu (BEFORE)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause   |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:------------------|
| raw.orders                   | -             |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| ods.customers                | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | b26f9414 |    0.05 | HEALTHY           |
| ods.orders                   | -             |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| dwh.fact_sales               | -             |       76731 |         0.01 |                 0 |        0    |              0 |           0 | f689f6f9 |    0.05 | HEALTHY           |
| dwh.sales_daily              | -             |          90 |         0    |                 0 |        0    |              0 |           0 | b405369c |    0.05 | HEALTHY           |
| dm.customer_kpi_mart         | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | 4a502c0e |    0.05 | HEALTHY           |
| dm.layer_reconciliation_mart | -             |           1 |         0    |                 0 |        0    |              0 |           0 | 742d7e31 |    0.05 | HEALTHY           |

### Test Sonrası Katman Durumu (AFTER)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause      |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:---------------------|
| raw.orders                   | -             |      142113 |         0.01 |            0.4601 |           0 |              0 |           0 | fe7fd420 | -0.142  | PIPELINE_RETRY_ERROR |
| raw.orders                   | customer_id   |      142113 |         0.01 |            0.4601 |           0 |              0 |           0 | fe7fd420 | -0.0954 | PIPELINE_RETRY_ERROR |
| raw.payments                 | -             |      140766 |         0    |            0.4549 |           0 |              0 |           0 | c31a7404 | -0.1334 | PIPELINE_RETRY_ERROR |
| ods.customers                | -             |        1000 |         0    |            0      |           0 |              0 |           0 | b26f9414 |  0.05   | HEALTHY              |
| ods.orders                   | -             |       76731 |         0.01 |            0      |           0 |              0 |           0 | fe7fd420 |  0.05   | HEALTHY              |
| ods.orders                   | customer_id   |       76731 |         0.01 |            0      |           0 |              0 |           0 | fe7fd420 |  0.05   | HEALTHY              |
| ods.payments                 | -             |       76731 |         0    |            0      |           0 |              0 |           0 | c31a7404 |  0.05   | HEALTHY              |
| dwh.fact_sales               | -             |       76731 |         0.01 |            0      |           0 |              0 |           0 | f689f6f9 |  0.05   | HEALTHY              |
| dwh.sales_daily              | -             |          90 |         0    |            0      |           0 |              0 |           0 | b405369c |  0.05   | HEALTHY              |
| dm.customer_kpi_mart         | -             |        1000 |         0    |            0      |           0 |              0 |           0 | 4a502c0e |  0.05   | HEALTHY              |
| dm.layer_reconciliation_mart | -             |           1 |         0    |            0      |           0 |              0 |           0 | 742d7e31 |  0.05   | HEALTHY              |

---

## TC-04: Kaynak Sistem Gecikmesi ve Hacim Düşüşü
- **Senaryo Açıklaması:** Kaynak ERP/CDC akışındaki tıkanıklık nedeniyle verinin 75 dakika geç gelmesi ve beklenen sipariş hacminin %35 altında kalması senaryosunu test eder.
- **Enjekte Edilen Arıza:** `raw.orders hacmi %35 silindi ve loaded_at 75 dakika geriye çekildi`
- **Beklenen Sonuç:** raw.orders ve ods.orders için SOURCE_INGESTION_DELAY tespiti
- **Gerçekleşen Sonuç:** ods.orders(-) -> SOURCE_INGESTION_DELAY [Skor:-0.1433]; ods.orders(customer_id) -> SOURCE_INGESTION_DELAY [Skor:-0.1765]; raw.orders(-) -> SOURCE_INGESTION_DELAY [Skor:-0.1846]; raw.orders(customer_id) -> SOURCE_INGESTION_DELAY [Skor:-0.1311]
- **Mutabakat & Karantina (Önce → Sonra):** `MATCHED` (Karantina: `0`) → `MATCHED` (Karantina: `0`)
- **Teknik Kök Neden Açıklaması:** [ods.orders | Güven: %100.0] Kaynak sistemden veri gelişinde gecikme ve satır hacmi düşüşü saptandı; Airflow upstream sensörleri ve kaynak veritabanı bağlantı zaman aşımları kontrol edilmelidir. | [raw.orders | Güven: %100.0] Kaynak sistemden veri gelişinde gecikme ve satır hacmi düşüşü saptandı; Airflow upstream sensörleri ve kaynak veritabanı bağlantı zaman aşımları kontrol edilmelidir.

### Test Öncesi Katman Durumu (BEFORE)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause   |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:------------------|
| raw.orders                   | -             |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| ods.customers                | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | b26f9414 |    0.05 | HEALTHY           |
| ods.orders                   | -             |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| dwh.fact_sales               | -             |       76731 |         0.01 |                 0 |        0    |              0 |           0 | f689f6f9 |    0.05 | HEALTHY           |
| dwh.sales_daily              | -             |          90 |         0    |                 0 |        0    |              0 |           0 | b405369c |    0.05 | HEALTHY           |
| dm.customer_kpi_mart         | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | 4a502c0e |    0.05 | HEALTHY           |
| dm.layer_reconciliation_mart | -             |           1 |         0    |                 0 |        0    |              0 |           0 | 742d7e31 |    0.05 | HEALTHY           |

### Test Sonrası Katman Durumu (AFTER)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause        |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:-----------------------|
| raw.orders                   | -             |       48981 |         0.01 |                 0 |       75    |              0 |           0 | fe7fd420 | -0.1846 | SOURCE_INGESTION_DELAY |
| raw.orders                   | customer_id   |       48981 |         0.01 |                 0 |       75    |              0 |           0 | fe7fd420 | -0.1311 | SOURCE_INGESTION_DELAY |
| raw.payments                 | -             |       76731 |         0    |                 0 |        0.05 |              0 |           0 | c31a7404 |  0.05   | HEALTHY                |
| ods.customers                | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | b26f9414 |  0.05   | HEALTHY                |
| ods.orders                   | -             |       48981 |         0.01 |                 0 |       75    |              0 |           0 | fe7fd420 | -0.1433 | SOURCE_INGESTION_DELAY |
| ods.orders                   | customer_id   |       48981 |         0.01 |                 0 |       75    |              0 |           0 | fe7fd420 | -0.1765 | SOURCE_INGESTION_DELAY |
| ods.payments                 | -             |       76731 |         0    |                 0 |        0.05 |              0 |           0 | c31a7404 |  0.05   | HEALTHY                |
| dwh.fact_sales               | -             |       48981 |         0.01 |                 0 |        0    |              0 |           0 | f689f6f9 |  0.05   | HEALTHY                |
| dwh.sales_daily              | -             |          90 |         0    |                 0 |        0    |              0 |           0 | b405369c |  0.05   | HEALTHY                |
| dm.customer_kpi_mart         | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | 4a502c0e |  0.05   | HEALTHY                |
| dm.layer_reconciliation_mart | -             |           1 |         0    |                 0 |        0    |              0 |           0 | 742d7e31 |  0.05   | HEALTHY                |

---

## TC-05: Yıldız Şema Referans Bütünlüğü / Yetim Kayıt (Orphan FK)
- **Senaryo Açıklaması:** CRM müşteri tablosu (dim_customers) henüz güncellenmeden gelen 6.000 yeni müşteri siparişinin dwh.fact_sales üzerinde yetim kayıt oluşturmasını yakalar.
- **Enjekte Edilen Arıza:** `raw.orders içine dim_customers karşılığı olmayan 6.000 yetim sipariş eklendi`
- **Beklenen Sonuç:** dwh.fact_sales için REFERENTIAL_INTEGRITY_ERROR tespiti
- **Gerçekleşen Sonuç:** dwh.fact_sales(-) -> REFERENTIAL_INTEGRITY_ERROR [Skor:-0.24]
- **Mutabakat & Karantina (Önce → Sonra):** `MATCHED` (Karantina: `0`) → `MATCHED` (Karantina: `0`)
- **Teknik Kök Neden Açıklaması:** [dwh.fact_sales | Güven: %100.0] Olgu (fact) tablosunda boyut (dim_customers) karşılığı bulunmayan yetim kayıtlar (orphan records) tespit edildi; master veri (CRM) senkronizasyon sırası ve foreign key kontrolleri incelenmelidir.

### Test Öncesi Katman Durumu (BEFORE)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause   |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:------------------|
| raw.orders                   | -             |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| ods.customers                | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | b26f9414 |    0.05 | HEALTHY           |
| ods.orders                   | -             |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| dwh.fact_sales               | -             |       76731 |         0.01 |                 0 |        0    |              0 |           0 | f689f6f9 |    0.05 | HEALTHY           |
| dwh.sales_daily              | -             |          90 |         0    |                 0 |        0    |              0 |           0 | b405369c |    0.05 | HEALTHY           |
| dm.customer_kpi_mart         | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | 4a502c0e |    0.05 | HEALTHY           |
| dm.layer_reconciliation_mart | -             |           1 |         0    |                 0 |        0    |              0 |           0 | 742d7e31 |    0.05 | HEALTHY           |

### Test Sonrası Katman Durumu (AFTER)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause             |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:----------------------------|
| raw.orders                   | -             |       82731 |       0.0093 |                 0 |        0    |         0      |           0 | fe7fd420 |    0.05 | HEALTHY                     |
| raw.orders                   | customer_id   |       82731 |       0.0093 |                 0 |        0    |         0      |           0 | fe7fd420 |    0.05 | HEALTHY                     |
| raw.payments                 | -             |       76731 |       0      |                 0 |        0.05 |         0      |           0 | c31a7404 |    0.05 | HEALTHY                     |
| ods.customers                | -             |        1000 |       0      |                 0 |        0    |         0      |           0 | b26f9414 |    0.05 | HEALTHY                     |
| ods.orders                   | -             |       82731 |       0.0093 |                 0 |        0    |         0      |           0 | fe7fd420 |    0.05 | HEALTHY                     |
| ods.orders                   | customer_id   |       82731 |       0.0093 |                 0 |        0    |         0      |           0 | fe7fd420 |    0.05 | HEALTHY                     |
| ods.payments                 | -             |       76731 |       0      |                 0 |        0.05 |         0      |           0 | c31a7404 |    0.05 | HEALTHY                     |
| dwh.fact_sales               | -             |       82731 |       0.0093 |                 0 |        0    |         0.0725 |           0 | f689f6f9 |   -0.24 | REFERENTIAL_INTEGRITY_ERROR |
| dwh.sales_daily              | -             |          91 |       0      |                 0 |        0    |         0      |           0 | b405369c |    0.05 | HEALTHY                     |
| dm.customer_kpi_mart         | -             |        1050 |       0      |                 0 |        0    |         0      |           0 | 4a502c0e |    0.05 | HEALTHY                     |
| dm.layer_reconciliation_mart | -             |           1 |       0      |                 0 |        0    |         0      |           0 | 742d7e31 |    0.05 | HEALTHY                     |

---

## TC-06: İş Kuralı İhlali & Karantina Yönlendirmesi
- **Senaryo Açıklaması:** Negatif tutarlı (-250 TL) ve NULL birincil anahtarlı 5.000 hatalı siparişin staging aşamasında engellenip quality.quarantine_records tablosuna alınmasını doğrular.
- **Enjekte Edilen Arıza:** `raw.orders içine 4.500 negatif tutarlı + 500 NULL PK kayıt eklendi`
- **Beklenen Sonuç:** raw.orders -> BUSINESS_RULE_VIOLATION, 5.000 kayıt karantinada
- **Gerçekleşen Sonuç:** raw.orders(-) -> BUSINESS_RULE_VIOLATION [Skor:-0.22]
- **Mutabakat & Karantina (Önce → Sonra):** `MATCHED` (Karantina: `0`) → `QUARANTINED_DIFF` (Karantina: `5000`)
- **Teknik Kök Neden Açıklaması:** [raw.orders | Güven: %100.0] Negatif tutar veya boş birincil anahtar içeren kayıtlar tespit edilerek staging aşamasında karantinaya alındı; kaynak POS/ödeme geçidi validasyon kuralları kontrol edilmelidir.

### Test Öncesi Katman Durumu (BEFORE)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause   |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:------------------|
| raw.orders                   | -             |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| ods.customers                | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | b26f9414 |    0.05 | HEALTHY           |
| ods.orders                   | -             |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.05 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| dwh.fact_sales               | -             |       76731 |         0.01 |                 0 |        0    |              0 |           0 | f689f6f9 |    0.05 | HEALTHY           |
| dwh.sales_daily              | -             |          90 |         0    |                 0 |        0    |              0 |           0 | b405369c |    0.05 | HEALTHY           |
| dm.customer_kpi_mart         | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | 4a502c0e |    0.05 | HEALTHY           |
| dm.layer_reconciliation_mart | -             |           1 |         0    |                 0 |        0    |              0 |           0 | 742d7e31 |    0.05 | HEALTHY           |

### Test Sonrası Katman Durumu (AFTER)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause         |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:------------------------|
| raw.orders                   | -             |       81731 |       0.0094 |            0.0061 |        0    |              0 |      0.0612 | fe7fd420 |   -0.22 | BUSINESS_RULE_VIOLATION |
| raw.orders                   | customer_id   |       81731 |       0.0094 |            0.0061 |        0    |              0 |      0      | fe7fd420 |    0.05 | HEALTHY                 |
| raw.payments                 | -             |       76731 |       0      |            0      |        0.05 |              0 |      0      | c31a7404 |    0.05 | HEALTHY                 |
| ods.customers                | -             |        1000 |       0      |            0      |        0    |              0 |      0      | b26f9414 |    0.05 | HEALTHY                 |
| ods.orders                   | -             |       76731 |       0.01   |            0      |        0.1  |              0 |      0      | fe7fd420 |    0.05 | HEALTHY                 |
| ods.orders                   | customer_id   |       76731 |       0.01   |            0      |        0.1  |              0 |      0      | fe7fd420 |    0.05 | HEALTHY                 |
| ods.payments                 | -             |       76731 |       0      |            0      |        0.05 |              0 |      0      | c31a7404 |    0.05 | HEALTHY                 |
| dwh.fact_sales               | -             |       76731 |       0.01   |            0      |        0    |              0 |      0      | f689f6f9 |    0.05 | HEALTHY                 |
| dwh.sales_daily              | -             |          90 |       0      |            0      |        0    |              0 |      0      | b405369c |    0.05 | HEALTHY                 |
| dm.customer_kpi_mart         | -             |        1000 |       0      |            0      |        0    |              0 |      0      | 4a502c0e |    0.05 | HEALTHY                 |
| dm.layer_reconciliation_mart | -             |           1 |       0      |            0      |        0    |              0 |      0      | 742d7e31 |    0.05 | HEALTHY                 |

---

## TC-07: Üst Sistem Habersiz DDL / Şema Kayması (Schema Drift)
- **Senaryo Açıklaması:** Kaynak veritabanı ekibinin haber vermeden raw.orders tablosuna campaign_code sütunu eklemesi durumunda MD5 schema_hash karşılaştırmasının sapmayı yakalamasını test eder.
- **Enjekte Edilen Arıza:** `ALTER TABLE raw.orders ADD COLUMN campaign_code VARCHAR(30)`
- **Beklenen Sonuç:** raw.orders için schema_hash değişimi ve SCHEMA_DRIFT tespiti
- **Gerçekleşen Sonuç:** raw.orders(-) -> SCHEMA_DRIFT [Skor:-0.26]; raw.orders(customer_id) -> SCHEMA_DRIFT [Skor:-0.26]
- **Mutabakat & Karantina (Önce → Sonra):** `MATCHED` (Karantina: `0`) → `MATCHED` (Karantina: `0`)
- **Teknik Kök Neden Açıklaması:** [raw.orders | Güven: %100.0] Hedef tablonun sütun yapısı veya veri tiplerinde (schema_hash) beklenmeyen DDL değişikliği tespit edildi; kaynak veritabanı değişiklik günlükleri ve ETL şema eşlemeleri güncellenmelidir.

### Test Öncesi Katman Durumu (BEFORE)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause   |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:------------------|
| raw.orders                   | -             |       76731 |         0.01 |                 0 |        0.07 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.07 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| ods.customers                | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | b26f9414 |    0.05 | HEALTHY           |
| ods.orders                   | -             |       76731 |         0.01 |                 0 |        0.07 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.07 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| dwh.fact_sales               | -             |       76731 |         0.01 |                 0 |        0    |              0 |           0 | f689f6f9 |    0.05 | HEALTHY           |
| dwh.sales_daily              | -             |          90 |         0    |                 0 |        0    |              0 |           0 | b405369c |    0.05 | HEALTHY           |
| dm.customer_kpi_mart         | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | 4a502c0e |    0.05 | HEALTHY           |
| dm.layer_reconciliation_mart | -             |           1 |         0    |                 0 |        0    |              0 |           0 | 742d7e31 |    0.05 | HEALTHY           |

### Test Sonrası Katman Durumu (AFTER)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause   |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:------------------|
| raw.orders                   | -             |       76731 |         0.01 |                 0 |        0.11 |              0 |           0 | a988eaf4 |   -0.26 | SCHEMA_DRIFT      |
| raw.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.11 |              0 |           0 | a988eaf4 |   -0.26 | SCHEMA_DRIFT      |
| raw.payments                 | -             |       76731 |         0    |                 0 |        0.05 |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| ods.customers                | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | b26f9414 |    0.05 | HEALTHY           |
| ods.orders                   | -             |       76731 |         0.01 |                 0 |        0.11 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.11 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.payments                 | -             |       76731 |         0    |                 0 |        0.05 |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| dwh.fact_sales               | -             |       76731 |         0.01 |                 0 |        0    |              0 |           0 | f689f6f9 |    0.05 | HEALTHY           |
| dwh.sales_daily              | -             |          90 |         0    |                 0 |        0    |              0 |           0 | b405369c |    0.05 | HEALTHY           |
| dm.customer_kpi_mart         | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | 4a502c0e |    0.05 | HEALTHY           |
| dm.layer_reconciliation_mart | -             |           1 |         0    |                 0 |        0    |              0 |           0 | 742d7e31 |    0.05 | HEALTHY           |

---

## TC-08: Bileşik Kriz Senaryosu (Cascading Multi-Fault)
- **Senaryo Açıklaması:** Aynı ETL döngüsünde ödeme tablosunda retry duplicate, sipariş tablosunda negatif tutar (karantina) ve yıldız şemada yetim müşteri hatasının eşzamanlı ayrıştırılmasını test eder.
- **Enjekte Edilen Arıza:** `raw.payments duplicate + raw.orders negatif tutar + dwh.fact_sales yetim müşteri`
- **Beklenen Sonuç:** PIPELINE_RETRY_ERROR, BUSINESS_RULE_VIOLATION ve REFERENTIAL_INTEGRITY_ERROR eşzamanlı tespiti
- **Gerçekleşen Sonuç:** dwh.fact_sales(-) -> REFERENTIAL_INTEGRITY_ERROR [Skor:-0.24]; raw.orders(-) -> BUSINESS_RULE_VIOLATION [Skor:-0.22]; raw.payments(-) -> PIPELINE_RETRY_ERROR [Skor:-0.1334]
- **Mutabakat & Karantina (Önce → Sonra):** `MATCHED` (Karantina: `0`) → `QUARANTINED_DIFF` (Karantina: `4000`)
- **Teknik Kök Neden Açıklaması:** [dwh.fact_sales | Güven: %100.0] Olgu (fact) tablosunda boyut (dim_customers) karşılığı bulunmayan yetim kayıtlar (orphan records) tespit edildi; master veri (CRM) senkronizasyon sırası ve foreign key kontrolleri incelenmelidir. | [raw.orders | Güven: %100.0] Negatif tutar veya boş birincil anahtar içeren kayıtlar tespit edilerek staging aşamasında karantinaya alındı; kaynak POS/ödeme geçidi validasyon kuralları kontrol edilmelidir. | [raw.payments | Güven: %100.0] Ham veri (raw) yükleme adımının mükerrer çalışması nedeniyle satır sayısı ve tekrar oranı yükseldi; yükleme görevine idempotency (TRUNCATE veya MERGE) kontrolü eklenmelidir.

### Test Öncesi Katman Durumu (BEFORE)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause   |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:------------------|
| raw.orders                   | -             |       76731 |         0.01 |                 0 |        0.06 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.06 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| raw.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| ods.customers                | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | b26f9414 |    0.05 | HEALTHY           |
| ods.orders                   | -             |       76731 |         0.01 |                 0 |        0.06 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.orders                   | customer_id   |       76731 |         0.01 |                 0 |        0.06 |              0 |           0 | fe7fd420 |    0.05 | HEALTHY           |
| ods.payments                 | -             |       76731 |         0    |                 0 |        0    |              0 |           0 | c31a7404 |    0.05 | HEALTHY           |
| dwh.fact_sales               | -             |       76731 |         0.01 |                 0 |        0    |              0 |           0 | f689f6f9 |    0.05 | HEALTHY           |
| dwh.sales_daily              | -             |          90 |         0    |                 0 |        0    |              0 |           0 | b405369c |    0.05 | HEALTHY           |
| dm.customer_kpi_mart         | -             |        1000 |         0    |                 0 |        0    |              0 |           0 | 4a502c0e |    0.05 | HEALTHY           |
| dm.layer_reconciliation_mart | -             |           1 |         0    |                 0 |        0    |              0 |           0 | 742d7e31 |    0.05 | HEALTHY           |

### Test Sonrası Katman Durumu (AFTER)
| full_table                   | column_name   |   row_count |   null_ratio |   duplicate_ratio |   delay_min |   orphan_ratio |   rule_viol | hash_8   |   score | status_or_cause             |
|:-----------------------------|:--------------|------------:|-------------:|------------------:|------------:|---------------:|------------:|:---------|--------:|:----------------------------|
| raw.orders                   | -             |       86731 |       0.0088 |            0      |           0 |         0      |      0.0461 | fe7fd420 | -0.22   | BUSINESS_RULE_VIOLATION     |
| raw.orders                   | customer_id   |       86731 |       0.0088 |            0      |           0 |         0      |      0      | fe7fd420 |  0.05   | HEALTHY                     |
| raw.payments                 | -             |      142421 |       0      |            0.4612 |           0 |         0      |      0      | c31a7404 | -0.1334 | PIPELINE_RETRY_ERROR        |
| ods.customers                | -             |        1000 |       0      |            0      |           0 |         0      |      0      | b26f9414 |  0.05   | HEALTHY                     |
| ods.orders                   | -             |       82731 |       0.0093 |            0      |           0 |         0      |      0      | fe7fd420 |  0.05   | HEALTHY                     |
| ods.orders                   | customer_id   |       82731 |       0.0093 |            0      |           0 |         0      |      0      | fe7fd420 |  0.05   | HEALTHY                     |
| ods.payments                 | -             |       76731 |       0      |            0      |           0 |         0      |      0      | c31a7404 |  0.05   | HEALTHY                     |
| dwh.fact_sales               | -             |       82731 |       0.0093 |            0      |           0 |         0.0725 |      0      | f689f6f9 | -0.24   | REFERENTIAL_INTEGRITY_ERROR |
| dwh.sales_daily              | -             |          91 |       0      |            0      |           0 |         0      |      0      | b405369c |  0.05   | HEALTHY                     |
| dm.customer_kpi_mart         | -             |        1030 |       0      |            0      |           0 |         0      |      0      | 4a502c0e |  0.05   | HEALTHY                     |
| dm.layer_reconciliation_mart | -             |           1 |       0      |            0      |           0 |         0      |      0      | 742d7e31 |  0.05   | HEALTHY                     |

---
