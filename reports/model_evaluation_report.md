# Model Değerlendirme, Ablation ve Performans Kıyaslama Raporu
**Oluşturma Tarihi:** 2026-12-20 17:23:28
**Değerlendirilen Mimari:** Isolation Forest + Gaussian Naive Bayes + Deterministik Kurallar + Gemini RCA

## 1. Baseline & Ablation Kıyaslaması (FP / FN Analizi)
| Veri Kümesi                | Yaklaşım                             |   İkili Doğruluk |   İkili F1 | 7-Sınıf Macro F1   |   FP |   FN | FPR    | FNR    |
|:---------------------------|:-------------------------------------|-----------------:|-----------:|:-------------------|-----:|-----:|:-------|:-------|
| 8 Kaos Senaryosu (n=15)    | Kural Tabanlı Baseline (Rule-Only)   |           1      |     1      | 1.0000             |    0 |    0 | 0.00%  | 0.00%  |
| 8 Kaos Senaryosu (n=15)    | Yalnızca Isolation Forest (Ablation) |           0.3333 |     0.375  | N/A (Denetimsiz)   |    0 |   10 | 0.00%  | 76.92% |
| 8 Kaos Senaryosu (n=15)    | Hibrit (IF + Naive Bayes + Kural)    |           1      |     1      | 1.0000             |    0 |    0 | 0.00%  | 0.00%  |
| Sentetik Benchmark (n=560) | Kural Tabanlı Baseline (Rule-Only)   |           0.8839 |     0.9283 | 0.8891             |    6 |   59 | 7.50%  | 12.29% |
| Sentetik Benchmark (n=560) | Yalnızca Isolation Forest (Ablation) |           0.4393 |     0.578  | N/A (Denetimsiz)   |   49 |  265 | 61.25% | 55.21% |
| Sentetik Benchmark (n=560) | Hibrit (IF + Naive Bayes + Kural)    |           0.9768 |     0.9863 | 0.9771             |    2 |   11 | 2.50%  | 2.29%  |

![Baseline ve Ablation Kıyaslaması](figures/baseline_vs_hybrid.png)

## 2. Sınıf Bazlı Sınıflandırma Metrikleri (Sentetik Benchmark, n=560)
| Kök Neden Sınıfı            |   Hibrit Precision |   Hibrit Recall |   Hibrit F1 | IF-Only Yakalama   |   Örnek Sayısı |
|:----------------------------|-------------------:|----------------:|------------:|:-------------------|---------------:|
| HEALTHY                     |             0.8764 |          0.975  |      0.9231 | 49/80              |             80 |
| UPSTREAM_API_FAILURE        |             0.9733 |          0.9125 |      0.9419 | 74/80              |             80 |
| PIPELINE_RETRY_ERROR        |             1      |          0.95   |      0.9744 | 61/80              |             80 |
| SOURCE_INGESTION_DELAY      |             1      |          1      |      1      | 80/80              |             80 |
| REFERENTIAL_INTEGRITY_ERROR |             1      |          1      |      1      | 0/80               |             80 |
| BUSINESS_RULE_VIOLATION     |             1      |          1      |      1      | 0/80               |             80 |
| SCHEMA_DRIFT                |             1      |          1      |      1      | 0/80               |             80 |

- **Hibrit 7-Sınıf Doğruluk (Accuracy):** `0.9768`
- **Hibrit Macro Precision / Recall / F1:** `0.9785` / `0.9768` / `0.9771`

## 3. Karmaşıklık Matrisi (Confusion Matrix — Hibrit Model, Sentetik Benchmark)
|                  |   HLTH |   API_NULL |   RETRY |   DELAY |   ORPHAN |   BIZ_RULE |   SCHEMA |
|:-----------------|-------:|-----------:|--------:|--------:|---------:|-----------:|---------:|
| Gerçek: HLTH     |     78 |          2 |       0 |       0 |        0 |          0 |        0 |
| Gerçek: API_NULL |      7 |         73 |       0 |       0 |        0 |          0 |        0 |
| Gerçek: RETRY    |      4 |          0 |      76 |       0 |        0 |          0 |        0 |
| Gerçek: DELAY    |      0 |          0 |       0 |      80 |        0 |          0 |        0 |
| Gerçek: ORPHAN   |      0 |          0 |       0 |       0 |       80 |          0 |        0 |
| Gerçek: BIZ_RULE |      0 |          0 |       0 |       0 |        0 |         80 |        0 |
| Gerçek: SCHEMA   |      0 |          0 |       0 |       0 |        0 |          0 |       80 |

![Karışıklık Matrisi](figures/confusion_matrix.png)

## 4. Gecikme (Latency) ve Dayanıklılık Ölçümleri
| Bileşen                                           | Durum        | Ortalama (ms)   | P95 (ms)   | Min / Max (ms)   |
|:--------------------------------------------------|:-------------|:----------------|:-----------|:-----------------|
| Isolation Forest + Gaussian Naive Bayes (3 tablo) | SUCCESS      | 315.95          | 333.78     | 293.3 / 343.32   |
| Gemini API Canlı Açıklama Üretimi                 | LIVE_SUCCESS | 3055.98 ms      | 3055.98 ms | 3055.98 ms       |
| Gemini 503 → Kural Tabanlı Fallback Geçişi        | FALLBACK_OK  | 0.476           | 0.748      | 0.267 / 0.804    |

![Gecikme ve Fallback Ölçümleri](figures/latency_benchmark.png)

### Canlı Gemini Yanıt Örneği
> **Kök Neden:** Upstream ödeme API'sinin HTTP 5xx hataları döndürmesi veya rate-limit uygulaması nedeniyle `raw.orders` tablosuna eksik payload akmış, bu da Isolation Forest'ın anomal olarak skorladığı hacim ve yapısal bozulmalara yol açmıştır.  **Çözüm Aksiyonu:** Airflow DAG'ını durdurup ilgili upstream endpoint için backoff mekanizmalı retry mantığı entegre edilmeli, ardından eksik veriler API'den replay edilerek staging katmanından itibaren pipeline tetiklenmelidir.
