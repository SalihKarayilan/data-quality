# Arşivlenen Dosyalar

Bu dizin, proje geliştirme sürecinde yerini daha kapsamlı modüllere bırakan erken aşama prototip dosyalarını barındırır:

- `first_pipeline.py`: İlk Airflow kurulum doğrulama DAG'i. Yerini 6 şemalı `dags/main_etl_pipeline.py` almıştır.
- `detect_anomalies.py`: Yalnızca Isolation Forest ile anomali tespiti yapan erken betik. İşlevi `src/root_cause_analysis.py` (Isolation Forest + Gaussian Naive Bayes + deterministik kurallar + Gemini RCA) içine birleştirilmiştir.
