# Preuves d'exécution — Onyxia Adaltas, namespace `user-a-bouarramou-ece`, 14/12/2026

Captures plein écran : date du Mac et URL Onyxia visibles ; traces avec bannière `namespace=… | date`.

| Fichier | Contenu |
|---|---|
| `01_s3_raw.png` | S3 `raw/ingest_date=2026-12-14/` : CSV (2,43 MiB) + `_manifest.json` |
| `02_k8s_job_ingest.png` | Job Kubernetes `bdp-01-ingest` : Complete 1/1, logs `[ingest] OK` |
| `03_spark_clean.png` | Spark : bilan qualité JSON (5 086 reprojections Lambert-93) |
| `04_k8s_quota.png` | Quota du namespace (requests.memory 400Mi/1Gi) + refus des exécuteurs Spark |
| `04b_oomkilled.png` | Service tué par Kubernetes : OOMKilled, exit 137 |
| `05_spark_analysis.png` | Spark SQL : classement par arrondissement |
| `06_s3_curated.png` | S3 `curated/` : 3 datasets finaux (Parquet + CSV) |
| `06b_s3_processed.png` | S3 `processed/tournages_clean/annee=…` + `_SUCCESS` |
| `07_k8s_job_verify.png` | Job Kubernetes `bdp-04-verify` : V1_status PASS (1306 = 1306) |
| `08_portail_opendata.png` | Portail opendata.paris.fr filtré 75018 / 2019 |
| `09_benchmark.png` | Benchmark pandas / DuckDB / Spark, x1 / x10 / x100 |
