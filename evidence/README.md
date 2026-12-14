# Preuves d'exécution

Sur chaque capture, l'identifiant Onyxia (namespace `user-<idep>` ou bucket `<idep>`) et la date/heure doivent être visibles.
Dans le terminal, chaque étape affiche une bannière `=== étape … | namespace=… | date ===`.

| Fichier | Contenu |
|---|---|
| `01_s3_raw.png` | Explorateur S3 Onyxia (ou `mc ls`) : `raw/ingest_date=…/` avec le CSV et sa taille |
| `02_k8s_job_ingest.png` | `kubectl get jobs,pods` + `kubectl logs job/bdp-01-ingest` |
| `03_spark_clean.png` | Sortie de `run_pipeline.sh 02` : bilan qualité JSON + fin d'étape |
| `04_spark_ui.png` | Interface Spark (onglet Jobs) ou pods exécuteurs (`kubectl get pods`) pendant l'étape 02 |
| `05_spark_analysis.png` | Sortie de `run_pipeline.sh 03` : classement par arrondissement |
| `06_s3_processed_curated.png` | `processed/tournages_clean/annee=…` et `curated/` dans le bucket |
| `07_k8s_job_verify.png` | Logs du Job `bdp-04-verify` : `V1_status: PASS` |
| `08_portail_opendata.png` | Portail opendata.paris.fr filtré (arrondissement + année) : même compteur que V2 |
| `09_benchmark.png` | Sortie de `run_pipeline.sh 05` (tableau des temps) |
