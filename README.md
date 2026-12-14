# Lieux de tournage à Paris : quels arrondissements, et quel effet post-Covid ?

**Auteurs :** BOUARRAMOU Anas · AYADI Ines (ECE Paris, Ing5 Data & IA, Gr02)

**Prérequis :** compte Onyxia (onyxia.adm.adaltas.cloud) ; service **vscode-pyspark** lancé avec, dans la section *Role*, le rôle **admin** ; Python ≥ 3.10, Spark 3.5 et `kubectl` (fournis par le service), S3 SeaweedFS.

**Dataset :** *Lieux de tournage à Paris*, Ville de Paris (Mission Cinéma), licence **ODbL**.
URL : https://opendata.paris.fr/explore/dataset/lieux-de-tournage-a-paris/ (export CSV sans la colonne `geo_shape`, redondante avec `coord_x`/`coord_y`).
Téléchargé le **⟦date⟧** · taille brute **⟦x,xx⟧ Mo** · **⟦n⟧ lignes** · sha256 dans `raw/.../_manifest.json`.

**Problème :** quels arrondissements parisiens accueillent le plus de lieux de tournage depuis 2016, et leur activité a-t-elle augmenté après le Covid (2016-2019 contre 2021 et après) ? La part des séries a-t-elle progressé au détriment des longs métrages ? Le pipeline produit un classement par arrondissement, vérifié de façon indépendante.

**Chemins S3** (bucket `user-a-bouarramou-ece`, préfixe `bigdata_project/`) :

| Zone | Chemin | Contenu |
|---|---|---|
| brut | `s3://user-a-bouarramou-ece/bigdata_project/raw/ingest_date=AAAA-MM-JJ/` | CSV source + `_manifest.json` |
| traité | `s3://user-a-bouarramou-ece/bigdata_project/processed/tournages_clean/annee=*/` | Parquet nettoyé |
| final | `s3://user-a-bouarramou-ece/bigdata_project/curated/` | `classement_avant_apres_covid`, `tournages_par_arrondissement_annee`, `synthese_paris` (Parquet + CSV) |
| rapports | `s3://user-a-bouarramou-ece/bigdata_project/reports/` | `quality_report.json`, `verification.json`, `benchmark.csv`, `logs/` |

**Reproduction** (terminal du service Onyxia) :
```bash
git clone ⟦url_du_depot⟧ && cd bigdata_project
pip install -r src/requirements.txt            # ajoute duckdb, le reste est déjà présent
export BUCKET=user-a-bouarramou-ece           # facultatif : déduit du namespace
./k8s/deploy.sh 01_ingest                      # 1. ingestion -> raw/ (Job Kubernetes)
./src/run_pipeline.sh 02                       # 2. nettoyage Spark -> processed/
./src/run_pipeline.sh 03                       # 3. analyse Spark SQL -> curated/
./k8s/deploy.sh 04_verify                      # 4. vérification DuckDB (Job Kubernetes)
./src/run_pipeline.sh 05                       # 5. benchmark pandas/DuckDB/Spark (x1, x10, x100)
python3 src/s3_tools.py ls                     # contrôle du contenu du bucket (SeaweedFS)
```
Sans Kubernetes : `./src/run_pipeline.sh` enchaîne les étapes 01 à 04 dans le service.
**Reprise :** chaque étape lit la sortie de la précédente sur S3 et écrase sa propre sortie ; en cas d'échec, relancer uniquement l'étape fautive (`./src/run_pipeline.sh 03`). Les Jobs se relancent seuls 2 fois (`backoffLimit`). Les identifiants S3 d'Onyxia expirent : en cas d'erreur 403, recharger le service ou relancer `k8s/deploy.sh`, qui recrée le Secret.
Traces : `logs/` en local, `reports/logs/` sur S3, `kubectl logs job/bdp-01-ingest`. Captures numérotées dans `evidence/`.
