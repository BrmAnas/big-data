"""Étape 4 — Vérification indépendante d'un résultat.

On recalcule, avec un autre moteur (DuckDB) et un autre code (aucun import du pipeline
Spark), le nombre de lieux de tournage de l'arrondissement n°1 du classement, directement
à partir du CSV BRUT de raw/, puis on le compare à la valeur de curated/.

Deux contrôles :
  V1  total_lieux (rang 1) recalculé = valeur du dataset final        -> doit être égal
  V2  comptage brut pour (arrondissement, année) choisi, à comparer
      à la main au compteur du portail opendata.paris.fr (capture d'écran)

Usage : python src/04_verify.py [--ardt 18 --annee 2019]
"""
import argparse
import datetime as dt
import json
import sys
import tempfile

import duckdb
import pandas as pd

import config


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ardt", type=int, default=18)
    ap.add_argument("--annee", type=int, default=2019)
    a = ap.parse_args()
    fs = config.filesystem()
    print(f"[verify] {dt.datetime.now().astimezone():%Y-%m-%d %H:%M:%S %Z}")

    with fs.open(config.strip_scheme(config.path("raw", "_latest.json"))) as f:
        raw_key = json.load(f)["s3_path"]
    tmp = tempfile.NamedTemporaryFile(suffix=".csv", delete=False).name
    fs.get(raw_key, tmp)

    with fs.open(config.strip_scheme(config.path("curated", "classement_avant_apres_covid.csv"))) as f:
        classement = pd.read_csv(f)
    top = classement.sort_values("rang").iloc[0]
    ardt_top, expected = int(top["arrondissement"]), int(top["total_lieux"])

    con = duckdb.connect()
    con.execute(f"""
        CREATE VIEW raw AS SELECT * FROM read_csv('{tmp}', delim=';', header=true, all_varchar=true)
    """)
    # Règles réécrites indépendamment : dédoublonnage sur id_lieu, arrondissement valide,
    # année tirée de date_debut (sinon année déclarée), hors 2020.
    recomputed = con.execute(f"""
        WITH d AS (
            SELECT *, row_number() OVER (PARTITION BY k
                                         ORDER BY date_debut NULLS LAST, ardt_lieu NULLS LAST, annee_tournage NULLS LAST,
                                                  nom_tournage NULLS LAST, adresse_lieu NULLS LAST) AS rn
            FROM (SELECT *, coalesce(id_lieu, '_null_' || row_number() OVER ()) AS k
                  FROM (SELECT DISTINCT * FROM raw))
        ), c AS (
            SELECT CASE WHEN replace(ardt_lieu, '.0', '') = '75116' THEN 16
                        WHEN regexp_matches(replace(ardt_lieu, '.0', ''), '^750(0[1-9]|1[0-9]|20)$')
                        THEN CAST(substr(replace(ardt_lieu, '.0', ''), 4, 2) AS INT) END AS ar,
                   coalesce(year(TRY_CAST(date_debut AS DATE)), TRY_CAST(annee_tournage AS INT)) AS an
            FROM d WHERE rn = 1
        )
        SELECT count(*) FROM c
        WHERE ar = {ardt_top} AND an IS NOT NULL AND an <> 2020 AND an >= 2016
    """).fetchone()[0]

    raw_count = con.execute(f"""
        SELECT count(*) FROM raw
        WHERE replace(ardt_lieu, '.0', '') IN ('750{a.ardt:02d}'{", '75116'" if a.ardt == 16 else ""})
          AND annee_tournage = '{a.annee}'
    """).fetchone()[0]

    v1 = recomputed == expected
    result = {
        "checked_at": dt.datetime.now().astimezone().isoformat(),
        "V1_top_arrondissement": ardt_top,
        "V1_pipeline_spark": expected,
        "V1_recalcul_duckdb": int(recomputed),
        "V1_status": "PASS" if v1 else "FAIL",
        "V2_arrondissement": a.ardt,
        "V2_annee": a.annee,
        "V2_comptage_brut_duckdb": int(raw_count),
        "V2_a_comparer_avec": "opendata.paris.fr > Lieux de tournage > filtres ardt_lieu et annee_tournage",
    }
    with fs.open(config.strip_scheme(config.path("reports", "verification.json")), "w") as f:
        json.dump(result, f, indent=2)
    print(json.dumps(result, indent=2))
    sys.exit(0 if v1 else 1)


if __name__ == "__main__":
    main()
