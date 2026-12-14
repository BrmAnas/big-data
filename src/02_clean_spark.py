"""Étape 2 — Nettoyage avec PySpark : raw/ (CSV) -> processed/ (Parquet partitionné par année).

Chaque règle de qualité est comptée et le bilan est écrit dans reports/quality_report.json
(ces chiffres alimentent la section « qualité des données » du rapport).

Usage : python src/02_clean_spark.py
"""
import datetime as dt
import json
import math
import time

from pyspark.sql import functions as F
from pyspark.sql.window import Window

import config
from spark_session import get_spark

# Emprise de Paris (WGS84), un peu élargie pour inclure les bois de Boulogne et Vincennes
LAT_MIN, LAT_MAX = 48.80, 48.91
LON_MIN, LON_MAX = 2.22, 2.48
VALID_ARDT = [f"750{i:02d}" for i in range(1, 21)] + ["75116"]


def latest_raw(fs) -> str:
    with fs.open(config.strip_scheme(config.path("raw", "_latest.json"))) as f:
        return json.load(f)["s3_path"]


def main():
    t0 = time.time()
    spark = get_spark("bdp-02-clean")
    fs = config.filesystem()
    raw_key = latest_raw(fs)
    raw_uri = raw_key if config.LOCAL_BASE else f"s3a://{raw_key}"
    print(f"[clean] {dt.datetime.now().astimezone():%Y-%m-%d %H:%M:%S %Z} lecture {raw_uri}")

    df = (
        spark.read.option("header", True).option("sep", ";").option("encoding", "UTF-8")
        .option("multiLine", True).option("escape", '"')
        .csv(raw_uri)
    )
    q = {"rows_raw": df.count()}

    # R1 — lignes strictement identiques
    df1 = df.dropDuplicates()
    q["r1_exact_duplicates_removed"] = q["rows_raw"] - df1.count()

    # R2 — identifiant de lieu dupliqué (même id, contenu différent) : on garde la 1re occurrence
    # (les id manquants reçoivent une clé unique pour ne pas être fusionnés entre eux)
    key = F.coalesce(F.col("id_lieu"), F.concat(F.lit("_null_"), F.monotonically_increasing_id().cast("string")))
    # ordre déterministe (même tri que la vérification DuckDB) pour garder la même ligne
    w = Window.partitionBy(key).orderBy(*[F.col(c).asc_nulls_last() for c in
                                           ["date_debut", "ardt_lieu", "annee_tournage", "nom_tournage", "adresse_lieu"]])
    df2 = df1.withColumn("_rn", F.row_number().over(w)).cache()
    q["r2_duplicate_id_removed"] = df2.filter("_rn > 1").count()
    df2 = df2.filter("_rn = 1").drop("_rn")

    # Normalisation des textes (espaces, casse)
    for c in ["type_tournage", "nom_tournage", "nom_realisateur", "nom_producteur", "adresse_lieu"]:
        df2 = df2.withColumn(c, F.trim(F.regexp_replace(F.col(c), r"\s+", " ")))
    df2 = df2.withColumn("titre_norm", F.upper(F.col("nom_tournage")))

    # R3 — titre manquant
    q["r3_missing_title"] = df2.filter(F.col("nom_tournage").isNull() | (F.col("nom_tournage") == "")).count()

    # R4 — type de tournage : variantes d'écriture regroupées en 4 catégories
    t = F.lower(F.col("type_tournage"))
    df2 = df2.withColumn(
        "type_norm",
        F.when(t.contains("long"), "Long métrage")
        .when(t.contains("web"), "Série Web")
        .when(t.contains("série") | t.contains("serie"), "Série TV")
        .when(t.contains("téléfilm") | t.contains("telefilm"), "Téléfilm")
        .otherwise("Autre/Inconnu"),
    )
    q["r4_type_not_canonical"] = df2.filter(
        ~F.col("type_tournage").isin("Long métrage", "Série TV", "Téléfilm", "Série Web")
        | F.col("type_tournage").isNull()
    ).count()
    q["r4_type_unknown_after_norm"] = df2.filter(F.col("type_norm") == "Autre/Inconnu").count()

    # R5 — arrondissement invalide ou manquant (75116 = 16e nord)
    ardt = F.regexp_replace(F.col("ardt_lieu"), r"\.0$", "")
    df2 = df2.withColumn("ardt_lieu", ardt)
    df2 = df2.withColumn(
        "arrondissement",
        F.when(F.col("ardt_lieu") == "75116", F.lit(16))
        .when(F.col("ardt_lieu").isin(VALID_ARDT), F.substring("ardt_lieu", 4, 2).cast("int")),
    )
    q["r5_invalid_arrondissement"] = df2.filter(F.col("arrondissement").isNull()).count()

    # R6 — coordonnées. Depuis 2022, la source publie coord_x/coord_y en Lambert-93
    # (EPSG:2154, en mètres, ex. 652975 / 6860042) au lieu de WGS84 (degrés) : on les
    # reprojette en WGS84 (inverse de la projection conique conforme de Lambert, en
    # expressions Spark natives, sans UDF). Restent mises à NULL celles hors de Paris.
    x = F.col("coord_x").cast("double")
    y = F.col("coord_y").cast("double")
    is_l93 = x > 100000
    q["r6a_lambert93_reprojected"] = df2.filter(is_l93).count()
    n_, c_, xs, ys = 0.7256077650, 11754255.426, 700000.0, 12655612.050
    e_, lon0 = 0.08181919106, math.radians(3.0)
    dx, dy = x - xs, y - ys
    lon_l93 = F.degrees(F.lit(lon0) + F.atan(dx / -dy) / n_)
    iso = -F.log(F.sqrt(dx * dx + dy * dy) / c_) / n_           # latitude isométrique
    # ((1+e·sinφ)/(1-e·sinφ))^(e/2) = exp(e·atanh(e·sinφ)) : φ n'apparaît qu'une fois par
    # itération, l'expression reste compacte (pas d'explosion du code généré par Spark)
    phi = 2 * F.atan(F.exp(iso)) - math.pi / 2
    for _ in range(6):                                          # convergence en ~4 itérations
        phi = 2 * F.atan(F.exp(iso + e_ * F.atanh(e_ * F.sin(phi)))) - math.pi / 2
    df2 = (df2.withColumn("lon", F.when(is_l93, lon_l93).otherwise(x))
              .withColumn("lat", F.when(is_l93, F.degrees(phi)).otherwise(y)))
    in_paris = F.col("lat").between(LAT_MIN, LAT_MAX) & F.col("lon").between(LON_MIN, LON_MAX)
    q["r6b_coords_missing_or_outside_paris"] = df2.filter(~in_paris | F.col("lat").isNull() | F.col("lon").isNull()).count()
    df2 = df2.withColumn("lat", F.when(in_paris, F.col("lat"))).withColumn("lon", F.when(in_paris, F.col("lon")))

    # R7 — dates : fin < début -> durée mise à NULL
    df2 = df2.withColumn("date_debut", F.to_date("date_debut")).withColumn("date_fin", F.to_date("date_fin"))
    bad_dates = F.col("date_fin") < F.col("date_debut")
    q["r7_end_before_start"] = df2.filter(bad_dates).count()
    q["r7_missing_start_date"] = df2.filter(F.col("date_debut").isNull()).count()
    df2 = df2.withColumn("duree_jours", F.when(~bad_dates, F.datediff("date_fin", "date_debut") + 1))

    # R8 — année déclarée incohérente avec la date de début -> on garde l'année de date_debut
    df2 = df2.withColumn("annee_declaree", F.col("annee_tournage").cast("int"))
    q["r8_year_mismatch"] = df2.filter(
        F.col("date_debut").isNotNull() & (F.year("date_debut") != F.col("annee_declaree"))
    ).count()
    df2 = df2.withColumn("annee", F.coalesce(F.year("date_debut"), F.col("annee_declaree")))
    q["r8_year_missing_dropped"] = df2.filter(F.col("annee").isNull()).count()
    df2 = df2.filter(F.col("annee").isNotNull())

    clean = df2.select(
        "id_lieu", "annee", "type_norm", "nom_tournage", "titre_norm", "nom_realisateur",
        "nom_producteur", "adresse_lieu", "arrondissement", "lat", "lon",
        "date_debut", "date_fin", "duree_jours",
    )
    q["rows_clean"] = clean.count()

    out = config.path("processed", "tournages_clean", scheme="s3a")
    clean.repartition("annee").write.mode("overwrite").partitionBy("annee").parquet(out)

    q["elapsed_seconds"] = round(time.time() - t0, 2)
    q["generated_at"] = dt.datetime.now().astimezone().isoformat()
    rep_key = config.strip_scheme(config.path("reports", "quality_report.json"))
    fs.makedirs(rep_key.rsplit("/", 1)[0], exist_ok=True)
    with fs.open(rep_key, "w") as f:
        json.dump(q, f, indent=2)
    print(json.dumps(q, indent=2))
    print(f"[clean] OK -> {out}")
    spark.stop()


if __name__ == "__main__":
    main()
