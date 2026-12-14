"""Étape 3 — Exécute src/03_analysis.sql avec Spark SQL et écrit les datasets finaux dans curated/.

Usage : python src/03_run_analysis.py
"""
import datetime as dt
import os
import re
import time

import config
from spark_session import get_spark

SQL_FILE = os.path.join(os.path.dirname(__file__), "03_analysis.sql")


def parse_queries(text: str):
    blocks = re.split(r"^-- name:\s*(\S+)\s*$", text, flags=re.M)
    # blocks = [préambule, nom1, sql1, nom2, sql2, ...]
    for name, sql in zip(blocks[1::2], blocks[2::2]):
        yield name, sql.strip().rstrip(";")


def main():
    spark = get_spark("bdp-03-analysis")
    print(f"[analysis] {dt.datetime.now().astimezone():%Y-%m-%d %H:%M:%S %Z}")
    src = config.path("processed", "tournages_clean", scheme="s3a")
    spark.read.parquet(src).createOrReplaceTempView("tournages")

    fs = config.filesystem()
    for name, sql in parse_queries(open(SQL_FILE, encoding="utf-8").read()):
        t0 = time.time()
        res = spark.sql(sql).cache()
        n = res.count()
        res.coalesce(1).write.mode("overwrite").parquet(config.path("curated", name, scheme="s3a"))
        # copie CSV unique, lisible directement depuis l'explorateur S3 d'Onyxia
        pdf = res.toPandas()
        with fs.open(config.strip_scheme(config.path("curated", f"{name}.csv")), "w") as f:
            pdf.to_csv(f, index=False)
        print(f"[analysis] {name}: {n} lignes en {time.time()-t0:.2f}s")
        print(pdf.head(10).to_string(index=False))
    spark.stop()


if __name__ == "__main__":
    main()
