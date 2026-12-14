"""Étape 5 — Mesures pour justifier les choix techniques (section « alternatives » du rapport).

Même requête (nb de lieux par arrondissement et année) exécutée avec :
  pandas, DuckDB, Spark   x   format CSV ou Parquet   x   volume x1, x10, x100
Le volume x100 simule « un dataset 100 fois plus gros » (copies du brut empilées).
Chaque mesure = médiane de N répétitions. Résultats : reports/benchmark.csv (+ .png).

Usage : python src/05_benchmark.py [--scales 1 10 100] [--reps 3] [--no-spark]
"""
import argparse
import datetime as dt
import json
import os
import platform
import statistics
import tempfile
import time

import duckdb
import pandas as pd

import config


def timeit(fn, reps):
    out = []
    for _ in range(reps):
        t = time.perf_counter()
        fn()
        out.append(time.perf_counter() - t)
    return statistics.median(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scales", type=int, nargs="+", default=[1, 10, 100])
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--engines", nargs="+", default=["pandas", "duckdb", "spark"],
                    help="moteurs à mesurer ; lancer Spark dans un processus séparé limite la mémoire")
    a = ap.parse_args()
    fs = config.filesystem()
    work = tempfile.mkdtemp(prefix="bench_")

    with fs.open(config.strip_scheme(config.path("raw", "_latest.json"))) as f:
        raw_key = json.load(f)["s3_path"]
    raw_local = os.path.join(work, "raw.csv")
    fs.get(raw_key, raw_local)
    raw_bytes = open(raw_local, "rb").read()
    header, body = raw_bytes.split(b"\n", 1)
    n_base = body.count(b"\n")
    duckdb.sql("SET memory_limit='300MB'; SET threads=2")

    spark = None
    if "spark" in a.engines:
        from spark_session import get_spark
        spark = get_spark("bdp-05-benchmark", local=True)  # même machine que pandas/DuckDB

    rows = []
    for k in a.scales:
        # fichiers ×k générés en flux (sans tout charger en mémoire : le service est
        # limité à ~2 Gi et a déjà été tué une fois par manque de mémoire)
        csv = os.path.join(work, f"x{k}.csv")
        pq = os.path.join(work, f"x{k}.parquet")
        with open(csv, "wb") as f:
            f.write(header + b"\n")
            for _ in range(k):
                f.write(body if body.endswith(b"\n") else body + b"\n")
        duckdb.sql(f"COPY (SELECT * FROM read_csv('{csv}', delim=';', header=true, all_varchar=true)) "
                   f"TO '{pq}' (FORMAT parquet)")
        n_rows = n_base * k
        sizes = {"csv": os.path.getsize(csv), "parquet": os.path.getsize(pq)}

        def pandas_csv():
            d = pd.read_csv(csv, sep=";", usecols=["ardt_lieu", "annee_tournage"], dtype=str)
            return d.groupby(["ardt_lieu", "annee_tournage"]).size()

        def pandas_pq():
            d = pd.read_parquet(pq, columns=["ardt_lieu", "annee_tournage"])
            return d.groupby(["ardt_lieu", "annee_tournage"]).size()

        q = "SELECT ardt_lieu, annee_tournage, count(*) FROM {} GROUP BY 1, 2"

        def duck_csv():
            return duckdb.sql(q.format(f"read_csv('{csv}', delim=';', header=true, all_varchar=true)")).fetchall()

        def duck_pq():
            return duckdb.sql(q.format(f"read_parquet('{pq}')")).fetchall()

        tests = [t for t in [("pandas", "csv", pandas_csv), ("pandas", "parquet", pandas_pq),
                             ("duckdb", "csv", duck_csv), ("duckdb", "parquet", duck_pq)]
                 if t[0] in a.engines]
        if spark:
            def spark_csv():
                return (spark.read.option("header", True).option("sep", ";").csv("file://" + csv)
                        .groupBy("ardt_lieu", "annee_tournage").count().collect())

            def spark_pq():
                return spark.read.parquet("file://" + pq).groupBy("ardt_lieu", "annee_tournage").count().collect()
            tests += [("spark", "csv", spark_csv), ("spark", "parquet", spark_pq)]

        for engine, fmt, fn in tests:
            fn()  # échauffement (JVM, cache disque)
            s = timeit(fn, a.reps)
            rows.append({"scale": k, "rows": n_rows, "engine": engine, "format": fmt,
                         "file_mb": round(sizes[fmt] / 1e6, 2), "median_s": round(s, 4)})
            print(rows[-1])
        for f_ in (csv, pq):  # libère le disque avant le volume suivant
            os.remove(f_)

    res = pd.DataFrame(rows)
    bench_key = config.strip_scheme(config.path("reports", "benchmark.csv"))
    if fs.exists(bench_key):  # fusion avec les moteurs mesurés par un autre processus
        old = pd.read_csv(fs.open(bench_key))
        res = pd.concat([old[~old["engine"].isin(a.engines)], res], ignore_index=True)
    meta = {"run_at": dt.datetime.now().astimezone().isoformat(), "host": platform.node(),
            "cpu": os.cpu_count(), "reps": a.reps}
    print(meta)
    with fs.open(bench_key, "w") as f:
        res.to_csv(f, index=False)
    with fs.open(config.strip_scheme(config.path("reports", "benchmark_meta.json")), "w") as f:
        json.dump(meta, f, indent=2)

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        fig, ax = plt.subplots(figsize=(6, 3.2))
        for (eng, fmt), g in res.groupby(["engine", "format"]):
            ax.plot(g["scale"], g["median_s"], marker="o", label=f"{eng} / {fmt}")
        ax.set_xscale("log"); ax.set_yscale("log")
        ax.set_xlabel("Volume (x données brutes)"); ax.set_ylabel("Temps médian (s)")
        ax.legend(fontsize=7, ncol=2); ax.grid(alpha=.3)
        fig.tight_layout()
        png = os.path.join(work, "benchmark.png")
        fig.savefig(png, dpi=150)
        fs.put(png, config.strip_scheme(config.path("reports", "benchmark.png")))
    except Exception as e:  # le graphique est optionnel
        print("graphique non généré :", e)
    print(res.pivot_table(index=["engine", "format"], columns="scale", values="median_s"))
    if spark:
        spark.stop()


if __name__ == "__main__":
    main()
