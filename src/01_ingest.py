"""Étape 1 — Ingestion : télécharge le CSV source et le dépose tel quel dans raw/ sur S3.

Écrit aussi un manifeste (URL, date, taille, sha256, nb de lignes) pour la traçabilité.
Échoue si la taille brute sort de l'intervalle 1–5 Mo imposé par le sujet.

Usage : python src/01_ingest.py [--from-file chemin_local.csv]
"""
import argparse
import datetime as dt
import getpass
import hashlib
import json
import socket
import sys

import config


def download() -> bytes:
    import requests
    r = requests.get(config.SOURCE_URL, params=config.SOURCE_PARAMS, timeout=120)
    r.raise_for_status()
    return r.content


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from-file", help="utiliser un CSV déjà téléchargé au lieu de l'API")
    args = ap.parse_args()

    started = dt.datetime.now().astimezone()
    data = open(args.from_file, "rb").read() if args.from_file else download()
    size = len(data)
    n_lines = data.count(b"\n")
    sha = hashlib.sha256(data).hexdigest()

    print(f"[ingest] {started:%Y-%m-%d %H:%M:%S %Z} user={getpass.getuser()} host={socket.gethostname()}")
    print(f"[ingest] taille={size} octets ({size/1e6:.2f} Mo) lignes={n_lines} sha256={sha[:16]}…")
    if not (config.MIN_RAW_BYTES <= size <= config.MAX_RAW_BYTES):
        sys.exit(f"[ingest] ERREUR : taille hors limites 1–5 Mo ({size} octets)")

    fs = config.filesystem()
    day = started.strftime("%Y-%m-%d")
    raw_key = config.strip_scheme(config.path("raw", f"ingest_date={day}/{config.RAW_FILE}"))
    fs.makedirs(raw_key.rsplit("/", 1)[0], exist_ok=True)
    with fs.open(raw_key, "wb") as f:
        f.write(data)

    manifest = {
        "dataset": "Lieux de tournage à Paris",
        "source_url": config.SOURCE_URL,
        "source_params": config.SOURCE_PARAMS,
        "license": "ODbL (Ville de Paris)",
        "downloaded_at": started.isoformat(),
        "downloaded_by": getpass.getuser(),
        "bytes": size,
        "lines_including_header": n_lines,
        "sha256": sha,
        "s3_path": raw_key,
    }
    with fs.open(raw_key.rsplit("/", 1)[0] + "/_manifest.json", "w") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)
    # pointeur vers la dernière ingestion, lu par les étapes suivantes
    with fs.open(config.strip_scheme(config.path("raw", "_latest.json")), "w") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)
    print(f"[ingest] OK -> {raw_key}")


if __name__ == "__main__":
    main()
