"""Petits utilitaires S3 (remplacent le client mc, absent de l'Onyxia Adaltas).

  python3 src/s3_tools.py ls                  -> contenu du projet sur S3, avec tailles
  python3 src/s3_tools.py download out/       -> copie reports/, curated/*.csv et raw/_latest.json dans out/
"""
import os
import sys

import config


def main():
    fs = config.filesystem()
    root = config.strip_scheme(config.base_uri())
    cmd = sys.argv[1] if len(sys.argv) > 1 else "ls"
    print(f"namespace bucket={config.BUCKET} racine=s3://{root}")
    if cmd == "ls":
        for p, info in sorted(fs.find(root, detail=True).items()):
            print(f"{info.get('size', 0):>12,}  {p}")
    elif cmd == "download":
        out = sys.argv[2] if len(sys.argv) > 2 else "out"
        os.makedirs(out, exist_ok=True)
        fs.get(f"{root}/reports/", f"{out}/reports/", recursive=True)
        for p in fs.glob(f"{root}/curated/*.csv"):
            fs.get(p, f"{out}/{p.split('/')[-1]}")
        fs.get(f"{root}/raw/_latest.json", f"{out}/_latest.json")
        print(f"OK -> {out}/")


if __name__ == "__main__":
    main()
