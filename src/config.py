"""Configuration commune du pipeline.

Sur Onyxia, les identifiants S3 sont injectés automatiquement dans chaque service
(AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN, AWS_S3_ENDPOINT).
Le bucket personnel porte le nom de l'identifiant Onyxia (idep).

Variables surchargeables :
  BUCKET        bucket S3 (défaut : $USER, c'est-à-dire l'idep Onyxia)
  PROJECT_PREFIX préfixe du projet dans le bucket (défaut : bigdata_project)
  LOCAL_BASE    si défini, le pipeline lit/écrit sur le disque local au lieu de S3 (tests)
"""
import os

def _default_bucket() -> str:
    """Sur l'Onyxia Adaltas, le bucket porte le nom du namespace : user-<login>-ece.
    (VAULT_TOP_DIR contient la même valeur.) Surchargeable par la variable BUCKET."""
    if os.environ.get("VAULT_TOP_DIR"):
        return os.environ["VAULT_TOP_DIR"]
    try:
        return open("/var/run/secrets/kubernetes.io/serviceaccount/namespace").read().strip()
    except OSError:
        return os.environ.get("USER", "local")


BUCKET = os.environ.get("BUCKET") or _default_bucket()
PREFIX = os.environ.get("PROJECT_PREFIX", "bigdata_project")
LOCAL_BASE = os.environ.get("LOCAL_BASE")  # ex : /tmp/bdp (tests hors cluster)

SOURCE_URL = (
    "https://opendata.paris.fr/api/explore/v2.1/catalog/datasets/"
    "lieux-de-tournage-a-paris/exports/csv"
)
# geo_shape est retiré à l'export : il duplique coord_x/coord_y et ferait dépasser 5 Mo.
SOURCE_PARAMS = {
    "delimiter": ";",
    "select": "id_lieu,annee_tournage,type_tournage,nom_tournage,nom_realisateur,"
              "nom_producteur,adresse_lieu,ardt_lieu,date_debut,date_fin,coord_x,coord_y",
}
RAW_FILE = "lieux_de_tournage.csv"
MAX_RAW_BYTES = 5 * 1000 * 1000      # limite du sujet : 5 Mo
MIN_RAW_BYTES = 1 * 1000 * 1000      # 1 Mo


def base_uri(scheme: str = "s3") -> str:
    """Racine du projet. scheme='s3a' pour Spark, 's3' pour s3fs/pandas."""
    if LOCAL_BASE:
        return LOCAL_BASE.rstrip("/")
    return f"{scheme}://{BUCKET}/{PREFIX}"


def path(zone: str, name: str = "", scheme: str = "s3") -> str:
    """zone : raw | processed | curated | reports"""
    p = f"{base_uri(scheme)}/{zone}"
    return f"{p}/{name}" if name else p


def s3_endpoint() -> str:
    ep = os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")
    return ep if ep.startswith("http") else f"https://{ep}"


def filesystem():
    """Système de fichiers (s3fs sur Onyxia, local sinon)."""
    if LOCAL_BASE:
        import fsspec
        return fsspec.filesystem("file")
    import s3fs
    # adressage « path » : requis par les S3 compatibles hors AWS (MinIO, SeaweedFS…)
    return s3fs.S3FileSystem(client_kwargs={"endpoint_url": s3_endpoint()},
                             config_kwargs={"s3": {"addressing_style": "path"}})


def strip_scheme(p: str) -> str:
    for s in ("s3a://", "s3://"):
        if p.startswith(s):
            return p[len(s):]
    return p
