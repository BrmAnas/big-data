"""Création de la SparkSession, configurée pour le S3 (MinIO) d'Onyxia.

Dans un service Onyxia « jupyter-pyspark » ou « vscode-pyspark », Spark est déjà
préconfiguré ; les options ci-dessous ne font que le garantir à partir des
variables d'environnement injectées par Onyxia.
"""
import os

from pyspark.sql import SparkSession

import config


def get_spark(app: str, local: bool = False) -> SparkSession:
    """local=True force Spark en mode local (utilisé par le benchmark, pour comparer
    les moteurs sur une seule machine et lire des fichiers du disque local)."""
    # ANSI désactivé : une date ou un nombre mal formé devient NULL au lieu de faire échouer le job
    b = SparkSession.builder.appName(app).config("spark.sql.ansi.enabled", "false")
    if not config.LOCAL_BASE and not local:
        b = (
            b.config("spark.hadoop.fs.s3a.endpoint", config.s3_endpoint())
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.access.key", os.environ.get("AWS_ACCESS_KEY_ID", ""))
            .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("AWS_SECRET_ACCESS_KEY", ""))
        )
        if os.environ.get("AWS_SESSION_TOKEN"):
            b = (
                b.config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
                .config(
                    "spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
                )
            )
    if config.LOCAL_BASE or local:
        b = b.master("local[*]").config("spark.sql.shuffle.partitions", "4")
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
