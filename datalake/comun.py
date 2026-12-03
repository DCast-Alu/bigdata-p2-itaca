#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Utilidades comunes del Data Lake (Bloque 3): cliente S3 de MinIO y comprobaciones.

Lo usan ``subir_raw.py``, ``generar_trusted.py`` y los scripts de ``lakehouse/``.
Es el mismo módulo que en el P1 (MinIO compartido), con el prefijo ``itaca-bd``.

La contraseña se lee de la variable MINIO_PASSWORD (o del fichero ``.env`` de la
raíz del proyecto, que no se versiona). El endpoint se puede cambiar con
MINIO_ENDPOINT (por defecto ``http://localhost:9000``).
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

import boto3
from botocore.client import BaseClient, Config
from botocore.exceptions import ClientError
from botocore.exceptions import ConnectionError as ErrorConexionBotocore
from dotenv import load_dotenv

RAIZ_PROYECTO = Path(__file__).resolve().parents[1]
FICHERO_ENV = RAIZ_PROYECTO / ".env"

ENDPOINT_POR_DEFECTO = "http://localhost:9000"
USUARIO_MINIO = "admin"
BUCKET = "datalake"
PROYECTO = "itaca-bd"  # prefijo del P2 dentro de cada zona: raw/itaca-bd/..., trusted/itaca-bd/...

logger = logging.getLogger("datalake")


class ErrorDataLake(Exception):
    """Error de configuración o de conexión con MinIO, con un mensaje para el usuario."""


def configurar_logging() -> None:
    """Formato de logging común a los scripts del Data Lake."""
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
                        datefmt="%H:%M:%S")


def crear_cliente() -> BaseClient:
    """Crea el cliente boto3 de MinIO con la contraseña de ``.env``.

    Lanza ErrorDataLake si falta MINIO_PASSWORD.
    """
    load_dotenv(FICHERO_ENV)
    password = os.getenv("MINIO_PASSWORD")
    if not password:
        raise ErrorDataLake(f"Falta MINIO_PASSWORD. Añádela a {FICHERO_ENV} "
                            "(ver .env.example).")
    endpoint = os.getenv("MINIO_ENDPOINT", ENDPOINT_POR_DEFECTO)
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=USUARIO_MINIO,
        aws_secret_access_key=password,
        config=Config(signature_version="s3v4",
                      connect_timeout=5,
                      retries={"max_attempts": 2}),
        region_name="us-east-1",
    )


def comprobar_bucket(s3: BaseClient, bucket: str = BUCKET) -> None:
    """Comprueba que MinIO responde, que las credenciales valen y que el bucket existe.

    Traduce los errores de botocore a un ErrorDataLake con la solución.
    """
    endpoint = s3.meta.endpoint_url
    try:
        s3.head_bucket(Bucket=bucket)
    except ErrorConexionBotocore as exc:   # endpoint caído, timeout, conexión rechazada
        raise ErrorDataLake(f"No se puede conectar con MinIO en {endpoint}. ¿Está arrancado? "
                            "→ docker compose up -d minio") from exc
    except ClientError as exc:
        codigo = exc.response.get("Error", {}).get("Code", "")
        if codigo in ("404", "NoSuchBucket"):
            raise ErrorDataLake(f"El bucket '{bucket}' no existe. Créalo con: "
                                f"docker compose run --rm mc mb local/{bucket}") from exc
        if codigo in ("403", "InvalidAccessKeyId", "SignatureDoesNotMatch", "AccessDenied"):
            raise ErrorDataLake("MinIO rechaza las credenciales: revisa MINIO_PASSWORD en .env "
                                "(tiene que ser la del contenedor bigdata-minio, la misma que en el P1).") from exc
        raise ErrorDataLake(f"Error de MinIO al comprobar el bucket '{bucket}': {exc}") from exc


def existe_objeto(s3: BaseClient, clave: str, bucket: str = BUCKET):
    """Devuelve la cabecera (head_object) del objeto, o None si no existe."""
    try:
        return s3.head_object(Bucket=bucket, Key=clave)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            return None
        raise
