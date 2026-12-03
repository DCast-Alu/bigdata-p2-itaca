#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Crea la tabla Iceberg ``itaca.calificaciones`` desde la zona trusted (práctica 08, paso 2).

Lee de MinIO el Parquet de trusted del curso 2025-26 (generado con datalake/generar_trusted.py):
    s3://datalake/trusted/itaca-bd/calificaciones/anyo=2025/part-00000.parquet
crea la tabla con su mismo esquema y le añade (append) todas las filas, lo que
genera el primer snapshot. Los datos y metadatos de la tabla quedan en
    s3://datalake/lakehouse/itaca-bd/itaca/calificaciones/{data,metadata}/

El Parquet se lee en memoria (no hace falta el fichero temporal del enunciado).

Es idempotente: si la tabla ya existe y tiene datos, no vuelve a añadirlos (un
segundo append duplicaría todas las filas). Para empezar de cero (por ejemplo,
para repetir la práctica entera) usa ``--recrear``: borra la tabla del catálogo y
sus ficheros de ``lakehouse/`` y la vuelve a crear. Trusted no se toca nunca.

Uso:
    python lakehouse/crear_tabla.py
    python lakehouse/crear_tabla.py --recrear
    python lakehouse/crear_tabla.py --anyo 2024     # otra partición de trusted

Termina con código 0 si todo va bien, 1 si hay un error y 130 si se interrumpe.
"""

from __future__ import annotations

import argparse
import logging
import sys
from typing import List, Optional

import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import BotoCoreError, ClientError
from pyiceberg.exceptions import NoSuchTableError
from sqlalchemy.exc import SQLAlchemyError

from catalogo import (BUCKET, PROYECTO, TABLA, ErrorDataLake, configurar_logging, crear_cliente,
                      obtener_catalogo)

logger = logging.getLogger("crear_tabla")


def leer_trusted(s3, anyo: str) -> pa.Table:
    """Descarga el Parquet de trusted de ese año y lo devuelve como tabla Arrow."""
    clave = f"trusted/{PROYECTO}/calificaciones/anyo={anyo}/part-00000.parquet"
    try:
        cuerpo = s3.get_object(Bucket=BUCKET, Key=clave)["Body"].read()
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            raise ErrorDataLake(f"No existe s3://{BUCKET}/{clave}. Genera antes la zona trusted: "
                                "python datalake/generar_trusted.py") from exc
        raise
    tabla_arrow = pq.read_table(pa.BufferReader(cuerpo))
    # Los metadatos de pandas (índice, dtypes) no pintan nada en Iceberg.
    tabla_arrow = tabla_arrow.replace_schema_metadata(None)
    logger.info("Leído s3://%s/%s: %d filas, %d columnas, %s bytes", BUCKET, clave,
                tabla_arrow.num_rows, tabla_arrow.num_columns, f"{len(cuerpo):,}")
    return tabla_arrow


def borrar_tabla(catalogo, s3) -> None:
    """Quita la tabla del catálogo y borra sus ficheros de lakehouse/ en MinIO."""
    try:
        tabla = catalogo.load_table(TABLA)
    except NoSuchTableError:
        logger.info("--recrear: la tabla %s no existía", TABLA)
        return
    ubicacion = tabla.location()                       # s3://datalake/lakehouse/itaca-bd/itaca/calificaciones
    prefijo = ubicacion.split(f"s3://{BUCKET}/", 1)[1].rstrip("/") + "/"
    catalogo.drop_table(TABLA)                         # el catálogo SQL no borra ficheros
    borrados = 0
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefijo):
        claves = [{"Key": o["Key"]} for o in pagina.get("Contents", [])]
        if claves:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": claves})
            borrados += len(claves)
    logger.info("--recrear: tabla %s eliminada del catálogo y %d ficheros borrados de %s",
                TABLA, borrados, ubicacion)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Crea la tabla Iceberg itaca.calificaciones")
    parser.add_argument("--anyo", default="2025",
                        help="partición anyo= de trusted que se carga (por defecto 2025, curso 2025-26)")
    parser.add_argument("--recrear", action="store_true",
                        help="borra la tabla y sus ficheros y la crea de nuevo")
    args = parser.parse_args(argv)
    configurar_logging()

    try:
        catalogo = obtener_catalogo()
        s3 = crear_cliente()
        if args.recrear:
            borrar_tabla(catalogo, s3)

        tabla_arrow = leer_trusted(s3, args.anyo)
        # Se comprueba antes de crear: create_table_if_not_exists escribe un metadata.json
        # aunque la tabla ya exista, y dejaría un fichero huérfano en MinIO cada vez.
        if catalogo.table_exists(TABLA):
            tabla = catalogo.load_table(TABLA)
        else:
            tabla = catalogo.create_table(TABLA, schema=tabla_arrow.schema)

        if tabla.current_snapshot() is not None:
            filas = tabla.scan().to_arrow().num_rows
            logger.warning("La tabla %s ya existe con %d filas (snapshot actual %d): no se "
                           "vuelve a cargar para no duplicar. Usa --recrear para empezar de cero.",
                           TABLA, filas, tabla.current_snapshot().snapshot_id)
            return 0

        tabla.append(tabla_arrow)

        # Validación: lo que devuelve Iceberg tiene que cuadrar con el Parquet de trusted.
        releida = tabla.scan().to_arrow()
        if releida.num_rows != tabla_arrow.num_rows or releida.column_names != tabla_arrow.column_names:
            logger.error("La tabla no cuadra con trusted: %d filas / %s frente a %d / %s",
                         releida.num_rows, releida.column_names,
                         tabla_arrow.num_rows, tabla_arrow.column_names)
            return 1

        logger.info("Tabla %s creada en %s", TABLA, tabla.location())
        logger.info("Esquema:\n%s", tabla.schema())
        logger.info("Registros cargados: %d", releida.num_rows)
        logger.info("Snapshot inicial: %d", tabla.current_snapshot().snapshot_id)
        return 0

    except ErrorDataLake as exc:
        logger.error("%s", exc)
        return 1
    except (ClientError, BotoCoreError, OSError) as exc:   # OSError: errores de S3 de pyarrow
        logger.error("Error de acceso a MinIO: %s", exc)
        return 1
    except SQLAlchemyError as exc:
        logger.error("Error en el catálogo SQLite (%s): %s", "lakehouse/catalogo.db", exc)
        return 1
    except KeyboardInterrupt:
        logger.warning("Interrumpido. Si la tabla quedó a medias, repite con --recrear.")
        return 130


if __name__ == "__main__":
    sys.exit(main())
