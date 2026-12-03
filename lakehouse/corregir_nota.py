#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Simula la corrección de una nota tras una reclamación con un upsert (práctica 08, paso 4).

La calificación que se corrige está en ``catalogo.FILA_CORREGIDA``: un 8 que pasa a
``NOTA_CORREGIDA`` (9). ``upsert`` con ``join_cols=CLAVE`` funciona como un
``MERGE INTO ... ON (nia, anyo, curso, modulo, evaluacion)``: actualiza la
fila si la clave existe y la inserta si no. Iceberg no modifica el Parquet
original: escribe ficheros nuevos y un snapshot nuevo, así que la versión
anterior sigue disponible (ver historial.py).

Antes del upsert se comprueba que la clave identifica exactamente una fila: en
trusted no se han quitado duplicados (eso lo hará Spark en el Bloque 4) y hay
claves repetidas; un upsert sobre una clave repetida las fundiría en una.

Es idempotente: si la nota ya está corregida, no hace nada (no crea snapshot).

Uso:
    python lakehouse/corregir_nota.py

Termina con código 0 si todo va bien, 1 si hay un error y 130 si se interrumpe.
"""

from __future__ import annotations

import logging
import sys

import pyarrow as pa
from botocore.exceptions import BotoCoreError, ClientError
from pyiceberg.exceptions import CommitFailedException, NoSuchTableError

from catalogo import (CLAVE, FILA_CORREGIDA, NOTA_CORREGIDA, TABLA, ErrorDataLake,
                      configurar_logging, filtro_fila, obtener_catalogo)

logger = logging.getLogger("corregir_nota")


def main() -> int:
    configurar_logging()
    try:
        tabla = obtener_catalogo().load_table(TABLA)
        snapshot_antes = tabla.current_snapshot().snapshot_id

        filas = tabla.scan(row_filter=filtro_fila()).to_arrow()
        clave_txt = ", ".join(f"{c}={FILA_CORREGIDA[c]}" for c in CLAVE)
        if filas.num_rows != 1:
            logger.error("La clave (%s) tiene %d filas en la tabla; tiene que ser exactamente 1",
                         clave_txt, filas.num_rows)
            return 1

        actual = filas.to_pylist()[0]
        if actual["nota"] == NOTA_CORREGIDA:
            logger.info("La nota ya está corregida (%s); no se hace nada. Snapshot actual: %d",
                        NOTA_CORREGIDA, snapshot_antes)
            return 0

        nueva = dict(actual)
        nueva["nota"] = NOTA_CORREGIDA
        correccion = pa.Table.from_pylist([nueva], schema=tabla.schema().as_arrow())

        logger.info("Reclamación de %s", clave_txt)
        logger.info("  nota: %s → %s", actual["nota"], nueva["nota"])

        resultado = tabla.upsert(correccion, join_cols=CLAVE)
        logger.info("Upsert: %d filas actualizadas, %d insertadas",
                    resultado.rows_updated, resultado.rows_inserted)

        # Validación: la fila corregida es única y tiene la nota nueva; el total no cambia.
        despues = tabla.scan(row_filter=filtro_fila()).to_arrow().to_pylist()
        total_antes = tabla.scan(snapshot_id=snapshot_antes).to_arrow().num_rows
        total_despues = tabla.scan().to_arrow().num_rows
        if (resultado.rows_updated != 1 or resultado.rows_inserted != 0 or len(despues) != 1
                or despues[0]["nota"] != NOTA_CORREGIDA or total_antes != total_despues):
            logger.error("La corrección no ha quedado bien: %s (filas %d → %d)",
                         despues, total_antes, total_despues)
            return 1

        logger.info("Filas de la tabla: %d antes y %d después", total_antes, total_despues)
        logger.info("Snapshot anterior: %d", snapshot_antes)
        logger.info("Nuevo snapshot:    %d", tabla.current_snapshot().snapshot_id)
        return 0

    except NoSuchTableError:
        logger.error("No existe la tabla %s. Créala con: python lakehouse/crear_tabla.py", TABLA)
        return 1
    except ErrorDataLake as exc:
        logger.error("%s", exc)
        return 1
    except CommitFailedException as exc:
        logger.error("Otro proceso ha cambiado la tabla a la vez; repite el script: %s", exc)
        return 1
    except (ClientError, BotoCoreError, OSError) as exc:
        logger.error("Error de acceso a MinIO: %s", exc)
        return 1
    except KeyboardInterrupt:
        logger.warning("Interrumpido. Iceberg es atómico: o se ha confirmado el snapshot "
                       "nuevo o la tabla sigue como estaba.")
        return 130


if __name__ == "__main__":
    sys.exit(main())
