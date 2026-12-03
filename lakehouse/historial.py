#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Historial de versiones y time travel de ``itaca.calificaciones`` (práctica 08, paso 5).

1. Recorre ``tabla.history()`` y muestra cada snapshot con su fecha, la operación
   que lo creó (append, overwrite, delete) y las filas y ficheros añadidos o borrados.
2. Consulta la calificación corregida en el snapshot inicial (time travel) y en el
   actual, y comprueba que la nota ha cambiado de la original a la corregida.

Uso:
    python lakehouse/historial.py

Termina con código 0 si todo va bien y 1 si hay un error o el time travel no cuadra.
"""

from __future__ import annotations

import logging
import sys
from datetime import datetime

import pandas as pd
from botocore.exceptions import BotoCoreError, ClientError
from pyiceberg.exceptions import NoSuchTableError

from catalogo import (FILA_CORREGIDA, NOTA_CORREGIDA, TABLA, ErrorDataLake, configurar_logging,
                      filtro_fila, obtener_catalogo)

logger = logging.getLogger("historial")
COLUMNAS = ["modulo", "evaluacion", "nota"]


def describir_snapshot(tabla, snapshot_id: int) -> str:
    """Operación y cifras del resumen de un snapshot."""
    snapshot = tabla.snapshot_by_id(snapshot_id)
    resumen = snapshot.summary
    datos = resumen.additional_properties if resumen else {}
    operacion = resumen.operation.value if resumen else "?"
    return (f"{operacion:<9} +{datos.get('added-records', '0')} filas "
            f"-{datos.get('deleted-records', '0')} filas | "
            f"+{datos.get('added-data-files', '0')} ficheros "
            f"-{datos.get('deleted-data-files', '0')} ficheros | "
            f"total {datos.get('total-records', '?')} filas en "
            f"{datos.get('total-data-files', '?')} ficheros")


def main() -> int:
    configurar_logging()
    try:
        tabla = obtener_catalogo().load_table(TABLA)
        historia = tabla.history()
        if not historia:
            logger.error("La tabla %s no tiene snapshots", TABLA)
            return 1

        logger.info("Historial de %s (%d snapshots):", TABLA, len(historia))
        for i, entrada in enumerate(historia):
            fecha = datetime.fromtimestamp(entrada.timestamp_ms / 1000).strftime("%d/%m/%Y %H:%M:%S")
            logger.info("  %d. %s  %d  %s", i, fecha, entrada.snapshot_id,
                        describir_snapshot(tabla, entrada.snapshot_id))

        snapshot_inicial = historia[0].snapshot_id
        antes = tabla.scan(row_filter=filtro_fila(), snapshot_id=snapshot_inicial).to_pandas()
        ahora = tabla.scan(row_filter=filtro_fila()).to_pandas()
    except NoSuchTableError:
        logger.error("No existe la tabla %s. Créala con: python lakehouse/crear_tabla.py", TABLA)
        return 1
    except ErrorDataLake as exc:
        logger.error("%s", exc)
        return 1
    except (ClientError, BotoCoreError, OSError) as exc:
        logger.error("Error de acceso a MinIO: %s", exc)
        return 1

    logger.info("Calificación reclamada: NIA %s, curso %s, módulo %s, evaluación %s",
                FILA_CORREGIDA["nia"], FILA_CORREGIDA["curso"],
                FILA_CORREGIDA["modulo"], FILA_CORREGIDA["evaluacion"])
    with pd.option_context("display.width", 200):
        logger.info("Time travel al snapshot inicial (%d):\n%s", snapshot_inicial,
                    antes[COLUMNAS].to_string(index=False))
        logger.info("Snapshot actual (%d):\n%s", tabla.current_snapshot().snapshot_id,
                    ahora[COLUMNAS].to_string(index=False))

    # Validación: una fila en cada versión, y la nota pasa de la original a la corregida.
    if len(antes) != 1 or len(ahora) != 1:
        logger.error("Se esperaba 1 fila en cada versión y hay %d y %d", len(antes), len(ahora))
        return 1
    nota_antes, nota_ahora = antes.at[0, "nota"], ahora.at[0, "nota"]
    if len(historia) < 2 or nota_ahora != NOTA_CORREGIDA or nota_antes == nota_ahora:
        logger.error("El time travel no muestra la corrección (nota %s → %s, %d snapshots). "
                     "¿Has ejecutado python lakehouse/corregir_nota.py?",
                     nota_antes, nota_ahora, len(historia))
        return 1
    logger.info("Time travel correcto: la nota era %s en el snapshot inicial y ahora es %s",
                nota_antes, nota_ahora)
    return 0


if __name__ == "__main__":
    sys.exit(main())
