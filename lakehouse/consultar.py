#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Consulta la tabla Iceberg ``itaca.calificaciones`` (práctica 08, paso 3).

Muestra cuántas filas tiene la tabla y las calificaciones de un alumno (por
defecto, el de la corrección de la práctica). El filtro se pasa a Iceberg
(``row_filter``), que solo lee los ficheros que pueden contener ese NIA.

Uso:
    python lakehouse/consultar.py
    python lakehouse/consultar.py --nia 753bffb81a
    python lakehouse/consultar.py --snapshot <id>     # la tabla tal como estaba en ese snapshot

Termina con código 0 si todo va bien y 1 si hay un error.
"""

from __future__ import annotations

import argparse
import logging
import sys
from typing import List, Optional

import pandas as pd
from botocore.exceptions import BotoCoreError, ClientError
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import EqualTo

from catalogo import FILA_CORREGIDA, TABLA, ErrorDataLake, configurar_logging, obtener_catalogo

logger = logging.getLogger("consultar")


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Consulta itaca.calificaciones")
    parser.add_argument("--nia", default=FILA_CORREGIDA["nia"],
                        help="NIA seudonimizado del alumno (por defecto, el de la corrección)")
    parser.add_argument("--snapshot", type=int, help="id de snapshot (time travel)")
    args = parser.parse_args(argv)
    configurar_logging()

    try:
        tabla = obtener_catalogo().load_table(TABLA)
        if args.snapshot is not None and tabla.snapshot_by_id(args.snapshot) is None:
            logger.error("La tabla no tiene el snapshot %d (ver python lakehouse/historial.py)",
                         args.snapshot)
            return 1
        snapshot = args.snapshot or tabla.current_snapshot().snapshot_id
        total = tabla.scan(snapshot_id=snapshot).to_arrow().num_rows
        df = tabla.scan(row_filter=EqualTo("nia", args.nia),
                        snapshot_id=snapshot).to_pandas()
    except NoSuchTableError:
        logger.error("No existe la tabla %s. Créala con: python lakehouse/crear_tabla.py", TABLA)
        return 1
    except ErrorDataLake as exc:
        logger.error("%s", exc)
        return 1
    except (ClientError, BotoCoreError, OSError) as exc:
        logger.error("Error de acceso a MinIO: %s", exc)
        return 1

    logger.info("%s en el snapshot %d: %d filas", TABLA, snapshot, total)
    if df.empty:
        logger.warning("El NIA %s no tiene calificaciones en ese snapshot", args.nia)
        return 0
    df = df.sort_values(["curso", "modulo", "evaluacion"])
    with pd.option_context("display.width", 200):
        logger.info("Calificaciones del NIA %s (%d filas):\n%s", args.nia, len(df),
                    df.to_string(index=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
