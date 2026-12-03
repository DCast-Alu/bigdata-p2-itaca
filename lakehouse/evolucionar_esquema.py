#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Evolución de esquema de ``itaca.calificaciones`` (práctica 08, paso 6).

Añade la columna opcional ``revisada`` (boolean) para marcar las notas que han
pasado por una reclamación. En Iceberg es un cambio solo de metadatos: se escribe
un ``metadata.json`` nuevo con el esquema ampliado, pero no se reescribe ningún
Parquet ni se crea un snapshot. Las filas que ya existían devuelven ``revisada``
nula, porque sus ficheros no tienen esa columna (Iceberg las enlaza por id de
campo, no por posición ni por nombre).

El script lo comprueba: mide el tiempo de la operación, compara la lista de
ficheros de datos y el snapshot actual antes y después, y cuenta los nulos.

Es idempotente: si la columna ya existe, no la vuelve a añadir y solo comprueba.

Uso:
    python lakehouse/evolucionar_esquema.py

Termina con código 0 si todo va bien y 1 si hay un error o la comprobación falla.
"""

from __future__ import annotations

import logging
import sys
import time

from botocore.exceptions import BotoCoreError, ClientError
from pyiceberg.exceptions import CommitFailedException, NoSuchTableError
from pyiceberg.types import BooleanType

from catalogo import TABLA, ErrorDataLake, configurar_logging, obtener_catalogo

logger = logging.getLogger("evolucionar_esquema")
COLUMNA = "revisada"


def ficheros_de_datos(tabla) -> set:
    """Rutas de los Parquet que forman el snapshot actual."""
    return set(tabla.inspect.files()["file_path"].to_pylist())


def main() -> int:
    configurar_logging()
    try:
        tabla = obtener_catalogo().load_table(TABLA)
        snapshot_antes = tabla.current_snapshot().snapshot_id
        ficheros_antes = ficheros_de_datos(tabla)

        if COLUMNA in tabla.schema().column_names:
            logger.info("La columna '%s' ya existe; no se cambia el esquema", COLUMNA)
        else:
            inicio = time.perf_counter()
            with tabla.update_schema() as cambio:
                cambio.add_column(COLUMNA, BooleanType(), required=False,
                                  doc="Nota revisada tras una reclamación")
            logger.info("Columna '%s' añadida en %.3f s", COLUMNA, time.perf_counter() - inicio)

        logger.info("Esquema actual:\n%s", tabla.schema())

        snapshot_despues = tabla.current_snapshot().snapshot_id
        ficheros_despues = ficheros_de_datos(tabla)
        datos = tabla.scan().to_arrow()
        nulos = datos[COLUMNA].null_count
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

    # Validación: mismos ficheros de datos, mismo snapshot y la columna nueva a null.
    logger.info("Snapshot actual: %d antes y %d después", snapshot_antes, snapshot_despues)
    logger.info("Ficheros de datos: %d antes y %d después (%s)", len(ficheros_antes),
                len(ficheros_despues),
                "los mismos" if ficheros_antes == ficheros_despues else "¡distintos!")
    logger.info("Filas con '%s' nula: %d de %d", COLUMNA, nulos, datos.num_rows)
    if ficheros_antes != ficheros_despues or snapshot_antes != snapshot_despues:
        logger.error("El cambio de esquema ha reescrito datos o creado un snapshot")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
