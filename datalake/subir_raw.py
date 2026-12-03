#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Sube la zona raw del P2 (ITACA relacional) al Data Lake de MinIO (Bloque 3).

Es el paso 1 de la parte A de la práctica 07 del P1, aplicado al P2 para tener la
zona trusted que usa la práctica 08 (Iceberg).

Origen (lo genera ``ingesta/ingesta_itaca_bd.py`` en el Bloque 1):
    data/raw/<curso>/<tabla>.json                 curso = 2021_22 ... 2025_26

Destino, particionado por año con la convención clave=valor:
    s3://datalake/raw/itaca-bd/<tabla>/anyo=<anyo>/<tabla>.json

El valor de ``anyo`` es el campo ``anyo`` del propio dato (año de inicio del curso:
2021 para 2021_22). Se comprueba que todos los registros del fichero tienen el mismo
``anyo`` y que coincide con la carpeta del curso.

Los ficheros se suben tal cual, sin modificarlos (``upload_file``). La zona raw es
inmutable:
  - si el objeto ya existe y es idéntico (mismo tamaño y mismo MD5), se salta;
  - si existe pero es distinto, NO se sobrescribe: se registra como error y se
    sigue con el resto.
Así el script se puede repetir sin duplicar ni pisar nada.

Uso:
    python datalake/subir_raw.py              # sube todo
    python datalake/subir_raw.py --dry-run    # solo muestra qué haría

Termina con código 0 si todo va bien y 1 si hubo algún error.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import re
import sys
from pathlib import Path
from typing import Dict, List, Optional

from boto3.exceptions import S3UploadFailedError
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import BotoCoreError, ClientError

from comun import (BUCKET, PROYECTO, RAIZ_PROYECTO, ErrorDataLake, comprobar_bucket,
                   configurar_logging, crear_cliente, existe_objeto)

DIRECTORIO_RAW = RAIZ_PROYECTO / "data" / "raw"
TABLAS = ["alumnos", "cursos", "calificaciones", "contenidos"]
PATRON_CURSO = re.compile(r"^(\d{4})_\d{2}$")                       # 2021_22
PATRON_FICHERO = re.compile(r"^(?P<tabla>[a-z]+)\.json$")             # calificaciones.json

# Subida en una sola petición (sin multipart) para que el ETag sea el MD5 del fichero
# y se pueda comparar al repetir. Los ficheros del P2 no pasan de ~4 MB.
TRANSFERENCIA = TransferConfig(multipart_threshold=256 * 1024 * 1024)

logger = logging.getLogger("subir_raw")


def md5_fichero(ruta: Path) -> str:
    """MD5 en hexadecimal del fichero, para compararlo con el ETag de MinIO."""
    h = hashlib.md5()
    with ruta.open("rb") as f:
        for bloque in iter(lambda: f.read(1024 * 1024), b""):
            h.update(bloque)
    return h.hexdigest()


def leer_anyo(ruta: Path, anyo_carpeta: str) -> str:
    """Lee el campo ``anyo`` del JSON y comprueba que es único y coincide con la carpeta.

    Lanza ValueError si el fichero está vacío o el año no cuadra.
    """
    with ruta.open(encoding="utf-8") as f:
        registros = json.load(f)
    if not isinstance(registros, list) or not registros:
        raise ValueError("no es una lista de registros o está vacío")
    anyos = {str(r.get("anyo", "")) for r in registros if isinstance(r, dict)}
    if len(anyos) != 1:
        raise ValueError(f"tiene varios valores de anyo: {sorted(anyos)}")
    anyo = anyos.pop()
    if anyo != anyo_carpeta:
        raise ValueError(f"anyo={anyo} no coincide con la carpeta del curso ({anyo_carpeta})")
    logger.info("  %s: %d registros, anyo=%s", ruta.name, len(registros), anyo)
    return anyo


def buscar_ficheros() -> List[Dict[str, object]]:
    """Recorre data/raw/<curso>/ y devuelve los JSON de las cuatro tablas con su año."""
    if not DIRECTORIO_RAW.is_dir():
        raise FileNotFoundError(f"No existe {DIRECTORIO_RAW}. Ejecuta antes la ingesta del Bloque 1.")
    ficheros = []
    for carpeta in sorted(p for p in DIRECTORIO_RAW.iterdir() if p.is_dir()):
        coincidencia = PATRON_CURSO.match(carpeta.name)
        if not coincidencia:
            logger.warning("Carpeta ignorada (no es un curso AAAA_AA): %s", carpeta.name)
            continue
        anyo_carpeta = coincidencia.group(1)
        tablas_vistas = set()
        for ruta in sorted(carpeta.glob("*.json")):
            m = PATRON_FICHERO.match(ruta.name)
            if not m or m.group("tabla") not in TABLAS:
                logger.warning("Fichero ignorado (no es <tabla>.json): %s/%s",
                               carpeta.name, ruta.name)
                continue
            tablas_vistas.add(m.group("tabla"))
            ficheros.append({"ruta": ruta, "tabla": m.group("tabla"),
                             "curso": carpeta.name, "anyo_carpeta": anyo_carpeta})
        faltan = set(TABLAS) - tablas_vistas
        if faltan:
            logger.warning("Curso %s: faltan las tablas %s", carpeta.name, sorted(faltan))
    return ficheros


def subir(s3, fichero: Dict[str, object], dry_run: bool) -> str:
    """Sube un fichero a raw. Devuelve 'subido', 'saltado' o 'conflicto'."""
    ruta: Path = fichero["ruta"]  # type: ignore[assignment]
    anyo = leer_anyo(ruta, str(fichero["anyo_carpeta"]))
    clave = f"raw/{PROYECTO}/{fichero['tabla']}/anyo={anyo}/{ruta.name}"

    cabecera = existe_objeto(s3, clave)
    if cabecera is not None:
        mismo_tamano = cabecera["ContentLength"] == ruta.stat().st_size
        mismo_md5 = cabecera["ETag"].strip('"') == md5_fichero(ruta)
        if mismo_tamano and mismo_md5:
            logger.info("  = ya está en raw (idéntico), se salta: %s", clave)
            return "saltado"
        logger.error("  ! %s ya existe en raw con otro contenido. La zona raw es inmutable: "
                     "no se sobrescribe. Revisa el fichero local %s", clave, ruta)
        return "conflicto"

    if dry_run:
        logger.info("  + [dry-run] se subiría a %s", clave)
        return "subido"
    s3.upload_file(str(ruta), BUCKET, clave, Config=TRANSFERENCIA,
                   ExtraArgs={"ContentType": "application/json"})
    logger.info("  + subido: %s (%d bytes)", clave, ruta.stat().st_size)
    return "subido"


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Sube data/raw del P2 a s3://datalake/raw/itaca-bd/")
    parser.add_argument("--dry-run", action="store_true",
                        help="no sube nada; solo muestra lo que haría")
    args = parser.parse_args(argv)
    configurar_logging()

    resumen = {"subido": 0, "saltado": 0, "conflicto": 0, "error": 0}
    try:
        s3 = crear_cliente()
        comprobar_bucket(s3)
        ficheros = buscar_ficheros()
        logger.info("%d ficheros JSON encontrados en %s", len(ficheros), DIRECTORIO_RAW)

        for fichero in ficheros:
            logger.info("%s / %s", fichero["curso"], fichero["tabla"])
            try:
                resumen[subir(s3, fichero, args.dry_run)] += 1
            except (OSError, ValueError) as exc:       # JSONDecodeError es un ValueError
                logger.error("  ! %s/%s no se sube: %s", fichero["curso"],
                             Path(str(fichero["ruta"])).name, exc)
                resumen["error"] += 1
            except (ClientError, S3UploadFailedError) as exc:
                logger.error("  ! error de MinIO con %s: %s", Path(str(fichero["ruta"])).name, exc)
                resumen["error"] += 1
    except ErrorDataLake as exc:
        logger.error("%s", exc)
        return 1
    except FileNotFoundError as exc:
        logger.error("%s", exc)
        return 1
    except BotoCoreError as exc:
        logger.error("Se ha perdido la conexión con MinIO: %s", exc)
        return 1
    except KeyboardInterrupt:
        logger.warning("Interrumpido por el usuario. Lo ya subido queda en raw; "
                       "al repetir se saltará.")
        return 130

    verbo = "[dry-run] se subirían" if args.dry_run else "subidos"
    logger.info("Resumen: %d %s, %d saltados (ya estaban), %d conflictos, %d errores",
                resumen["subido"], verbo, resumen["saltado"], resumen["conflicto"],
                resumen["error"])
    return 1 if resumen["conflicto"] or resumen["error"] else 0


if __name__ == "__main__":
    sys.exit(main())
