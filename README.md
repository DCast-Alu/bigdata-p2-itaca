# Proyecto2 · Ingesta ITACA (BD relacional)

## Descripción y objetivo

Pipeline de ingesta de los datos académicos de ITACA (alumnos, calificaciones, módulos y cursos) de los cursos 2021-22 a 2025-26. Los volcados SQL se cargan en PostgreSQL y desde ahí se extraen a JSON por curso escolar en `data/raw/`, con el NIA anonimizado, como base para la ETL y el análisis posterior.

- **Bloque 1:** carga de los volcados SQL en PostgreSQL e ingesta a JSON en `data/raw/` con el NIA anonimizado.
- **Bloque 3:** zonas `raw` y `trusted` del Data Lake en MinIO (prefijo `itaca-bd`, en el mismo MinIO que el P1 y el P4) y **lakehouse con Apache Iceberg**: la tabla `calificaciones` de trusted pasa a ser una tabla Iceberg con upsert, time travel y evolución de esquema (práctica 08 «Lakehouse con Iceberg», que pide repetirla en este proyecto porque el ETL del Bloque 4 lee esta tabla). Usa `boto3`, `pandas`, `pyarrow` y `pyiceberg`.

## Arquitectura

```mermaid
graph LR
    A[Volcados SQL de ITACA] --> B[(PostgreSQL)]
    B --> C[Ingesta<br/>ingesta_itaca_bd.py]
    C --> D[data/raw/&lt;curso&gt;/*.json<br/>NIA anonimizado]
    D --> S["datalake/subir_raw.py"]
    subgraph MINIO["MinIO · bucket datalake (compartido con P1 y P4)"]
        R[("raw/itaca-bd/&lt;tabla&gt;/anyo=&lt;anyo&gt;/<br/>&lt;tabla&gt;.json")]
        T[("trusted/itaca-bd/&lt;tabla&gt;/anyo=&lt;anyo&gt;/<br/>part-00000.parquet")]
        LK[("lakehouse/itaca-bd/itaca/calificaciones/<br/>data/ + metadata/ (tabla Iceberg)")]
    end
    S --> R
    R --> GT["datalake/generar_trusted.py<br/>JSON → Parquet"]
    GT --> T
    T -->|"anyo=2025"| CT["lakehouse/crear_tabla.py<br/>corregir_nota.py · historial.py<br/>evolucionar_esquema.py"]
    CT --> LK
    CT <--> CAT[("Catálogo SQL<br/>lakehouse/catalogo.db")]
    LK --> E[ETL del Bloque 4 · Spark]
    E --> F[Visualización / modelo]
```

PostgreSQL y MinIO se ejecutan en Docker con [`docker-compose.yml`](docker-compose.yml).

## Carga de datos en PostgreSQL

Los datos de origen son los volcados de ITACA en `data/exportaciones/SQL/` (no versionados): un `.sql` por tabla y curso escolar (`<tabla>_<curso>.sql`, del 2021-22 al 2025-26). Cada tabla se carga en **una sola tabla** de PostgreSQL con el nombre base del fichero, uniendo los cinco cursos. La columna `anyo` indica el año de inicio del curso (2021 = 2021-22).

- Contenedor: `bigdata-postgres` (ver `docker-compose.yml`), puerto `4820`, usuario `admin`.
- Base de datos: `postgres`, esquema `public`.
- Todas las columnas son `TEXT` salvo `anyo` (`INTEGER`). Los valores se guardan tal cual vienen en el origen (los campos vacíos son `' '`).

| Tabla | 2021 | 2022 | 2023 | 2024 | 2025 | Total |
|---|---:|---:|---:|---:|---:|---:|
| `alumnos` | 1.341 | 1.411 | 1.445 | 1.465 | 1.531 | 7.193 |
| `calificaciones` | 18.906 | 20.324 | 19.130 | 22.510 | 25.944 | 106.814 |
| `contenidos` | 265 | 278 | 260 | 372 | 513 | 1.688 |
| `cursos` | 70 | 71 | 68 | 94 | 110 | 413 |

Los recuentos coinciden con las filas de cada `.sql` (indicadas en su cabecera).

### Cómo recargar una tabla

Solo el fichero del 2021-22 contiene el `CREATE TABLE`; los demás cursos solo traen `INSERT`. Por eso se borra la tabla y se ejecutan los cinco ficheros en orden dentro de una transacción (si algo falla, no queda una carga a medias). Desde `data/exportaciones/SQL/`:

```bash
T=calificaciones   # alumnos | calificaciones | contenidos | cursos
{ echo "BEGIN;"; echo "DROP TABLE IF EXISTS $T;"
  cat ${T}_2021_22.sql ${T}_2022_23.sql ${T}_2023_24.sql ${T}_2024_25.sql ${T}_2025_26.sql \
    | sed "s/^INSERT INTO  (/INSERT INTO $T (/"
  echo "COMMIT;"; } \
| docker exec -i bigdata-postgres psql -U admin -d postgres -q -v ON_ERROR_STOP=1
```

El `sed` corrige un fallo del origen: en `calificaciones_2022_23.sql` (línea 9024) hay un `INSERT INTO  (...)` sin nombre de tabla.

Comprobación:

```sql
SELECT anyo, COUNT(*) FROM calificaciones GROUP BY anyo ORDER BY anyo;
```

## Ingesta a `data/raw/`

El script [`ingesta/ingesta_itaca_bd.py`](ingesta/ingesta_itaca_bd.py) lee las tablas de PostgreSQL, se queda solo con las columnas que necesita el proyecto, anonimiza el NIA y guarda un JSON por tabla y curso escolar:

```
data/raw/
├── 2021_22/
│   ├── alumnos.json
│   ├── calificaciones.json
│   ├── contenidos.json
│   └── cursos.json
├── 2022_23/
├── 2023_24/
├── 2024_25/
└── 2025_26/
```

| Fichero | Campos | Origen en PostgreSQL |
|---|---|---|
| `alumnos.json` | `anyo`, `nia`, `curso`, `turno`, `grupo` | `alumnos` |
| `contenidos.json` | `anyo`, `curso`, `modulo`, `nombre_modulo` | `contenidos` (`codigo` → `modulo`, `nombre_cas` → `nombre_modulo`) |
| `calificaciones.json` | `anyo`, `nia`, `curso`, `modulo`, `nota`, `evaluacion` | `calificaciones` (`alumno` → `nia`, `contenido` → `modulo`, `nota_numerica` → `nota`) |
| `cursos.json` | `anyo`, `codigo`, `nombre_cas`, `padre` | `cursos` |

Los valores se guardan tal cual vienen de la base de datos (texto, con `' '` en los vacíos); la limpieza se deja para la fase de ETL.

### Anonimización del NIA

El NIA se sustituye por los 10 primeros caracteres de su SHA-256 antes de escribir ningún fichero:

```python
hashlib.sha256(str(nia).encode()).hexdigest()[:10]
```

Cada NIA se calcula una sola vez y se guarda en una caché que se reutiliza en `alumnos` y `calificaciones`, así que el mismo alumno tiene el mismo identificador en ambas tablas y en todos los cursos, y se pueden seguir cruzando.

### Ejecución

Requiere el contenedor de PostgreSQL arrancado y un `.env` en la raíz con `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER` y `DB_PASSWORD`. Desde la raíz del proyecto:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python ingesta/ingesta_itaca_bd.py
```

Cada ejecución sobrescribe los JSON existentes. `data/raw/` no se versiona (está en `.gitignore`).

**Nota sobre los datos:** en 2023-24 hay 9 NIA con calificaciones que no aparecen en `alumnos` de ese curso. Viene así del origen, no de la anonimización.

**Ingesta repetida y zona raw.** Como la ingesta sobrescribe los JSON locales, una ingesta nueva que cambie un fichero no pisa la zona raw de MinIO: `datalake/subir_raw.py` lo detecta como conflicto y no lo sube (ver «Data Lake en MinIO»).

## Data Lake en MinIO (Bloque 3)

La práctica 08 parte de la zona trusted (`trusted/itaca-bd/calificaciones/`). Para tenerla, se aplicó a este proyecto lo mismo que en la parte A de la práctica 07 del P1, con los mismos scripts adaptados. El diseño de zonas, la elección de `anyo` y las adaptaciones (imagen `pgsty/minio`, `mc` como servicio del compose) están explicados en el [README del P1](https://github.com/DCast-Alu/bigdata-p1-itaca), sección «Data Lake en MinIO (Bloque 3)».

### Puesta en marcha

1. Añadir a `.env` la contraseña de MinIO, la misma que en el P1 y el P4 (ver [`.env.example`](.env.example)):
   ```bash
   MINIO_PASSWORD=<contraseña>
   ```
2. MinIO es **uno solo para P1, P2 y P4**: el contenedor `bigdata-minio`, el volumen `bigdata-minio-data` y la red `bigdata-net` tienen nombre fijo y los bloques `minio` y `mc` son idénticos en los tres `docker-compose.yml`. Si ya está arrancado desde otro proyecto, no hace falta arrancarlo otra vez; si no:
   ```bash
   docker compose up -d minio
   docker compose run --rm mc mb --ignore-existing local/datalake
   ```
3. Subir raw y generar trusted:
   ```bash
   python datalake/subir_raw.py --dry-run
   python datalake/subir_raw.py             # data/raw → s3://datalake/raw/itaca-bd/
   python datalake/generar_trusted.py       # raw (desde MinIO) → s3://datalake/trusted/itaca-bd/ en Parquet
   ```

Compose avisa de que la red `bigdata-net` «was not created for project»: es lo esperado, porque la comparten los tres proyectos y no se marca como `external` para que cualquiera pueda crearla si arranca primero. La red de PostgreSQL pasa a ser también `bigdata-net` (nombre fijo). La primera vez que se haga `docker compose up -d postgres`, Compose volverá a crear el contenedor en esa red; los datos están en el volumen `postgres-data` y no se pierden.

### Zonas y scripts

```
datalake/
├─ raw/itaca-bd/<tabla>/anyo=2021 … anyo=2025/<tabla>.json          ← datalake/subir_raw.py
├─ trusted/itaca-bd/<tabla>/anyo=2021 … anyo=2025/part-00000.parquet ← datalake/generar_trusted.py
└─ lakehouse/itaca-bd/itaca/calificaciones/{data,metadata}/          ← lakehouse/ (Iceberg)
```

| Script | Qué hace |
|---|---|
| [`datalake/comun.py`](datalake/comun.py) | Cliente boto3 de MinIO y comprobación del bucket con mensajes claros (el mismo módulo que en el P1, con el prefijo `itaca-bd`) |
| [`datalake/subir_raw.py`](datalake/subir_raw.py) | Sube `data/raw/<curso>/<tabla>.json` a `raw/itaca-bd/<tabla>/anyo=<anyo>/` sin modificarlo. Comprueba que todos los registros tienen el mismo `anyo` y que cuadra con la carpeta. Si el objeto ya está y es idéntico (tamaño y MD5), lo salta; si existe con otro contenido, **no lo sobrescribe**. Opción `--dry-run` |
| [`datalake/generar_trusted.py`](datalake/generar_trusted.py) | Lee cada JSON desde la zona raw de MinIO, lo convierte a Parquet (snappy) y lo escribe en `trusted/itaca-bd/<tabla>/anyo=<anyo>/part-00000.parquet`. Sin limpieza (Bloque 4). Relee cada Parquet para validarlo |

**`anyo=2025` y no `anyo=2025-2026`.** La partición toma el valor de la columna `anyo` del propio dato (año de inicio del curso, un entero en PostgreSQL). En el Bloque 4, Spark trata la partición `anyo` y la columna `anyo` como la misma; con `2025-2026` sus valores no coincidirían.

**Resultado** (20 ficheros en cada zona, 4 tablas × 5 cursos; repetir `subir_raw.py` da 0 subidos y 20 saltados):

| Tabla | raw · JSON | trusted · Parquet | Reducción |
|---|---:|---:|---:|
| alumnos | 853 383 | 117 005 | −86,3 % |
| cursos | 49 561 | 24 271 | −51,0 % |
| contenidos | 226 338 | 41 941 | −81,5 % |
| calificaciones | 15 120 478 | 339 726 | −97,8 % |
| **Total** | **16 249 760** | **522 943** | **−96,8 %** |

Los JSON del P2 ocupan menos que los del P1 porque solo llevan las columnas que extrae la ingesta (6 en `calificaciones` frente a 9).

## Lakehouse con Iceberg (Bloque 3, práctica 08)

La tabla `calificaciones` del curso 2025-26 (`trusted/itaca-bd/calificaciones/anyo=2025/`) se convierte en la tabla **Apache Iceberg** `itaca.calificaciones`. Sobre ella se simula la corrección de una nota tras una reclamación (upsert), se recupera la nota anterior (time travel) y se añade una columna sin reescribir los datos (evolución de esquema). Es la misma práctica que en el P1; aquí las columnas coinciden con las del enunciado (`nia`, `anyo`, `curso`, `modulo`, `nota`, `evaluacion`).

### Puesta en marcha

```bash
pip install -r requirements.txt               # incluye pyiceberg[sql-sqlite,pyarrow]==0.10.0
python lakehouse/catalogo.py                  # paso 1: catálogo y namespace itaca
python lakehouse/crear_tabla.py               # paso 2: tabla desde el Parquet de trusted (snapshot inicial)
python lakehouse/consultar.py                 # paso 3: calificaciones del NIA de la reclamación
python lakehouse/corregir_nota.py             # paso 4: upsert 8 → 9
python lakehouse/historial.py                 # paso 5: snapshots y time travel
python lakehouse/evolucionar_esquema.py       # paso 6: columna revisada
python lakehouse/crear_tabla.py --recrear     # para repetir la práctica desde cero
```

**Catálogo.** `SqlCatalog("itaca_catalog")` con `uri=sqlite:///lakehouse/catalogo.db` y `warehouse=s3://datalake/lakehouse/itaca-bd/`. El SQLite solo guarda la ruta del `metadata.json` actual de cada tabla; el esquema, los snapshots, los manifiestos y los Parquet están en MinIO. El *warehouse* lleva el prefijo `itaca-bd` porque el P1 tiene otra tabla `itaca.calificaciones` en `lakehouse/itaca/` del mismo bucket: cada proyecto tiene su propio catálogo, pero sin prefijo las dos tablas se escribirían en la misma carpeta. `catalogo.db` no se versiona (`.gitignore`); si se pierde, `crear_tabla.py --recrear` vuelve a crear la tabla desde trusted. En el Bloque 4 se pasará a un catálogo compartido (REST o Hive Metastore) para que Spark vea la misma tabla.

### Scripts

| Script | Paso | Qué hace |
|---|---|---|
| [`lakehouse/catalogo.py`](lakehouse/catalogo.py) | 1 | Abre el catálogo y crea el namespace `itaca`. Antes comprueba MinIO con `datalake/comun.py`, para que «MinIO parado» o «contraseña mal» den un mensaje claro. Define la clave del upsert y la calificación que se corrige |
| [`lakehouse/crear_tabla.py`](lakehouse/crear_tabla.py) | 2 | Lee el Parquet de trusted de MinIO, crea la tabla con su esquema y hace `append` (snapshot inicial). Comprueba que la tabla devuelve las mismas filas y columnas que el Parquet. Si la tabla ya tiene datos no los vuelve a añadir; `--recrear` empieza de cero |
| [`lakehouse/consultar.py`](lakehouse/consultar.py) | 3 | `load_table` + `scan(row_filter=…)` con las calificaciones de un NIA (`--nia`) en el snapshot actual o en otro (`--snapshot`) |
| [`lakehouse/corregir_nota.py`](lakehouse/corregir_nota.py) | 4 | `upsert(correccion, join_cols=["nia", "anyo", "curso", "modulo", "evaluacion"])` de la calificación reclamada, de 8 a 9. Comprueba antes que la clave es única y después que hay 1 fila actualizada, 0 insertadas y el mismo total |
| [`lakehouse/historial.py`](lakehouse/historial.py) | 5 | Recorre `tabla.history()` con la operación y las cifras de cada snapshot, y consulta la calificación en el snapshot inicial (`scan(snapshot_id=…)`) y en el actual. Falla si la nota no ha cambiado |
| [`lakehouse/evolucionar_esquema.py`](lakehouse/evolucionar_esquema.py) | 6 | `update_schema().add_column("revisada", BooleanType(), required=False)`. Mide el tiempo y comprueba que los ficheros de datos y el snapshot son los mismos antes y después, y que la columna sale nula |

### Adaptaciones respecto al enunciado

| Enunciado | Implementación | Motivo |
|---|---|---|
| Alumno `a1b2c3d4e5`, `2ºDAM`, `M07`, evaluación `1ª`, nota 8.5 → 9.0 | NIA `867dc5ba44`, curso `3306170521`, módulo `028100`, evaluación `01`, nota `8` → `9` | El ejemplo no existe en los datos. Se eligió una calificación real con un 8 en la 1.ª evaluación cuya clave es única. Es la misma que en el P1 (los dos proyectos usan el mismo hash del NIA). En ITACA las notas son enteras y las evaluaciones son códigos (`01`, `02`, `FI`…) |
| `anyo` = `"2025-2026"`, `nota` numérica (`9.0`) | `anyo` entero (`2025`) y `nota` texto (`"9"`) | Son los tipos de PostgreSQL que conservan raw y trusted (no se tipa hasta Spark, Bloque 4). Iceberg exige que la fila de corrección tenga el mismo esquema que la tabla |
| `anyo=2025-2026/calificaciones.parquet` | `anyo=2025/part-00000.parquet` | Ver «Data Lake en MinIO» |
| `warehouse=s3://datalake/lakehouse/` | `s3://datalake/lakehouse/itaca-bd/` | Para no compartir carpeta con la tabla del P1 (el prefijo del proyecto, como pide el enunciado para trusted) |
| Descarga a `/tmp/calificaciones.parquet` | Se lee en memoria (`get_object` + `pa.BufferReader`) | No deja ficheros temporales |
| `pip install "pyiceberg[sql-sqlite,pyarrow,s3fs]"` | `pyiceberg[sql-sqlite,pyarrow]==0.10.0`, sin `s3fs` | pyiceberg accede a S3 a través de pyarrow (`PyArrowFileIO`). `s3fs` trae `aiobotocore`, que fija su propia versión de `botocore` y chocaría con la de `boto3` |
| `create_table_if_not_exists` | `table_exists` → `load_table` o `create_table` | `create_table_if_not_exists` escribe un `metadata.json` antes de descubrir que la tabla existe y deja un fichero huérfano en MinIO en cada ejecución |

**Duplicados de trusted.** La clave `nia + anyo + curso + modulo + evaluacion` no es única en trusted: 494 filas de 2025-26 la comparten con otra, porque trusted aún no se limpia (Bloque 4). Un upsert sobre una clave repetida fundiría esas filas en una, así que `corregir_nota.py` se niega si la clave no identifica exactamente una fila.

### Validación y tolerancia a errores

Todos los scripts usan `logging`, capturan excepciones concretas (`NoSuchTableError`, `CommitFailedException`, `ClientError`/`BotoCoreError` de MinIO, `OSError` de pyarrow, `SQLAlchemyError` del catálogo) y terminan con código 0, 1 o 130 (Ctrl+C).

| Caso | Cómo se provocó | Resultado |
|---|---|---|
| Falta la contraseña | Sin `MINIO_PASSWORD` | «Falta MINIO_PASSWORD. Añádela a …/.env (ver .env.example)», código 1 |
| Contraseña incorrecta | `MINIO_PASSWORD=incorrecta` | «MinIO rechaza las credenciales: revisa MINIO_PASSWORD en .env», código 1 |
| MinIO parado | `docker stop bigdata-minio` | «No se puede conectar con MinIO en http://localhost:9000. ¿Está arrancado?», código 1 (lakehouse y `subir_raw.py`) |
| La tabla no existe | `catalogo.db` movido a otra carpeta | «No existe la tabla itaca.calificaciones. Créala con: python lakehouse/crear_tabla.py», código 1 |
| No hay trusted de ese año | `crear_tabla.py --anyo 1999` | «No existe s3://datalake/trusted/itaca-bd/…/anyo=1999/part-00000.parquet. Genera antes la zona trusted», código 1 |
| Snapshot inexistente | `consultar.py --snapshot 123` | «La tabla no tiene el snapshot 123», código 1 |
| Clave repetida en trusted | Corrección de una calificación duplicada (NIA `014ce3bf84`, módulo `0437`, evaluación `02`) | «La clave (…) tiene 2 filas en la tabla; tiene que ser exactamente 1», código 1, sin tocar la tabla |

**Repetibilidad.**

- Al repetir `subir_raw.py`, salen 0 subidos y 20 saltados.
- Al repetir `crear_tabla.py`, no se vuelven a cargar las filas.
- Al repetir `corregir_nota.py`, dice «La nota ya está corregida (9)» y no crea ningún snapshot.
- Al repetir `evolucionar_esquema.py`, ve que la columna ya existe y solo comprueba.

**Entorno.** `requirements.txt` (todas las versiones fijadas) se instaló en un entorno virtual nuevo con Python 3.9.6: `pip check` sin conflictos, imports correctos y `historial.py` con código 0. La tabla del P1 en el mismo bucket sigue intacta después de todas las pruebas.

## Bitácora de prácticas

### Bloque 3 · Lakehouse con Iceberg (práctica 08)

**Proceso seguido**

1. Despliegue de MinIO, compartido con el P1 y el P4, añadiendo los servicios `minio` y `mc` al `docker-compose.yml`.
2. Zona raw (`datalake/subir_raw.py`) y zona trusted en Parquet (`datalake/generar_trusted.py`) con el prefijo `itaca-bd`: 20 ficheros en cada una.
3. Catálogo SQL de pyiceberg con el *warehouse* en `s3://datalake/lakehouse/itaca-bd/` y namespace `itaca` (`lakehouse/catalogo.py`).
4. Tabla `itaca.calificaciones` creada desde `trusted/itaca-bd/calificaciones/anyo=2025/part-00000.parquet`: 25 944 filas y 6 columnas (`lakehouse/crear_tabla.py`).
5. Corrección de la nota con un upsert: módulo `028100`, evaluación `01`, de 8 a 9 (`lakehouse/corregir_nota.py`).
6. Historial de snapshots y time travel (`lakehouse/historial.py`).
7. Columna `revisada` añadida sin reescribir datos (`lakehouse/evolucionar_esquema.py`).
8. Pruebas de fallo y de repetición (ver «Lakehouse → Validación y tolerancia a errores»).

**Zonas raw y trusted del P2** (`docker compose run --rm mc tree local/datalake/raw/itaca-bd local/datalake/trusted/itaca-bd`). Al principio se ve cómo Compose, en la primera ejecución con el compose nuevo, borra la red antigua del proyecto (`bigdata-p2-itaca_bigdata-net`) y pasa a usar la compartida `bigdata-net`. Las líneas verdes son de `mc`, que crea su configuración en cada contenedor nuevo:

![Zonas raw y trusted del P2 en MinIO](docs/img/b3-p2-mc-tree-zonas.png)

**Creación de la tabla.** El esquema se copia del Parquet de trusted (`anyo` entero y el resto texto) y el `append` genera el snapshot inicial:

![Salida de lakehouse/crear_tabla.py](docs/img/b3-iceberg-crear-tabla.png)

**Corrección de la nota (upsert).** Una fila actualizada, ninguna insertada y el mismo total de filas:

![Salida de lakehouse/corregir_nota.py](docs/img/b3-iceberg-corregir-nota.png)

**Historial de snapshots** (salida de `historial.py`):

| # | Snapshot | Operación | Filas añadidas / borradas | Ficheros de datos | Total |
|---|---|---|---|---|---|
| 0 | `7944193605481765820` | `append` (carga inicial) | +25 944 / −0 | +1 / −0 | 25 944 filas en 1 fichero |
| 1 | `5845177981942387609` | `overwrite` (upsert, parte 1) | +25 943 / −25 944 | +1 / −1 | 25 943 filas en 1 fichero |
| 2 | `6968412075337674995` | `append` (upsert, parte 2) | +1 / −0 | +1 / −0 | 25 944 filas en 2 ficheros |

Un upsert de una sola fila genera **dos snapshots**. pyiceberg trabaja en modo *copy-on-write*: el `overwrite` reescribe el Parquet sin la fila antigua y el `append` añade un Parquet nuevo con la fila corregida. Los dos se confirman en la misma transacción, así que ningún lector ve nunca la tabla con 25 943 filas. El Parquet original no se borra porque lo sigue usando el snapshot 0, y por eso el time travel funciona.

**Time travel: la nota antes y después de la corrección.** En el snapshot inicial es un 8 y en el actual, un 9:

![Time travel con lakehouse/historial.py](docs/img/b3-iceberg-historial.png)

**Evolución de esquema.** La columna `revisada` se añade en 0,038 s. El snapshot actual y los dos ficheros de datos son los mismos antes y después: solo se escribe un `metadata.json` nuevo. Las 25 944 filas devuelven `revisada` nula, porque sus Parquet no tienen esa columna e Iceberg relaciona las columnas por id de campo (`7: revisada`), no por posición:

![Salida de lakehouse/evolucionar_esquema.py](docs/img/b3-iceberg-esquema.png)

**Ficheros de la tabla en MinIO** (`docker compose run --rm mc tree --files local/datalake/lakehouse/itaca-bd`): 3 Parquet en `data/` (el original, el reescrito sin la fila y el de la fila corregida) y en `metadata/` un `metadata.json` por cada cambio (creación, carga, upsert y esquema), con sus manifiestos. El aviso `WARN … bigdata-net exists but was not created for project` es el esperado con una red compartida entre proyectos (se explica en «Data Lake → Puesta en marcha»):

![Ficheros de la tabla Iceberg en MinIO](docs/img/b3-iceberg-mc-tree.png)

**Reflexión: el mismo caso solo con ficheros Parquet sueltos.** Corregir una nota en `trusted/itaca-bd/calificaciones/anyo=2025/part-00000.parquet` sin Iceberg obligaría a:

- **Reescribir el fichero entero a mano**: leer las 25 944 filas, cambiar una y volver a escribirlas. Es lo mismo que hace el `overwrite` de Iceberg, pero sin garantías.
- **Renunciar a la atomicidad.** Mientras se sobrescribe el objeto, un lector (el ETL de Spark, el dashboard) puede leer el fichero viejo o fallar. Con varios ficheros por partición podría ver una mezcla de versiones. Iceberg cambia de versión con un único puntero en el catálogo: o todo o nada.
- **Montar la trazabilidad por nuestra cuenta.** Para saber qué nota había antes de la reclamación habría que guardar copias del fichero con otro nombre y llevar un registro aparte de qué copia corresponde a cada cambio. El versionado del bucket guarda versiones de cada objeto, no de la tabla: con varios ficheros no sabríamos qué versiones iban juntas. Iceberg lo da con `history()` y `scan(snapshot_id=…)`.
- **Gestionar los cambios de esquema.** Añadir `revisada` supondría reescribir todos los Parquet o dejar ficheros con esquemas distintos y confiar en que cada lector los fusione bien (`mergeSchema`). En Iceberg es un cambio de metadatos de milisegundos.
- **Evitar choques entre procesos.** Si dos procesos corrigen notas a la vez, el último que escribe borra el cambio del otro sin avisar. Iceberg detecta el conflicto al confirmar (`CommitFailedException`).

Con unos 25 000 registros, reescribir un fichero es barato. Lo caro es la trazabilidad, la consistencia para los lectores y la gestión del esquema, y eso es lo que añade Iceberg sobre los mismos Parquet. En este proyecto importa especialmente, porque el ETL del Bloque 4 leerá esta tabla y necesita que nunca esté a medias.

**Decisiones tomadas**

- **Data Lake del P2 creado para esta práctica**, con los scripts del P1 adaptados (prefijo `itaca-bd`, carpetas `AAAA_AA`, ficheros `<tabla>.json`) y en el mismo MinIO.
- **Una calificación real** para la reclamación, la misma que en el P1, y **los tipos de PostgreSQL** (`anyo` entero, `nota` texto) en la fila de corrección.
- **No se corrige una clave repetida**: trusted todavía tiene duplicados y un upsert los fundiría.
- **Scripts idempotentes**: repetir `subir_raw.py` o `crear_tabla.py` no duplica nada, repetir `corregir_nota.py` no crea snapshots y `--recrear` deja la tabla como recién creada, sin ficheros huérfanos.
- **Warehouse con el prefijo del proyecto** (`lakehouse/itaca-bd/`) para no pisar la tabla del P1.
- **El catálogo SQLite no se versiona**: se regenera desde trusted. En el Bloque 4 se pasará a un catálogo compartido.
