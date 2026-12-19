# Pipeline de metano y CO2 de Carbon Mapper

![CI](https://github.com/tommycanepa-hash/CarbonMapper/actions/workflows/ci.yml/badge.svg)

Pipeline ELT incremental que extrae las plumas de metano (CH4) y dióxido de carbono (CO2) detectadas por satélite desde la API pública de [Carbon Mapper](https://carbonmapper.org), historiza cómo cambian esas detecciones a lo largo del tiempo y compara la **cuenca Neuquina** (donde se desarrolla Vaca Muerta, Argentina) con la **cuenca Pérmica** (Permian, EE. UU.).

> 🎥 **Video de demostración:** [enlace al video](PEGAR_AQUI_EL_LINK) — ejecución del pipeline de punta a punta y recorrido del código.

---

## Por qué este proyecto

Las estimaciones satelitales de emisiones **no son definitivas**. Carbon Mapper reprocesa las plumas con versiones nuevas de su algoritmo, reclasifica sus sectores y recalcula qué tan persistente es cada fuente emisora con cada pasada de sus satélites. Un dataset que guarda solo el último valor no puede responder:

- ¿Cómo evoluciona la persistencia de los mayores emisores?
- ¿Cómo se veía el reporte de una cuenca en una fecha pasada?
- ¿Cuánto cambió la estimación de una pluma entre versiones del algoritmo?

Este pipeline conserva la historia completa mediante **dimensiones lentamente cambiantes (SCD tipo 2)**, de modo que cada cambio queda auditable, y responde una pregunta de negocio concreta: **cómo se comparan las emisiones detectadas en la cuenca Neuquina con las de la cuenca Pérmica**.

---

## Qué implementa

| Capacidad | Dónde |
|---|---|
| Extracción **incremental** por intervalo de datos (`data_interval`) | `src/carbonmapper/extract_plumes.py`, DAG |
| **Idempotencia** de punta a punta (extracción, carga y transformación) | Rutas determinísticas, `DELETE + INSERT` transaccional, `dbt build` |
| Orquestación diaria con **Airflow 3**: reintentos, branching, pool, catchup | `dags/carbonmapper_daily.py` |
| Entorno completo con **Docker Compose** (un comando) | `docker-compose.yml`, `airflow/Dockerfile` |
| **ELT en capas**: raw → staging → intermediate → marts | `dbt/models/` |
| **Esquema estrella**: `fct_plumes` (grano: pluma) + `dim_sources` (grano: fuente) | `dbt/models/marts/` |
| **Tablas SCD2** de fuentes y plumas | `dbt/snapshots/snapshots.yml` |
| **Data marts** de consumo para la comparación de cuencas | `agg_basin_monthly`, `cmp_neuquen_permian` |
| **dbt** con tests de datos y un check de calidad propio con umbrales que frena el pipeline | `dbt/models/**/_*.yml`, `dbt/tests/` |
| **Tests unitarios** de las transformaciones en Python | `tests/` |
| **CI** con GitHub Actions en cada Pull Request | `.github/workflows/ci.yml` |

---

## Arquitectura

```
┌──────────────────┐   ┌───────────────────────────┐   ┌────────────────┐   ┌────────────────────────────┐
│  API REST de     │   │  Airflow 3 (Docker)       │   │  Capa raw      │   │  Redshift                  │
│  Carbon Mapper   │──►│  DAG diario, idempotente  │──►│  JSON Lines    │──►│  raw (SUPER) ─► dbt:       │
│  plumas, fuentes │   │  extracción · carga · dbt │   │  dt=AAAA-MM-DD │   │  staging → int → marts     │
└──────────────────┘   └───────────────────────────┘   └────────────────┘   │  + snapshots SCD2 + tests  │
                                                                             └────────────────────────────┘
```

**ELT por diseño:** Python solo extrae y deposita los datos crudos, fieles a la fuente. Todas las transformaciones de negocio ocurren en SQL, dentro del warehouse, con dbt. Cualquier campo que hoy se descarte puede recuperarse después desde la capa raw, sin volver a llamar a la API.

---

## Fuente de datos

| Entidad | Endpoint | Patrón de extracción | Volumen |
|---|---|---|---|
| Plumas (eventos) | `/catalog/plumes/annotated` | Incremental por fecha de modificación (`modified_at`), más una reconciliación completa semanal | ~49.700 en total; ~40 nuevas por día |
| Fuentes (emisores) | `/catalog/sources.geojson` | Snapshot completo diario | ~14.500 |

Comportamientos de la API descubiertos durante la exploración, que determinan el diseño:

- **Un gas por consulta.** El filtro `plume_gas` acepta un solo valor, así que CH4 y CO2 se extraen por separado. Nunca se suman entre sí: el `gas` forma parte del grano de toda métrica.
- **El nombre de las fuentes no es estable.** Cambia cuando se mueve el centro del grupo de plumas; ver [Identidad de las fuentes](#identidad-de-las-fuentes-la-pluma-ancla).
- **Las plumas eliminadas no se ven.** El filtro `status` no tiene efecto para cuentas comunes, así que las bajas se detectan por ausencia en la reconciliación completa semanal.
- **Cada pluma pertenece a exactamente una fuente** (verificado: 47.698 plumas, sin duplicados entre fuentes). Las fuentes traen el `basin_name`, que las plumas heredan a través de una tabla puente.
- **La publicación es por lotes**, en un minuto fijo de la hora (UTC). Una corrida diaria es suficiente. Hay lotes grandes ocasionales: el 2026-12-16 se publicaron 1.988 plumas nuevas en un día (contra ~40 habituales), procesadas con una versión nueva del algoritmo (`v3g`).
- **Una versión nueva del algoritmo no reprocesa las plumas viejas.** Cruzando el lote del 16 con la reconciliación del 14, ninguna de esas plumas existía antes. Por eso la SCD2 de plumas registra cambios poco frecuentes, mientras que las fuentes cambian todos los días.
- **`modified` puede cambiar sin cambios de negocio.** Una pluma apareció como modificada sin cambiar ni su versión ni su emisión. Por eso la SCD2 detecta cambios comparando columnas de negocio (estrategia `check`) y no por la fecha de modificación.
- **Las URLs de las imágenes son firmadas y cambian en cada consulta.** Se excluyen del warehouse y de la detección de cambios.

---

## Estructura del repositorio

```
CarbonMapper/
├── src/carbonmapper/
│   ├── config.py            # DATA_DIR, configurable por variable de entorno
│   ├── extract.py           # Cliente de la API: paginación, token inyectable
│   ├── extract_plumes.py    # Extracción por intervalo (incremental) y completa
│   ├── extract_sources.py   # Snapshot diario del catálogo de fuentes
│   ├── landing.py           # Escritura atómica de JSON Lines, particiones estilo Hive
│   ├── load.py              # Carga idempotente de la capa raw en Redshift
│   ├── check_*.py           # Verificaciones: conexión a Redshift, contenido y consultas sobre la capa raw
│   ├── compare_sources.py   # Compara snapshots de fuentes (estabilidad de source_name)
│   ├── anchor_sources.py    # Valida la pluma ancla como clave de las fuentes
│   └── explore_*.py         # Scripts de análisis exploratorio usados en el diseño
├── dags/
│   └── carbonmapper_daily.py   # DAG: extracción, carga y transformación
├── dbt/
│   ├── dbt_project.yml / profiles.yml
│   ├── models/staging/         # stg_: 1 a 1 con la fuente, tipado y deduplicación
│   ├── models/intermediate/    # int_: pluma ancla, cuenca de cada pluma
│   ├── models/marts/           # fct_, dim_, agg_, cmp_: tablas de negocio
│   ├── snapshots/              # SCD2 de fuentes y plumas
│   ├── seeds/                  # Códigos de sector IPCC → grupo
│   ├── tests/                  # Test singular de calidad (persistencia)
│   └── analyses/               # Consulta "as of" sobre la SCD2
├── tests/                   # Tests unitarios (pytest)
├── .github/workflows/ci.yml # CI: tests en cada Pull Request
├── airflow/Dockerfile       # apache/airflow:3.4.0 + paquete carbonmapper + dbt en un venv aparte
├── Dockerfile               # Imagen del extractor standalone (python:3.11-slim + uv)
├── docker-compose.yml       # Airflow 3 (LocalExecutor), creación del pool y extractor standalone
├── .env.example
├── pyproject.toml
└── uv.lock
```

---

## Diseño de la extracción

### Extracción idempotente por intervalo

Cada corrida procesa **un día UTC explícito**: las plumas cuyo `modified` cae dentro del intervalo de datos de la corrida. Un solapamiento de 2 horas al inicio del intervalo cubre los registros que se hacen visibles con demora; los duplicados que genera se eliminan en dbt.

Las rutas de salida son **determinísticas**:

```
data/raw/plumes/dt=2026-12-15/plumes_CH4_incremental.jsonl
data/raw/plumes/dt=2026-12-15/plumes_CO2_incremental.jsonl
data/raw/plumes/dt=2026-12-14/plumes_CH4_full.jsonl        # solo los domingos
data/raw/sources/dt=2026-12-15/sources.jsonl
```

Volver a procesar un día **sobrescribe** su archivo, así que los reintentos y los backfills nunca duplican datos. La escritura es atómica: se escribe un archivo temporal y se renombra solo cuando está completo.

> **Matiz sobre la idempotencia.** La API solo expone el estado *actual* de cada pluma. Si una pluma cambió el día 10 y otra vez el 14, al reprocesar el día 10 ya no aparece ahí, porque ahora está en el archivo del día 14 con su estado más reciente. Reprocesar nunca duplica datos, y como los intervalos son contiguos, toda modificación queda en el archivo de algún día.

### Tareas reprocesables y snapshots

| Tarea | ¿Admite backfill? | Motivo |
|---|---|---|
| Plumas incrementales | ✅ Sí | Filtra por `modified_at` dentro de cualquier intervalo pasado |
| Snapshot de fuentes | ❌ No | Refleja el estado *actual* de la API |
| Reconciliación completa | ❌ No | Refleja el estado *actual* de la API |

Las tareas de snapshot **se saltean** cuando su intervalo de datos terminó hace más de un día (backfills y corridas de recuperación). Así se evita guardar los datos de hoy con la fecha de un día pasado.

### Staging en JSON Lines (y no en Parquet)

La arquitectura de referencia propone Parquet para el staging. Este proyecto usa **JSON Lines**, por una decisión deliberada:

- El dato de la API es **JSON anidado** (listas de plumas, geometrías, metadatos variables) y se carga **sin transformar** en una columna `SUPER` de Redshift. JSON Lines conserva esa estructura tal cual; Parquet exige definir un esquema tabular al escribir, lo que adelantaría transformaciones que, en un diseño ELT, le corresponden a dbt.
- Permite **escribir en streaming**, registro por registro, sin cargar en memoria las ~200 MB de una reconciliación completa.
- **Tolera campos nuevos** de la API sin romper la escritura ni la carga.

Con S3 disponible, la evolución natural para más volumen sería Parquet comprimido en S3 + `COPY`.

---

## Carga en Redshift (capa raw)

### Tablas

| Tabla | Origen | Una fila por |
|---|---|---|
| `raw_plumes` | `data/raw/plumes/` | Pluma de cada archivo cargado |
| `raw_sources` | `data/raw/sources/` | Fuente de cada snapshot |

Cada registro se guarda **entero** en una columna `payload` de tipo `SUPER` (el tipo de Redshift para datos semiestructurados), más columnas de control:

| Columna | Para qué sirve |
|---|---|
| `source_file` | Ruta del archivo relativa a `data/raw`: la clave de la idempotencia. Es la misma en local y en Airflow |
| `partition_date` | El día al que pertenece el archivo (`sortkey` de la tabla) |
| `load_type` | `incremental`, `full` o `snapshot` |
| `loaded_at` | Momento de la carga |

### Carga idempotente

Por cada archivo, en **una sola transacción**: se borran las filas con ese `source_file` y se insertan las del archivo, por lotes de 500. Si algo falla, el `rollback` deshace también el borrado. Cargar el mismo archivo una o diez veces deja la tabla igual.

### Decisiones

- **Las URLs firmadas no entran al warehouse.** Vencen alrededor de una hora después de la consulta, no tienen valor analítico y ocupan ~73 % de cada pluma. Se conservan en los archivos locales, que siguen siendo la copia fiel de la fuente.
- **INSERT por lotes en lugar de `COPY` desde S3.** El entorno disponible no incluye S3. `COPY` sería la mejora natural si el volumen creciera.
- **Límite verificado:** `json_parse` recibe el JSON como `VARCHAR` (hasta 65.535 bytes). El registro más grande medido pesa 25 KB.
- **Schema entrecomillado:** el schema de trabajo empieza con un dígito, así que todo el SQL lo usa entre comillas dobles.

---

## Identidad de las fuentes: la "pluma ancla"

### El problema

El `source_name` que asigna Carbon Mapper tiene la forma `<gas>_<sector>_<radio>_<lon>_<lat>`, donde las coordenadas son el **centro del grupo de plumas**. Cuando llega una pluma nueva, el centro se mueve y **el nombre cambia**, aunque la fuente sea la misma:

```
CH4_other_250m_-43.75621_-22.78702   (18 plumas)
CH4_other_250m_-43.75622_-22.78702   (las mismas 18 + 1 nueva)
```

Comparando dos snapshots tomados con unas 49 horas de diferencia, **937 fuentes cambiaron de nombre**. Con `source_name` como clave, la SCD2 registraría esas fuentes como bajas y altas, y cortaría la historia justo en las fuentes más activas.

### La solución

Cada fuente se identifica por su **primera detección**: la pluma más antigua de su lista `plume_ids`, según la fecha y hora de escena que trae el propio `plume_id` (por ejemplo, `tan20261112t200353...`). Las plumas nuevas siempre son posteriores, así que no desplazan al ancla. El `source_name` pasa a ser un **atributo** de la SCD2, y sus cambios quedan historizados.

| Alternativa | Por qué se descartó |
|---|---|
| `source_name` | Inestable: cambia con cada pluma nueva |
| Coordenadas redondeadas | Arbitrario: falla cuando el centro cruza un límite de redondeo o cambia el sector |
| Linaje por plumas compartidas | Correcto, pero requiere encadenamiento recursivo entre días en SQL |

### Validación con datos reales

| Métrica | Por nombre | Por pluma ancla |
|---|---|---|
| Fuentes que continúan entre snapshots | 13.099 | **14.020** |
| Fuentes renombradas recuperadas | — | **921 de 937 (98,3 %)** |
| Mismo nombre con identidad distinta | — | **0** |
| Altas | 1.338 | 417 |
| Bajas | 967 | 46 |

**Limitaciones conocidas:** si una fuente se divide, la parte que se queda sin la primera detección recibe una identidad nueva (16 casos, 1,7 %). Si Carbon Mapper publicara tarde una pluma más antigua que todas las de una fuente, el ancla cambiaría.

**Detalle de implementación:** la fecha se busca en cualquier posición del `plume_id` (`[0-9]{8}t[0-9]{6}`), porque el prefijo del instrumento AVIRIS-3 (`av3`) termina en un dígito. El test `unique` sobre `source_anchor` revalida la clave en cada corrida de dbt.

---

## Transformación con dbt

### Preguntas de negocio

| # | Pregunta | Modelo |
|---|---|---|
| P1 | ¿Cuántas detecciones hay por cuenca, gas, sector y mes? | `agg_basin_monthly` |
| P2 | ¿Cuánto emite cada cuenca en promedio en el tiempo? | `cmp_neuquen_permian` |
| P3 | ¿Qué tan persistentes son sus fuentes y cuánto se las observó? | `cmp_neuquen_permian` |
| P4 | ¿Cómo cambian las fuentes y las plumas en el tiempo? | `snap_sources`, `snap_plumes` |

**Regla analítica:** la emisión de una **pluma** es una tasa **instantánea** (kg/h en un momento): se cuenta y se promedia, nunca se suma. La emisión de una **fuente** es una tasa **media en el tiempo** (promedio de sus plumas × persistencia): sí se suma. Por eso P1 trabaja con plumas y P2/P3 con fuentes.

### Capas

```
raw_plumes ──► stg_plumes ──────────────────────────┐
                                                     ├─► int_plumes_enriched ─► fct_plumes ─► agg_basin_monthly
raw_sources ┬─► stg_sources ───────┐                 │
            └─► stg_source_plumes ─┴─► int_sources_with_anchor ─► int_sources_current ─┤
                                                                                       └─► dim_sources ─► cmp_neuquen_permian
seed sector_codes ─► intermediate        snapshots: snap_plumes ← stg_plumes · snap_sources ← int_sources_current
```

| Capa | Materialización | Qué hace |
|---|---|---|
| **staging** (`stg_`) | view | 1 a 1 con la fuente: desarma el `SUPER` en columnas tipadas, normaliza códigos y **deduplica** (la capa raw repite registros a propósito: ventana de solapamiento y reconciliaciones) |
| **intermediate** (`int_`) | view | Lógica reutilizada por varios modelos: **pluma ancla** de cada fuente, estado actual de las fuentes y **cuenca de cada pluma** (heredada de su fuente) |
| **marts** | table | `fct_plumes` (hechos, grano: pluma) y `dim_sources` (dimensión, grano: fuente) forman un **esquema estrella**; `agg_basin_monthly` y `cmp_neuquen_permian` son los marts de consumo |
| **snapshots** | SCD2 | Estrategia `check` sobre columnas de negocio. `snap_sources` usa la pluma ancla como clave e historiza los cambios de nombre; `hard_deletes: invalidate` cierra las fuentes que desaparecen |
| **seeds** | table | `sector_codes`: código IPCC → grupo (`oil_gas`, `power`, `waste`…) |

El proyecto usa **un solo schema**: las capas se distinguen por prefijo (`stg_`, `int_`, `fct_`, `dim_`, `agg_`, `cmp_`, `snap_`).

### Calidad de datos

- `unique` y `not_null` en todas las claves; `accepted_values` en `gas`; `relationships` de los códigos de sector contra el seed.
- **Check propio de rango con umbrales** (`tests/assert_persistence_between_0_and_1.sql`): una persistencia fuera de [0, 1] es una anomalía del dato de origen. Un caso aislado genera una **advertencia**; más de 10 **frenan** el pipeline (`warn_if='>0'`, `error_if='>10'`). Hoy hay una fuente anómala: queda visible como advertencia y se excluye de la comparación de cuencas.
- `dbt build` construye y testea en el orden del DAG: si un test falla, lo que depende de él no se construye.

### Ejecución

dbt se instala en un **entorno virtual aparte dentro de la imagen de Airflow** (`/opt/airflow/dbt_venv`): `dbt-redshift` fija versiones de dependencias que chocan con las del paquete `carbonmapper`, y el entorno aislado evita el conflicto. El DAG lo ejecuta con un `BashOperator` (`dbt build`) al final de cada corrida, después de todas las cargas.

---

## Orquestación (Airflow 3)

### Servicios

Airflow corre con `LocalExecutor` sobre Docker Compose: `postgres` (base de metadatos), `airflow-init`, `airflow-pools` (crea el pool de Redshift), `api-server` (interfaz web), `scheduler` y `dag-processor`. Redis, los workers de Celery y el triggerer no hacen falta para un pipeline batch diario.

### DAG: `carbonmapper_daily`

```
extract_plumes_incremental [CH4, CO2] ──► load_plumes_incremental [CH4, CO2] ──┐
extract_sources_snapshot ───────────────► load_sources_snapshot ───────────────┤
es_domingo ─┬─► reconciliacion_ch4 ──► load_reconciliacion_ch4 ───────────────┼─► fin ──► dbt_build
            ├─► reconciliacion_co2 ──► load_reconciliacion_co2 ───────────────┤
            └──────────────────────────────────────────────────────────────────┘
```

| Práctica | Implementación |
|---|---|
| Procesar "el día de ayer" | `CronDataIntervalTimetable("0 0 * * *", UTC)`: la corrida de las 00:00 UTC procesa el día anterior |
| Fechas del run, nunca `today()` | Las tareas reciben `data_interval_start` / `data_interval_end`; `now()` solo se usa para la metadata de carga `_extracted_at` |
| Idempotencia | Ruta de salida determinística por intervalo, escritura atómica, carga `DELETE + INSERT` transaccional |
| Tareas chicas y atómicas | Dynamic task mapping por gas; una carga por archivo: si falla una carga, se reintenta solo esa, sin volver a extraer |
| Reintentos | `retries=2`, `retry_delay=5m`, `execution_timeout=30m` (dimensionado con una reconciliación completa medida en ~10 minutos) |
| XCom solo para datos chicos | Las tareas devuelven `{gas, path, count}`; los datos viajan por archivos |
| Sin código pesado en el nivel superior | Los imports del paquete se hacen dentro de las tareas |
| Credenciales fuera del código | Connections de Airflow `carbonmapper_api` y `redshift_academico`, definidas por variable de entorno |
| Escrituras sin conflictos | Pool `redshift` con un solo lugar: las cargas en Redshift van de a una (Redshift aborta transacciones concurrentes que escriben la misma tabla) |
| Branching | `@task.branch` dispara la reconciliación completa los domingos; la tarea que une las ramas usa `none_failed_min_one_success` |
| Transformación | `dbt_build` (`BashOperator`) después de todas las cargas; un warning de calidad no lo frena, un error sí |
| Recuperación de huecos | `catchup=True` con `max_active_runs=1`: los intervalos perdidos mientras la máquina estuvo apagada se ejecutan en orden |

### Semántica de fechas (verificada)

| Disparo | `logical_date` | Día que procesa |
|---|---|---|
| Corrida programada | Inicio del intervalo | El mismo día |
| `airflow backfill create` | Inicio del intervalo | El mismo día |
| `airflow dags test <D>` / disparo manual | Fin del intervalo | **El día anterior a `D`** |

Para reprocesar un día puntual, se usa **Clear** sobre su corrida programada: Airflow la vuelve a programar y la ejecuta sola.

---

## Cómo ejecutarlo

### Requisitos

- Docker con Compose v2. En Windows: Docker Desktop con la integración WSL habilitada; los comandos se ejecutan desde una terminal de WSL.
- Un token de la API de Carbon Mapper y acceso a un cluster de Redshift.

### Configuración

```bash
cp .env.example .env
```

| Variable | Para qué |
|---|---|
| `CARBONMAPPER_TOKEN` | Token de la API para la CLI y el extractor standalone |
| `AIRFLOW_CONN_CARBONMAPPER_API` | El mismo token, como Connection de Airflow (formato JSON) |
| `AIRFLOW_JWT_SECRET` | Secreto compartido entre los componentes de Airflow (`openssl rand -hex 32`) |
| `AIRFLOW_UID` | `50000` fuera de Linux nativo |
| `REDSHIFT_HOST`, `REDSHIFT_PORT`, `REDSHIFT_DB`, `REDSHIFT_USER`, `REDSHIFT_PASSWORD`, `REDSHIFT_SCHEMA` | Conexión a Redshift para dbt y para la carga local |
| `AIRFLOW_CONN_REDSHIFT_ACADEMICO` | La misma conexión, como Connection de Airflow (JSON). **Atención:** en una Connection, el campo `schema` es la **base de datos**; el schema de trabajo va en `extra.target_schema` |

### Levantar el entorno

```bash
docker compose build
docker compose up -d                 # interfaz en http://localhost:8080 (usuario y contraseña: airflow)
```

`docker compose up` inicializa la base de Airflow, crea el usuario y el pool de Redshift, y levanta todos los servicios. Después, activá el DAG `carbonmapper_daily` desde la interfaz.

```bash
# Ejecutar el DAG una vez para una fecha (procesa el día anterior)
docker compose exec airflow-scheduler airflow dags test carbonmapper_daily 2026-12-16

# Backfill de un rango de fechas (procesa cada día del rango)
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id carbonmapper_daily --from-date 2026-12-08 --to-date 2026-12-12
```

Para detener los servicios: `docker compose down`. **No** agregues `-v`: borra el volumen que guarda el historial de corridas de Airflow.

### dbt (a mano, dentro del contenedor)

```bash
alias dbtc='docker compose exec airflow-scheduler /opt/airflow/dbt_venv/bin/dbt'
dbtc debug                                         # conexión con Redshift
dbtc build                                         # seeds, modelos, snapshots y tests
dbtc show --select cmp_neuquen_permian --limit 20  # vista previa del mart de comparación
```

### Tests unitarios

```bash
uv sync
uv run pytest -v
```

Los tests no usan la API ni Redshift (archivos temporales y una API simulada), así que corren sin credenciales. GitHub Actions los ejecuta en cada Pull Request.

### Extractor standalone, CLI local y carga manual

```bash
docker compose run --rm extractor python -m carbonmapper.extract_plumes --date 2026-12-15
docker compose run --rm extractor python -m carbonmapper.extract_plumes --date 2026-12-15 --full
docker compose run --rm extractor python -m carbonmapper.extract_sources --date 2026-12-15

uv run python -m carbonmapper.check_redshift   # conexión, permisos y tipo SUPER
uv run python -m carbonmapper.load --all       # carga de todo data/raw en Redshift
uv run python -m carbonmapper.check_raw        # filas por tipo de carga
```

---

## Validación

| Prueba | Resultado |
|---|---|
| Idempotencia de la extracción | Ejecutar `dags test` dos veces para la misma fecha dejó un solo archivo por gas, sobrescrito, con la misma cantidad de registros |
| Idempotencia de la carga | Cargar dos veces el mismo archivo dejó 69 filas en `raw_plumes`, no 138 |
| Idempotencia de punta a punta | Reprocesar con Clear la corrida completa del 2026-12-16 (extracción, carga y dbt) no agregó archivos ni filas duplicadas |
| Branching y protección de snapshots | La corrida del domingo 2026-12-13 eligió las dos tareas de reconciliación; la protección las salteó (intervalo pasado) y la tarea de unión terminó bien |
| Backfill | 2026-12-08 → 2026-12-12 generó cinco corridas exitosas y las particiones `dt=2026-12-08` … `dt=2026-12-12`, con los snapshots salteados |
| Recuperación de huecos | Con el DAG pausado durante el horario programado, al reactivarlo `catchup=True` ejecutó la corrida pendiente |
| Carga desde el DAG | Tras un error de configuración de la Connection, se reintentaron solo las cargas con Clear, sin volver a extraer |
| dbt en el DAG | `dbt_build` terminó con `PASS=31 WARN=1 ERROR=0`: 1 seed, 10 modelos, 2 snapshots y 19 tests |
| Check de calidad que frena | En la primera corrida, el check de persistencia detectó una fuente anómala y dbt no construyó el mart que dependía de ella; con los umbrales, queda como advertencia |
| SCD2 | Entre dos ejecuciones, `snap_sources` cerró 58 versiones: 56 fuentes con cambios (persistencia y días observados actualizados por pasadas nuevas del satélite) y 2 que desaparecieron del catálogo |
| Validación cruzada | La cuenca Neuquina tiene 28 fuentes y 55 plumas tanto en dbt como en el análisis exploratorio en Python |
| Tests unitarios y CI | 7 tests en verde, en local y en GitHub Actions |
| Contexto de build de Docker | ~157 kB: los datos y los secretos quedan fuera de las imágenes |

---

## Resultados: cuenca Neuquina vs. cuenca Pérmica

La comparación se hace sobre **fuentes activas** (con detecciones en los últimos 12 meses). Se usan fuentes y no plumas porque la emisión de una fuente es una tasa media en el tiempo (promedio de sus plumas × persistencia) y, por eso, se puede sumar.

| CH4, petróleo y gas | Neuquina | Pérmica | Pérmica / Neuquina |
|---|---|---|---|
| Fuentes activas | 19 | 515 | ~27× |
| Índice de emisión (t/año) | 11.969 | 693.332 | ~58× |
| Tasa media por fuente (kg/h) | 75,9 | 165,2 | ~2,2× |
| Persistencia media | 0,096 | 0,218 | ~2,3× |
| Días observados por fuente | 22 | 20 | ~1× |

### Validación contra la literatura

El índice de la Pérmica equivale a ~79 t/h. Una campaña aérea independiente sobre la misma cuenca (2019) estimó las emisiones de fuentes puntuales ajustadas por persistencia en ~80 t/h. El índice queda, además, por debajo del total estimado para la cuenca con datos satelitales (2,7 ± 0,5 Tg/año, ~308 t/h), como corresponde a un indicador que solo ve fuentes puntuales grandes.

Una primera versión del modelo sumaba todas las fuentes detectadas desde 2016 y daba ~394 t/h: **más que el total publicado para toda la cuenca**. Esa inconsistencia llevó a restringir la comparación a fuentes activas en los últimos 12 meses.

### Hallazgos

1. **La diferencia se descompone en cantidad de fuentes y frecuencia de emisión.** 58× ≈ 27× (fuentes activas) × 2,2× (emisión por fuente).
2. **El tamaño de cada evento es similar; cambia la frecuencia.** Dividiendo la tasa por la persistencia, un evento promedio emite ~790 kg/h en Neuquina y ~760 kg/h en la Pérmica (aproximación). Una fuente de la Pérmica emite en ~22 % de las observaciones; una de Neuquina, en ~10 %. Neuquina muestra un perfil más cercano a eventos intermitentes; la Pérmica, uno más crónico. Es una hipótesis consistente con los datos, no una conclusión cerrada.
3. **El sesgo de observación no explica la diferencia por fuente:** ambas cuencas tienen ~20 días observados por fuente. La cantidad de fuentes detectadas sí puede depender de la cobertura del territorio, que esta métrica no captura.
4. **El CO2 repite el patrón:** una central activa en Neuquina (~337.000 t CO2/año) y dos en la Pérmica (~2,68 Mt CO2/año). Por evento emiten cifras similares; la diferencia vuelve a ser la frecuencia de detección. El CO2 y el CH4 nunca se suman.

### Limitaciones

- Solo se detectan fuentes grandes: el índice es una cota inferior de la emisión real.
- Muestra chica en Neuquina (19 fuentes): los promedios tienen mucha incertidumbre.
- La cantidad de fuentes depende de la cobertura de observación de cada cuenca.
- La ventana de 12 meses es una decisión de diseño: otra ventana cambia los valores, no el patrón.
- La emisión por evento se aproxima dividiendo promedios.
- Una fuente con persistencia inválida (detectada por el check de calidad) se excluye de la comparación.

### Referencias

- Zhang et al. (2020), *Quantifying methane emissions from the largest oil-producing basin in the United States from space*, Science Advances. https://pmc.ncbi.nlm.nih.gov/articles/PMC7176423
- Environmental Defense Fund, *Permian Map Methodology* (campaña aérea 2019 de la Universidad de Arizona y NASA-JPL). https://edf.org/sites/default/files/documents/PermianMapMethodology_1.pdf
- Estudio de súper-emisores en la Pérmica de Nuevo México (2024). https://pmc.ncbi.nlm.nih.gov/articles/PMC12936207

---

## Notas analíticas

- **Las tasas de emisión de las plumas son instantáneas** (`emission_auto`, en kg/h, en un momento dado). Sumarlas no da "emisiones totales". Las métricas válidas son la cantidad de detecciones, la tasa promedio por detección y la tasa de las fuentes ponderada por persistencia.
- **Plumas sin emisión cuantificada.** Algunas plumas tienen `emission_auto` nulo: cuentan como detección, pero no entran en los promedios de tasa.
- **Neuquina ≠ Vaca Muerta.** Vaca Muerta es una formación geológica dentro de la cuenca Neuquina; el pipeline compara cuencas, tal como las asigna Carbon Mapper.

---

## Decisiones de diseño (resumen)

| Decisión | Motivo |
|---|---|
| ELT con capa raw fiel (`SUPER`) | Reprocesar sin volver a llamar a la API; tolerar cambios de esquema |
| Extracción por `data_interval` (no por watermark) | Idempotencia, backfill y estado en los metadatos de Airflow |
| JSON Lines en el staging | JSON anidado sin transformar, escritura en streaming, tolerancia a campos nuevos (ver arriba) |
| Airflow 3 con `LocalExecutor` | Pipeline batch diario: no hacen falta Celery ni Redis |
| dbt en un venv aparte dentro de la imagen de Airflow | Evitar el conflicto de dependencias de `dbt-redshift`; el mismo dbt sirve para pruebas manuales y para el DAG |
| Pluma ancla como clave de las fuentes | `source_name` cambia con cada pluma nueva; validado con datos (98,3 % de renombres recuperados) |
| SCD2 con estrategia `check` | `modified` puede cambiar sin cambios de negocio |
| Fuentes activas (12 meses) en la comparación | Evita sumar fuentes de distintos años; validado contra la literatura |
| Un solo schema con prefijos por capa | El warehouse disponible ofrece un único schema |

---

## Próximos pasos

- **Intensidad de metano:** normalizar las emisiones por producción de cada cuenca (emisión por unidad producida), sumando una fuente de datos de producción.
- **Parquet + S3 + `COPY`** para el staging y la carga, si crece el volumen.
- **Cosmos** para ver y reintentar cada modelo de dbt como una tarea de Airflow.
- Ampliar la comparación a otras cuencas (por ejemplo, San Jorge) agregándolas a la variable `basins_to_compare`.

---

## Atribución y términos de uso de los datos

Source: Carbon Mapper (data.carbonmapper.org). Los productos de datos de Carbon Mapper están sujetos a los [términos de Carbon Mapper](https://carbonmapper.org/terms), que exigen atribución y restringen el uso comercial. Este repositorio es un proyecto académico sin fines comerciales.