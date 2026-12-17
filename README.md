# Pipeline de metano y CO2 de Carbon Mapper

Pipeline ELT incremental que extrae las plumas de metano (CH4) y dióxido de carbono (CO2) detectadas por satélite desde la API pública de [Carbon Mapper](https://carbonmapper.org), historiza cómo cambian esas detecciones a lo largo del tiempo y compara la **cuenca Neuquina** (donde se desarrolla Vaca Muerta, Argentina) con la **cuenca Pérmica** (Permian, EE. UU.).

> **Estado:** la extracción, la contenerización, la orquestación y la carga de la capa raw en Redshift están terminadas. La integración de la carga en el DAG y el modelado con dbt están en curso.

---

## Por qué este proyecto

Las estimaciones satelitales de emisiones **no son definitivas**. Carbon Mapper reprocesa las plumas con versiones nuevas de su algoritmo, reclasifica sus sectores y recalcula qué tan persistente es cada fuente emisora. Un dataset que guarda solo el último valor no puede responder:

- ¿Cuánto cambió la estimación de una pluma entre versiones del algoritmo?
- ¿Cómo se veía el reporte de una cuenca en una fecha pasada?
- ¿Cómo evoluciona la persistencia de los mayores emisores?

Este pipeline conserva la historia completa mediante **dimensiones lentamente cambiantes (SCD tipo 2)**, de modo que cada cambio queda auditable.

---

## Arquitectura

```
┌──────────────────┐    ┌──────────────────────────┐    ┌───────────────┐    ┌──────────────────────────┐
│  API REST de     │    │  Airflow 3 (Docker)      │    │  Capa raw     │    │  Redshift + dbt          │
│  Carbon Mapper   │───►│  DAG diario, idempotente │───►│  JSON Lines   │───►│  staging → SCD2 → marts  │
│  plumas, fuentes │    │  tareas por intervalo    │    │  dt=AAAA-MM-DD│    │  raw SUPER; dbt pendiente│
└──────────────────┘    └──────────────────────────┘    └───────────────┘    └──────────────────────────┘
```

**ELT por diseño:** Python solo extrae y deposita los datos crudos, fieles a la fuente. Todas las transformaciones de negocio ocurren en SQL, dentro del warehouse, con dbt. Cualquier campo que hoy se descarte puede recuperarse después desde la capa raw, sin volver a llamar a la API.

---

## Fuente de datos

| Entidad | Endpoint | Patrón de extracción | Volumen |
|---|---|---|---|
| Plumas (eventos) | `/catalog/plumes/annotated` | Incremental por fecha de modificación (`modified_at`), más una reconciliación completa semanal | ~47.700 en total; ~40 nuevas por día |
| Fuentes (emisores) | `/catalog/sources.geojson` | Snapshot completo diario | ~14.000 |

Comportamientos de la API descubiertos durante la exploración, que determinan el diseño:

- **Un gas por consulta.** El filtro `plume_gas` acepta un solo valor, así que CH4 y CO2 se extraen por separado. Nunca se suman entre sí: el `gas` forma parte del grano de toda métrica.
- **El nombre de las fuentes no es estable.** Cambia cuando se mueve el centro del grupo de plumas; ver [Identidad de las fuentes](#identidad-de-las-fuentes-la-pluma-ancla).
- **Las plumas eliminadas no se ven.** El filtro `status` no tiene efecto para cuentas comunes, así que las bajas se detectan por ausencia en la reconciliación completa semanal.
- **Cada pluma pertenece a exactamente una fuente** (verificado: 47.698 plumas, sin duplicados entre fuentes). Las fuentes traen el `basin_name`, que las plumas heredan a través de una tabla puente.
- **La publicación es por lotes**, en un minuto fijo de la hora (UTC). Una corrida diaria es suficiente.
- **Las URLs de las imágenes son firmadas y cambian en cada consulta.** Se excluyen de la detección de cambios; de lo contrario, cada corrida crearía una versión nueva en la SCD2.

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
│   ├── check_*.py           # Verificaciones: conexión a Redshift, contenido de las tablas raw
│   └── explore_*.py         # Scripts de análisis exploratorio usados en el diseño
├── dags/
│   └── carbonmapper_daily.py
├── airflow/
│   └── Dockerfile           # apache/airflow:3.4.0 + paquete carbonmapper
├── Dockerfile               # Imagen del extractor standalone (python:3.11-slim + uv)
├── docker-compose.yml       # Airflow 3 (LocalExecutor) + extractor standalone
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
| `load_type` | `incremental`, `full` o `snapshot`: indica a dbt qué cargas son fotos completas |
| `loaded_at` | Momento de la carga |

No se crea una columna por campo: desarmar el JSON es transformar, y eso le corresponde a dbt. Si la API agrega un campo, `SUPER` lo absorbe sin romper la carga. Las tablas se crean desde el código (`create table if not exists`).

### Carga idempotente

Por cada archivo, en **una sola transacción**: se borran las filas con ese `source_file` y se insertan las del archivo, por lotes de 500. Si algo falla, el `rollback` deshace también el borrado. Cargar el mismo archivo una o diez veces deja la tabla igual.

### Decisiones

- **Las URLs firmadas no entran al warehouse.** Vencen alrededor de una hora después de la consulta, no tienen valor analítico y ocupan ~73 % de cada pluma. Se conservan en los archivos locales, que siguen siendo la copia fiel de la fuente. Es una excepción consciente al principio de "raw fiel".
- **INSERT por lotes en lugar de `COPY` desde S3.** El entorno académico no incluye S3. `COPY` es la vía estándar y más rápida en Redshift, y sería la mejora natural si el volumen creciera.
- **Límite verificado:** `json_parse` recibe el JSON como `VARCHAR` (hasta 65.535 bytes). El registro más grande medido pesa 25 KB.
- **Schema entrecomillado:** el schema del entorno académico empieza con un dígito, así que todo el SQL lo usa entre comillas dobles.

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

**Detalle de implementación:** la fecha se busca en cualquier posición del `plume_id` (`[0-9]{8}t[0-9]{6}`), porque el prefijo del instrumento AVIRIS-3 (`av3`) termina en un dígito.

---

## Orquestación (Airflow 3)

### Servicios

Airflow corre con `LocalExecutor` sobre Docker Compose: `postgres` (base de metadatos), `airflow-init`, `api-server` (interfaz web), `scheduler` y `dag-processor`. Redis, los workers de Celery y el triggerer no hacen falta para un pipeline batch diario.

### DAG: `carbonmapper_daily`

```
extract_plumes_incremental [CH4, CO2] ─┐
extract_sources_snapshot ──────────────┼─► fin
es_domingo ─┬─► reconciliacion_ch4 ────┤
            ├─► reconciliacion_co2 ────┤
            └──────────────────────────┘
```

| Práctica | Implementación |
|---|---|
| Procesar "el día de ayer" | `CronDataIntervalTimetable("0 0 * * *", UTC)`: la corrida de las 00:00 UTC procesa el día anterior |
| Fechas del run, nunca `today()` | Las tareas reciben `data_interval_start` / `data_interval_end`; `now()` solo se usa para la metadata de carga `_extracted_at` |
| Idempotencia | Ruta de salida determinística por intervalo, escritura atómica |
| Tareas chicas y atómicas | Dynamic task mapping por gas: si falla CO2, se reintenta solo CO2 |
| Reintentos | `retries=2`, `retry_delay=5m`, `execution_timeout=30m` (dimensionado con una reconciliación completa medida en ~10 minutos) |
| XCom solo para datos chicos | Las tareas devuelven solo `{gas, path, count}`; los datos viajan por archivos |
| Sin código pesado en el nivel superior | Los imports del paquete se hacen dentro de las tareas |
| Credenciales fuera del código | Connection de Airflow `carbonmapper_api`, definida por variable de entorno |
| Branching | `@task.branch` dispara la reconciliación completa los domingos; la tarea que une las ramas usa `none_failed_min_one_success` |
| Recuperación de huecos | `catchup=True` con `max_active_runs=1`: los intervalos perdidos mientras la máquina estuvo apagada se ejecutan en orden cuando Airflow vuelve |

### Semántica de fechas (verificada)

| Disparo | `logical_date` | Día que procesa |
|---|---|---|
| Corrida programada | Inicio del intervalo | El mismo día |
| `airflow backfill create` | Inicio del intervalo | El mismo día |
| `airflow dags test <D>` / disparo manual | Fin del intervalo | **El día anterior a `D`** |

Para reprocesar un día puntual, hay que **limpiar** ("Clear") su corrida programada desde la interfaz, en lugar de disparar una corrida manual nueva.

---

## Cómo ejecutarlo

### Requisitos

- Docker con Compose v2. En Windows: Docker Desktop con la integración WSL habilitada; los comandos se ejecutan desde una terminal de WSL.
- Un token de la API de Carbon Mapper.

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
| `REDSHIFT_HOST`, `REDSHIFT_PORT`, `REDSHIFT_DB`, `REDSHIFT_USER`, `REDSHIFT_PASSWORD`, `REDSHIFT_SCHEMA` | Conexión a Redshift para la carga local |

### Airflow

```bash
docker compose build
docker compose up airflow-init
docker compose up -d                 # interfaz en http://localhost:8080
```

```bash
# Ejecutar el DAG una vez para una fecha (procesa el día anterior)
docker compose exec airflow-scheduler airflow dags test carbonmapper_daily 2026-12-16

# Backfill de un rango de fechas (procesa cada día del rango)
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id carbonmapper_daily --from-date 2026-12-08 --to-date 2026-12-12
```

Para detener los servicios: `docker compose down`. **No** agregues `-v`: borra el volumen que guarda el historial de corridas de Airflow.

### Extractor standalone y CLI local

```bash
docker compose run --rm extractor python -m carbonmapper.extract_plumes --date 2026-12-15
docker compose run --rm extractor python -m carbonmapper.extract_plumes --date 2026-12-15 --full
docker compose run --rm extractor python -m carbonmapper.extract_sources --date 2026-12-15
```

En local, con [uv](https://docs.astral.sh/uv/): `uv run python -m carbonmapper.extract_plumes --date 2026-12-15`.

### Carga en Redshift (local)

```bash
uv run python -m carbonmapper.check_redshift                 # conexión, permisos y tipo SUPER
uv run python -m carbonmapper.load --file data/raw/plumes/dt=2026-12-15/plumes_CH4_incremental.jsonl
uv run python -m carbonmapper.load --all                     # carga inicial de todo data/raw
uv run python -m carbonmapper.check_raw                      # filas por tipo de carga
```

---

## Validación

| Prueba | Resultado |
|---|---|
| Idempotencia | Ejecutar `dags test` dos veces para la misma fecha dejó un solo archivo por gas, sobrescrito, con la misma cantidad de registros |
| Branching y protección de snapshots | La corrida del domingo 2026-12-13 eligió las dos tareas de reconciliación; la protección las salteó (intervalo pasado) y la tarea de unión terminó bien |
| Corrida programada en vivo | La corrida del 2026-12-15 extrajo ambos gases y el snapshot de fuentes |
| Backfill | 2026-12-08 → 2026-12-12 generó cinco corridas exitosas y las particiones `dt=2026-12-08` … `dt=2026-12-12`, con los snapshots salteados |
| Contexto de build de Docker | ~157 kB: los datos y los secretos quedan fuera de las imágenes |
| Idempotencia de la carga | Cargar dos veces el mismo archivo dejó 69 filas en `raw_plumes`, no 138 |
| Carga inicial completa | `full`: 95.396 filas (2 × 39.230 CH4 + 2 × 8.468 CO2); `incremental`: 463 filas; `snapshot`: 28.503 fuentes en dos días |

---

## Notas analíticas

Estas reglas guían los modelos de dbt:

- **Las tasas de emisión son instantáneas** (`emission_auto`, en kg/h, para una pluma en un momento dado). Sumarlas no da "emisiones totales". Las métricas válidas son la cantidad de detecciones, la tasa promedio por detección y la tasa de las fuentes ponderada por persistencia.
- **Sesgo de observación.** La cuenca Pérmica se observa con mucha más frecuencia que la Neuquina, así que los conteos brutos de detecciones no son comparables. Las comparaciones usan la persistencia (detecciones ÷ observaciones).
- **Plumas sin emisión cuantificada.** Algunas plumas tienen `emission_auto` nulo: cuentan como detección, pero no entran en los promedios de tasa.
- **Neuquina ≠ Vaca Muerta.** Vaca Muerta es una formación geológica dentro de la cuenca Neuquina; el pipeline compara cuencas, tal como las asigna Carbon Mapper.

---

## Hoja de ruta

- [x] Extracción incremental e idempotente de plumas (CH4 y CO2) y fuentes
- [x] Contenerización (Docker, Docker Compose)
- [x] Orquestación con Airflow 3
- [x] Carga idempotente de los JSON Lines crudos en Redshift
- [ ] Carga integrada en el DAG de Airflow
- [ ] Modelos de staging en dbt
- [ ] Snapshots SCD2 de plumas y fuentes
- [ ] Marts: Neuquina vs. Pérmica, revisiones de emisiones, principales fuentes persistentes

---

## Atribución y términos de uso de los datos

Source: Carbon Mapper (data.carbonmapper.org). Los productos de datos de Carbon Mapper están sujetos a los [términos de Carbon Mapper](https://carbonmapper.org/terms), que exigen atribución y restringen el uso comercial. Este repositorio es un proyecto académico sin fines comerciales.