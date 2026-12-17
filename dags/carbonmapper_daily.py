"""Pipeline diario de Carbon Mapper: extracción, carga raw en Redshift y transformación con dbt.

- Plumas: extracción incremental del intervalo del run (idempotente, backfilleable).
- Fuentes: snapshot diario del catálogo (solo en corridas actuales).
- Domingos: reconciliación completa de plumas (solo en corridas actuales).
- Cada archivo extraído se carga en Redshift (DELETE + INSERT idempotente), de a una carga por vez.
- Al final, dbt build: staging, intermediate, marts, snapshots SCD2 y tests.
"""
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import BaseHook, dag, task
from airflow.sdk.exceptions import AirflowSkipException
from airflow.timetables.interval import CronDataIntervalTimetable

GASES = ["CH4", "CO2"]
API_CONN_ID = "carbonmapper_api"
REDSHIFT_CONN_ID = "redshift_academico"
REDSHIFT_POOL = "redshift"  # 1 slot: las escrituras en Redshift van de a una

DBT_BIN = "/opt/airflow/dbt_venv/bin/dbt"  # dbt en un entorno virtual aparte (sin conflictos de dependencias)
DBT_DIR = "/opt/airflow/dbt"               # proyecto dbt montado desde ./dbt


def _token() -> str:
    """Token de la API desde la Connection de Airflow (nunca en el código)."""
    return BaseHook.get_connection(API_CONN_ID).password


def _redshift() -> tuple[dict, str]:
    """Parámetros de conexión y schema destino desde la Connection de Redshift."""
    conn = BaseHook.get_connection(REDSHIFT_CONN_ID)
    params = {
        "host": conn.host,
        "port": conn.port or 5439,
        "database": conn.schema,  # en las Connections, "schema" es la base de datos
        "user": conn.login,
        "password": conn.password,
    }
    return params, conn.extra_dejson["target_schema"]


def _ensure_live_run(data_interval_end: datetime) -> None:
    """Los snapshots reflejan el estado ACTUAL de la API: se saltean en backfills."""
    if datetime.now(timezone.utc) - data_interval_end > timedelta(days=1):
        raise AirflowSkipException("Snapshot no reproducible para un intervalo pasado (backfill).")


@dag(
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 16, tzinfo=timezone.utc),
    catchup=True,
    max_active_runs=1,
    max_active_tasks=2,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["carbonmapper", "extract", "load", "transform"],
)
def carbonmapper_daily():

    # ── Extracción ────────────────────────────────────────────
    @task
    def extract_plumes_incremental(gas: str, data_interval_start=None, data_interval_end=None) -> dict:
        from carbonmapper.extract_plumes import extract_plumes_window

        return extract_plumes_window(gas, data_interval_start, data_interval_end, token=_token())

    @task
    def extract_sources_snapshot(data_interval_start=None, data_interval_end=None) -> dict:
        _ensure_live_run(data_interval_end)
        from carbonmapper.extract_sources import extract_sources_snapshot as snapshot

        return snapshot(data_interval_start.date(), token=_token())

    @task.branch
    def es_domingo(data_interval_start=None) -> list[str] | str:
        if data_interval_start.weekday() == 6:
            return [f"reconciliacion_{gas.lower()}" for gas in GASES]
        return "fin"

    @task
    def reconciliar(gas: str, data_interval_start=None, data_interval_end=None) -> dict:
        _ensure_live_run(data_interval_end)
        from carbonmapper.extract_plumes import extract_plumes_full

        return extract_plumes_full(gas, data_interval_start.date(), token=_token())

    # ── Carga ─────────────────────────────────────────────────
    @task(pool=REDSHIFT_POOL)
    def load_raw(extraction: dict) -> dict:
        """Carga en Redshift el archivo que produjo la extracción (recibido por XCom)."""
        from carbonmapper.load import load_file

        params, schema = _redshift()
        return load_file(extraction["path"], schema=schema, conn_params=params)

    fin = EmptyOperator(task_id="fin", trigger_rule="none_failed_min_one_success")

    # ── Transformación ────────────────────────────────────────
    # seed + run + snapshot + test, en el orden del DAG de dbt.
    # Si falla un modelo o un test, la tarea falla; un warning no la frena.
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT_BIN} build --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    # ── Flujo ─────────────────────────────────────────────────
    incrementales = extract_plumes_incremental.expand(gas=GASES)
    cargas_incrementales = load_raw.override(task_id="load_plumes_incremental").expand(
        extraction=incrementales
    )

    fuentes = extract_sources_snapshot()
    carga_fuentes = load_raw.override(task_id="load_sources_snapshot")(fuentes)

    rama = es_domingo()
    for gas in GASES:
        reconciliacion = reconciliar.override(task_id=f"reconciliacion_{gas.lower()}")(gas)
        carga = load_raw.override(task_id=f"load_reconciliacion_{gas.lower()}")(reconciliacion)
        rama >> reconciliacion
        carga >> fin

    [cargas_incrementales, carga_fuentes] >> fin
    rama >> fin
    fin >> dbt_build


carbonmapper_daily()