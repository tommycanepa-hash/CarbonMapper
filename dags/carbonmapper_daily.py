"""Pipeline diario de Carbon Mapper.

- Plumas: extracción incremental del intervalo del run (idempotente, backfilleable).
- Fuentes: snapshot diario del catálogo (solo en corridas actuales).
- Domingos: reconciliación completa de plumas (solo en corridas actuales).
"""
from datetime import datetime, timedelta, timezone

from airflow.sdk.exceptions import AirflowSkipException
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import BaseHook, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

GASES = ["CH4", "CO2"]
CONN_ID = "carbonmapper_api"


def _token() -> str:
    """Token de la API desde la Connection de Airflow (nunca en el código)."""
    return BaseHook.get_connection(CONN_ID).password


def _ensure_live_run(data_interval_end: datetime) -> None:
    """Los snapshots reflejan el estado ACTUAL de la API.

    En un backfill (intervalo de hace más de un día) se saltean, para no guardar
    la foto de hoy con la fecha de un día pasado.
    """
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
    tags=["carbonmapper", "extract"],
)
def carbonmapper_daily():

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

    fin = EmptyOperator(task_id="fin", trigger_rule="none_failed_min_one_success")

    incrementales = extract_plumes_incremental.expand(gas=GASES)
    fuentes = extract_sources_snapshot()
    rama = es_domingo()
    reconciliaciones = [
        reconciliar.override(task_id=f"reconciliacion_{gas.lower()}")(gas) for gas in GASES
    ]

    [incrementales, fuentes] >> fin
    rama >> reconciliaciones >> fin
    rama >> fin


carbonmapper_daily()