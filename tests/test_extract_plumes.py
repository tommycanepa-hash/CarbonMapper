"""Tests de la extracción por intervalo (incrementalidad)."""
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from carbonmapper import extract_plumes, landing


def test_extract_window_usa_el_intervalo(tmp_path, monkeypatch):
    """Pide a la API exactamente [inicio - 2 h, fin) y anota cada registro con _extracted_at."""
    monkeypatch.setattr(landing, "RAW_DIR", tmp_path)

    filtros_recibidos = {}

    def api_simulada(gas, token=None, **filters):
        filtros_recibidos.update(filters)
        yield {"id": "pluma-1", "modified": "2026-12-15T10:19:27Z"}

    monkeypatch.setattr(extract_plumes, "iter_plumes", api_simulada)

    inicio = datetime(2026, 12, 15, tzinfo=timezone.utc)
    resultado = extract_plumes.extract_plumes_window("CH4", inicio, inicio + timedelta(days=1))

    assert filtros_recibidos["modified_at"] == "2026-12-14T22:00:00Z/2026-12-16T00:00:00Z"
    assert resultado["count"] == 1
    assert Path(resultado["path"]).as_posix().endswith("plumes/dt=2026-12-15/plumes_CH4_incremental.jsonl")

    registro = json.loads(Path(resultado["path"]).read_text(encoding="utf-8").splitlines()[0])
    assert "_extracted_at" in registro