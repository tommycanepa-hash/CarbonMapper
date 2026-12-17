"""Tests de la escritura a la capa raw (idempotencia)."""
from datetime import date

from carbonmapper import landing


def test_write_jsonl_es_idempotente(tmp_path, monkeypatch):
    """Escribir dos veces el mismo día y nombre deja un solo archivo, sobrescrito, sin temporales."""
    monkeypatch.setattr(landing, "RAW_DIR", tmp_path)
    registros = [{"id": "a"}, {"id": "b"}]

    ruta_1 = landing.write_jsonl(registros, "plumes", name="plumes_CH4_incremental", run_date=date(2026, 12, 15))
    ruta_2 = landing.write_jsonl(registros, "plumes", name="plumes_CH4_incremental", run_date=date(2026, 12, 15))

    assert ruta_1 == ruta_2
    assert ruta_1.parent.name == "dt=2026-12-15"
    assert len(ruta_1.read_text(encoding="utf-8").splitlines()) == 2
    assert list(tmp_path.rglob("*.tmp")) == []