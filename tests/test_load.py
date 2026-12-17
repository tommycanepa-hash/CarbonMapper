"""Tests de las transformaciones previas a la carga en Redshift."""
import json

import pytest

from carbonmapper import load


def _escribir_jsonl(ruta, registros):
    ruta.parent.mkdir(parents=True, exist_ok=True)
    ruta.write_text("".join(json.dumps(r) + "\n" for r in registros), encoding="utf-8")


def test_iter_payloads_quita_urls_firmadas(tmp_path):
    """Las 5 URLs firmadas (vencen en ~1 h) no llegan al warehouse; el resto del registro sí."""
    archivo = tmp_path / "plumas.jsonl"
    _escribir_jsonl(archivo, [{
        "id": "a", "emission_auto": 10.5,
        "plume_png": "https://x", "plume_rgb_png": "https://x", "plume_tif": "https://x",
        "con_tif": "https://x", "rgb_png": "https://x",
    }])

    payloads = [json.loads(p) for p in load.iter_payloads(archivo, "plumes")]

    assert payloads == [{"id": "a", "emission_auto": 10.5}]


def test_iter_payloads_rechaza_registros_demasiado_grandes(tmp_path):
    """Un registro que supera el límite de VARCHAR de json_parse frena la carga con un error claro."""
    archivo = tmp_path / "fuentes.jsonl"
    _escribir_jsonl(archivo, [{"properties": {"texto": "x" * 70_000}}])

    with pytest.raises(ValueError, match="supera el límite"):
        list(load.iter_payloads(archivo, "sources"))


@pytest.mark.parametrize(
    ("relativa", "load_type"),
    [
        ("plumes/dt=2026-12-15/plumes_CH4_incremental.jsonl", "incremental"),
        ("plumes/dt=2026-12-13/plumes_CO2_full.jsonl", "full"),
        ("sources/dt=2026-12-15/sources.jsonl", "snapshot"),
    ],
)
def test_file_metadata_deriva_clave_y_tipo_de_carga(tmp_path, monkeypatch, relativa, load_type):
    """source_file (la clave de idempotencia) es la ruta relativa; el tipo de carga sale del nombre."""
    monkeypatch.setattr(load, "RAW_DIR", tmp_path)
    archivo = tmp_path / relativa
    _escribir_jsonl(archivo, [])

    meta = load.file_metadata(archivo)

    assert meta["source_file"] == relativa
    assert meta["partition_date"] == relativa.split("dt=")[1][:10]
    assert meta["load_type"] == load_type