"""Módulo para interactuar con la API de Carbon Mapper y extraer
datos de plumas de metano y dióxido de carbono.

La URL base es https://api.carbonmapper.org/api/v1
La autenticación se hace enviando el header --> Authorization: Bearer <token>.

Hoy el token se lee siempre de una variable de entorno. 
Para que Airflow pueda pasarlo desde una Connection, se hace inyectable:
Si se lo pasan, lo usa, y si no, lo busca en el entorno (así la CLI y el extractor standalone siguen funcionando)

Este patrón se llama inyección de dependencias: 
la función no decide de dónde sale el token, se lo dan. Por eso el mismo código funciona en la terminal, en el contenedor del extractor y en Airflow.


"""

import os

import requests
from dotenv import load_dotenv
from collections.abc import Iterator

BASE_URL = "https://api.carbonmapper.org/api/v1"
GASES = ("CH4", "CO2")  # gases que extrae el pipeline

# Lee el archivo .env y carga sus variables en el entorno
load_dotenv()


def get_token(token: str | None = None) -> str:
    """Usa el token recibido o, si no hay, el de la variable de entorno."""
    token = token or os.getenv("CARBONMAPPER_TOKEN")
    if not token:
        raise RuntimeError("No se encontró el token de Carbon Mapper.")
    return token


def get_plumes(gas: str = "CH4", limit: int = 5, token: str | None = None, **filters) -> dict:
    """Consulta el catálogo de plumas de Carbon Mapper para un gas (CH4 o CO2)."""
    if gas not in GASES:
        raise ValueError(f"Gas no soportado: {gas}. Opciones: {GASES}")

    headers = {"Authorization": f"Bearer {get_token(token)}"}
    params = {"limit": limit, "plume_gas": gas, **filters}

    response = requests.get(
        f"{BASE_URL}/catalog/plumes/annotated",
        headers=headers,
        params=params,
        timeout=30,
    )
    response.raise_for_status()
    return response.json()

def get_sources(token: str | None = None) -> list[dict]:
    """Descarga el catálogo completo de fuentes (snapshot)."""
    headers = {"Authorization": f"Bearer {get_token(token)}"}
    response = requests.get(f"{BASE_URL}/catalog/sources.geojson", headers=headers, timeout=300)
    response.raise_for_status()
    return response.json()["features"]

PAGE_SIZE = 1000


def iter_plumes(gas: str, token: str | None = None, **filters) -> Iterator[dict]:
    """Recorre todas las páginas de una consulta y devuelve las plumas de a una."""
    offset = 0
    while True:
        page = get_plumes(
            gas=gas, limit=PAGE_SIZE, offset=offset, sort="published_asc", token=token, **filters
        )
        items = page["items"]
        if not items:
            break
        yield from items
        offset += len(items)
        if offset >= page["total_count"]:
            break