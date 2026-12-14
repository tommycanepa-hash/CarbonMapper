"""Módulo para interactuar con la API de Carbon Mapper y extraer
datos de plumas de metano y dióxido de carbono.

La URL base es https://api.carbonmapper.org/api/v1
La autenticación se hace enviando el header --> Authorization: Bearer <token>.





"""

import os

import requests
from dotenv import load_dotenv
from collections.abc import Iterator

BASE_URL = "https://api.carbonmapper.org/api/v1"
GASES = ("CH4", "CO2")  # gases que extrae el pipeline

# Lee el archivo .env y carga sus variables en el entorno
load_dotenv()


def get_token() -> str:
    """Obtiene el token desde las variables de entorno."""
    token = os.getenv("CARBONMAPPER_TOKEN")
    if not token:
        raise RuntimeError("No se encontró CARBONMAPPER_TOKEN. ¿Creaste el archivo .env?")
    return token


def get_plumes(gas: str = "CH4", limit: int = 5, **filters) -> dict:
    """Consulta el catálogo de plumas de Carbon Mapper para un gas (CH4 o CO2)."""
    if gas not in GASES:
        raise ValueError(f"Gas no soportado: {gas}. Opciones: {GASES}")

    headers = {"Authorization": f"Bearer {get_token()}"}
    params = {"limit": limit, "plume_gas": gas, **filters}

    response = requests.get(
        f"{BASE_URL}/catalog/plumes/annotated",
        headers=headers,
        params=params,
        timeout=30,
    )
    response.raise_for_status()
    return response.json()

def get_sources() -> list[dict]:
    """Descarga el catálogo completo de fuentes (snapshot)."""
    headers = {"Authorization": f"Bearer {get_token()}"}
    response = requests.get(
        f"{BASE_URL}/catalog/sources.geojson",
        headers=headers,
        timeout=300,  # es un archivo grande: más margen que en las plumas
    )
    response.raise_for_status()
    return response.json()["features"]

PAGE_SIZE = 1000


def iter_plumes(gas: str, **filters) -> Iterator[dict]:
    """Recorre todas las páginas de una consulta y devuelve las plumas de a una."""
    offset = 0
    while True:
        page = get_plumes(gas=gas, limit=PAGE_SIZE, offset=offset, sort="published_asc", **filters)
        items = page["items"]
        if not items:
            break
        yield from items
        offset += len(items)
        if offset >= page["total_count"]:
            break