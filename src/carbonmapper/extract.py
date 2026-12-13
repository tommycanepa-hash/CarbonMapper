"""Módulo para interactuar con la API de Carbon Mapper y extraer
datos de plumas de metano y dióxido de carbono.

La URL base es https://api.carbonmapper.org/api/v1
La autenticación se hace enviando el header --> Authorization: Bearer <token>.





"""

import os

import requests
from dotenv import load_dotenv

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