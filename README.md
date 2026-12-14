# CarbonMapper

Pipeline ELT de emisiones de metano (CH₄) y CO₂ detectadas por satélite, a partir de la API pública de [Carbon Mapper](https://carbonmapper.org/), con foco en la cuenca de Vaca Muerta.

> 🚧 Proyecto en construcción — TP integrador de Data Engineer Applications.

## Objetivo

- Extracción **incremental** desde la API (solo registros nuevos o modificados).
- Carga en crudo y transformación en el warehouse con **dbt** (enfoque ELT).
- Historización de cambios con una tabla **SCD Tipo 2**.
- Orquestación con **Airflow** en **Docker**; warehouse en **Redshift**.

## Arquitectura

```
Carbon Mapper API → Python (extract & load) → Redshift (raw) → dbt (staging → marts)
                     └──────────── orquestado por Airflow ────────────┘
```

## Setup local

Requiere [uv](https://docs.astral.sh/uv/).

1. Instalar dependencias:
   ```bash
   uv sync
   ```
2. Crear un archivo `.env` en la raíz con el token de la API (no se versiona):
   ```
   CARBONMAPPER_TOKEN=<tu_token>
   ```
3. Ejecutar:
   ```bash
   uv run python -m carbonmapper
   ```

## Variables de entorno

| Variable | Descripción |
|---|---|
| `CARBONMAPPER_TOKEN` | Token de la API de Carbon Mapper |