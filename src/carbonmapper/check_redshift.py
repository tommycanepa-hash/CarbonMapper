"""Prueba de conectividad y permisos contra el Redshift del curso."""
import json
import os

import redshift_connector
from dotenv import load_dotenv

load_dotenv()
schema = f'"{os.environ["REDSHIFT_SCHEMA"]}"'  # entre comillas dobles: el nombre empieza con un dígito

conn = redshift_connector.connect(
    host=os.environ["REDSHIFT_HOST"],
    port=int(os.environ.get("REDSHIFT_PORT", "5439")),
    database=os.environ["REDSHIFT_DB"],
    user=os.environ["REDSHIFT_USER"],
    password=os.environ["REDSHIFT_PASSWORD"],
    timeout=15,
)
cur = conn.cursor()

# 1) ¿Llego al servidor?
cur.execute("select version()")
print("1. Conexión OK:", cur.fetchone()[0][:70])

# 2) ¿Puedo crear tablas en mi schema y usar el tipo SUPER (JSON semiestructurado)?
cur.execute(f"create table if not exists {schema}._prueba_super (payload super)")
pluma = {"gas": "CH4", "emission_auto": 1302.27}
cur.execute(f"insert into {schema}._prueba_super select json_parse(%s)", (json.dumps(pluma),))
cur.execute(f"select p.payload.gas, p.payload.emission_auto from {schema}._prueba_super p")
print("2. SUPER OK:", cur.fetchall())

# 3) Limpieza
cur.execute(f"drop table {schema}._prueba_super")
conn.commit()
print("3. Permisos de CREATE / INSERT / DROP en el schema OK")
conn.close()