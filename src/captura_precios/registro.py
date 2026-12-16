"""Registro de días y tiendas capturados, con control del día.

Escribe ``$DATA_DIR/ipc/registro_capturas.csv`` y revisa una fecha (por defecto, hoy en Lima):
cada tienda debe estar y traer al menos el 85 % de los productos de referencia (captura del
15 dic 2026). Con ``estricto`` devuelve 1 si falta una tienda o alguna queda ``BAJO``, para que
el flujo termine en rojo y GitHub avise por correo.
"""

from __future__ import annotations

import csv
from datetime import datetime
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq

from captura_precios import DATA_DIR

REFERENCIA_15DIC = {"metro": 13028, "plaza_vea": 10556, "tottus": 9131, "wong": 16577}
UMBRAL = 0.85


def hoy_lima() -> str:
    return datetime.now(ZoneInfo("America/Lima")).date().isoformat()


def main(fecha: str | None = None, estricto: bool = False) -> int:
    fecha = fecha or hoy_lima()
    base = DATA_DIR / "parquet" / "observaciones"
    filas = []
    for archivo in sorted(base.glob("fecha=*/tienda=*/parte.parquet")):
        f = archivo.parent.parent.name.split("=", 1)[1]
        tienda = archivo.parent.name.split("=", 1)[1]
        n = pq.ParquetFile(archivo).metadata.num_rows
        ref = REFERENCIA_15DIC.get(tienda)
        estado = "sin_referencia" if not ref else ("ok" if n >= UMBRAL * ref else "BAJO")
        filas.append({"fecha": f, "tienda": tienda, "filas": n,
                      "referencia_15dic": ref or "", "estado": estado})
    salida = DATA_DIR / "registro_capturas.csv"
    salida.parent.mkdir(parents=True, exist_ok=True)
    with salida.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, ["fecha", "tienda", "filas", "referencia_15dic", "estado"])
        w.writeheader()
        w.writerows(filas)
    del_dia = {f["tienda"]: f for f in filas if f["fecha"] == fecha}
    problemas = 0
    for tienda in sorted(REFERENCIA_15DIC):
        f = del_dia.get(tienda)
        if f is None:
            print(f"{fecha} {tienda}: SIN CAPTURA")
            problemas += 1
        else:
            print(f"{fecha} {tienda}: {f['filas']} filas (ref. {f['referencia_15dic']}) -> {f['estado']}")
            problemas += f["estado"] == "BAJO"
    print(f"Registro: {len(filas)} filas · {fecha}: {'completo' if not problemas else f'{problemas} problema(s)'}")
    return 1 if (estricto and problemas) else 0
