"""Registro de días y tiendas capturados, con alerta si una tienda trae pocos productos.

Escribe ``$DATA_DIR/ipc/registro_capturas.csv`` y avisa ``BAJO`` si una tienda del día tiene
menos del 85 % de los productos de referencia (captura del 15 dic 2026).
"""

import csv

import pyarrow.parquet as pq

from captura_precios import DATA_DIR

REFERENCIA_15DIC = {"metro": 13028, "plaza_vea": 10556, "tottus": 9131, "wong": 16577}
UMBRAL = 0.85


def main() -> int:
    base = DATA_DIR / "parquet" / "observaciones"
    filas = []
    for archivo in sorted(base.glob("fecha=*/tienda=*/parte.parquet")):
        fecha = archivo.parent.parent.name.split("=", 1)[1]
        tienda = archivo.parent.name.split("=", 1)[1]
        n = pq.ParquetFile(archivo).metadata.num_rows
        ref = REFERENCIA_15DIC.get(tienda)
        estado = "sin_referencia" if not ref else ("ok" if n >= UMBRAL * ref else "BAJO")
        filas.append({"fecha": fecha, "tienda": tienda, "filas": n,
                      "referencia_15dic": ref or "", "estado": estado})
    salida = DATA_DIR / "registro_capturas.csv"
    salida.parent.mkdir(parents=True, exist_ok=True)
    with salida.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, ["fecha", "tienda", "filas", "referencia_15dic", "estado"])
        w.writeheader()
        w.writerows(filas)
    if filas:
        ultima = max(f["fecha"] for f in filas)
        del_dia = [f for f in filas if f["fecha"] == ultima]
        for f in del_dia:
            print(f"{f['fecha']} {f['tienda']}: {f['filas']} filas (ref. {f['referencia_15dic']}) -> {f['estado']}")
        for t in sorted(set(REFERENCIA_15DIC) - {f["tienda"] for f in del_dia}):
            print(f"{ultima} {t}: SIN CAPTURA")
    print(f"Registro: {len(filas)} filas")
    return 0
