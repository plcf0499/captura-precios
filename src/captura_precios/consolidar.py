"""Lleva la captura del runner al almacén (rama ``datos``) sin pisar una captura mejor.

Regla (por fecha y tienda): la observación nueva reemplaza a la guardada solo si su corrida es
de igual o mejor estado (ok > parcial > cancelada > fallida) y, a igual estado, trae al menos
tantas filas. Ante empate exacto se conserva la guardada. Los resúmenes de corrida
(``corridas/…/<corrida_id>.parquet``) se agregan siempre: no se pisan entre sí.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pyarrow.parquet as pq

RANGO = {"ok": 3, "parcial": 2, "cancelada": 1, "fallida": 0}


def _filas(archivo: Path) -> int:
    return pq.ParquetFile(archivo).metadata.num_rows


def _estado(corridas: Path) -> int:
    """Mejor estado entre las corridas de la carpeta (``-1`` si no hay)."""
    mejor = -1
    for f in corridas.glob("*.parquet"):
        t = pq.read_table(f, columns=["estado"]).to_pylist()
        for fila in t:
            mejor = max(mejor, RANGO.get(fila["estado"], -1))
    return mejor


def consolidar(origen: Path, destino: Path) -> list[str]:
    """``origen`` y ``destino`` son carpetas ``…/ipc/parquet``. Devuelve un informe por tienda."""
    informe: list[str] = []
    for nueva in sorted(origen.glob("observaciones/fecha=*/tienda=*/parte.parquet")):
        rel = nueva.relative_to(origen)
        guardada = destino / rel
        sufijo = Path(*rel.parts[1:3])  # fecha=…/tienda=…
        cor_nueva = origen / "corridas" / sufijo
        cor_guardada = destino / "corridas" / sufijo
        n_nueva, e_nueva = _filas(nueva), _estado(cor_nueva)
        if guardada.exists():
            n_vieja, e_vieja = _filas(guardada), _estado(cor_guardada)
            mejor = (e_nueva, n_nueva) > (e_vieja, n_vieja)
            accion = "reemplaza" if mejor else "conserva la guardada"
        else:
            n_vieja, mejor, accion = None, True, "nueva"
        if mejor:
            guardada.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(nueva, guardada)
        if cor_nueva.is_dir():
            cor_guardada.mkdir(parents=True, exist_ok=True)
            for f in cor_nueva.glob("*.parquet"):
                if not (cor_guardada / f.name).exists():
                    shutil.copy2(f, cor_guardada / f.name)
        informe.append(f"{'/'.join(sufijo.parts)}: {n_nueva} filas nuevas, "
                       f"{n_vieja if n_vieja is not None else '-'} guardadas -> {accion}")
    return informe
