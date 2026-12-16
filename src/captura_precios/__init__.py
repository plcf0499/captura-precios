"""Captura diaria de precios publicados por supermercados en línea de Lima.

Proyecto académico (PEU Ciencia del Dato 2026). Guarda, por día y tienda, un Parquet con los
productos y precios publicados. La lista de tiendas está en ``datos/tiendas.yaml``.

Los datos se escriben en ``$DATA_DIR/ipc`` (por defecto ``data/ipc`` en la raíz del repositorio),
con la misma estructura que usa el proyecto principal.
"""

import os
from pathlib import Path

DATOS_VERSIONADOS = Path(__file__).resolve().parent / "datos"
_RAIZ_REPO = Path(__file__).resolve().parents[2]
DATA_DIR = Path(os.environ.get("DATA_DIR") or _RAIZ_REPO / "data") / "ipc"
