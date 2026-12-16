"""Consolidación sin pisar capturas mejores y control estricto del día (pedido de Codex, ronda 3)."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from captura_precios.consolidar import consolidar

FECHA, TIENDA = "2026-12-17", "wong"


def _corrida(base: Path, filas: int, estado: str, corrida: str) -> Path:
    suf = Path(f"fecha={FECHA}") / f"tienda={TIENDA}"
    obs = base / "observaciones" / suf / "parte.parquet"
    obs.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"sku": [str(i) for i in range(filas)]}), obs)
    cor = base / "corridas" / suf / f"{corrida}.parquet"
    cor.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"corrida_id": [corrida], "estado": [estado]}), cor)
    return obs


def _huella(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def _guardada(almacen: Path) -> Path:
    return almacen / "observaciones" / f"fecha={FECHA}" / f"tienda={TIENDA}" / "parte.parquet"


def test_ok_no_lo_pisa_un_parcial_ni_un_cero(tmp_path):
    almacen = tmp_path / "almacen"
    consolidar(_corrida(tmp_path / "r1", 100, "ok", "c1").parents[3], almacen)
    buena = _huella(_guardada(almacen))
    for n, (filas, estado) in enumerate([(120, "parcial"), (0, "fallida"), (90, "ok")], 2):
        informe = consolidar(_corrida(tmp_path / f"r{n}", filas, estado, f"c{n}").parents[3], almacen)
        assert "conserva la guardada" in informe[0]
        assert _huella(_guardada(almacen)) == buena
    # Las corridas se acumulan todas (trazabilidad), aunque no ganen.
    assert len(list((almacen / "corridas").rglob("*.parquet"))) == 4


def test_parcial_lo_reemplaza_un_ok_y_el_empate_conserva(tmp_path):
    almacen = tmp_path / "almacen"
    consolidar(_corrida(tmp_path / "r1", 50, "parcial", "c1").parents[3], almacen)
    informe = consolidar(_corrida(tmp_path / "r2", 40, "ok", "c2").parents[3], almacen)
    assert "reemplaza" in informe[0] and pq.ParquetFile(_guardada(almacen)).metadata.num_rows == 40
    antes = _huella(_guardada(almacen))
    informe = consolidar(_corrida(tmp_path / "r3", 40, "ok", "c3").parents[3], almacen)
    assert "conserva la guardada" in informe[0] and _huella(_guardada(almacen)) == antes


def test_registro_estricto_falla_si_falta_una_tienda(tmp_path, monkeypatch, capsys):
    import captura_precios.registro as R

    base = tmp_path / "ipc"
    monkeypatch.setattr(R, "DATA_DIR", base)
    for tienda, filas in [("metro", 13000), ("plaza_vea", 10500), ("tottus", 9100)]:
        p = base / "parquet" / "observaciones" / f"fecha={FECHA}" / f"tienda={tienda}" / "parte.parquet"
        p.parent.mkdir(parents=True)
        pq.write_table(pa.table({"sku": [str(i) for i in range(filas)]}), p)
    assert R.main(FECHA, estricto=False) == 0
    assert R.main(FECHA, estricto=True) == 1
    assert "wong: SIN CAPTURA" in capsys.readouterr().out
    # Completa pero una tienda muy baja: también falla.
    p = base / "parquet" / "observaciones" / f"fecha={FECHA}" / "tienda=wong" / "parte.parquet"
    p.parent.mkdir(parents=True)
    pq.write_table(pa.table({"sku": ["1"] * 100}), p)
    assert R.main(FECHA, estricto=True) == 1
    pq.write_table(pa.table({"sku": [str(i) for i in range(17000)]}), p)
    assert R.main(FECHA, estricto=True) == 0
