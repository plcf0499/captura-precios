"""Elige el capturador según la plataforma de la tienda (``tiendas.yaml``, campo ``plataforma``)."""

from __future__ import annotations

from typing import Any

from captura_precios import tottus, vtex
from captura_precios.vtex import ConfigTienda, ResultadoCorrida

CAPTURADORES = {"vtex": vtex.capturar_tienda, "falabella": tottus.capturar_tienda}


def capturar_tienda(cfg: ConfigTienda, **kwargs: Any) -> ResultadoCorrida:
    try:
        capturador = CAPTURADORES[cfg.plataforma]
    except KeyError:
        raise ValueError(f"Plataforma desconocida para {cfg.nombre}: {cfg.plataforma}") from None
    return capturador(cfg, **kwargs)
