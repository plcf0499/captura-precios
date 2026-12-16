"""Captura de precios de Tottus (plataforma Falabella), con el mismo esquema que VTEX.

Sondeo del 11 nov 2026 (``docs/ipc/fuentes-tottus.md``):

- ``robots.txt`` solo prohíbe carrito, cuenta, checkout y pedidos; las listas de categoría
  (``/tottus-pe/lista/CATG…``) están permitidas.
- Cada página de una lista es HTML de Next.js con los datos en ``<script id="__NEXT_DATA__">``:
  ``props.pageProps.results`` (48 productos por página) y ``pagination.count``.
- Se usa la **página que ve el cliente** y no la API ``/s/browse/v1/listing``: la API devuelve
  también productos que no se venden en la zona por defecto (Arroz: 70 en la API, 49 en la
  página). La zona es la que el sitio asigna sin cookies (``currentLocationId``), y se guarda
  en la corrida para que un cambio quede visible como corte.
- No hay EAN. ``prices`` trae ``internetPrice`` (el precio de hoy) y, si hay descuento,
  ``normalPrice`` tachado. Un precio con tarjeta CMR (``cmrPrice``) o una promoción por volumen
  no es el precio unitario: se marca ``promocion_condicionada`` y se guarda aparte.

Respeto por el sitio: igual que VTEX (secuencial, pausa fija, User-Agent identificable,
reintentos solo ante 429/5xx). Un 403 o una página sin datos (p. ej. un desafío anti-bots)
**no** se reintenta ni se evade: esa categoría queda fallida.
"""

from __future__ import annotations

import json
import math
import re
import time
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx
import structlog
import zstandard
from tenacity import retry, retry_if_exception, stop_after_attempt, wait_exponential

from captura_precios import DATA_DIR
from captura_precios.vtex import (
    LIMA,
    USER_AGENT,
    ConfigTienda,
    ResultadoCorrida,
    Vigilante,
    _reintentable,
)

log = structlog.get_logger()

VERSION = "falabella-0.2"
ORIGEN = "falabella"
POR_PAGINA = 48
MAX_PAGINAS = 120  # 5 760 productos por categoría; la más grande del núcleo tiene ~1 500
# El orden por defecto («Recomendados») cambia entre páginas: el 11 nov, Abarrotes dio 984 filas
# pero solo 710 SKU distintos de 983. Se ordena por precio, y si aún faltan SKU se hace una
# segunda pasada de mayor a menor (los empates de precio en el borde de página se mueven).
# Aun así, en las categorías grandes quedaban 1–2 % sin ver (Desayunos, 30 nov: 26 de 1 483) y
# la corrida salía «parcial» casi todos los días. Si después de las dos pasadas falta más de lo
# tolerado, una tercera con «Recomendados» (el único otro orden que ofrece el sitio) rompe los
# empates de otra forma: en vivo, Desayunos pasó de 1 461 a 1 472 de 1 475 y Abarrotes de 899 a
# 905 de 907.
ORDENES = ("derived.currentPrice,asc", "derived.currentPrice,desc", "_score,desc")
# Diferencia tolerada entre los SKU distintos y el total que anuncia la tienda.
TOLERANCIA = 0.01


def faltan_demasiados(esperadas: int, vistos: int) -> bool:
    """¿Faltan más SKU de los tolerados (1 % del total, y al menos 3)?"""
    return esperadas - vistos > max(2, TOLERANCIA * esperadas)


_NEXT_DATA = re.compile(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', re.S)
_PRECIO_CONDICIONADO = ("cmr", "tarjeta")


def datos_de_pagina(html: str) -> dict[str, Any]:
    """``props.pageProps`` de una página de lista. ``ValueError`` si no los trae."""
    m = _NEXT_DATA.search(html)
    if not m:
        raise ValueError("La página no trae __NEXT_DATA__ (¿desafío anti-bots o cambio de sitio?)")
    datos = json.loads(m.group(1)).get("props", {}).get("pageProps") or {}
    if "results" not in datos or "pagination" not in datos:
        raise ValueError("__NEXT_DATA__ sin results/pagination")
    return datos


def numero_de_paginas(paginacion: dict[str, Any]) -> int:
    total = int(paginacion.get("count") or 0)
    por_pagina = int(paginacion.get("perPage") or POR_PAGINA) or POR_PAGINA
    return min(MAX_PAGINAS, max(1, math.ceil(total / por_pagina)))


def _precio(texto: Any) -> float | None:
    """``["1,299.90"]`` / ``"22.90"`` → float; 0 o ilegible → ``None``."""
    if isinstance(texto, list):
        texto = texto[0] if texto else None
    if texto is None:
        return None
    try:
        x = float(str(texto).replace(",", "").strip())
    except ValueError:
        return None
    return x if x > 0 else None


def _es_condicionado(p: dict[str, Any]) -> bool:
    etiqueta = f"{p.get('type', '')} {p.get('label', '')} {p.get('icons', '')}".lower()
    return any(c in etiqueta for c in _PRECIO_CONDICIONADO)


def _nombre_sku(nombre: Any, formato: Any) -> str | None:
    """Nombre más el formato («Bolsa 5 Kg»), salvo que el nombre ya lo diga."""
    nombre = " ".join(str(nombre or "").split())
    formato = " ".join(str(formato or "").split())
    if formato and formato.lower() not in nombre.lower():
        return f"{nombre} {formato}".strip()
    return nombre or None


def fila_de_producto(producto: dict[str, Any], base: dict[str, Any]) -> dict[str, Any] | None:
    """Una fila del esquema ``OBSERVACION`` por producto de la lista (o ``None`` sin SKU)."""
    sku = str(producto.get("skuId") or "").strip()
    if not sku:
        return None
    precios = [p for p in producto.get("prices") or [] if isinstance(p, dict)]
    libres = [p for p in precios if not _es_condicionado(p)]
    condicionados = [p for p in precios if _es_condicionado(p)]
    actual = next((p for p in libres if not p.get("crossed")), None)
    tachado = next((p for p in libres if p.get("crossed")), None)
    precio = _precio(actual.get("price")) if actual else None
    lista = _precio(tachado.get("price")) if tachado else precio
    promos: list[str] = [
        f"{p.get('type')}:{_precio(p.get('price'))}" for p in condicionados if p.get("type")
    ]
    for insignia in (producto.get("multipurposeBadges") or []) + (producto.get("promotions") or []):
        if isinstance(insignia, dict):
            texto = insignia.get("label") or insignia.get("text") or insignia.get("name")
            if texto:
                promos.append(str(texto))
    medidas = producto.get("measurements") or {}
    return {
        **base,
        "producto_id": str(producto.get("productId") or ""),
        "sku": sku,
        "ean": None,
        "nombre": producto.get("displayName"),
        "nombre_sku": _nombre_sku(producto.get("displayName"), medidas.get("format")),
        "marca": producto.get("brand"),
        "url": producto.get("url"),
        "unidad_medida": medidas.get("unit"),
        "multiplicador_unidad": None,
        "precio": precio,
        "precio_lista": lista,
        "precio_sin_descuento": lista,
        # Aparecer en la lista de la zona con precio es lo que el sitio ofrece para comprar.
        "disponible": precio is not None,
        "cantidad_disponible": None,
        "promocion_condicionada": bool(promos),
        "promociones": json.dumps(promos, ensure_ascii=False) if promos else None,
        "origen": ORIGEN,
        "estado": "disponible" if precio is not None else "agotado",
        "vendedor": str(producto.get("sellerId") or "") or None,
        "notas": "patrocinado" if producto.get("isSponsored") else None,
    }


class ClienteTottus:
    def __init__(
        self,
        cfg: ConfigTienda,
        transporte: httpx.BaseTransport | None = None,
        dormir: Callable[[float], None] = time.sleep,
    ) -> None:
        self.cfg = cfg
        self.dormir = dormir
        self.solicitudes = 0
        self.errores = 0
        self.zona: str | None = None
        self.http = httpx.Client(
            base_url=cfg.base_url,
            headers={"User-Agent": USER_AGENT, "Accept": "text/html"},
            timeout=httpx.Timeout(45.0),
            follow_redirects=True,
            transport=transporte,
        )

    def cerrar(self) -> None:
        self.http.close()

    @retry(
        retry=retry_if_exception(_reintentable),
        wait=wait_exponential(multiplier=2, min=2, max=60),
        stop=stop_after_attempt(4),
        reraise=True,
    )
    def pagina(
        self, categoria: str, numero: int, orden: str = ORDENES[0]
    ) -> tuple[httpx.Response, dict[str, Any]]:
        self.dormir(self.cfg.pausa_s)
        self.solicitudes += 1
        params: dict[str, Any] = {"sortBy": orden}
        if numero > 1:
            params["page"] = numero
        r = self.http.get(f"/tottus-pe/lista/{categoria}", params=params)
        if r.status_code >= 400:
            self.errores += 1
            r.raise_for_status()
        datos = datos_de_pagina(r.text)
        self.zona = self.zona or datos.get("currentLocationId")
        return r, datos

    def paginas(
        self, categoria: str, orden: str = ORDENES[0]
    ) -> Iterator[tuple[httpx.Response, dict[str, Any]]]:
        r, datos = self.pagina(categoria, 1, orden)
        yield r, datos
        for numero in range(2, numero_de_paginas(datos["pagination"]) + 1):
            r, datos = self.pagina(categoria, numero, orden)
            if not datos["results"]:
                return
            yield r, datos


def capturar_tienda(
    cfg: ConfigTienda,
    data_dir: Path = DATA_DIR,
    hoy: date | None = None,
    transporte: httpx.BaseTransport | None = None,
    dormir: Callable[[float], None] = time.sleep,
    max_hojas: int | None = None,
    vigilante: Vigilante | None = None,
) -> ResultadoCorrida:
    """Captura las categorías de primer nivel configuradas (``categorias``: ids ``CATG…``).

    Misma interfaz y misma corrida que ``vtex.capturar_tienda``: crudo comprimido por
    categoría, una fila por SKU (un SKU en varias categorías cuenta una vez) y el estado
    ``ok``/``parcial``/``cancelada``/``fallida``.
    """
    inicio = datetime.now(UTC).replace(microsecond=0)
    hoy = hoy or inicio.astimezone(LIMA).date()
    corrida_id = f"{cfg.nombre}_{inicio:%Y-%m-%dT%H%M}"
    raiz = data_dir / "pruebas" if max_hojas is not None else data_dir
    carpeta_crudo = raiz / "crudo" / hoy.isoformat() / cfg.nombre
    carpeta_crudo.mkdir(parents=True, exist_ok=True)
    base = {
        "corrida_id": corrida_id,
        "tienda": cfg.nombre,
        "fecha": hoy,
        "capturado": inicio,
        "zona": cfg.zona,
        "canal": cfg.canal,
    }
    categorias = list(cfg.categorias)
    if max_hojas is not None:
        categorias = categorias[:max_hojas]
    cliente = ClienteTottus(cfg, transporte=transporte, dormir=dormir)
    vistos: set[str] = set()
    filas: list[dict[str, Any]] = []
    fallidas = incompletas = 0
    cancelada = False
    compresor = zstandard.ZstdCompressor(level=10)

    def avisar(hecha: int) -> bool:
        """Progreso para la consola (también entre páginas: una categoría tarda minutos)."""
        if vigilante is None:
            return False
        avance = {
            "tienda": cfg.nombre,
            "hojas": len(categorias),
            "hojas_hechas": hecha,
            "observaciones": len(filas),
        }
        return bool(vigilante(avance))

    try:
        for hecha, categoria in enumerate(categorias):
            if cancelada or avisar(hecha):
                cancelada = True
                log.warning("corrida_cancelada", tienda=cfg.nombre, hojas_hechas=hecha)
                break
            skus_categoria: set[str] = set()
            esperadas: int | None = None
            try:
                archivo = carpeta_crudo / f"{categoria}.jsonl.zst"
                with archivo.open("wb") as f, compresor.stream_writer(f) as z:
                    for pasada, orden in enumerate(ORDENES):
                        if cancelada:
                            break
                        if esperadas is not None:
                            vistos_cat = len(skus_categoria - {""})
                            # La 2.ª pasada sale si falta alguno; la 3.ª, solo si faltan
                            # más de los tolerados (cuesta otra vuelta entera).
                            if vistos_cat >= esperadas or (
                                pasada >= 2 and not faltan_demasiados(esperadas, vistos_cat)
                            ):
                                break
                        for r, datos in cliente.paginas(categoria, orden):
                            esperadas = int(datos["pagination"].get("count") or 0)
                            resultados = datos["results"]
                            nombre_cat = next(
                                (
                                    b.get("label")
                                    for b in datos.get("breadCrumbData") or []
                                    if isinstance(b, dict) and b.get("id") == categoria
                                ),
                                None,
                            )
                            z.write(
                                (
                                    json.dumps(
                                        {
                                            "url": str(r.url),
                                            "status": r.status_code,
                                            "pagination": datos["pagination"],
                                            "zona": datos.get("currentLocationId"),
                                            "cuerpo": resultados,
                                        },
                                        ensure_ascii=False,
                                    )
                                    + "\n"
                                ).encode("utf-8")
                            )
                            for producto in resultados:
                                skus_categoria.add(str(producto.get("skuId") or ""))
                                fila = fila_de_producto(
                                    producto,
                                    {
                                        **base,
                                        "categoria_id": categoria,
                                        "categoria_tienda": nombre_cat,
                                    },
                                )
                                if fila and fila["sku"] not in vistos:
                                    vistos.add(fila["sku"])
                                    filas.append(fila)
                            if avisar(hecha):
                                cancelada = True
                                break
                if esperadas and faltan_demasiados(esperadas, len(skus_categoria - {""})):
                    incompletas += 1
                    log.warning(
                        "categoria_incompleta",
                        tienda=cfg.nombre,
                        categoria=categoria,
                        vistas=len(skus_categoria),
                        esperadas=esperadas,
                    )
            except (httpx.HTTPError, ValueError) as exc:
                fallidas += 1
                log.error(
                    "categoria_fallida", tienda=cfg.nombre, categoria=categoria, error=str(exc)
                )
        if fallidas == len(categorias) and categorias:
            estado = "fallida"
        elif cancelada:
            estado = "cancelada"
        else:
            estado = "ok" if not (fallidas or incompletas) else "parcial"
    finally:
        cliente.cerrar()
    corrida = {
        "corrida_id": corrida_id,
        "tienda": cfg.nombre,
        "fecha": hoy,
        "inicio": inicio,
        "fin": datetime.now(UTC).replace(microsecond=0),
        "estado": estado,
        "zona": f"{cfg.zona} ({cliente.zona})" if cliente.zona else cfg.zona,
        "canal": cfg.canal,
        "categorias": len(categorias),
        "categorias_truncadas": 0,
        "categorias_fallidas": fallidas,
        "categorias_incompletas": incompletas,
        "solicitudes": cliente.solicitudes,
        "solicitudes_error": cliente.errores,
        "observaciones": len(filas),
        "ruta_crudo": carpeta_crudo.relative_to(data_dir).as_posix(),
        "version_capturador": VERSION,
        "origen": ORIGEN,
        "alcance": "prueba" if max_hojas is not None else "completo",
        "user_agent": USER_AGENT,
    }
    return ResultadoCorrida(corrida, filas)
