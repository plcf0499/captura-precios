"""Captura de precios desde la API pública de catálogo VTEX (plan IPC, F0.7 / F1.1).

Recorrido de una tienda:

1. Árbol de categorías (``/api/catalog_system/pub/category/tree/<n>``); se toman las hojas
   bajo las categorías de primer nivel configuradas (divisiones 01, 02, 05 y 12).
2. Por hoja, búsqueda paginada de 50 en 50
   (``/api/catalog_system/pub/products/search?fq=C:/a/b/c/&_from=&_to=&O=OrderByNameASC``).
   La cabecera ``resources`` (``0-49/1234``) da el total. VTEX no pasa de 2 500 resultados por
   consulta: si el total es mayor, la hoja se marca **truncada** en la corrida.
3. Cada respuesta se guarda tal cual en ``crudo/<fecha>/<tienda>/<hoja>.jsonl.zst`` y cada SKU
   se convierte en una fila del esquema ``OBSERVACION``. Un SKU repetido en varias hojas se
   cuenta una vez.

Respeto por el sitio: secuencial, una pausa fija entre solicitudes, User-Agent identificable,
reintentos con espera creciente ante 429/5xx y sin evadir bloqueos.

Canal y zona: ``sc``, ``parametros`` y ``cookies`` de la configuración se envían en cada
solicitud; la etiqueta ``zona`` se copia a cada fila para que un cambio de configuración quede
visible como corte.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import structlog
import yaml
import zstandard
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from captura_precios import DATA_DIR, DATOS_VERSIONADOS
from captura_precios.esquema import CORRIDA, OBSERVACION

log = structlog.get_logger()

VERSION = "vtex-0.2"  # 0.2: esquema v2 (estado, vendedor, precio 0 → nulo)
USER_AGENT = (
    "PEU-CD-2026-ProyectoIntegrador/0.4 "
    "(investigacion academica INEI; recoleccion diaria de precios publicos)"
)
POR_PAGINA = 50
TOPE_VTEX = 2500
LIMA = ZoneInfo("America/Lima")
# Orden de calidad de una corrida para decidir si reemplaza la del mismo día (`guardar`).
_RANGO_ESTADO = {"ok": 3, "parcial": 2, "cancelada": 1, "fallida": 0}

# Recibe el avance después de cada hoja; si devuelve True, la corrida se detiene (cancelada).
Vigilante = Callable[[dict[str, Any]], bool]
CONFIG = DATOS_VERSIONADOS / "tiendas.yaml"


@dataclass
class ConfigTienda:
    nombre: str
    base_url: str
    zona: str
    canal: str = "default"
    sc: int | None = None
    parametros: dict[str, str] = field(default_factory=dict)
    filtros: list[str] = field(default_factory=list)  # fq extra, p. ej. sellerId:1
    cookies: dict[str, str] = field(default_factory=dict)
    categorias: list[str] = field(default_factory=list)  # ids de primer nivel
    excluir: list[str] = field(default_factory=list)  # ids de cualquier nivel
    profundidad_arbol: int = 3
    pausa_s: float = 0.5
    activa: bool = True
    plataforma: str = "vtex"  # vtex | falabella (Tottus: captura_precios.tottus)
    en_indice: bool = True  # False: no entra al índice (Makro, que además está inactiva)


def leer_config(ruta: Path = CONFIG) -> dict[str, ConfigTienda]:
    datos = yaml.safe_load(ruta.read_text(encoding="utf-8")) or {}
    return {nombre: ConfigTienda(nombre=nombre, **v) for nombre, v in datos["tiendas"].items()}


@dataclass
class Hoja:
    ruta: str  # "800/801/802"
    nombre: str


def hojas_del_arbol(
    arbol: list[dict[str, Any]], raices: list[str], excluir: list[str]
) -> list[Hoja]:
    """Hojas bajo las raíces pedidas (todas si ``raices`` está vacía), sin las excluidas."""
    excluidas = {str(e) for e in excluir}
    hojas: list[Hoja] = []

    def visitar(nodo: dict[str, Any], camino: list[str], nombres: list[str]) -> None:
        nid = str(nodo["id"])
        if nid in excluidas:
            return
        camino, nombres = [*camino, nid], [*nombres, str(nodo.get("name", ""))]
        hijos = nodo.get("children") or []
        if not hijos:
            hojas.append(Hoja("/".join(camino), " > ".join(nombres)))
        for h in hijos:
            visitar(h, camino, nombres)

    pedidas = {str(r) for r in raices}
    for raiz in arbol:
        if not pedidas or str(raiz["id"]) in pedidas:
            visitar(raiz, [], [])
    return hojas


def total_desde_resources(cabecera: str | None) -> int | None:
    """``"0-49/1234"`` → 1234."""
    if not cabecera or "/" not in cabecera:
        return None
    try:
        return int(cabecera.rsplit("/", 1)[1])
    except ValueError:
        return None


def _reintentable(exc: BaseException) -> bool:
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code == 429 or exc.response.status_code >= 500
    return isinstance(exc, httpx.TransportError)


class ClienteVtex:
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
        self.http = httpx.Client(
            base_url=cfg.base_url,
            headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
            cookies=cfg.cookies,
            timeout=httpx.Timeout(30.0),
            follow_redirects=True,
            transport=transporte,
        )

    def cerrar(self) -> None:
        self.http.close()

    def _params(self, extra: dict[str, Any]) -> dict[str, Any]:
        p: dict[str, Any] = dict(self.cfg.parametros)
        if self.cfg.sc is not None:
            p["sc"] = self.cfg.sc
        p.update(extra)
        return p

    @retry(
        retry=retry_if_exception(_reintentable),
        wait=wait_exponential(multiplier=2, min=2, max=60),
        stop=stop_after_attempt(5),
        reraise=True,
    )
    def get(self, ruta: str, params: dict[str, Any] | None = None) -> httpx.Response:
        self.dormir(self.cfg.pausa_s)
        self.solicitudes += 1
        r = self.http.get(ruta, params=self._params(params or {}))
        if r.status_code >= 400:
            self.errores += 1
            r.raise_for_status()
        return r

    def arbol(self) -> list[dict[str, Any]]:
        return self.get(
            f"/api/catalog_system/pub/category/tree/{self.cfg.profundidad_arbol}"
        ).json()

    def paginas(self, hoja: Hoja) -> Iterator[tuple[httpx.Response, list[Any], int | None]]:
        """Páginas de una hoja hasta agotarla o llegar al tope de VTEX."""
        desde = 0
        total: int | None = None
        while desde < TOPE_VTEX:
            hasta = desde + POR_PAGINA - 1
            r = self.get(
                "/api/catalog_system/pub/products/search",
                {
                    "fq": [f"C:/{hoja.ruta}/", *self.cfg.filtros],
                    "_from": desde,
                    "_to": hasta,
                    "O": "OrderByNameASC",
                },
            )
            total = total_desde_resources(r.headers.get("resources"))
            productos = r.json()
            yield r, productos, total
            if not productos or len(productos) < POR_PAGINA:
                return
            if total is not None and hasta + 1 >= total:
                return
            desde += POR_PAGINA


def _num(v: Any) -> float | None:
    try:
        return None if v is None else float(v)
    except (TypeError, ValueError):
        return None


def _vendedor(item: dict[str, Any]) -> dict[str, Any]:
    vendedores = item.get("sellers") or []
    return next((s for s in vendedores if s.get("sellerDefault")), None) or (
        vendedores[0] if vendedores else {}
    )


def _oferta(item: dict[str, Any]) -> dict[str, Any]:
    return _vendedor(item).get("commertialOffer") or {}


def _positivo(v: Any) -> float | None:
    """Precio VTEX: 0 significa «sin oferta», no «gratis» → nulo."""
    x = _num(v)
    return x if x is not None and x > 0 else None


def filas_de_producto(producto: dict[str, Any], base: dict[str, Any]) -> list[dict[str, Any]]:
    """Una fila por SKU (``items``) de un producto VTEX.

    ``estado`` sale de ``IsAvailable`` (o, si falta, de stock y precio): ``disponible`` o
    ``agotado``; la tienda respondió en ambos casos. ``Price``/``ListPrice`` iguales a 0 se
    guardan como nulos con la nota ``precio_cero_en_origen``.
    """
    filas = []
    categorias = producto.get("categories") or []
    for item in producto.get("items") or []:
        oferta = _oferta(item)
        teasers = (oferta.get("Teasers") or []) + (oferta.get("PromotionTeasers") or [])
        nombres_promo = [
            str(t.get("<Name>k__BackingField") or t.get("Name") or "") for t in teasers
        ]
        vendedor = _vendedor(item)
        cantidad = oferta.get("AvailableQuantity")
        disponible = oferta.get("IsAvailable")
        if disponible is None:
            disponible = bool(cantidad) and (_num(oferta.get("Price")) or 0) > 0
        filas.append(
            {
                **base,
                "producto_id": str(producto.get("productId") or ""),
                "sku": str(item.get("itemId") or ""),
                "ean": (str(item.get("ean")).strip() or None) if item.get("ean") else None,
                "nombre": producto.get("productName"),
                "nombre_sku": item.get("nameComplete") or item.get("name"),
                "marca": producto.get("brand"),
                "categoria_tienda": categorias[0] if categorias else None,
                "url": producto.get("link"),
                "unidad_medida": item.get("measurementUnit"),
                "multiplicador_unidad": _num(item.get("unitMultiplier")),
                "precio": _positivo(oferta.get("Price")),
                "precio_lista": _positivo(oferta.get("ListPrice")),
                "precio_sin_descuento": _positivo(oferta.get("PriceWithoutDiscount")),
                "disponible": bool(disponible),
                "cantidad_disponible": int(cantidad) if isinstance(cantidad, int | float) else None,
                "promocion_condicionada": bool(teasers),
                "promociones": json.dumps([n for n in nombres_promo if n], ensure_ascii=False)
                if teasers
                else None,
                "origen": "vtex",
                "estado": "disponible" if disponible else "agotado",
                "vendedor": str(vendedor["sellerId"]) if vendedor.get("sellerId") else None,
                "notas": "precio_cero_en_origen"
                if any(_num(oferta.get(k)) == 0 for k in ("Price", "ListPrice"))
                else None,
            }
        )
    return filas


@dataclass
class ResultadoCorrida:
    corrida: dict[str, Any]
    observaciones: list[dict[str, Any]]


def capturar_tienda(
    cfg: ConfigTienda,
    data_dir: Path = DATA_DIR,
    hoy: date | None = None,
    transporte: httpx.BaseTransport | None = None,
    dormir: Callable[[float], None] = time.sleep,
    max_hojas: int | None = None,
    vigilante: Vigilante | None = None,
) -> ResultadoCorrida:
    """Captura completa de una tienda: crudo + filas + resumen de corrida.

    ``vigilante`` (opcional) recibe el avance antes de cada hoja (``tienda``, ``hojas``,
    ``hojas_hechas``, ``observaciones``); si devuelve ``True`` la corrida se detiene y queda
    ``cancelada`` con lo capturado hasta ahí. La fecha es el día de Lima (una captura manual a
    las 20:00 de Lima ya es el día siguiente en UTC).
    """
    inicio = datetime.now(UTC).replace(microsecond=0)
    hoy = hoy or inicio.astimezone(LIMA).date()
    corrida_id = f"{cfg.nombre}_{inicio:%Y-%m-%dT%H%M}"
    # Una prueba (--max-hojas) nunca pisa los datos reales del día: va a pruebas/.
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
    cliente = ClienteVtex(cfg, transporte=transporte, dormir=dormir)
    vistos: set[str] = set()
    filas: list[dict[str, Any]] = []
    truncadas = fallidas = 0
    cancelada = False
    try:
        hojas = hojas_del_arbol(cliente.arbol(), cfg.categorias, cfg.excluir)
        if max_hojas is not None:
            hojas = hojas[:max_hojas]
        compresor = zstandard.ZstdCompressor(level=10)
        for hecha, hoja in enumerate(hojas):
            if vigilante is not None and vigilante(
                {
                    "tienda": cfg.nombre,
                    "hojas": len(hojas),
                    "hojas_hechas": hecha,
                    "observaciones": len(filas),
                }
            ):
                cancelada = True
                log.warning("corrida_cancelada", tienda=cfg.nombre, hojas_hechas=hecha)
                break
            archivo = carpeta_crudo / f"{hoja.ruta.replace('/', '_')}.jsonl.zst"
            try:
                total_hoja: int | None = None
                with archivo.open("wb") as f, compresor.stream_writer(f) as z:
                    for r, productos, total in cliente.paginas(hoja):
                        total_hoja = total
                        z.write(
                            (
                                json.dumps(
                                    {
                                        "url": str(r.url),
                                        "status": r.status_code,
                                        "resources": r.headers.get("resources"),
                                        "cuerpo": productos,
                                    },
                                    ensure_ascii=False,
                                )
                                + "\n"
                            ).encode("utf-8")
                        )
                        for producto in productos:
                            for fila in filas_de_producto(
                                producto, {**base, "categoria_id": hoja.ruta}
                            ):
                                if fila["sku"] and fila["sku"] not in vistos:
                                    vistos.add(fila["sku"])
                                    filas.append(fila)
                if total_hoja is not None and total_hoja > TOPE_VTEX:
                    truncadas += 1
                    log.warning(
                        "hoja_truncada", tienda=cfg.nombre, hoja=hoja.ruta, total=total_hoja
                    )
            except (httpx.HTTPError, ValueError) as exc:
                fallidas += 1
                log.error("hoja_fallida", tienda=cfg.nombre, hoja=hoja.ruta, error=str(exc))
        completa = not (truncadas or fallidas)
        estado = "cancelada" if cancelada else ("ok" if completa else "parcial")
        n_hojas = len(hojas)
    except (httpx.HTTPError, ValueError) as exc:
        log.error("corrida_fallida", tienda=cfg.nombre, error=str(exc))
        estado, n_hojas = "fallida", 0
    finally:
        cliente.cerrar()
    corrida = {
        "corrida_id": corrida_id,
        "tienda": cfg.nombre,
        "fecha": hoy,
        "inicio": inicio,
        "fin": datetime.now(UTC).replace(microsecond=0),
        "estado": estado,
        "zona": cfg.zona,
        "canal": cfg.canal,
        "categorias": n_hojas,
        "categorias_truncadas": truncadas,
        "categorias_fallidas": fallidas,
        "solicitudes": cliente.solicitudes,
        "solicitudes_error": cliente.errores,
        "observaciones": len(filas),
        "ruta_crudo": carpeta_crudo.relative_to(data_dir).as_posix(),
        "version_capturador": VERSION,
        "origen": "vtex",
        "alcance": "prueba" if max_hojas is not None else "completo",
    }
    return ResultadoCorrida(corrida, filas)


def _rango(corrida: dict[str, Any]) -> tuple[int, int]:
    estado = _RANGO_ESTADO.get(str(corrida.get("estado")), 0)
    return (estado, int(corrida.get("observaciones") or 0))


def mejor_del_dia(carpeta_corridas: Path) -> dict[str, Any] | None:
    """La corrida guardada con mejores observaciones de un día y tienda (o ``None``)."""
    if not carpeta_corridas.is_dir():
        return None
    mejor: dict[str, Any] | None = None
    for archivo in sorted(carpeta_corridas.glob("*.parquet")):
        for fila in pq.read_table(archivo).to_pylist():
            if fila.get("observaciones") and (mejor is None or _rango(fila) > _rango(mejor)):
                mejor = fila
    return mejor


def guardar(resultado: ResultadoCorrida, data_dir: Path = DATA_DIR) -> tuple[Path, Path]:
    """Parquet particionado por fecha y tienda.

    Cada corrida deja su resumen en ``corridas/``. Sus observaciones reemplazan las del mismo
    día y tienda **solo si no es peor** que la mejor corrida ya guardada (estado ok > parcial >
    cancelada > fallida y, a igual estado, más productos): un reintento que sale mal no borra
    una captura buena.

    Las corridas de prueba (``alcance = prueba``) van a ``pruebas/parquet``: no reemplazan
    ni se mezclan con la captura real.
    """
    c = resultado.corrida
    if c.get("alcance") == "prueba":
        data_dir = data_dir / "pruebas"
    sufijo = Path(f"fecha={c['fecha'].isoformat()}") / f"tienda={c['tienda']}"
    obs = data_dir / "parquet" / "observaciones" / sufijo / "parte.parquet"
    cor = data_dir / "parquet" / "corridas" / sufijo / f"{c['corrida_id']}.parquet"
    obs.parent.mkdir(parents=True, exist_ok=True)
    cor.parent.mkdir(parents=True, exist_ok=True)
    anterior = mejor_del_dia(cor.parent)
    reemplaza = anterior is None or not obs.exists() or _rango(c) >= _rango(anterior)
    if reemplaza and (resultado.observaciones or not obs.exists()):
        pq.write_table(
            pa.Table.from_pylist(resultado.observaciones, schema=OBSERVACION),
            obs,
            compression="zstd",
        )
    pq.write_table(pa.Table.from_pylist([c], schema=CORRIDA), cor, compression="zstd")
    return obs, cor
