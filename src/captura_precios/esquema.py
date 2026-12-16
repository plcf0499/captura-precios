"""Esquema común de la captura (plan IPC §3.2, F1.2).

Una **observación** es un SKU de una tienda en una corrida: lo que se vio ese día, con su
precio y su estado. Los datos fijos del producto (nombre, marca, EAN, URL) viajan en la
misma fila para no exigir un join en la v0; ``producto`` se deriva después.

Estados de disponibilidad (``estado``, uno por observación):

- ``disponible``: la tienda respondió y ofrece el SKU (VTEX ``IsAvailable = true``).
- ``agotado``: la tienda respondió y dice que no lo vende ahora (``IsAvailable = false``).
- ``consulta_fallida``: se pidió y la solicitud falló (5xx, tiempo agotado...).
- ``no_consultado``: no se pidió (categoría truncada por el tope de VTEX, fuera del alcance).
- ``desconocido``: el lote no permite reconstruirlo (p. ej. Tottus: que no aparezca la
  bandera de agotado no certifica stock). **Nunca** se inventa un resultado de solicitud.

``consulta_fallida`` y ``no_consultado`` casi nunca tienen fila propia: un SKU que no se
pidió no aparece en la respuesta. Se registran a nivel de ``corrida`` (páginas fallidas,
nodos truncados) y existen en el vocabulario para cuando un panel de SKU esperados los
necesite. **Ausencia de precio no es cero:** un ``Price = 0`` de VTEX se guarda como nulo y
deja la nota ``precio_cero_en_origen``.

Versiones:

- **v1** (captura del 10 nov 2026): hasta ``promociones``. Sin ``origen``, ``estado`` ni
  ``vendedor``; ``precio`` podía valer 0 en SKU agotados.
- Desde el 12 nov 2026 también ``origen = 'falabella'`` (Tottus, ``captura/tottus.py``), con las
  mismas columnas: sin EAN, ``vendedor`` = ``sellerId`` de Falabella (``TOTTUS_PERU``).
- **v2** (este archivo): columnas nuevas **al final** (procedencia y estado). Los Parquet v1
  no se reescriben: ``migrar_observaciones`` / ``migrar_corridas`` los llevan a v2 al leerlos
  (``estado`` sale de ``disponible``, que v1 sí registró; ``precio = 0`` pasa a nulo).
"""

from __future__ import annotations

from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

ESQUEMA_VERSION = 2
ESTADOS = ("disponible", "agotado", "consulta_fallida", "no_consultado", "desconocido")
ORIGENES = ("vtex", "frescia", "falabella")
# Captura propia (el servidor, con configuración fija): la única que entra al índice.
ORIGENES_PROPIOS = ("vtex", "falabella")
# desconocido: sin log; cancelada: se detuvo desde la consola (lo capturado hasta ahí se guarda)
ESTADOS_CORRIDA = ("ok", "parcial", "fallida", "cancelada", "desconocido")
ALCANCES = ("completo", "prueba", "desconocido")
VENDEDOR_DESCONOCIDO = "vendedor_desconocido"

_OBSERVACION_V1 = [
    ("corrida_id", pa.string()),
    ("tienda", pa.string()),
    ("fecha", pa.date32()),
    ("capturado", pa.timestamp("s", tz="UTC")),
    ("zona", pa.string()),
    ("canal", pa.string()),
    ("categoria_id", pa.string()),
    ("producto_id", pa.string()),
    ("sku", pa.string()),
    ("ean", pa.string()),
    ("nombre", pa.string()),
    ("nombre_sku", pa.string()),
    ("marca", pa.string()),
    ("categoria_tienda", pa.string()),
    ("url", pa.string()),
    ("unidad_medida", pa.string()),
    ("multiplicador_unidad", pa.float64()),
    ("precio", pa.float64()),
    ("precio_lista", pa.float64()),
    ("precio_sin_descuento", pa.float64()),
    ("disponible", pa.bool_()),
    ("cantidad_disponible", pa.int64()),
    ("promocion_condicionada", pa.bool_()),
    ("promociones", pa.string()),
]

OBSERVACION = pa.schema(
    [
        *_OBSERVACION_V1,
        # v2: estado y procedencia
        ("origen", pa.string()),  # vtex | frescia | falabella
        ("estado", pa.string()),  # ESTADOS
        ("vendedor", pa.string()),  # sellerId VTEX, o VENDEDOR_DESCONOCIDO
        ("notas", pa.string()),  # etiquetas separadas por «;»
        ("archivo_origen", pa.string()),  # CSV de terceros (ruta relativa a data/ipc)
        ("fila_origen", pa.int64()),  # n.º de registro en ese CSV (1 = primero tras el encabezado)
        ("corrida_origen", pa.string()),  # corrida_id tal como vino
        ("precio_regular_origen", pa.float64()),
        ("precio_oferta_origen", pa.float64()),
        ("condicion_promocion", pa.string()),  # texto original; vacío ≠ «universal»
        # v2: campos propios de la entrega de Frescia, sin tocar (evidencia, no verdad)
        ("frescia_disponible", pa.string()),
        ("frescia_estado_extraccion", pa.string()),
        ("frescia_observaciones", pa.string()),
        ("frescia_presentacion", pa.string()),
        ("frescia_contenido_neto", pa.float64()),
        ("frescia_unidad_base", pa.string()),
        ("frescia_cantidad_por_pack", pa.float64()),
        ("frescia_precio_por_unidad_base", pa.float64()),
        ("frescia_fuente", pa.string()),
        ("frescia_archivo_crudo", pa.string()),
    ],
    metadata={b"ipc_esquema": str(ESQUEMA_VERSION).encode()},
)

_CORRIDA_V1 = [
    ("corrida_id", pa.string()),
    ("tienda", pa.string()),
    ("fecha", pa.date32()),
    ("inicio", pa.timestamp("s", tz="UTC")),
    ("fin", pa.timestamp("s", tz="UTC")),
    ("estado", pa.string()),  # ok | parcial | fallida
    ("zona", pa.string()),
    ("canal", pa.string()),
    ("categorias", pa.int64()),
    ("categorias_truncadas", pa.int64()),
    ("categorias_fallidas", pa.int64()),
    ("solicitudes", pa.int64()),
    ("solicitudes_error", pa.int64()),
    ("observaciones", pa.int64()),
    ("ruta_crudo", pa.string()),
    ("version_capturador", pa.string()),
]

CORRIDA = pa.schema(
    [
        *_CORRIDA_V1,
        ("origen", pa.string()),
        ("alcance", pa.string()),  # completo | prueba | desconocido
        ("categorias_incompletas", pa.int64()),  # Tottus: «INCOMPLETO: a de b»
        ("paginas_fallidas", pa.int64()),
        ("duplicados_descartados", pa.int64()),
        ("user_agent", pa.string()),
        ("archivo_origen", pa.string()),
        ("huella_origen", pa.string()),  # sha256 del CSV
        ("log_origen", pa.string()),
        # Se calculan al construir la base (corridas.elegir_principal)
        ("principal_del_dia", pa.bool_()),
        ("motivo_principal", pa.string()),
    ],
    metadata={b"ipc_esquema": str(ESQUEMA_VERSION).encode()},
)


def completar(tabla: pa.Table, esquema: pa.Schema) -> pa.Table:
    """Agrega como nulas las columnas que falten, quita las ajenas y ordena según ``esquema``."""
    columnas = []
    for campo in esquema:
        if campo.name in tabla.column_names:
            columnas.append(tabla[campo.name].cast(campo.type))
        else:
            columnas.append(pa.nulls(tabla.num_rows, type=campo.type))
    return pa.Table.from_arrays(columnas, schema=esquema)


def _texto_constante(n: int, valor: str) -> pa.Array:
    return pa.array([valor] * n, type=pa.string())


def migrar_observaciones(tabla: pa.Table) -> pa.Table:
    """Observaciones v1 o v2 → v2.

    Para v1 (sin columna ``estado``): ``origen = 'vtex'``; ``estado`` desde ``disponible``
    (true → disponible, false → agotado, nulo → desconocido); ``precio``/``precio_lista``
    ≤ 0 → nulo con la nota ``precio_cero_en_origen``. ``vendedor`` queda nulo: v1 no lo
    guardó (la corrida sí registra el filtro ``sellerId`` en su configuración).
    """
    if "estado" in tabla.column_names:
        return completar(tabla, OBSERVACION)
    n = tabla.num_rows
    disp = tabla["disponible"]
    estado = pc.if_else(
        pc.is_null(disp),
        "desconocido",
        pc.if_else(pc.fill_null(disp, False), "disponible", "agotado"),
    )
    precio, lista = tabla["precio"], tabla["precio_lista"]
    cero = pc.or_kleene(pc.less_equal(precio, 0.0), pc.less_equal(lista, 0.0))
    cero = pc.fill_null(cero, False)
    nulo = pa.scalar(None, pa.float64())
    tabla = (
        tabla.set_column(
            tabla.schema.get_field_index("precio"),
            "precio",
            pc.if_else(pc.fill_null(pc.less_equal(precio, 0.0), False), nulo, precio),
        )
        .set_column(
            tabla.schema.get_field_index("precio_lista"),
            "precio_lista",
            pc.if_else(pc.fill_null(pc.less_equal(lista, 0.0), False), nulo, lista),
        )
        .append_column("origen", _texto_constante(n, "vtex"))
        .append_column("estado", estado)
        .append_column(
            "notas", pc.if_else(cero, "precio_cero_en_origen", pa.scalar(None, pa.string()))
        )
    )
    return completar(tabla, OBSERVACION)


def migrar_corridas(tabla: pa.Table) -> pa.Table:
    """Corridas v1 → v2: ``origen = 'vtex'`` y ``alcance = 'desconocido'`` (v1 no registró
    si la corrida se limitó con ``--max-hojas``)."""
    if "origen" not in tabla.column_names:
        tabla = tabla.append_column("origen", _texto_constante(tabla.num_rows, "vtex"))
    if "alcance" not in tabla.column_names:
        tabla = tabla.append_column("alcance", _texto_constante(tabla.num_rows, "desconocido"))
    return completar(tabla, CORRIDA)


def unir_notas(*notas: Any) -> str | None:
    """``unir_notas("a", None, "b;c")`` → ``"a;b;c"`` (sin repetir, en orden)."""
    vistas: list[str] = []
    for n in notas:
        for parte in str(n or "").split(";"):
            parte = parte.strip()
            if parte and parte not in vistas:
                vistas.append(parte)
    return ";".join(vistas) or None
