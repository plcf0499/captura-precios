# captura-precios

Captura diaria de los precios que publican en línea cuatro supermercados de Lima (Plaza Vea,
Wong, Metro y Tottus).

## Cómo captura

- Solo páginas públicas de catálogo: API pública de VTEX (Plaza Vea, Wong, Metro) y listas de
  categoría de Tottus. Respeta `robots.txt`, va de a una solicitud con pausa fija (≈1 s) y se
  identifica con un User-Agent académico. No inicia sesión, no usa carrito ni evade bloqueos.
- Precios y códigos de producto no son datos personales.
- Tiendas y categorías: `src/captura_precios/datos/tiendas.yaml`.

## Uso local

```
uv sync
uv run python -m captura_precios capturar --tienda wong --max-hojas 3   # prueba corta
uv run python -m captura_precios capturar                               # todas las tiendas
uv run python -m captura_precios registro                               # resumen por día y tienda
uv run python -m captura_precios registro --estricto                    # sale con 1 si hoy falta una tienda o alguna viene baja
uv run python -m captura_precios consolidar ORIGEN DESTINO              # copia sin pisar una captura mejor del mismo día
uv run pytest                                                           # pruebas
```

Los Parquet quedan en `data/ipc/parquet/observaciones/fecha=AAAA-MM-DD/tienda=…/parte.parquet`.

## Automatización

`.github/workflows/captura-diaria.yml` corre todos los días a las 07:13 de Lima. Cada tienda tiene 45 min como máximo; la captura se
consolida sin pisar una mejor del mismo día, y si al final falta una tienda o alguna viene baja
(< 85 % de la referencia) el flujo termina en rojo y GitHub avisa por correo. Necesita:

- Secreto `DESTINO_TOKEN`: token de acceso de GitHub (fine-grained) con permiso **Contents:
  Read and write** solo sobre el repositorio privado de destino.
- Variable `DESTINO` (opcional): repositorio de destino `usuario/repo`.
