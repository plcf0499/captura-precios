# captura-precios

Captura diaria de los precios que publican en línea cuatro supermercados de Lima (Plaza Vea,
Wong, Metro y Tottus), para un proyecto académico del Programa de Extensión Universitaria en
Ciencia del Dato (PEU-CD 2026). Los precios capturados **no se publican aquí**: se guardan en
el repositorio privado del proyecto.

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
```

Los Parquet quedan en `data/ipc/parquet/observaciones/fecha=AAAA-MM-DD/tienda=…/parte.parquet`.

## Automatización

`.github/workflows/captura-diaria.yml` corre todos los días a las 07:00 de Lima. Necesita:

- Secreto `DESTINO_TOKEN`: token de acceso de GitHub (fine-grained) con permiso **Contents:
  Read and write** solo sobre el repositorio privado de destino.
- Variable `DESTINO` (opcional): repositorio de destino `usuario/repo`.
