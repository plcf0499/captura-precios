"""Línea de comandos: ``python -m captura_precios capturar [--tienda T] [--max-hojas N]``."""

import argparse
import sys


def _capturar(args: argparse.Namespace) -> int:
    from captura_precios.plataformas import capturar_tienda
    from captura_precios.vtex import guardar, leer_config

    tiendas = leer_config()
    elegidas = [args.tienda] if args.tienda else [n for n, c in tiendas.items() if c.activa]
    codigo = 0
    for nombre in elegidas:
        resultado = capturar_tienda(tiendas[nombre], max_hojas=args.max_hojas)
        obs, _ = guardar(resultado)
        c = resultado.corrida
        print(
            f"{nombre}: {c['estado']} · {c['observaciones']} SKU · {c['categorias']} hojas "
            f"({c['categorias_truncadas']} truncadas, {c['categorias_fallidas']} fallidas) · "
            f"{c['solicitudes']} solicitudes · {(c['fin'] - c['inicio']).total_seconds():.0f} s"
            f" → {obs}"
        )
        if c["estado"] == "fallida":
            codigo = 1
    return codigo


def _registro(_: argparse.Namespace) -> int:
    from captura_precios.registro import main

    return main()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="captura_precios")
    sub = p.add_subparsers(dest="comando", required=True)
    c = sub.add_parser("capturar", help="captura precios de las tiendas configuradas")
    c.add_argument("--tienda")
    c.add_argument("--max-hojas", type=int)
    c.set_defaults(func=_capturar)
    r = sub.add_parser("registro", help="registra días y tiendas capturados")
    r.set_defaults(func=_registro)
    args = p.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
