"""Datos sintéticos del pipeline de ventas (piloto), con semilla fija."""
import json
from pathlib import Path
import random

REGIONES = ["Lima Norte", "Lima Sur", "Lima Centro", "Arequipa", "Trujillo", "Piura", "Cusco"]
SEGMENTOS = ["minorista", "mayorista", "corporativo"]
CATEGORIAS = ["abarrotes", "limpieza", "bebidas", "lacteos", "snacks"]
ESTADOS = ["COMPLETADO"] * 8 + ["PENDIENTE", "ANULADO"]

N_CLIENTES, N_PRODUCTOS, N_PEDIDOS = 200, 50, 2000


def _escribir(ruta: Path, filas):
    ruta.parent.mkdir(parents=True, exist_ok=True)
    with open(ruta, "w") as f:
        for fila in filas:
            f.write(json.dumps(fila, ensure_ascii=False) + "\n")


def dimensiones(semilla):
    rnd = random.Random(f"dim-{semilla}")
    clientes = [
        {"id_cliente": i, "nombre": f"Cliente {i:04d}",
         "region": rnd.choice(REGIONES), "segmento": rnd.choice(SEGMENTOS)}
        for i in range(1, N_CLIENTES + 1)
    ]
    productos = [
        {"id_producto": i, "nombre": f"Producto {i:03d}",
         "categoria": rnd.choice(CATEGORIAS),
         "precio_unitario": round(rnd.uniform(1.5, 120.0), 2)}
        for i in range(1, N_PRODUCTOS + 1)
    ]
    return clientes, productos


def pedidos_del_dia(semilla, fecha, id_inicial):
    rnd = random.Random(f"ped-{semilla}-{fecha}")
    return [
        {"id_pedido": id_inicial + i, "fecha": fecha,
         "id_cliente": rnd.randint(1, N_CLIENTES),
         "id_producto": rnd.randint(1, N_PRODUCTOS),
         "cantidad": rnd.randint(1, 12),
         "descuento": rnd.choice([0.0, 0.0, 0.05, 0.1, 0.15, 0.2]),
         "estado": rnd.choice(ESTADOS)}
        for i in range(N_PEDIDOS)
    ]



def _d1_descuento(pedidos, productos, rnd, fraccion):
    for p in pedidos:
        if rnd.random() < fraccion:
            p["descuento"] = f"{int(round(p['descuento'] * 100))}%"
    return "pedidos", "descuento"


def _d1_precio(pedidos, productos, rnd, fraccion):
    for p in productos:
        if rnd.random() < fraccion:
            p["precio_unitario"] = f"S/ {p['precio_unitario']:.2f}"
    return "productos", "precio_unitario"


def _d1_cantidad(pedidos, productos, rnd, fraccion):
    for p in pedidos:
        if rnd.random() < fraccion:
            p["cantidad"] = f"{p['cantidad']} und"
    return "pedidos", "cantidad"


FALLAS_DATOS = {
    "D1_descuento": _d1_descuento,
    "D1_precio": _d1_precio,
    "D1_cantidad": _d1_cantidad,
}


def generar(base: Path, semilla, fecha, dia_indice, falla=None, fraccion=1.0):
    """Escribe el lote de `fecha`; devuelve (tabla, columna) si hubo falla."""
    clientes, productos = dimensiones(semilla)
    pedidos = pedidos_del_dia(semilla, fecha, id_inicial=dia_indice * 100_000)
    afectado = None
    if falla:
        rnd = random.Random(f"falla-{semilla}-{fecha}-{falla}")
        afectado = FALLAS_DATOS[falla](pedidos, productos, rnd, fraccion)
    _escribir(base / "clientes" / "clientes.json", clientes)
    _escribir(base / "productos" / "productos.json", productos)
    _escribir(base / "pedidos" / f"fecha={fecha}" / "part-0000.json", pedidos)
    return afectado
