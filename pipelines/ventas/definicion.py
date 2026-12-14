"""Definición del pipeline de ventas: datos, fallas y cambios inocuos."""
from pathlib import Path
import random

from pipelines import comun as c

NOMBRE = "ventas"
PLANTILLA = Path(__file__).with_name("plantilla.py")
# tabla -> True si es un lote diario (particionado por fecha)
TABLAS = {"pedidos": True, "clientes": False, "productos": False}
CONFIG_BASE = {
    "ruta_pedidos": "datos/pedidos",
    "ruta_clientes": "datos/clientes",
    "ruta_productos": "datos/productos",
    "ruta_salida": "salida/ventas_diarias",
}

REGIONES = ["Lima Norte", "Lima Sur", "Lima Centro", "Arequipa", "Trujillo", "Piura", "Cusco"]
SEGMENTOS = ["minorista", "mayorista", "corporativo"]
CATEGORIAS = ["abarrotes", "limpieza", "bebidas", "lacteos", "snacks"]
ESTADOS = ["COMPLETADO"] * 8 + ["PENDIENTE", "ANULADO"]


def generar_tablas(semilla, fecha, dia):
    rnd = random.Random(f"dim-{semilla}")
    clientes = []
    for i in range(1, 201):
        region = rnd.choice(REGIONES)
        if rnd.random() < 0.15:   # versión anterior del cliente (dimensión con historial)
            clientes.append({"id_cliente": i, "nombre": f"Cliente {i:04d}",
                             "region": rnd.choice(REGIONES), "segmento": rnd.choice(SEGMENTOS),
                             "actualizado": "2026-03-01"})
        clientes.append({"id_cliente": i, "nombre": f"Cliente {i:04d}", "region": region,
                         "segmento": rnd.choice(SEGMENTOS), "actualizado": "2026-09-15"})
    productos = [{"id_producto": i, "nombre": f"Producto {i:03d}",
                  "categoria": rnd.choice(CATEGORIAS),
                  "precio_unitario": round(rnd.uniform(1.5, 180.0), 2)} for i in range(1, 51)]
    rp = random.Random(f"ped-{semilla}-{fecha}")
    pedidos = [{"id_pedido": dia * 100_000 + i, "fecha": fecha,
                "id_cliente": rp.randint(1, 200), "id_producto": rp.randint(1, 50),
                "cantidad": rp.randint(1, 12),
                "descuento": rp.choice([0.0, 0.0, 0.05, 0.1, 0.15, 0.2]),
                "estado": rp.choice(ESTADOS)} for i in range(2000)]
    return {"pedidos": pedidos, "clientes": clientes, "productos": productos}


FALLAS_DATOS = {
    "D1": {
        "D1_texto_descuento": c.texto("pedidos", "descuento", lambda v: f"{round(v * 100)}%"),
        "D1_texto_precio": c.texto("productos", "precio_unitario", lambda v: f"S/ {v:.2f}"),
        "D1_texto_cantidad": c.texto("pedidos", "cantidad", lambda v: f"{v} und"),
        "D1_escala_descuento": c.escala("pedidos", "descuento", 100),
    },
    "D2": {
        "D2_renombra_id_cliente": c.renombrar("pedidos", "id_cliente", "cliente_id"),
        "D2_renombra_precio": c.renombrar("productos", "precio_unitario", "precio"),
        "D2_elimina_region": c.eliminar("clientes", "region"),
        "D2_renombra_cantidad": c.renombrar("pedidos", "cantidad", "cant"),
    },
    "D3": {
        "D3_nulos_fecha": c.nulos("pedidos", "fecha"),
        "D3_nulos_id_producto": c.nulos("pedidos", "id_producto"),
        "D3_nulos_region": c.nulos("clientes", "region"),
        "D3_nulos_descuento": c.nulos("pedidos", "descuento"),
    },
}

FALLAS_CODIGO = {
    "C1": {
        "C1_filtro": {"etapa": "filtrar_validos",
                      "cambios": [('F.col("estado") != "ANULADO"', 'F.col("estado") == "ANULADO"')]},
        "C1_formula": {"etapa": "calcular_montos",
                       "cambios": [('(1 - F.col("descuento"))', '(F.col("descuento") - 1)')]},
        "C1_columna": {"etapa": "tipar",
                       "cambios": [('        F.col("id_cliente").cast("long"),\n        F.col("id_producto")',
                                    '        F.col("cliente_id").cast("long"),\n        F.col("id_producto")')]},
        "C1_fecha": {"etapa": "tipar",
                     "cambios": [('F.to_date("fecha")', 'F.to_date("fecha", "dd/MM/yyyy")')]},
        "C1_precision": {"etapa": "tipar",
                         "cambios": [('.cast("decimal(12,2)")', '.cast("decimal(4,2)")')]},
    },
    "C2": {
        "C2_sin_deduplicar": {"etapa": "enriquecer",
                              "cambios": [("enriquecer(validos, clientes_unicos, productos)",
                                           "enriquecer(validos, clientes, productos)")]},
        "C2_particion": {"etapa": "deduplicar_clientes",
                         "cambios": [('Window.partitionBy("id_cliente")',
                                      'Window.partitionBy("id_cliente", "region")')]},
    },
}

FALLAS_CONFIG = {
    "K1_ruta_clientes": {"tipo": "ruta", "clave": "ruta_clientes", "valor": "datos/cliente"},
    "K1_ruta_productos": {"tipo": "ruta", "clave": "ruta_productos", "valor": "datos/produtos"},
    "K1_permiso_productos": {"tipo": "permiso", "tabla": "productos"},
    "K1_permiso_pedidos": {"tipo": "permiso", "tabla": "pedidos"},
    "K1_salida": {"tipo": "salida", "clave": "ruta_salida"},
}

# Cambios inocuos; tocan las mismas etapas que las fallas.
INOCUOS = {
    "I_log_extraer": [('log.info("etapa=extraer fecha=%s", fecha)',
                       'log.info("etapa=extraer fecha=%s formato=json", fecha)')],
    "I_particiones": [('.config("spark.ui.enabled", "false")\n',
                       '.config("spark.ui.enabled", "false")\n'
                       '        .config("spark.sql.shuffle.partitions", "8")\n')],
    "I_docstring": [('def agregar(df):\n', 'def agregar(df):\n    """Ventas por fecha y región."""\n')],
    "I_renombre_variable": [("n_det", "n_detalle")],
    "I_decimal_descuento": [('.cast("decimal(5,2)")', '.cast("decimal(6,2)")')],
    "I_log_montos": [('log.info("etapa=calcular_montos")',
                      'log.info("etapa=calcular_montos columnas=%d", len(df.columns))')],
    "I_orden_clientes": [('        F.col("region").cast("string"),\n        F.col("segmento").cast("string"),\n',
                          '        F.col("segmento").cast("string"),\n        F.col("region").cast("string"),\n')],
    "I_ventana": [("ventana", "orden_reciente")],
    "I_log_filtro": [('log.info("etapa=filtrar_validos")',
                      'log.info("etapa=filtrar_validos excluye=ANULADO")')],
}


# Síntoma ambiguo: el log apunta a otra categoría.
AMBIGUAS = {
    "D2": {   # renombre en parte del lote -> falla de completitud (parece D3/D1)
        "D2_parcial_cantidad": c.renombrar_parcial("pedidos", "cantidad", "cant"),
        "D2_parcial_region": c.renombrar_parcial("clientes", "region", "zona"),
    },
    "D3": {
        "D3_nulos_id_pedido": c.nulos("pedidos", "id_pedido"),   # -> unicidad (parece C2)
        "D3_nulos_estado": c.nulos("pedidos", "estado"),         # -> conteo (parece C1)
    },
    "C2": {   # deduplicar por la clave equivocada -> nulos tras el join (parece D3)
        "C2_clave_deduplicacion": {"etapa": "deduplicar_clientes",
                                   "cambios": [('Window.partitionBy("id_cliente")',
                                                'Window.partitionBy("segmento")')]},
    },
    "K1": {   # la ruta apunta a un respaldo viejo que existe -> nulos tras el join (parece D3)
        "K1_respaldo_clientes": {"tipo": "respaldo", "clave": "ruta_clientes", "tabla": "clientes",
                                 "valor": "datos/clientes_respaldo"},
    },
}
