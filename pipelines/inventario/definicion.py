"""Definición del pipeline de inventario: datos, fallas y cambios inocuos."""
from pathlib import Path
import random

from pipelines import comun as c

NOMBRE = "inventario"
PLANTILLA = Path(__file__).with_name("plantilla.py")
TABLAS = {"movimientos": True, "catalogo": False, "almacenes": False}
CONFIG_BASE = {
    "ruta_movimientos": "datos/movimientos",
    "ruta_catalogo": "datos/catalogo",
    "ruta_almacenes": "datos/almacenes",
    "ruta_salida": "salida/stock_diario",
}

CIUDADES = ["Lima", "Callao", "Arequipa", "Trujillo", "Chiclayo", "Huancayo"]
CATEGORIAS = ["ferreteria", "electricidad", "pinturas", "gasfiteria", "jardin", "herramientas"]
TIPOS = ["ENTRADA"] * 4 + ["SALIDA"] * 5 + ["ANULADO"]


def generar_tablas(semilla, fecha, dia):
    rnd = random.Random(f"dim-{semilla}")
    almacenes = [{"id_almacen": i, "nombre": f"Almacén {i:02d}", "ciudad": rnd.choice(CIUDADES),
                  "capacidad": rnd.randint(500, 5000)} for i in range(1, 13)]
    catalogo = []
    for i in range(1, 121):
        if rnd.random() < 0.15:   # versión anterior del producto
            catalogo.append({"id_producto": i, "nombre": f"Artículo {i:03d}",
                             "categoria": rnd.choice(CATEGORIAS),
                             "costo_unitario": round(rnd.uniform(0.5, 250.0), 2),
                             "actualizado": "2026-02-10"})
        catalogo.append({"id_producto": i, "nombre": f"Artículo {i:03d}",
                         "categoria": rnd.choice(CATEGORIAS),
                         "costo_unitario": round(rnd.uniform(0.5, 250.0), 2),
                         "actualizado": "2026-08-20"})
    rm = random.Random(f"mov-{semilla}-{fecha}")
    movimientos = [{"id_movimiento": dia * 100_000 + i, "fecha": fecha,
                    "id_producto": rm.randint(1, 120), "id_almacen": rm.randint(1, 12),
                    "tipo": rm.choice(TIPOS), "cantidad": rm.randint(1, 60)} for i in range(1800)]
    return {"movimientos": movimientos, "catalogo": catalogo, "almacenes": almacenes}


FALLAS_DATOS = {
    "D1": {
        "D1_texto_costo": c.texto("catalogo", "costo_unitario", lambda v: f"S/ {v:.2f}"),
        "D1_texto_cantidad": c.texto("movimientos", "cantidad", lambda v: f"{v} u"),
        "D1_texto_id_almacen": c.texto("movimientos", "id_almacen", lambda v: f"ALM-{v:02d}"),
    },
    "D2": {
        "D2_renombra_id_almacen": c.renombrar("movimientos", "id_almacen", "almacen_id"),
        "D2_elimina_costo": c.eliminar("catalogo", "costo_unitario"),
        "D2_renombra_ciudad": c.renombrar("almacenes", "ciudad", "localidad"),
        "D2_renombra_tipo": c.renombrar("movimientos", "tipo", "tipo_mov"),
    },
    "D3": {
        "D3_nulos_fecha": c.nulos("movimientos", "fecha"),
        "D3_nulos_cantidad": c.nulos("movimientos", "cantidad"),
        "D3_nulos_id_producto": c.nulos("movimientos", "id_producto"),
        "D3_nulos_ciudad": c.nulos("almacenes", "ciudad"),
    },
}

FALLAS_CODIGO = {
    "C1": {
        "C1_filtro": {"etapa": "filtrar_validos",
                      "cambios": [('F.col("tipo") != "ANULADO"', 'F.col("tipo") == "ANULADO"')]},
        "C1_formula": {"etapa": "calcular_stock",
                       "cambios": [('F.col("cantidad") * F.col("costo_unitario")',
                                    'F.col("cantidad") - F.col("costo_unitario")')]},
        "C1_columna": {"etapa": "tipar",
                       "cambios": [('        F.col("id_almacen").cast("long"),\n        F.col("tipo")',
                                    '        F.col("almacen_id").cast("long"),\n        F.col("tipo")')]},
        "C1_fecha": {"etapa": "tipar",
                     "cambios": [('F.to_date("fecha")', 'F.to_date("fecha", "yyyy/MM/dd")')]},
        "C1_precision": {"etapa": "tipar",
                         "cambios": [('.cast("decimal(12,2)")', '.cast("decimal(4,2)")')]},
    },
    "C2": {
        "C2_sin_deduplicar": {"etapa": "enriquecer",
                              "cambios": [("enriquecer(validos, catalogo_unico, almacenes)",
                                           "enriquecer(validos, catalogo, almacenes)")]},
        "C2_particion": {"etapa": "deduplicar_catalogo",
                         "cambios": [('Window.partitionBy("id_producto")',
                                      'Window.partitionBy("id_producto", "categoria")')]},
    },
}

FALLAS_CONFIG = {
    "K1_ruta_catalogo": {"tipo": "ruta", "clave": "ruta_catalogo", "valor": "datos/catalgo"},
    "K1_ruta_almacenes": {"tipo": "ruta", "clave": "ruta_almacenes", "valor": "datos/almacen"},
    "K1_permiso_catalogo": {"tipo": "permiso", "tabla": "catalogo"},
    "K1_permiso_movimientos": {"tipo": "permiso", "tabla": "movimientos"},
    "K1_salida": {"tipo": "salida", "clave": "ruta_salida"},
}

INOCUOS = {
    "I_log_extraer": [('log.info("etapa=extraer fecha=%s", fecha)',
                       'log.info("etapa=extraer fecha=%s formato=json", fecha)')],
    "I_particiones": [('.config("spark.ui.enabled", "false")\n',
                       '.config("spark.ui.enabled", "false")\n'
                       '        .config("spark.sql.shuffle.partitions", "8")\n')],
    "I_docstring": [('def agregar(df):\n', 'def agregar(df):\n    """Stock por fecha, ciudad y categoría."""\n')],
    "I_renombre_variable": [("n_det", "n_detalle")],
    "I_signo": [("signo", "factor")],
    "I_log_stock": [('log.info("etapa=calcular_stock")',
                     'log.info("etapa=calcular_stock columnas=%d", len(df.columns))')],
    "I_orden_catalogo": [('        F.col("categoria").cast("string"),\n        F.col("costo_unitario")',
                          '        F.col("categoria").cast("string").alias("categoria"),\n        F.col("costo_unitario")')],
    "I_ventana": [("ventana", "orden_reciente")],
    "I_log_filtro": [('log.info("etapa=filtrar_validos")',
                      'log.info("etapa=filtrar_validos excluye=ANULADO")')],
}


# Síntoma ambiguo: el log apunta a otra categoría.
AMBIGUAS = {
    "D2": {
        "D2_parcial_cantidad": c.renombrar_parcial("movimientos", "cantidad", "cant"),
        "D2_parcial_costo": c.renombrar_parcial("catalogo", "costo_unitario", "costo"),
    },
    "D3": {
        "D3_nulos_id_movimiento": c.nulos("movimientos", "id_movimiento"),
        "D3_nulos_tipo": c.nulos("movimientos", "tipo"),
    },
    "C2": {
        "C2_clave_deduplicacion": {"etapa": "deduplicar_catalogo",
                                   "cambios": [('Window.partitionBy("id_producto")',
                                                'Window.partitionBy("categoria")')]},
    },
    "K1": {
        "K1_respaldo_catalogo": {"tipo": "respaldo", "clave": "ruta_catalogo", "tabla": "catalogo",
                                 "valor": "datos/catalogo_respaldo"},
    },
}
