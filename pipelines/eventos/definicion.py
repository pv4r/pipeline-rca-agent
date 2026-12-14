"""Definición del pipeline de eventos: datos, fallas y cambios inocuos."""
from pathlib import Path
import random

from pipelines import comun as c

NOMBRE = "eventos"
PLANTILLA = Path(__file__).with_name("plantilla.py")
TABLAS = {"eventos": True, "usuarios": False}
CONFIG_BASE = {
    "ruta_eventos": "datos/eventos",
    "ruta_usuarios": "datos/usuarios",
    "ruta_salida": "salida/conversion_diaria",
}

PAISES = ["PE", "CL", "CO", "MX", "AR", "EC"]
DISPOSITIVOS = ["movil", "escritorio", "tablet"]
TIPOS = ["vista"] * 7 + ["carrito"] * 2 + ["compra"]


def generar_tablas(semilla, fecha, dia):
    rnd = random.Random(f"dim-{semilla}")
    usuarios = []
    for i in range(1, 301):
        if rnd.random() < 0.15:   # versión anterior del usuario
            usuarios.append({"id_usuario": i, "pais": rnd.choice(PAISES),
                             "dispositivo": rnd.choice(DISPOSITIVOS), "actualizado": "2026-01-20"})
        usuarios.append({"id_usuario": i, "pais": rnd.choice(PAISES),
                         "dispositivo": rnd.choice(DISPOSITIVOS), "actualizado": "2026-07-05"})
    re_ = random.Random(f"evt-{semilla}-{fecha}")
    eventos = []
    for i in range(2500):
        tipo = re_.choice(TIPOS)
        eventos.append({
            "id_evento": dia * 100_000 + i,
            "ts": f"{fecha}T{re_.randint(0, 23):02d}:{re_.randint(0, 59):02d}:{re_.randint(0, 59):02d}",
            "id_usuario": re_.randint(1, 300), "tipo": tipo,
            "monto": round(re_.uniform(5, 500), 2) if tipo == "compra" else 0.0,
            "es_bot": re_.random() < 0.05,
        })
    return {"eventos": eventos, "usuarios": usuarios}


FALLAS_DATOS = {
    "D1": {
        "D1_texto_monto": c.texto("eventos", "monto", lambda v: f"USD {v:.2f}"),
        "D1_texto_es_bot": c.texto("eventos", "es_bot", lambda v: "verdadero" if v else "falso"),
        "D1_texto_id_usuario": c.texto("eventos", "id_usuario", lambda v: f"U-{v:05d}"),
    },
    "D2": {
        "D2_renombra_id_usuario": c.renombrar("eventos", "id_usuario", "usuario_id"),
        "D2_renombra_ts": c.renombrar("eventos", "ts", "timestamp"),
        "D2_elimina_pais": c.eliminar("usuarios", "pais"),
        "D2_renombra_monto": c.renombrar("eventos", "monto", "importe"),
    },
    "D3": {
        "D3_nulos_ts": c.nulos("eventos", "ts"),
        "D3_nulos_tipo": c.nulos("eventos", "tipo"),
        "D3_nulos_id_usuario": c.nulos("eventos", "id_usuario"),
        "D3_nulos_pais": c.nulos("usuarios", "pais"),
    },
}
# Variantes que solo fallan si afectan a todo el lote.
FRACCION_FIJA = {"D1_texto_es_bot": 1.0}

FALLAS_CODIGO = {
    "C1": {
        "C1_filtro": {"etapa": "filtrar_validos",
                      "cambios": [('eventos.filter(~F.col("es_bot"))', 'eventos.filter(F.col("es_bot"))')]},
        "C1_formula": {"etapa": "agregar",
                       "cambios": [('(F.sum("compro") / F.count("*"))', '(F.count("*") / F.sum("compro"))')]},
        "C1_columna": {"etapa": "tipar",
                       "cambios": [('        F.col("id_usuario").cast("long"),\n        F.col("tipo")',
                                    '        F.col("usuario_id").cast("long"),\n        F.col("tipo")')]},
        "C1_fecha": {"etapa": "tipar",
                     "cambios": [('F.to_timestamp("ts")', 'F.to_timestamp("ts", "dd/MM/yyyy HH:mm:ss")')]},
        "C1_precision": {"etapa": "tipar",
                         "cambios": [('.cast("decimal(10,2)")', '.cast("decimal(3,2)")')]},
    },
    "C2": {
        "C2_sin_deduplicar": {"etapa": "enriquecer",
                              "cambios": [("enriquecer(validos, usuarios_unicos)",
                                           "enriquecer(validos, usuarios)")]},
        "C2_particion": {"etapa": "deduplicar_usuarios",
                         "cambios": [('Window.partitionBy("id_usuario")',
                                      'Window.partitionBy("id_usuario", "dispositivo")')]},
    },
}

FALLAS_CONFIG = {
    "K1_ruta_usuarios": {"tipo": "ruta", "clave": "ruta_usuarios", "valor": "datos/usuario"},
    "K1_ruta_eventos": {"tipo": "ruta", "clave": "ruta_eventos", "valor": "datos/evento"},
    "K1_permiso_usuarios": {"tipo": "permiso", "tabla": "usuarios"},
    "K1_permiso_eventos": {"tipo": "permiso", "tabla": "eventos"},
    "K1_salida": {"tipo": "salida", "clave": "ruta_salida"},
}

INOCUOS = {
    "I_log_extraer": [('log.info("etapa=extraer fecha=%s", fecha)',
                       'log.info("etapa=extraer fecha=%s formato=json", fecha)')],
    "I_particiones": [('.config("spark.ui.enabled", "false")\n',
                       '.config("spark.ui.enabled", "false")\n'
                       '        .config("spark.sql.shuffle.partitions", "8")\n')],
    "I_docstring": [('def agregar(df):\n', 'def agregar(df):\n    """Sesiones y conversión por fecha y país."""\n')],
    "I_renombre_variable": [("n_det", "n_detalle")],
    "I_por_sesion": [("por_sesion", "sesiones_df")],
    "I_log_sesiones": [('log.info("etapa=calcular_sesiones")',
                        'log.info("etapa=calcular_sesiones columnas=%d", len(df.columns))')],
    "I_decimal_monto": [('.cast("decimal(10,2)")', '.cast("decimal(12,2)")')],
    "I_ventana": [("ventana", "orden_reciente")],
    "I_log_filtro": [('log.info("etapa=filtrar_validos")',
                      'log.info("etapa=filtrar_validos excluye=bots")')],
}


# Síntoma ambiguo: el log apunta a otra categoría.
AMBIGUAS = {
    "D2": {
        "D2_parcial_monto": c.renombrar_parcial("eventos", "monto", "importe"),
        "D2_parcial_pais": c.renombrar_parcial("usuarios", "pais", "country"),
    },
    "D3": {
        "D3_nulos_id_evento": c.nulos("eventos", "id_evento"),
        "D3_nulos_es_bot": c.nulos("eventos", "es_bot"),
    },
    "C2": {
        "C2_clave_deduplicacion": {"etapa": "deduplicar_usuarios",
                                   "cambios": [('Window.partitionBy("id_usuario")',
                                                'Window.partitionBy("pais")')]},
    },
    "K1": {
        "K1_respaldo_usuarios": {"tipo": "respaldo", "clave": "ruta_usuarios", "tabla": "usuarios",
                                 "valor": "datos/usuarios_respaldo"},
    },
}
