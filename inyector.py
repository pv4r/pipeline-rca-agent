"""Fallas de código y configuración del piloto, y cambios inocuos."""

# (original, nuevo); se reemplazan todas las ocurrencias en ventas.py
INOCUOS = {
    "I_renombre_variable": [("n_det", "n_detalle")],
    "I_log_extraer": [('log.info("etapa=extraer fecha=%s", fecha)',
                       'log.info("etapa=extraer fecha=%s formato=json", fecha)')],
    "I_particiones": [('.config("spark.ui.enabled", "false")\n',
                       '.config("spark.ui.enabled", "false")\n'
                       '        .config("spark.sql.shuffle.partitions", "8")\n')],
    "I_docstring": [('def agregar(df):\n',
                     'def agregar(df):\n    """Ventas por fecha y región."""\n')],
    "I_formato_validar": [('    if fallas:\n        raise ValidacionError(\n'
                           '            f"fallaron {len(fallas)} de 4 verificaciones: " + "; ".join(fallas))\n',
                           '    if fallas:\n        detalle_fallas = "; ".join(fallas)\n'
                           '        raise ValidacionError(\n'
                           '            f"fallaron {len(fallas)} de 4 verificaciones: {detalle_fallas}")\n')],
}

FALLAS_CODIGO = {
    # Filtro con la condición invertida: se queda solo con los anulados.
    "C1_filtro": {
        "etapa": "filtrar_validos",
        "cambios": [('F.col("estado") != "ANULADO"', 'F.col("estado") == "ANULADO"')],
    },
    # Operador equivocado en el cálculo del monto: montos negativos.
    "C1_formula": {
        "etapa": "calcular_montos",
        "cambios": [('(1 - F.col("descuento"))', '(F.col("descuento") - 1)')],
    },
}

FALLAS_CONFIG = {
    # Ruta de lectura mal escrita en la configuración del job.
    "K1_ruta": {"tipo": "ruta", "clave": "ruta_clientes", "valor": "datos/cliente"},
    # Archivo de entrada sin permiso de lectura.
    "K1_permiso": {"tipo": "permiso", "archivo": "datos/productos/productos.json"},
}

MENSAJES_COMMIT = [
    "Ajustes en el job de ventas",
    "Mantenimiento del pipeline",
    "Refactor menor",
    "Actualiza transformaciones",
    "Limpieza de código",
    "Cambios menores en el job",
]


def aplicar(codigo: str, cambios):
    for original, nuevo in cambios:
        if original not in codigo:
            raise ValueError(f"No se encontró el texto a reemplazar: {original!r}")
        codigo = codigo.replace(original, nuevo)
    return codigo
