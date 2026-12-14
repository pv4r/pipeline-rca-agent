"""Esquema y perfil estadístico de un lote.

Uso: python captura.py <dir_datos> <fecha> <esquema.json> <estadisticas.json> [tablas_json]
"""
import json
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def perfil(df):
    n = df.count()
    columnas = {}
    for campo in df.schema.fields:
        c = campo.name
        fila = df.agg(
            F.sum(F.col(c).isNull().cast("int")).alias("nulos"),
            F.countDistinct(c).alias("distintos"),
            F.min(c).alias("minimo"),
            F.max(c).alias("maximo"),
        ).first()
        columnas[c] = {
            "tipo": campo.dataType.simpleString(),
            "nulos": int(fila["nulos"] or 0),
            "distintos": int(fila["distintos"]),
            "minimo": None if fila["minimo"] is None else str(fila["minimo"]),
            "maximo": None if fila["maximo"] is None else str(fila["maximo"]),
        }
    return {"filas": n, "columnas": columnas}


PILOTO = {"pedidos": True, "clientes": False, "productos": False}


def main(dir_datos, fecha, ruta_esquema, ruta_estadisticas, spec_tablas=None):
    """spec_tablas: JSON {tabla: es_diaria}; por defecto, las tablas del piloto."""
    spark = (SparkSession.builder.master("local[2]").appName("captura")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spec = json.loads(spec_tablas) if spec_tablas else PILOTO
    tablas = {
        t: spark.read.json(f"{dir_datos}/{t}/fecha={fecha}" if diaria else f"{dir_datos}/{t}")
        for t, diaria in spec.items()
    }
    esquema = {t: [{"columna": f.name, "tipo": f.dataType.simpleString()}
                   for f in df.schema.fields] for t, df in tablas.items()}
    estadisticas = {"fecha_lote": fecha, **{t: perfil(df) for t, df in tablas.items()}}
    with open(ruta_esquema, "w") as f:
        json.dump(esquema, f, indent=2, ensure_ascii=False)
    with open(ruta_estadisticas, "w") as f:
        json.dump(estadisticas, f, indent=2, ensure_ascii=False)
    spark.stop()


if __name__ == "__main__":
    main(*sys.argv[1:6])
