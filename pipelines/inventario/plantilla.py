"""Pipeline de movimientos de inventario por almacén y categoría."""
import argparse
import json
import logging
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

log = logging.getLogger("inventario")


class ValidacionError(Exception):
    pass


def crear_sesion():
    spark = (
        SparkSession.builder.appName("stock_diario")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def extraer(spark, cfg, fecha):
    log.info("etapa=extraer fecha=%s", fecha)
    movimientos = spark.read.json(f"{cfg['ruta_movimientos']}/fecha={fecha}")
    catalogo = spark.read.json(cfg["ruta_catalogo"])
    almacenes = spark.read.json(cfg["ruta_almacenes"])
    log.info("etapa=extraer movimientos=%d catalogo=%d almacenes=%d",
             movimientos.count(), catalogo.count(), almacenes.count())
    return movimientos, catalogo, almacenes


def tipar(movimientos, catalogo, almacenes):
    log.info("etapa=tipar")
    movimientos = movimientos.select(
        F.col("id_movimiento").cast("long"),
        F.to_date("fecha").alias("fecha"),
        F.col("id_producto").cast("long"),
        F.col("id_almacen").cast("long"),
        F.col("tipo").cast("string"),
        F.col("cantidad").cast("int"),
    )
    catalogo = catalogo.select(
        F.col("id_producto").cast("long"),
        F.col("categoria").cast("string"),
        F.col("costo_unitario").cast("decimal(12,2)"),
        F.to_date("actualizado").alias("actualizado"),
    )
    almacenes = almacenes.select(
        F.col("id_almacen").cast("long"),
        F.col("ciudad").cast("string"),
    )
    return movimientos, catalogo, almacenes


def deduplicar_catalogo(catalogo):
    log.info("etapa=deduplicar_catalogo")
    ventana = Window.partitionBy("id_producto").orderBy(F.col("actualizado").desc())
    return (catalogo.withColumn("_n", F.row_number().over(ventana))
            .filter(F.col("_n") == 1).drop("_n", "actualizado"))


def filtrar_validos(movimientos):
    log.info("etapa=filtrar_validos")
    return movimientos.filter(F.col("tipo") != "ANULADO")


def enriquecer(movimientos, catalogo, almacenes):
    log.info("etapa=enriquecer")
    return (
        movimientos.join(catalogo, on="id_producto", how="left")
        .join(almacenes, on="id_almacen", how="left")
    )


def calcular_stock(df):
    log.info("etapa=calcular_stock")
    signo = F.when(F.col("tipo") == "ENTRADA", 1).otherwise(-1)
    return (df.withColumn("unidades", signo * F.col("cantidad"))
            .withColumn("valor", F.col("cantidad") * F.col("costo_unitario")))


def agregar(df):
    log.info("etapa=agregar")
    return df.groupBy("fecha", "ciudad", "categoria").agg(
        F.sum("unidades").alias("unidades_netas"),
        F.sum("valor").alias("valor_movido"),
        F.count("*").alias("num_movimientos"),
    )


def validar(entrada, detalle, resultado):
    log.info("etapa=validar")
    fallas = []
    n_det = detalle.count()
    for col in ["fecha", "cantidad", "costo_unitario", "categoria", "ciudad"]:
        completos = detalle.filter(F.col(col).isNotNull()).count()
        ratio = completos / n_det if n_det else 0.0
        log.info("verificacion=completitud columna=%s valor=%.4f", col, ratio)
        if ratio < 1.0:
            fallas.append(f"completitud({col})={ratio:.4f} < 1.0")
    n_ids = detalle.select("id_movimiento").distinct().count()
    log.info("verificacion=unicidad clave=id_movimiento filas=%d distintas=%d", n_det, n_ids)
    if n_det != n_ids:
        fallas.append(f"unicidad(id_movimiento): {n_det} filas, {n_ids} claves distintas")
    n_res = resultado.count()
    n_claves = resultado.select("fecha", "ciudad", "categoria").distinct().count()
    log.info("verificacion=unicidad clave=(fecha,ciudad,categoria) filas=%d distintas=%d", n_res, n_claves)
    if n_res != n_claves:
        fallas.append(f"unicidad(fecha,ciudad,categoria): {n_res} filas, {n_claves} claves distintas")
    minimo = detalle.agg(F.min("valor")).first()[0]
    log.info("verificacion=rango columna=valor minimo=%s", minimo)
    if minimo is not None and minimo < 0:
        fallas.append(f"rango(valor): minimo={minimo} < 0")
    n_ent = entrada.count()
    ratio = n_det / n_ent if n_ent else 0.0
    log.info("verificacion=conteo filas_validas=%d filas_entrada=%d ratio=%.4f", n_det, n_ent, ratio)
    if ratio < 0.5:
        fallas.append(f"conteo: filas_validas/filas_entrada={ratio:.4f} < 0.5")
    if fallas:
        raise ValidacionError(
            f"fallaron {len(fallas)} de 5 verificaciones: " + "; ".join(fallas))
    log.info("etapa=validar resultado=OK")


def escribir(resultado, cfg, fecha):
    log.info("etapa=escribir")
    resultado.write.mode("overwrite").parquet(f"{cfg['ruta_salida']}/fecha={fecha}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--fecha", required=True)
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, stream=sys.stdout,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    with open(args.config) as f:
        cfg = json.load(f)

    spark = crear_sesion()
    try:
        movimientos, catalogo, almacenes = extraer(spark, cfg, args.fecha)
        movimientos, catalogo, almacenes = tipar(movimientos, catalogo, almacenes)
        catalogo_unico = deduplicar_catalogo(catalogo)
        validos = filtrar_validos(movimientos)
        detalle = calcular_stock(enriquecer(validos, catalogo_unico, almacenes))
        resultado = agregar(detalle)
        validar(movimientos, detalle, resultado)
        escribir(resultado, cfg, args.fecha)
        log.info("job=stock_diario estado=SUCCEEDED")
    except Exception:
        log.exception("job=stock_diario estado=FAILED")
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
