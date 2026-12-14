"""Pipeline de ventas diarias por región."""
import argparse
import json
import logging
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

log = logging.getLogger("ventas")


class ValidacionError(Exception):
    pass


def crear_sesion():
    spark = (
        SparkSession.builder.appName("ventas_diarias")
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
    pedidos = spark.read.json(f"{cfg['ruta_pedidos']}/fecha={fecha}")
    clientes = spark.read.json(cfg["ruta_clientes"])
    productos = spark.read.json(cfg["ruta_productos"])
    log.info("etapa=extraer pedidos=%d clientes=%d productos=%d",
             pedidos.count(), clientes.count(), productos.count())
    return pedidos, clientes, productos


def tipar(pedidos, clientes, productos):
    log.info("etapa=tipar")
    pedidos = pedidos.select(
        F.col("id_pedido").cast("long"),
        F.to_date("fecha").alias("fecha"),
        F.col("id_cliente").cast("long"),
        F.col("id_producto").cast("long"),
        F.col("cantidad").cast("int"),
        F.col("descuento").cast("decimal(5,2)"),
        F.col("estado").cast("string"),
    )
    clientes = clientes.select(
        F.col("id_cliente").cast("long"),
        F.col("region").cast("string"),
        F.col("segmento").cast("string"),
        F.to_date("actualizado").alias("actualizado"),
    )
    productos = productos.select(
        F.col("id_producto").cast("long"),
        F.col("categoria").cast("string"),
        F.col("precio_unitario").cast("decimal(12,2)"),
    )
    return pedidos, clientes, productos


def deduplicar_clientes(clientes):
    log.info("etapa=deduplicar_clientes")
    ventana = Window.partitionBy("id_cliente").orderBy(F.col("actualizado").desc())
    return (clientes.withColumn("_n", F.row_number().over(ventana))
            .filter(F.col("_n") == 1).drop("_n", "actualizado"))


def filtrar_validos(pedidos):
    log.info("etapa=filtrar_validos")
    return pedidos.filter(F.col("estado") != "ANULADO")


def enriquecer(pedidos, clientes, productos):
    log.info("etapa=enriquecer")
    return (
        pedidos.join(clientes, on="id_cliente", how="left")
        .join(productos, on="id_producto", how="left")
    )


def calcular_montos(df):
    log.info("etapa=calcular_montos")
    return df.withColumn(
        "monto",
        F.col("cantidad") * F.col("precio_unitario") * (1 - F.col("descuento")),
    )


def agregar(df):
    log.info("etapa=agregar")
    return df.groupBy("fecha", "region").agg(
        F.sum("monto").alias("ventas_total"),
        F.count("*").alias("num_pedidos"),
    )


def validar(entrada, detalle, resultado):
    log.info("etapa=validar")
    fallas = []
    n_det = detalle.count()
    for col in ["fecha", "cantidad", "descuento", "precio_unitario", "region"]:
        completos = detalle.filter(F.col(col).isNotNull()).count()
        ratio = completos / n_det if n_det else 0.0
        log.info("verificacion=completitud columna=%s valor=%.4f", col, ratio)
        if ratio < 1.0:
            fallas.append(f"completitud({col})={ratio:.4f} < 1.0")
    n_ids = detalle.select("id_pedido").distinct().count()
    log.info("verificacion=unicidad clave=id_pedido filas=%d distintas=%d", n_det, n_ids)
    if n_det != n_ids:
        fallas.append(f"unicidad(id_pedido): {n_det} filas, {n_ids} claves distintas")
    n_res = resultado.count()
    n_claves = resultado.select("fecha", "region").distinct().count()
    log.info("verificacion=unicidad clave=(fecha,region) filas=%d distintas=%d", n_res, n_claves)
    if n_res != n_claves:
        fallas.append(f"unicidad(fecha,region): {n_res} filas, {n_claves} claves distintas")
    minimo = detalle.agg(F.min("monto")).first()[0]
    log.info("verificacion=rango columna=monto minimo=%s", minimo)
    if minimo is not None and minimo < 0:
        fallas.append(f"rango(monto): minimo={minimo} < 0")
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
        pedidos, clientes, productos = extraer(spark, cfg, args.fecha)
        pedidos, clientes, productos = tipar(pedidos, clientes, productos)
        clientes_unicos = deduplicar_clientes(clientes)
        validos = filtrar_validos(pedidos)
        detalle = calcular_montos(enriquecer(validos, clientes_unicos, productos))
        resultado = agregar(detalle)
        validar(pedidos, detalle, resultado)
        escribir(resultado, cfg, args.fecha)
        log.info("job=ventas_diarias estado=SUCCEEDED")
    except Exception:
        log.exception("job=ventas_diarias estado=FAILED")
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
