"""Pipeline de sesiones y conversión diaria por país."""
import argparse
import json
import logging
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

log = logging.getLogger("eventos")


class ValidacionError(Exception):
    pass


def crear_sesion():
    spark = (
        SparkSession.builder.appName("conversion_diaria")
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
    eventos = spark.read.json(f"{cfg['ruta_eventos']}/fecha={fecha}")
    usuarios = spark.read.json(cfg["ruta_usuarios"])
    log.info("etapa=extraer eventos=%d usuarios=%d", eventos.count(), usuarios.count())
    return eventos, usuarios


def tipar(eventos, usuarios):
    log.info("etapa=tipar")
    eventos = eventos.select(
        F.col("id_evento").cast("long"),
        F.to_timestamp("ts").alias("ts"),
        F.col("id_usuario").cast("long"),
        F.col("tipo").cast("string"),
        F.col("monto").cast("decimal(10,2)"),
        F.col("es_bot").cast("boolean"),
    ).withColumn("fecha", F.to_date("ts"))
    usuarios = usuarios.select(
        F.col("id_usuario").cast("long"),
        F.col("pais").cast("string"),
        F.col("dispositivo").cast("string"),
        F.to_date("actualizado").alias("actualizado"),
    )
    return eventos, usuarios


def deduplicar_usuarios(usuarios):
    log.info("etapa=deduplicar_usuarios")
    ventana = Window.partitionBy("id_usuario").orderBy(F.col("actualizado").desc())
    return (usuarios.withColumn("_n", F.row_number().over(ventana))
            .filter(F.col("_n") == 1).drop("_n", "actualizado"))


def filtrar_validos(eventos):
    log.info("etapa=filtrar_validos")
    return eventos.filter(~F.col("es_bot"))


def enriquecer(eventos, usuarios):
    log.info("etapa=enriquecer")
    return eventos.join(usuarios, on="id_usuario", how="left")


def calcular_sesiones(df):
    log.info("etapa=calcular_sesiones")
    return df.withColumn(
        "sesion", F.concat_ws("-", F.col("id_usuario"), F.date_format("ts", "yyyyMMdd"))
    ).withColumn("es_compra", (F.col("tipo") == "compra").cast("int"))


def agregar(df):
    log.info("etapa=agregar")
    por_sesion = df.groupBy("fecha", "pais", "sesion").agg(
        F.max("es_compra").alias("compro"), F.sum("monto").alias("ingresos"))
    return por_sesion.groupBy("fecha", "pais").agg(
        F.count("*").alias("sesiones"),
        F.sum("ingresos").alias("ingresos"),
        (F.sum("compro") / F.count("*")).alias("conversion"),
    )


def validar(entrada, detalle, resultado):
    log.info("etapa=validar")
    fallas = []
    n_det = detalle.count()
    for col in ["fecha", "tipo", "monto", "pais"]:
        completos = detalle.filter(F.col(col).isNotNull()).count()
        ratio = completos / n_det if n_det else 0.0
        log.info("verificacion=completitud columna=%s valor=%.4f", col, ratio)
        if ratio < 1.0:
            fallas.append(f"completitud({col})={ratio:.4f} < 1.0")
    n_ids = detalle.select("id_evento").distinct().count()
    log.info("verificacion=unicidad clave=id_evento filas=%d distintas=%d", n_det, n_ids)
    if n_det != n_ids:
        fallas.append(f"unicidad(id_evento): {n_det} filas, {n_ids} claves distintas")
    n_res = resultado.count()
    n_claves = resultado.select("fecha", "pais").distinct().count()
    log.info("verificacion=unicidad clave=(fecha,pais) filas=%d distintas=%d", n_res, n_claves)
    if n_res != n_claves:
        fallas.append(f"unicidad(fecha,pais): {n_res} filas, {n_claves} claves distintas")
    rango = resultado.agg(F.min("conversion"), F.max("conversion")).first()
    log.info("verificacion=rango columna=conversion minimo=%s maximo=%s", rango[0], rango[1])
    if rango[0] is not None and (rango[0] < 0 or rango[1] > 1):
        fallas.append(f"rango(conversion): [{rango[0]}, {rango[1]}] fuera de [0, 1]")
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
        eventos, usuarios = extraer(spark, cfg, args.fecha)
        eventos, usuarios = tipar(eventos, usuarios)
        usuarios_unicos = deduplicar_usuarios(usuarios)
        validos = filtrar_validos(eventos)
        detalle = calcular_sesiones(enriquecer(validos, usuarios_unicos))
        resultado = agregar(detalle)
        validar(eventos, detalle, resultado)
        escribir(resultado, cfg, args.fecha)
        log.info("job=conversion_diaria estado=SUCCEEDED")
    except Exception:
        log.exception("job=conversion_diaria estado=FAILED")
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
