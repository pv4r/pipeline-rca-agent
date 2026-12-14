"""Construye los 120 casos en conjunto/.

Uso: python construir_conjunto.py [--trabajadores 3] [--solo caso_0001,...]
"""
import argparse
from concurrent.futures import ProcessPoolExecutor, as_completed
import datetime as dt
import importlib
import json
import os
from pathlib import Path
import platform
import random
import shutil
import socket
import subprocess
import sys

EXP = Path(__file__).resolve().parent
sys.path.insert(0, str(EXP))
import inyector  # noqa: E402  (aplicar, MENSAJES_COMMIT)

PYTHON = str(EXP / ".venv" / "bin" / "python")
CONJUNTO = EXP / "conjunto"
TRABAJO = EXP / "trabajo_conjunto"
SEMILLA = 2027
PIPELINES = ["ventas"] * 7 + ["inventario"] * 7 + ["eventos"] * 6   # 20 por categoría
CATEGORIAS = ["D1", "D2", "D3", "C1", "C2", "K1"]
FRACCIONES = [0.05, 0.1, 0.2, 0.3, 0.5, 0.8, 1.0]


def definicion(nombre):
    return importlib.import_module(f"pipelines.{nombre}.definicion")


def falla_datos(d, cat, v):
    return d.FALLAS_DATOS[cat].get(v) or d.AMBIGUAS[cat][v]


def falla_codigo(d, cat, v):
    return d.FALLAS_CODIGO[cat].get(v) or d.AMBIGUAS[cat][v]


def falla_config(d, v):
    return d.FALLAS_CONFIG.get(v) or d.AMBIGUAS["K1"][v]


# 10 de 20 casos se cambian por variantes cuyo log apunta a otra categoría.
# En C2 y K1 no se hace: las variantes probadas salían de la taxonomía.
CATEGORIAS_AMBIGUAS = ["D2", "D3"]
POR_PIPELINE_AMBIGUAS = {"ventas": 4, "inventario": 3, "eventos": 3}
# el conteo solo cae bajo 0,5 si se pierde más de la mitad
VARIANTES_CONTEO = {"D3_nulos_estado", "D3_nulos_tipo", "D3_nulos_es_bot"}


def sustituir_ambiguas(casos):
    rnd = random.Random(SEMILLA + 1)
    for cat in CATEGORIAS_AMBIGUAS:
        for nombre, k in POR_PIPELINE_AMBIGUAS.items():
            ids = sorted(c for c, s in casos.items() if s["categoria"] == cat and s["pipeline"] == nombre)
            variantes = sorted(definicion(nombre).AMBIGUAS[cat])
            variantes = rnd.sample(variantes, len(variantes))
            for j, c in enumerate(sorted(rnd.sample(ids, k))):
                v = variantes[j % len(variantes)]
                spec = {"pipeline": nombre, "categoria": cat, "variante": v, "ambiguo": True}
                if cat == "D2":
                    spec["fraccion"] = rnd.choice([0.1, 0.2, 0.3, 0.5])
                elif cat == "D3":
                    spec["fraccion"] = rnd.choice([0.6, 0.7, 0.8, 0.9] if v in VARIANTES_CONTEO
                                                  else FRACCIONES[:-1])
                casos[c] = spec
    return casos



def plan():
    rnd = random.Random(SEMILLA)
    casos = []
    for cat in CATEGORIAS:
        contador = {}
        orden = {}
        for nombre in PIPELINES:
            d = definicion(nombre)
            if cat.startswith("D"):
                variantes = sorted(d.FALLAS_DATOS[cat])
            elif cat.startswith("C"):
                variantes = sorted(d.FALLAS_CODIGO[cat])
            else:
                variantes = sorted(d.FALLAS_CONFIG)
            if nombre not in orden:
                orden[nombre] = rnd.sample(variantes, len(variantes))
            j = contador.get(nombre, 0)
            contador[nombre] = j + 1
            variante = orden[nombre][j % len(variantes)]
            caso = {"pipeline": nombre, "categoria": cat, "variante": variante}
            if cat in ("D1", "D3"):
                caso["fraccion"] = getattr(d, "FRACCION_FIJA", {}).get(variante, rnd.choice(FRACCIONES))
            casos.append(caso)
    rnd.shuffle(casos)   # identificadores neutros
    return sustituir_ambiguas({f"caso_{i:04d}": c for i, c in enumerate(casos, start=1)})



def sh(args, cwd, env=None):
    r = subprocess.run(args, cwd=cwd, env=env, capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"Falló {args}:\n{r.stdout}\n{r.stderr}")
    return r


def git(ws, *args, fecha=None):
    env = dict(os.environ,
               GIT_AUTHOR_NAME="Equipo de datos", GIT_AUTHOR_EMAIL="datos@ejemplo.org",
               GIT_COMMITTER_NAME="Equipo de datos", GIT_COMMITTER_EMAIL="datos@ejemplo.org")
    if fecha:
        env["GIT_AUTHOR_DATE"] = env["GIT_COMMITTER_DATE"] = fecha
    return sh(["git", *args], cwd=ws, env=env)


def ejecutar(ws, fecha, codigo="pipeline.py"):
    r = subprocess.run([PYTHON, codigo, "--config", "config.json", "--fecha", fecha],
                       cwd=ws, capture_output=True, text=True)
    return r.returncode, r.stdout + r.stderr


def sanear(texto, ws, nombre):
    for viejo, nuevo in [(str(ws), f"/opt/etl/{nombre}"), (str(EXP / ".venv"), "/opt/venv"),
                         (str(Path.home()), "/home/etl"), (socket.gethostname(), "worker-01"),
                         (os.environ.get("USER", "\0"), "etl")]:
        texto = texto.replace(viejo, nuevo)
    return texto


def escribir_tablas(base, d, tablas, fecha):
    for t, filas in tablas.items():
        ruta = (base / t / f"fecha={fecha}" / "part-0000.json") if d.TABLAS[t] else (base / t / f"{t}.json")
        ruta.parent.mkdir(parents=True, exist_ok=True)
        with open(ruta, "w") as f:
            for fila in filas:
                f.write(json.dumps(fila, ensure_ascii=False) + "\n")


def archivo_tabla(d, tabla, fecha):
    return f"datos/{tabla}/fecha={fecha}/part-0000.json" if d.TABLAS[tabla] else f"datos/{tabla}/{tabla}.json"


def capturar(ws, d, fecha, esquema, estadisticas):
    sh([PYTHON, str(EXP / "captura.py"), "datos", fecha, esquema, estadisticas,
        json.dumps(d.TABLAS)], cwd=ws)


def inocuos_compatibles(d, plantilla, cambios_falla):
    """Inocuos que no pisan el texto de la falla, ni la falla el suyo."""
    con_falla = inyector.aplicar(plantilla, cambios_falla) if cambios_falla else plantilla
    ok = []
    for nombre, cambios in sorted(d.INOCUOS.items()):
        tras_inocuo = inyector.aplicar(plantilla, cambios)
        if all(o in tras_inocuo for o, _ in cambios_falla) and all(o in con_falla for o, _ in cambios):
            ok.append(nombre)
    return ok



def construir(id_caso, spec, semilla):
    d = definicion(spec["pipeline"])
    cat, variante = spec["categoria"], spec["variante"]
    rnd = random.Random(f"caso-{semilla}")
    ws = TRABAJO / id_caso
    if ws.exists():
        subprocess.run(["chmod", "-R", "u+rwX", str(ws)])
        shutil.rmtree(ws)
    ws.mkdir(parents=True)
    salida = CONJUNTO / "casos" / id_caso
    if salida.exists():
        shutil.rmtree(salida)
    salida.mkdir(parents=True)

    hoy = dt.date(2026, 11, 1) + dt.timedelta(days=rnd.randint(1, 28))
    ayer = hoy - dt.timedelta(days=1)
    f_hoy, f_ayer = hoy.isoformat(), ayer.isoformat()

    plantilla = d.PLANTILLA.read_text()
    codigo = plantilla
    (ws / "pipeline.py").write_text(codigo)
    (ws / "config.json").write_text(json.dumps(d.CONFIG_BASE, indent=2))
    (ws / ".gitignore").write_text("config.json\ndatos/\nsalida/\ncontrol/\n")
    git(ws, "init", "-q", "-b", "main")
    git(ws, "add", ".")
    git(ws, "commit", "-q", "-m", f"Versión inicial del job de {d.NOMBRE}",
        fecha=f"{ayer - dt.timedelta(days=40)}T10:00:00-05:00")

    # ayer: lote limpio, debe terminar bien
    escribir_tablas(ws / "datos", d, d.generar_tablas(semilla, f_ayer, 1), f_ayer)
    rc, log = ejecutar(ws, f_ayer)
    if rc != 0:
        raise RuntimeError(f"{id_caso}: la ejecución de ayer debía terminar bien\n{log[-2000:]}")
    capturar(ws, d, f_ayer, str(salida / "esquema_esperado.json"), str(salida / "estadisticas_ayer.json"))

    cambios_falla = falla_codigo(d, cat, variante)["cambios"] if cat.startswith("C") else []
    candidatos = inocuos_compatibles(d, plantilla, cambios_falla)
    inocuos = rnd.sample(candidatos, 3)
    pasos = [("inocuo", n) for n in inocuos]
    if cat.startswith("C"):
        pasos[rnd.randrange(3)] = ("falla", variante)
    mensajes = rnd.sample(inyector.MENSAJES_COMMIT, 3)
    codigo_control, commit_causante = plantilla, None
    for i, ((tipo, nombre), mensaje) in enumerate(zip(pasos, mensajes)):
        if tipo == "inocuo":
            cambios = d.INOCUOS[nombre]
            codigo_control = inyector.aplicar(codigo_control, cambios)
        else:
            cambios = cambios_falla
        codigo = inyector.aplicar(codigo, cambios)
        (ws / "pipeline.py").write_text(codigo)
        git(ws, "commit", "-q", "-am", mensaje, fecha=f"{ayer}T{18 + i}:{rnd.randint(0, 59):02d}:00-05:00")
        if tipo == "falla":
            commit_causante = git(ws, "rev-parse", "HEAD").stdout.strip()

    # control: hoy sin la falla
    tablas_hoy = d.generar_tablas(semilla, f_hoy, 2)
    escribir_tablas(ws / "datos", d, tablas_hoy, f_hoy)
    (ws / "control").mkdir()
    (ws / "control" / "pipeline.py").write_text(codigo_control)
    rc, log = ejecutar(ws, f_hoy, codigo="control/pipeline.py")
    if rc != 0:
        raise RuntimeError(f"{id_caso}: el control sin falla debía terminar bien\n{log[-2000:]}")
    salida_hoy = ws / d.CONFIG_BASE["ruta_salida"] / f"fecha={f_hoy}"
    if salida_hoy.exists():
        shutil.rmtree(salida_hoy)

    aceptados = []
    if cat.startswith("D"):
        frac = spec.get("fraccion", 1.0)
        r = random.Random(f"falla-{semilla}-{variante}")
        columnas_antes = {t: set().union(*map(set, filas)) for t, filas in tablas_hoy.items() if filas}
        tabla, columna = falla_datos(d, cat, variante)(tablas_hoy, r, frac)
        escribir_tablas(ws / "datos", d, {tabla: tablas_hoy[tabla]}, f_hoy)
        elemento = f"{tabla}.{columna}"
        aceptados = [columna, elemento]
        # se acepta también el nombre nuevo
        nuevas = set().union(*map(set, tablas_hoy[tabla])) - columnas_antes.get(tabla, set())
        for nueva in nuevas:
            aceptados += [nueva, f"{tabla}.{nueva}"]
    elif cat.startswith("C"):
        elemento = falla_codigo(d, cat, variante)["etapa"]
        aceptados = [elemento]
    else:
        k = falla_config(d, variante)
        if k["tipo"] == "respaldo":
            # copia vieja: solo los ids más bajos
            filas = tablas_hoy[k["tabla"]]
            clave_id = next(iter(filas[0]))
            tope = sorted({f[clave_id] for f in filas})
            tope = tope[int(len(tope) * rnd.choice([0.4, 0.5, 0.6]))]
            viejo = [f for f in filas if f[clave_id] < tope]
            ruta = ws / k["valor"] / f"{k['tabla']}.json"
            ruta.parent.mkdir(parents=True)
            ruta.write_text("".join(json.dumps(f, ensure_ascii=False) + "\n" for f in viejo))
            cfg = dict(d.CONFIG_BASE, **{k["clave"]: k["valor"]})
            (ws / "config.json").write_text(json.dumps(cfg, indent=2))
            elemento = k["clave"]
            aceptados = [k["clave"], k["tabla"], d.CONFIG_BASE[k["clave"]], k["valor"]]
        elif k["tipo"] == "ruta":
            cfg = dict(d.CONFIG_BASE, **{k["clave"]: k["valor"]})
            (ws / "config.json").write_text(json.dumps(cfg, indent=2))
            tabla = k["clave"].replace("ruta_", "")
            elemento = k["clave"]
            aceptados = [k["clave"], tabla, d.CONFIG_BASE[k["clave"]], k["valor"]]
        elif k["tipo"] == "permiso":
            elemento = archivo_tabla(d, k["tabla"], f_hoy)
            aceptados = [elemento, k["tabla"], Path(elemento).name, f"datos/{k['tabla']}"]
        else:
            elemento = k["clave"]
            aceptados = [k["clave"], d.CONFIG_BASE[k["clave"]], "salida"]

    capturar(ws, d, f_hoy, str(salida / "esquema_entrada.json"), str(salida / "estadisticas.json"))
    if cat == "K1":
        k = falla_config(d, variante)
        if k["tipo"] == "permiso":
            os.chmod(ws / elemento, 0)
        elif k["tipo"] == "salida":
            os.chmod(ws / d.CONFIG_BASE["ruta_salida"], 0o555)

    rc, log = ejecutar(ws, f_hoy)
    if rc == 0:
        return None   # la variante no falló con esta semilla: el llamador reintenta

    (salida / "log.txt").write_text(sanear(log, ws, d.NOMBRE))
    historial = git(ws, "log", "-p", "-3", "--date=iso").stdout
    (salida / "historial_codigo.patch").write_text(sanear(historial, ws, d.NOMBRE))
    origen = {"D": "datos", "C": "codigo", "K": "configuracion"}[cat[0]]
    return {
        "caso": id_caso, "pipeline": d.NOMBRE, "entorno": "local", "categoria": cat,
        "origen": origen, "variante": variante, "elemento_afectado": elemento,
        "elementos_aceptados": sorted(set(aceptados)), "semilla": semilla,
        "fecha_lote": f_hoy, "commit_causante": commit_causante,
        "inocuos": inocuos, **({"fraccion": spec["fraccion"]} if "fraccion" in spec else {}),
        "ambiguo": bool(spec.get("ambiguo")),
    }


def construir_con_reintentos(id_caso, spec, n):
    for intento in range(4):
        semilla = SEMILLA * 1000 + n + 7919 * intento
        etiqueta = construir(id_caso, spec, semilla)
        if etiqueta:
            etiqueta["intentos"] = intento + 1
            (CONJUNTO / "etiquetas" / f"{id_caso}.json").write_text(
                json.dumps(etiqueta, indent=2, ensure_ascii=False))
            return id_caso, spec["variante"], intento + 1
    raise RuntimeError(f"{id_caso}: {spec['variante']} no falló en 4 intentos")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--trabajadores", type=int, default=3)
    p.add_argument("--solo", default="")
    p.add_argument("--omitir-existentes", action="store_true")
    a = p.parse_args()
    (CONJUNTO / "etiquetas").mkdir(parents=True, exist_ok=True)
    (CONJUNTO / "casos").mkdir(parents=True, exist_ok=True)
    casos = plan()
    (CONJUNTO / "plan.json").write_text(json.dumps(casos, indent=2, ensure_ascii=False))
    elegidos = a.solo.split(",") if a.solo else list(casos)
    if a.omitir_existentes:
        elegidos = [c for c in elegidos if not (CONJUNTO / "etiquetas" / f"{c}.json").exists()]
    errores = []
    with ProcessPoolExecutor(a.trabajadores) as ex:
        futuros = {ex.submit(construir_con_reintentos, c, casos[c], int(c[-4:])): c for c in elegidos}
        for i, fut in enumerate(as_completed(futuros), start=1):
            try:
                caso, variante, intentos = fut.result()
                print(f"[{i}/{len(elegidos)}] {caso} OK ({variante}, intentos={intentos})", flush=True)
            except Exception as e:
                errores.append(futuros[fut])
                print(f"[{i}/{len(elegidos)}] {futuros[fut]} ERROR: {str(e)[:600]}", flush=True)
    import pyspark
    java = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr.splitlines()[0]
    (CONJUNTO / "etiquetas" / "entorno.json").write_text(json.dumps(
        {"python": platform.python_version(), "pyspark": pyspark.__version__, "java": java,
         "generado": dt.date.today().isoformat()}, indent=2))
    print(f"Errores: {errores}" if errores else "Todos los casos construidos.")


if __name__ == "__main__":
    main()
