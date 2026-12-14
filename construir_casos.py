"""Casos del piloto (solo ventas).

Uso: python construir_casos.py piloto.json
"""
import datetime as dt
import json
import os
from pathlib import Path
import platform
import random
import shutil
import socket
import subprocess
import sys

import generador
import inyector

EXP = Path(__file__).resolve().parent
PYTHON = str(EXP / ".venv" / "bin" / "python")
PLANTILLA = EXP / "plantillas" / "ventas" / "ventas.py"
TRABAJO = EXP / "trabajo"
CASOS = EXP / "casos"
ETIQUETAS = EXP / "etiquetas"
RUTA_NEUTRA = "/opt/etl/ventas"

CONFIG_BASE = {
    "ruta_pedidos": "datos/pedidos",
    "ruta_clientes": "datos/clientes",
    "ruta_productos": "datos/productos",
    "ruta_salida": "salida/ventas_diarias",
}


def sh(args, cwd, env=None, check=True):
    r = subprocess.run(args, cwd=cwd, env=env, capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"Falló {args}:\n{r.stdout}\n{r.stderr}")
    return r


def git(ws, *args, fecha=None):
    env = dict(os.environ,
               GIT_AUTHOR_NAME="Equipo de datos", GIT_AUTHOR_EMAIL="datos@ejemplo.org",
               GIT_COMMITTER_NAME="Equipo de datos", GIT_COMMITTER_EMAIL="datos@ejemplo.org")
    if fecha:
        env["GIT_AUTHOR_DATE"] = env["GIT_COMMITTER_DATE"] = fecha
    return sh(["git", *args], cwd=ws, env=env)


def ejecutar_pipeline(ws, fecha, codigo="ventas.py"):
    r = subprocess.run([PYTHON, codigo, "--config", "config.json", "--fecha", fecha],
                       cwd=ws, capture_output=True, text=True)
    return r.returncode, r.stdout + r.stderr


def sanear(texto, ws):
    """Quita rutas y nombres de la máquina de generación."""
    reemplazos = [
        (str(ws), RUTA_NEUTRA),
        (str(EXP / ".venv"), "/opt/venv"),
        (str(Path.home()), "/home/etl"),
        (socket.gethostname(), "worker-01"),
        (os.environ.get("USER", "\0"), "etl"),
    ]
    for viejo, nuevo in reemplazos:
        texto = texto.replace(viejo, nuevo)
    return texto


def capturar(ws, fecha, esquema, estadisticas):
    sh([PYTHON, str(EXP / "captura.py"), "datos", fecha, esquema, estadisticas], cwd=ws)


def construir(id_caso, spec, semilla):
    rnd = random.Random(f"caso-{semilla}")
    variante = spec["variante"]
    categoria = variante.split("_")[0]
    ws = TRABAJO / id_caso
    if ws.exists():
        sh(["chmod", "-R", "u+rwX", str(ws)], cwd=EXP)
        shutil.rmtree(ws)
    ws.mkdir(parents=True)
    salida = CASOS / id_caso
    salida.mkdir(parents=True, exist_ok=True)

    hoy = dt.date(2026, 11, 1) + dt.timedelta(days=rnd.randint(1, 28))
    ayer = hoy - dt.timedelta(days=1)
    f_hoy, f_ayer = hoy.isoformat(), ayer.isoformat()

    codigo = PLANTILLA.read_text()
    (ws / "ventas.py").write_text(codigo)
    (ws / "config.json").write_text(json.dumps(CONFIG_BASE, indent=2))
    (ws / ".gitignore").write_text("config.json\ndatos/\nsalida/\ncontrol/\n")
    git(ws, "init", "-q", "-b", "main")
    git(ws, "add", ".")
    git(ws, "commit", "-q", "-m", "Versión inicial del job de ventas",
        fecha=f"{ayer - dt.timedelta(days=40)}T10:00:00-05:00")

    # ayer: lote limpio
    generador.generar(ws / "datos", semilla, f_ayer, dia_indice=1)
    rc, _ = ejecutar_pipeline(ws, f_ayer)
    if rc != 0:
        raise RuntimeError(f"{id_caso}: la ejecución de ayer debía terminar bien")
    capturar(ws, f_ayer, str(salida / "esquema_esperado.json"),
             str(salida / "estadisticas_ayer.json"))

    inocuos = rnd.sample(sorted(inyector.INOCUOS), 3)
    pasos = [("inocuo", n) for n in inocuos]
    if categoria == "C1":
        pasos[rnd.randrange(3)] = ("falla", variante)
    mensajes = rnd.sample(inyector.MENSAJES_COMMIT, 3)
    codigo_control = codigo
    commit_causante = None
    for i, ((tipo, nombre), mensaje) in enumerate(zip(pasos, mensajes)):
        if tipo == "inocuo":
            cambios = inyector.INOCUOS[nombre]
            codigo_control = inyector.aplicar(codigo_control, cambios)
        else:
            cambios = inyector.FALLAS_CODIGO[nombre]["cambios"]
        codigo = inyector.aplicar(codigo, cambios)
        (ws / "ventas.py").write_text(codigo)
        git(ws, "commit", "-q", "-am", mensaje,
            fecha=f"{ayer}T{18 + i}:{rnd.randint(0, 59):02d}:00-05:00")
        if tipo == "falla":
            commit_causante = git(ws, "rev-parse", "HEAD").stdout.strip()

    # control: hoy sin la falla
    generador.generar(ws / "datos", semilla, f_hoy, dia_indice=2)
    (ws / "control").mkdir()
    (ws / "control" / "ventas.py").write_text(codigo_control)
    rc, _ = ejecutar_pipeline(ws, f_hoy, codigo="control/ventas.py")
    if rc != 0:
        raise RuntimeError(f"{id_caso}: el control sin falla debía terminar bien")

    elemento = None
    if categoria == "D1":
        tabla, columna = generador.generar(ws / "datos", semilla, f_hoy, dia_indice=2,
                                           falla=variante, fraccion=spec["fraccion"])
        elemento = f"{tabla}.{columna}"
    elif categoria == "C1":
        elemento = inyector.FALLAS_CODIGO[variante]["etapa"]
    elif categoria == "K1":
        k = inyector.FALLAS_CONFIG[variante]
        if k["tipo"] == "ruta":
            cfg = dict(CONFIG_BASE, **{k["clave"]: k["valor"]})
            (ws / "config.json").write_text(json.dumps(cfg, indent=2))
            elemento = f"config.{k['clave']}"
        else:
            elemento = k["archivo"]

    # capturar antes de quitar permisos
    capturar(ws, f_hoy, str(salida / "esquema_entrada.json"),
             str(salida / "estadisticas.json"))
    if categoria == "K1" and inyector.FALLAS_CONFIG[variante]["tipo"] == "permiso":
        os.chmod(ws / inyector.FALLAS_CONFIG[variante]["archivo"], 0)

    rc, log = ejecutar_pipeline(ws, f_hoy)
    if rc == 0:
        raise RuntimeError(f"{id_caso}: la ejecución con la falla debía terminar en error")

    (salida / "log.txt").write_text(sanear(log, ws))
    historial = git(ws, "log", "-p", "-3", "--date=iso").stdout
    (salida / "historial_codigo.patch").write_text(sanear(historial, ws))

    origen = {"D": "datos", "C": "codigo", "K": "configuracion"}[categoria[0]]
    etiqueta = {
        "caso": id_caso, "pipeline": "ventas", "entorno": "local",
        "categoria": categoria, "origen": origen, "variante": variante,
        "elemento_afectado": elemento, "semilla": semilla,
        "fecha_lote": f_hoy, "commit_causante": commit_causante,
        **({"fraccion": spec["fraccion"]} if "fraccion" in spec else {}),
    }
    (ETIQUETAS / f"{id_caso}.json").write_text(json.dumps(etiqueta, indent=2, ensure_ascii=False))
    print(f"{id_caso}: OK ({variante})")


def versiones():
    import pyspark
    java = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr.splitlines()[0]
    return {"python": platform.python_version(), "pyspark": pyspark.__version__, "java": java,
            "generado": dt.date.today().isoformat()}


def main(ruta_spec):
    spec = json.loads(Path(ruta_spec).read_text())
    semilla_global = spec["semilla"]
    casos = list(spec["casos"])
    # orden barajado para que el número no delate la categoría
    random.Random(semilla_global).shuffle(casos)
    CASOS.mkdir(exist_ok=True)
    ETIQUETAS.mkdir(exist_ok=True)
    for i, c in enumerate(casos, start=1):
        construir(f"caso_{i:04d}", c, semilla=semilla_global * 1000 + i)
    (ETIQUETAS / "entorno.json").write_text(json.dumps(versiones(), indent=2))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "piloto.json")
