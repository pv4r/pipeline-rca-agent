"""Ejecuta y evalúa los diagnósticos.

Uso: python ejecutar.py --conjunto completo --modelo simulado|minimax [--tope 2]
"""
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime as dt
import json
import os
from pathlib import Path
import random
import re
import statistics
import threading
import time

import agente

EXP = Path(__file__).resolve().parent
RUNS = EXP / "runs"
TOPE_GLOBAL = 18.0
DIAGNOSTICOS_EXPERIMENTO = 1440


class Presupuesto:
    def __init__(self, tope_corrida, ruta_global, real):
        self.tope, self.real, self.ruta = tope_corrida, real, ruta_global
        self.gastado = 0.0
        self.previo = json.loads(ruta_global.read_text())["usd"] if real and ruta_global.exists() else 0.0
        self.lock = threading.Lock()

    def puede_gastar(self):
        with self.lock:
            return self.gastado < self.tope and (not self.real or self.previo + self.gastado < TOPE_GLOBAL)

    def registrar(self, usd):
        with self.lock:
            self.gastado += usd
            if self.real:
                self.ruta.write_text(json.dumps({"usd": round(self.previo + self.gastado, 6)}))


class Limitador:
    """Espacia las llamadas al modelo para no pasar de `rpm` por minuto."""
    def __init__(self, llm, rpm):
        self.llm, self.intervalo = llm, 60.0 / rpm
        self.nombre = llm.nombre
        self.lock, self.proxima = threading.Lock(), 0.0

    def completar(self, mensajes, herramientas):
        with self.lock:
            ahora = time.monotonic()
            espera = max(0.0, self.proxima - ahora)
            self.proxima = max(ahora, self.proxima) + self.intervalo
        time.sleep(espera)
        return self.llm.completar(mensajes, herramientas)



def _norm(s):
    s = s.strip().lower().replace(" ", "").replace("file:", "")
    s = re.sub(r"^/opt/etl/[a-z]+/", "", s).strip("/")
    return s


def elemento_coincide(predicho, aceptados):
    """Igualdad normalizada; una ruta vale si está dentro de la aceptada."""
    p = _norm(predicho or "")
    if not p:
        return False
    for a in map(_norm, aceptados):
        if p == a or ("/" in a and p.startswith(a + "/")):
            return True
    return False


def elementos_aceptados(et):
    if "elementos_aceptados" in et:          # conjunto completo: alias fijados al construir
        return set(et["elementos_aceptados"])
    e = et["elemento_afectado"]
    if et["categoria"].startswith("D"):
        tabla, col = e.split(".")
        return {col, e}
    if et["categoria"].startswith("C"):
        return {e}
    if et["variante"] == "K1_ruta":
        clave = e.split(".")[1]                      # ruta_clientes
        tabla = clave.replace("ruta_", "")           # clientes
        return {e, clave, tabla, f"datos/{tabla}", "datos/cliente"}
    return {e, Path(e).name, Path(e).stem, str(Path(e).parent)}


def evaluar(reg, et):
    d = reg["diagnostico"]
    if not d:
        return {"acierto_causa": 0, "acierto_categoria": 0, "acierto_top3": 0,
                "acierto_origen": 0 if et["origen"] != "configuracion" else None}
    principal = d["categorias"][0]
    cat_ok = int(principal == et["categoria"])
    elem_ok = elemento_coincide(d["elemento"], elementos_aceptados(et))
    origen_ok = None
    if et["origen"] != "configuracion":
        origen_ok = int(agente.CATEGORIAS[principal] == et["origen"])
    return {"acierto_causa": int(cat_ok and elem_ok), "acierto_categoria": cat_ok,
            "acierto_top3": int(et["categoria"] in d["categorias"]), "acierto_origen": origen_ok}


def resumir(registros, segundos, concurrencia):
    lineas = []
    por_nivel = defaultdict(list)
    for r in registros:
        por_nivel[r["nivel"]].append(r)

    def media(xs):
        xs = [x for x in xs if x is not None]
        return statistics.mean(xs) if xs else float("nan")

    lineas.append(f"{'Nivel':6}{'n':>4}{'causa':>8}{'categ.':>8}{'origen':>8}{'top3':>7}"
                  f"{'pasos':>7}{'tok.ent':>9}{'tok.sal':>8}{'USD/diag':>10}{'seg':>6}")
    for nivel in sorted(por_nivel):
        rs = por_nivel[nivel]
        lineas.append(
            f"{nivel:6}{len(rs):>4}"
            f"{media([r['acierto_causa'] for r in rs]):>8.2f}"
            f"{media([r['acierto_categoria'] for r in rs]):>8.2f}"
            f"{media([r['acierto_origen'] for r in rs]):>8.2f}"
            f"{media([r['acierto_top3'] for r in rs]):>7.2f}"
            f"{media([r['pasos'] for r in rs]):>7.1f}"
            f"{media([r['tokens_entrada'] for r in rs]):>9.0f}"
            f"{media([r['tokens_salida'] for r in rs]):>8.0f}"
            f"{media([r['costo_usd'] for r in rs]):>10.5f}"
            f"{media([r['latencia_s'] for r in rs]):>6.1f}")
    total = sum(r["costo_usd"] for r in registros)
    n = len(registros)
    estados = defaultdict(int)
    for r in registros:
        estados[r["estado"]] += 1
    llamadas = sum(r["llamadas_llm"] for r in registros)
    lineas += [
        "",
        f"Diagnósticos: {n}  estados: {dict(estados)}",
        f"Costo total: ${total:.4f}  |  por diagnóstico: ${total / n:.5f}" if n else "",
        f"Llamadas al modelo: {llamadas}  |  duración: {segundos / 60:.1f} min con concurrencia {concurrencia}",
    ]
    if n:
        lineas += [
            f"Proyección a {DIAGNOSTICOS_EXPERIMENTO} diagnósticos: "
            f"${total / n * DIAGNOSTICOS_EXPERIMENTO:.2f}, "
            f"{llamadas / n * DIAGNOSTICOS_EXPERIMENTO:.0f} llamadas "
            f"(≥{llamadas / n * DIAGNOSTICOS_EXPERIMENTO / 180:.0f} min a 180 por minuto)",
        ]
    return "\n".join(lineas)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--modelo", choices=["simulado", "minimax"], default="simulado")
    p.add_argument("--niveles", default="1,2,3,4")
    p.add_argument("--reps", type=int, default=3)
    p.add_argument("--casos", default="", help="lista separada por comas; por defecto todos")
    p.add_argument("--tope", type=float, default=2.0)
    p.add_argument("--concurrencia", type=int, default=8)
    p.add_argument("--rpm", type=int, default=180)
    p.add_argument("--esfuerzo", default="low")
    p.add_argument("--semilla", type=int, default=2026)
    p.add_argument("--conjunto", choices=["piloto", "completo"], default="piloto")
    a = p.parse_args()

    base = EXP if a.conjunto == "piloto" else EXP / "conjunto"
    dir_casos = base / "casos"
    etiquetas = {f.stem: json.loads(f.read_text()) for f in sorted((base / "etiquetas").glob("caso_*.json"))}
    casos = a.casos.split(",") if a.casos else sorted(etiquetas)
    niveles = [int(x) for x in a.niveles.split(",")]
    tareas = [(c, n, r) for c in casos for n in niveles for r in range(1, a.reps + 1)]
    random.Random(a.semilla).shuffle(tareas)   # orden aleatorio con semilla fija

    real = a.modelo == "minimax"
    if real:
        from dotenv import load_dotenv
        load_dotenv(EXP / ".env")
        llm = agente.MiniMaxLLM(os.environ["MINIMAX_API_KEY"], esfuerzo=a.esfuerzo)
    else:
        llm = agente.LLMSimulado()
    llm = Limitador(llm, a.rpm)
    RUNS.mkdir(exist_ok=True)
    presupuesto = Presupuesto(a.tope, RUNS / "gasto_total.json", real)

    marca = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    salida = RUNS / f"{marca}_{a.modelo}_{a.conjunto}"
    salida.mkdir()
    (salida / "config.json").write_text(json.dumps(
        {**vars(a), "modelo_id": llm.nombre, "precio": agente.PRECIO,
         "limite_pasos": agente.LIMITE_PASOS, "tareas": len(tareas)}, indent=2))
    print(f"{len(tareas)} diagnósticos con {llm.nombre}; tope ${a.tope} "
          f"(gastado antes: ${presupuesto.previo:.4f} de ${TOPE_GLOBAL})")

    registros, lock, t0 = [], threading.Lock(), time.time()

    def uno(tarea):
        caso, nivel, rep = tarea
        reg = agente.diagnosticar(llm, caso, nivel, presupuesto, dir_casos)
        reg["repeticion"] = rep
        reg.update(evaluar(reg, etiquetas[caso]))
        return reg

    with ThreadPoolExecutor(a.concurrencia) as ex, open(salida / "resultados.jsonl", "w") as f:
        futuros = [ex.submit(uno, t) for t in tareas]
        for i, fut in enumerate(as_completed(futuros), start=1):
            try:
                reg = fut.result()
            except Exception as e:   # error del servicio tras reintentos: se registra, no cuenta al agente
                reg = {"estado": "error_servicio", "detalle": repr(e)}
                print("  error de servicio:", repr(e)[:200])
            with lock:
                f.write(json.dumps(reg, ensure_ascii=False) + "\n")
                f.flush()
                if "nivel" in reg:
                    registros.append(reg)
            if i % 10 == 0 or i == len(tareas):
                print(f"  {i}/{len(tareas)}  gastado ${presupuesto.gastado:.4f}")

    validos = [r for r in registros if r["estado"] != "presupuesto_agotado"]
    resumen = resumir(validos, time.time() - t0, a.concurrencia)
    (salida / "resumen.txt").write_text(resumen + "\n")
    print("\n" + resumen + f"\n\nResultados en {salida.relative_to(EXP)}/")


if __name__ == "__main__":
    main()
