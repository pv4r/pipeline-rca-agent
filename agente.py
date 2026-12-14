"""Agente ReAct de diagnóstico. Modelo real (MiniMax) o simulado."""
import json
from pathlib import Path
import re
import time

EXP = Path(__file__).resolve().parent
CASOS = EXP / "casos"

MODELO = "MiniMax-M3.1-Flash"
BASE_URL = "https://api.minimax.io/v1"
# USD por millón de tokens, consola de MiniMax (consultado el 10/12/2026).
PRECIO = {"entrada": 0.15, "salida": 0.60, "cache": 0.015}
LIMITE_PASOS = 15
MAX_LINEAS_LOG = 200

CATEGORIAS = {
    "D1": "datos", "D2": "datos", "D3": "datos",
    "C1": "codigo", "C2": "codigo",
    "K1": "configuracion",
}

INSTRUCCIONES = """Eres un ingeniero de datos que investiga por qué falló la ejecución de un pipeline PySpark.
Tu objetivo es identificar la causa raíz. Usa las herramientas disponibles para reunir evidencia;
no supongas lo que no hayas visto.

Clasifica la causa raíz en una de estas categorías:
- D1 (datos): cambio de tipo aguas arriba; la fuente entrega una columna con un tipo distinto al habitual.
- D2 (datos): columna ausente o renombrada en la fuente.
- D3 (datos): nulos inesperados en un campo obligatorio de la fuente.
- C1 (código): error de lógica en una transformación (condición, operador o columna equivocada).
- C2 (código): supuesto inválido sobre cardinalidad (unión por una clave que no es única).
- K1 (configuración): permisos insuficientes o ruta inexistente.

El elemento afectado depende de la categoría:
- en D1, D2 y D3, el nombre de la columna;
- en C1 y C2, el nombre de la etapa (función) del pipeline donde está el error;
- en K1, el recurso: la ruta o el archivo al que no se pudo acceder.

Cuando tengas el diagnóstico, responde SOLO con un objeto JSON, sin texto adicional:
{"categorias": ["<más probable>", "<segunda>", "<tercera>"], "elemento": "<elemento afectado según la categoría principal>", "justificacion": "<una o dos frases>"}
"categorias" lleva entre una y tres categorías, de la más a la menos probable."""

HERRAMIENTAS = {
    "leer_log": {
        "nivel_minimo": 1,
        "descripcion": "Devuelve líneas numeradas del log de la ejecución fallida. Sin argumentos devuelve "
                       f"las últimas líneas (máximo {MAX_LINEAS_LOG} por llamada). Con 'patron' devuelve solo "
                       "las líneas que contienen ese texto. Indica el total de líneas del log.",
        "parametros": {
            "type": "object",
            "properties": {
                "desde": {"type": "integer", "description": "Primera línea (desde 1)."},
                "hasta": {"type": "integer", "description": "Última línea, inclusive."},
                "patron": {"type": "string", "description": "Texto a buscar (sin distinguir mayúsculas)."},
            },
        },
    },
    "leer_esquema": {
        "nivel_minimo": 2,
        "descripcion": "Devuelve el esquema del lote de entrada de esta ejecución y el esquema esperado "
                       "(el de la última ejecución correcta), para cada tabla de entrada.",
        "parametros": {"type": "object", "properties": {}},
    },
    "consultar_estadisticas": {
        "nivel_minimo": 3,
        "descripcion": "Devuelve el perfil estadístico (filas, nulos, valores distintos, mínimo y máximo por "
                       "columna) del lote de entrada de esta ejecución y del último lote procesado con éxito.",
        "parametros": {"type": "object", "properties": {}},
    },
    "ver_historial_codigo": {
        "nivel_minimo": 4,
        "descripcion": "Devuelve los cambios recientes en el código del pipeline (git log -p), con sus "
                       "mensajes de commit.",
        "parametros": {"type": "object", "properties": {}},
    },
}


def herramientas_del_nivel(nivel):
    return [
        {"type": "function", "function": {
            "name": nombre, "description": h["descripcion"], "parameters": h["parametros"]}}
        for nombre, h in HERRAMIENTAS.items() if nivel >= h["nivel_minimo"]
    ]



def _leer_log(dir_caso, desde=None, hasta=None, patron=None):
    lineas = (dir_caso / "log.txt").read_text().splitlines()
    total = len(lineas)
    numeradas = list(enumerate(lineas, start=1))
    if patron:
        numeradas = [(i, l) for i, l in numeradas if patron.lower() in l.lower()]
    if desde or hasta:
        d, h = desde or 1, hasta or total
        numeradas = [(i, l) for i, l in numeradas if d <= i <= h]
    elif not patron:
        numeradas = numeradas[-MAX_LINEAS_LOG:]
    recorte = len(numeradas) > MAX_LINEAS_LOG
    numeradas = numeradas[:MAX_LINEAS_LOG]
    cuerpo = "\n".join(f"{i}: {l}" for i, l in numeradas) or "(sin coincidencias)"
    nota = f" (se muestran {MAX_LINEAS_LOG}; pide un rango para ver más)" if recorte else ""
    return f"[log.txt: {total} líneas en total{nota}]\n{cuerpo}"


def _compacto(ruta):
    return json.dumps(json.loads(ruta.read_text()), ensure_ascii=False, separators=(",", ":"))


def ejecutar_herramienta(dir_caso, nombre, argumentos, nivel):
    if nombre not in HERRAMIENTAS or nivel < HERRAMIENTAS[nombre]["nivel_minimo"]:
        return f"Error: la herramienta '{nombre}' no está disponible."
    if nombre == "leer_log":
        args = {k: argumentos.get(k) for k in ("desde", "hasta", "patron")}
        return _leer_log(dir_caso, **args)
    if nombre == "leer_esquema":
        return ("esquema_entrada: " + _compacto(dir_caso / "esquema_entrada.json") +
                "\nesquema_esperado: " + _compacto(dir_caso / "esquema_esperado.json"))
    if nombre == "consultar_estadisticas":
        return ("estadisticas_lote_actual: " + _compacto(dir_caso / "estadisticas.json") +
                "\nestadisticas_ultimo_lote_correcto: " + _compacto(dir_caso / "estadisticas_ayer.json"))
    if nombre == "ver_historial_codigo":
        return (dir_caso / "historial_codigo.patch").read_text()



def parsear_diagnostico(texto):
    """Devuelve el dict del diagnóstico o None si no cumple el formato."""
    if not texto:
        return None
    m = re.search(r"\{.*\}", texto, re.DOTALL)
    if not m:
        return None
    try:
        d = json.loads(m.group(0))
    except json.JSONDecodeError:
        return None
    cats = d.get("categorias")
    if (not isinstance(cats, list) or not 1 <= len(cats) <= 3
            or any(c not in CATEGORIAS for c in cats)
            or not isinstance(d.get("elemento"), str)):
        return None
    return {"categorias": cats, "elemento": d["elemento"],
            "justificacion": str(d.get("justificacion", ""))}


def costo(uso):
    cache = uso["cache"]
    return ((uso["entrada"] - cache) * PRECIO["entrada"] + cache * PRECIO["cache"]
            + uso["salida"] * PRECIO["salida"]) / 1e6


def diagnosticar(llm, id_caso, nivel, presupuesto=None, dir_casos=None):
    """Ciclo ReAct; se detiene si el presupuesto se agota."""
    dir_caso = (dir_casos or CASOS) / id_caso
    herramientas = herramientas_del_nivel(nivel)
    mensajes = [
        {"role": "system", "content": INSTRUCCIONES},
        {"role": "user", "content": f"Falló la ejecución del pipeline correspondiente al caso {id_caso}. "
                                    "Investiga y entrega el diagnóstico."},
    ]
    uso = {"entrada": 0, "salida": 0, "cache": 0, "llamadas": 0}
    trayectoria, pasos, corregido = [], 0, False
    estado, diagnostico = None, None
    t0 = time.time()

    while estado is None:
        if presupuesto and not presupuesto.puede_gastar():
            estado = "presupuesto_agotado"
            break
        respuesta, u = llm.completar(mensajes, herramientas)
        uso["entrada"] += u["entrada"]
        uso["salida"] += u["salida"]
        uso["cache"] += u["cache"]
        uso["llamadas"] += 1
        if presupuesto:
            presupuesto.registrar(costo(u))
        mensajes.append(respuesta)
        llamadas = respuesta.get("tool_calls") or []
        if llamadas:
            for tc in llamadas:
                pasos += 1
                nombre = tc["function"]["name"]
                try:
                    args = json.loads(tc["function"].get("arguments") or "{}")
                except json.JSONDecodeError:
                    args = {}
                resultado = ejecutar_herramienta(dir_caso, nombre, args, nivel)
                trayectoria.append({"paso": pasos, "herramienta": nombre, "argumentos": args,
                                    "resultado_chars": len(resultado)})
                mensajes.append({"role": "tool", "tool_call_id": tc["id"], "content": resultado})
            if pasos >= LIMITE_PASOS:
                estado = "limite_pasos"
            continue
        diagnostico = parsear_diagnostico(respuesta.get("content"))
        if diagnostico:
            estado = "ok"
        elif not corregido:
            corregido = True
            mensajes.append({"role": "user", "content": "Tu respuesta no cumple el formato. Responde SOLO con "
                             'el objeto JSON {"categorias": [...], "elemento": "...", "justificacion": "..."}.'})
        else:
            estado = "formato_invalido"

    return {
        "caso": id_caso, "nivel": f"N{nivel}", "estado": estado, "diagnostico": diagnostico,
        "pasos": pasos, "tokens_entrada": uso["entrada"], "tokens_salida": uso["salida"],
        "tokens_cache": uso["cache"], "llamadas_llm": uso["llamadas"],
        "costo_usd": round(costo(uso), 6), "latencia_s": round(time.time() - t0, 2),
        "trayectoria": trayectoria, "modelo": llm.nombre,
    }



class MiniMaxLLM:
    def __init__(self, api_key, esfuerzo="low", max_tokens=8192):
        from openai import OpenAI
        self.cliente = OpenAI(api_key=api_key, base_url=BASE_URL, max_retries=0, timeout=180)
        self.esfuerzo, self.max_tokens = esfuerzo, max_tokens
        self.nombre = f"{MODELO} (reasoning_effort={esfuerzo})"

    def completar(self, mensajes, herramientas):
        import openai
        espera = 2
        for intento in range(6):
            try:
                r = self.cliente.chat.completions.create(
                    model=MODELO, messages=mensajes, tools=herramientas,
                    reasoning_effort=self.esfuerzo, max_completion_tokens=self.max_tokens)
                break
            except (openai.RateLimitError, openai.APIConnectionError,
                    openai.APITimeoutError, openai.InternalServerError):
                if intento == 5:
                    raise
                time.sleep(espera)
                espera *= 2
        msg = r.choices[0].message.model_dump(exclude_none=True)
        u = r.usage
        detalles = getattr(u, "prompt_tokens_details", None)
        cache = (getattr(detalles, "cached_tokens", 0) or 0) if detalles else 0
        return msg, {"entrada": u.prompt_tokens, "salida": u.completion_tokens, "cache": cache}


class LLMSimulado:
    """Llama una vez a cada herramienta y entrega un diagnóstico fijo."""
    nombre = "simulado"

    def completar(self, mensajes, herramientas):
        usadas = {m.get("tool_call_id") for m in mensajes if m.get("role") == "tool"}
        pendientes = [h["function"]["name"] for h in herramientas
                      if f"sim-{h['function']['name']}" not in usadas]
        entrada = sum(len(str(m.get("content", ""))) for m in mensajes) // 4
        if pendientes:
            n = pendientes[0]
            args = json.dumps({"patron": "error"}) if n == "leer_log" else "{}"
            msg = {"role": "assistant", "content": "",
                   "tool_calls": [{"id": f"sim-{n}", "type": "function",
                                   "function": {"name": n, "arguments": args}}]}
        else:
            msg = {"role": "assistant", "content": json.dumps(
                {"categorias": ["D1", "C1", "K1"], "elemento": "descuento",
                 "justificacion": "Respuesta simulada."})}
        return msg, {"entrada": entrada, "salida": 60, "cache": 0}
