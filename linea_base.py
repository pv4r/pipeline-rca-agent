"""Línea base por reglas sobre el log, sin modelo.

Uso: python linea_base.py [--conjunto completo|piloto]
"""
import argparse
import collections
import json
from pathlib import Path
import re

from agente import CATEGORIAS
from ejecutar import elemento_coincide

RAIZ = Path(__file__).parent

# (patrón, categoría) en orden de prioridad; gana el primero que aparece.
REGLAS = [
    (r"Permission denied|AccessDenied|Mkdirs failed|PATH_NOT_FOUND|Path does not exist|"
     r"FileNotFoundException|No such file", "K1"),
    (r"UNRESOLVED_COLUMN|cannot be resolved|No such struct field|FIELD_NOT_FOUND", "D2"),
    (r"CAST_INVALID_INPUT|NumberFormatException|DATATYPE_MISMATCH|cannot be cast|"
     r"Malformed", "D1"),
]
# si falló una verificación de salida, manda la primera
VERIFICACION = {"completitud": "D3", "unicidad": "C2", "rango": "C1", "conteo": "C1"}


def clasificar(log):
    """Devuelve (categoría, elemento, regla) a partir del texto del log."""
    for patron, cat in REGLAS:
        m = re.search(patron, log)
        if not m:
            continue
        elemento = None
        if cat == "D2":
            col = re.search(r"name `([^`]+)` cannot be resolved", log)
            elemento = col.group(1) if col else None
        elif cat == "K1":
            for p in (r"Path does not exist: (?:file:)?(\S+?)\.?\s",
                      r"Mkdirs failed to create (?:file:)?(\S+)",
                      r"FileNotFoundException: (?:File )?(\S+)"):
                ruta = re.search(p, log)
                if ruta:
                    elemento = ruta.group(1)
                    break
        return cat, elemento, m.group(0)
    m = re.search(r"fallaron \d+ de \d+ verificaciones: (\w+)(?:\(([^)]*)\))?", log)
    if m:
        return VERIFICACION.get(m.group(1), "C1"), m.group(2), m.group(1)
    return "C1", None, "sin_patron"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--conjunto", default="completo", choices=["completo", "piloto"])
    a = ap.parse_args()
    base = RAIZ / ("conjunto" if a.conjunto == "completo" else ".")
    filas = []
    for f in sorted((base / "etiquetas").glob("caso_*.json")):
        e = json.loads(f.read_text())
        log = (base / "casos" / e["caso"] / "log.txt").read_text(errors="replace")
        cat, elem, regla = clasificar(log)
        aceptados = e.get("elementos_aceptados", [e["elemento_afectado"]])
        ok_cat = cat == e["categoria"]
        filas.append({
            "caso": e["caso"], "pipeline": e["pipeline"], "variante": e["variante"],
            "real": e["categoria"], "predicha": cat, "elemento": elem, "regla": regla,
            "acierto_categoria": ok_cat,
            # K1 no cuenta para el origen
            "acierto_origen": (None if e["origen"] == "configuracion"
                               else CATEGORIAS[cat] == e["origen"]),
            "acierto_estricto": ok_cat and elemento_coincide(elem, aceptados),
        })

    out = RAIZ / "resultados_linea_base"
    out.mkdir(exist_ok=True)
    with open(out / f"{a.conjunto}.jsonl", "w") as fh:
        for r in filas:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")

    n = len(filas)
    lineas = [f"Línea base por reglas, conjunto {a.conjunto}: {n} casos", ""]
    for k in ("acierto_categoria", "acierto_origen", "acierto_estricto"):
        xs = [r[k] for r in filas if r[k] is not None]
        lineas.append(f"{k:20s} {sum(xs) / len(xs):.3f}  (n={len(xs)})")
    lineas += ["", "categoría  n  recall  precisión  estricto  ¿atajo>50%?"]
    cats = sorted({r["real"] for r in filas})
    for c in cats:
        reales = [r for r in filas if r["real"] == c]
        pred = [r for r in filas if r["predicha"] == c]
        rec = sum(r["acierto_categoria"] for r in reales) / len(reales)
        prec = (sum(r["acierto_categoria"] for r in pred) / len(pred)) if pred else 0.0
        est = sum(r["acierto_estricto"] for r in reales) / len(reales)
        lineas.append(f"{c:9s} {len(reales):3d}  {rec:.2f}    {prec:.2f}       {est:.2f}      "
                      f"{'SÍ' if rec > 0.5 else 'no'}")
    lineas += ["", "matriz de confusión (filas = real, columnas = predicha)",
               "      " + " ".join(f"{c:>4s}" for c in cats)]
    conf = collections.Counter((r["real"], r["predicha"]) for r in filas)
    for c in cats:
        lineas.append(f"{c:5s} " + " ".join(f"{conf[(c, p)]:4d}" for p in cats))
    texto = "\n".join(lineas)
    (out / f"{a.conjunto}.txt").write_text(texto + "\n")
    print(texto)


if __name__ == "__main__":
    main()
