"""Métricas por nivel, H1 a H3 y costo.

Uso: python analisis.py [--corrida resultados_final]
"""
import argparse
import collections
import json
from pathlib import Path
import random
import statistics

from scipy import stats

RAIZ = Path(__file__).parent
NIVELES = ["N1", "N2", "N3", "N4"]
CATS = ["D1", "D2", "D3", "C1", "C2", "K1"]
B = 10_000
SEMILLA = 2026
UMBRAL_H3 = 5


def cargar(corrida):
    regs = [json.loads(l) for l in open(RAIZ / corrida / "resultados.jsonl")]
    regs = [r for r in regs if "nivel" in r and r["estado"] != "presupuesto_agotado"]
    etiquetas = {}
    for f in (RAIZ / "conjunto" / "etiquetas").glob("caso_*.json"):
        e = json.loads(f.read_text())
        etiquetas[e["caso"]] = e
    # se vuelve a puntuar con las etiquetas actuales
    from ejecutar import evaluar
    for r in regs:
        r.update(evaluar(r, etiquetas[r["caso"]]))
    base = {}
    for l in open(RAIZ / "resultados_linea_base" / "completo.jsonl"):
        r = json.loads(l)
        base[r["caso"]] = r
    return regs, etiquetas, base


def principal(r):
    d = r.get("diagnostico")
    return d["categorias"][0] if d and d.get("categorias") else "ninguna"


def tasas(regs, campo):
    """{(caso, nivel): proporción de repeticiones correctas} (None se omite)."""
    acc = collections.defaultdict(list)
    for r in regs:
        if r.get(campo) is not None:
            acc[(r["caso"], r["nivel"])].append(r[campo])
    return {k: statistics.mean(v) for k, v in acc.items()}


def ic_bootstrap(valores_por_caso, rnd):
    """Media de las tasas por caso y su IC 95 % por bootstrap de casos."""
    xs = list(valores_por_caso)
    n = len(xs)
    medias = sorted(statistics.fmean(rnd.choices(xs, k=n)) for _ in range(B))
    return statistics.fmean(xs), medias[int(0.025 * B)], medias[int(0.975 * B) - 1]


def macro_f1(pares):
    """pares: lista de (real, predicha) por diagnóstico."""
    f1s = []
    for c in CATS:
        tp = sum(1 for r, p in pares if r == c and p == c)
        fp = sum(1 for r, p in pares if r != c and p == c)
        fn = sum(1 for r, p in pares if r == c and p != c)
        prec = tp / (tp + fp) if tp + fp else 0.0
        rec = tp / (tp + fn) if tp + fn else 0.0
        f1s.append(2 * prec * rec / (prec + rec) if prec + rec else 0.0)
    return statistics.fmean(f1s)


def holm(ps):
    orden = sorted(range(len(ps)), key=lambda i: ps[i])
    ajust, previo = [0.0] * len(ps), 0.0
    for rango, i in enumerate(orden):
        previo = max(previo, min(1.0, (len(ps) - rango) * ps[i]))
        ajust[i] = previo
    return ajust


def mayoritaria(regs, caso, nivel):
    preds = [principal(r) for r in regs if r["caso"] == caso and r["nivel"] == nivel]
    c, n = collections.Counter(preds).most_common(1)[0]
    return c if n >= 2 else "sin_mayoria"


def fmt(m, lo, hi):
    return f"{m:.3f} [{lo:.3f}, {hi:.3f}]"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--corrida", default="resultados_final")
    a = ap.parse_args()
    regs, et, base = cargar(a.corrida)
    rnd = random.Random(SEMILLA)
    out = RAIZ / "analisis"
    out.mkdir(exist_ok=True)
    casos = sorted(et)
    L, T = [], {}

    t_causa = tasas(regs, "acierto_causa")
    t_cat = tasas(regs, "acierto_categoria")
    t_ori = tasas(regs, "acierto_origen")
    t_top3 = tasas(regs, "acierto_top3")

    L.append(f"Corrida: {a.corrida}  |  diagnósticos: {len(regs)}  |  casos: {len(casos)}")
    L.append(f"Estados: {dict(collections.Counter(r['estado'] for r in regs))}")
    L.append("\n1. Exactitud por nivel (media de tasas por caso, IC 95 % bootstrap por caso)")
    L.append("nivel  causa raíz                categoría                 macro-F1  origen (n=100)            AC@3")
    T["por_nivel"] = {}
    for n in NIVELES:
        fila = {}
        for nombre, t in [("causa", t_causa), ("categoria", t_cat), ("origen", t_ori), ("top3", t_top3)]:
            fila[nombre] = ic_bootstrap([t[(c, n)] for c in casos if (c, n) in t], rnd)
        fila["macro_f1"] = macro_f1([(et[r["caso"]]["categoria"], principal(r))
                                     for r in regs if r["nivel"] == n])
        T["por_nivel"][n] = fila
        L.append(f"{n}     {fmt(*fila['causa'])}  {fmt(*fila['categoria'])}  {fila['macro_f1']:.3f}     "
                 f"{fmt(*fila['origen'])}  {fmt(*fila['top3'])}")

    lb = {k: statistics.fmean([base[c][k] for c in casos if base[c][k] is not None])
          for k in ("acierto_estricto", "acierto_categoria", "acierto_origen")}
    lb["macro_f1"] = macro_f1([(base[c]["real"], base[c]["predicha"]) for c in casos])
    T["linea_base"] = lb
    L.append(f"base   {lb['acierto_estricto']:.3f}                     {lb['acierto_categoria']:.3f}"
             f"                     {lb['macro_f1']:.3f}     {lb['acierto_origen']:.3f}")

    L.append("\n   Costo por diagnóstico (media e IC 95 % bootstrap por caso)")
    L.append("nivel  pasos               tokens (ent+sal)          USD                          latencia s")
    T["costo"] = {}
    for n in NIVELES:
        fila = {}
        for nombre, f in [("pasos", lambda r: r["pasos"]),
                          ("tokens", lambda r: r["tokens_entrada"] + r["tokens_salida"]),
                          ("usd", lambda r: r["costo_usd"]), ("latencia", lambda r: r["latencia_s"])]:
            por_caso = collections.defaultdict(list)
            for r in regs:
                if r["nivel"] == n:
                    por_caso[r["caso"]].append(f(r))
            fila[nombre] = ic_bootstrap([statistics.fmean(v) for v in por_caso.values()], rnd)
        T["costo"][n] = fila
        L.append(f"{n}     {fila['pasos'][0]:.2f} [{fila['pasos'][1]:.2f}, {fila['pasos'][2]:.2f}]   "
                 f"{fila['tokens'][0]:7.0f} [{fila['tokens'][1]:.0f}, {fila['tokens'][2]:.0f}]   "
                 f"{fila['usd'][0]:.5f} [{fila['usd'][1]:.5f}, {fila['usd'][2]:.5f}]   "
                 f"{fila['latencia'][0]:.1f} [{fila['latencia'][1]:.1f}, {fila['latencia'][2]:.1f}]")
    total = sum(r["costo_usd"] for r in regs)
    L.append(f"   Costo total: ${total:.4f}; llamadas: {sum(r['llamadas_llm'] for r in regs)}")

    L.append("\nH1: causa raíz, datos (60) < código (40); Mann-Whitney unilateral")
    datos = [c for c in casos if et[c]["origen"] == "datos"]
    codigo = [c for c in casos if et[c]["origen"] == "codigo"]
    T["H1"] = {}
    for n in NIVELES:
        xd = [t_causa[(c, n)] for c in datos]
        xc = [t_causa[(c, n)] for c in codigo]
        u, p = stats.mannwhitneyu(xd, xc, alternative="less")
        # tamaño del efecto: r biserial de rangos = 1 - 2U/(n1 n2)
        rb = 1 - 2 * u / (len(xd) * len(xc))
        T["H1"][n] = {"datos": statistics.fmean(xd), "codigo": statistics.fmean(xc),
                      "U": u, "p": p, "r_biserial": rb}
        L.append(f"{n}  datos {statistics.fmean(xd):.3f}  código {statistics.fmean(xc):.3f}  "
                 f"U={u:.1f}  p={p:.4f}  r={rb:+.3f}  {'significativa' if p < 0.05 else 'no significativa'}")
    # dirección contraria
    for n in NIVELES:
        u, p = stats.mannwhitneyu([t_causa[(c, n)] for c in codigo], [t_causa[(c, n)] for c in datos],
                                  alternative="less")
        T["H1"][n]["p_sentido_contrario"] = p
    L.append("   p del sentido contrario (código < datos): " +
             "  ".join(f"{n}={T['H1'][n]['p_sentido_contrario']:.4f}" for n in NIVELES))

    L.append("\nH2: origen (100 casos de datos y código), N1 < N3 y N1 < N4; Wilcoxon unilateral + Holm")
    no_k1 = [c for c in casos if et[c]["origen"] != "configuracion"]
    T["H2"] = {}
    comps = ["N3", "N4"]
    ps = []
    for n in comps:
        x1 = [t_ori[(c, "N1")] for c in no_k1]
        xn = [t_ori[(c, n)] for c in no_k1]
        dif = [b - a_ for a_, b in zip(x1, xn)]
        res = stats.wilcoxon(xn, x1, alternative="greater", zero_method="wilcox")
        ps.append(res.pvalue)
        T["H2"][n] = {"N1": statistics.fmean(x1), n: statistics.fmean(xn), "W": res.statistic,
                      "p": res.pvalue, "mejoran": sum(d > 0 for d in dif),
                      "empeoran": sum(d < 0 for d in dif), "iguales": sum(d == 0 for d in dif)}
    for n, pa in zip(comps, holm(ps)):
        h = T["H2"][n]
        h["p_holm"] = pa
        L.append(f"N1 {h['N1']:.3f} -> {n} {h[n]:.3f}  W={h['W']:.1f}  p={h['p']:.2e}  p_Holm={pa:.2e}  "
                 f"casos que mejoran/empeoran/iguales: {h['mejoran']}/{h['empeoran']}/{h['iguales']}")
    # N1 contra N2 (fuera del contraste)
    x1 = [t_ori[(c, "N1")] for c in no_k1]
    x2 = [t_ori[(c, "N2")] for c in no_k1]
    res = stats.wilcoxon(x2, x1, alternative="greater")
    T["H2"]["N2_complementario"] = {"N2": statistics.fmean(x2), "p": res.pvalue}
    L.append(f"   complementario: N1 -> N2 {statistics.fmean(x2):.3f}  p={res.pvalue:.4f} (sin ajustar)")

    L.append(f"\nH3: pares sistemáticos (>= {UMBRAL_H3} de 20 casos de i con mayoría en j)")
    T["H3"] = {}
    for n in NIVELES:
        conf = collections.Counter()
        for c in casos:
            conf[(et[c]["categoria"], mayoritaria(regs, c, n))] += 1
        cols = CATS + ["sin_mayoria"]
        T["H3"][n] = {"matriz": {i: {j: conf[(i, j)] for j in cols} for i in CATS},
                      "pares": [(i, j, conf[(i, j)]) for i in CATS for j in CATS
                                if i != j and conf[(i, j)] >= UMBRAL_H3]}
        L.append(f"{n}  (filas = real, columnas = mayoritaria; s/m = sin mayoría)")
        L.append("      " + " ".join(f"{j:>4s}" for j in CATS) + "  s/m")
        for i in CATS:
            L.append(f"{i:5s} " + " ".join(f"{conf[(i, j)]:4d}" for j in CATS) + f"  {conf[(i, 'sin_mayoria')]:3d}")
        pares = T["H3"][n]["pares"]
        L.append("   pares sistemáticos: " + (", ".join(f"{i}->{j} ({k})" for i, j, k in pares) or "ninguno"))

    L.append("\ndesagregaciones (tasa media de causa raíz por caso)")
    def grupo(nombre, filtro):
        sel = [c for c in casos if filtro(c)]
        vals = [statistics.fmean([t_causa[(c, n)] for c in sel]) for n in NIVELES]
        ori = [statistics.fmean([t_ori[(c, n)] for c in sel if (c, n) in t_ori]) if any((c, n) in t_ori for c in sel)
               else float("nan") for n in NIVELES]
        L.append(f"{nombre:28s} n={len(sel):3d}  causa " + " ".join(f"{v:.2f}" for v in vals) +
                 "   origen " + " ".join(f"{v:.2f}" for v in ori))
        return {"n": len(sel), "causa": vals, "origen": ori}
    L.append(f"{'':28s}        causa N1   N2   N3   N4    origen N1   N2   N3   N4")
    T["grupos"] = {}
    for cat in CATS:
        T["grupos"][cat] = grupo(f"categoría {cat}", lambda c, cat=cat: et[c]["categoria"] == cat)
    for o in ("datos", "codigo", "configuracion"):
        T["grupos"][o] = grupo(f"origen {o}", lambda c, o=o: et[c]["origen"] == o)
    T["grupos"]["ambiguo"] = grupo("síntoma ambiguo", lambda c: et[c].get("ambiguo"))
    T["grupos"]["no_ambiguo"] = grupo("síntoma no ambiguo", lambda c: not et[c].get("ambiguo"))
    T["grupos"]["atajo"] = grupo("resoluble por atajo", lambda c: base[c]["acierto_categoria"])
    T["grupos"]["no_atajo"] = grupo("no resoluble por atajo", lambda c: not base[c]["acierto_categoria"])
    for p in ("ventas", "inventario", "eventos"):
        T["grupos"][p] = grupo(f"pipeline {p}", lambda c, p=p: et[c]["pipeline"] == p)

    # casos con las 3 repeticiones iguales
    L.append("\n   Consistencia: proporción de casos con las 3 repeticiones iguales (causa raíz)")
    T["consistencia"] = {n: statistics.fmean([t_causa[(c, n)] in (0, 1) for c in casos]) for n in NIVELES}
    L.append("   " + "  ".join(f"{n}={v:.2f}" for n, v in T["consistencia"].items()))

    texto = "\n".join(L)
    (out / "resumen.txt").write_text(texto + "\n")
    (out / "tablas.json").write_text(json.dumps(T, indent=2, ensure_ascii=False, default=float))
    with open(out / "tasas_por_caso.csv", "w") as f:
        f.write("caso,pipeline,categoria,origen,ambiguo,atajo,nivel,causa,categoria_ok,origen_ok,top3\n")
        for c in casos:
            for n in NIVELES:
                f.write(f"{c},{et[c]['pipeline']},{et[c]['categoria']},{et[c]['origen']},"
                        f"{int(bool(et[c].get('ambiguo')))},{int(base[c]['acierto_categoria'])},{n},"
                        f"{t_causa[(c, n)]:.4f},{t_cat[(c, n)]:.4f},"
                        f"{'' if (c, n) not in t_ori else f'{t_ori[(c, n)]:.4f}'},{t_top3[(c, n)]:.4f}\n")
    print(texto)


if __name__ == "__main__":
    main()
