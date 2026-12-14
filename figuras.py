"""Figuras a partir de analisis/tablas.json. Escribe en figuras/."""
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap

RAIZ = Path(__file__).parent
SALIDA = RAIZ / "figuras"
T = json.loads((RAIZ / "analisis" / "tablas.json").read_text())
NIVELES = ["N1", "N2", "N3", "N4"]
CATS = ["D1", "D2", "D3", "C1", "C2", "K1"]

AZUL, NARANJA = "#257de0", "#f47230"          # paleta validada (slots 1 y 2)
TINTA, TINTA_2, REJILLA, BASE = "#1f2328", "#59636e", "#e6e8eb", "#8c959f"
AZULES = LinearSegmentedColormap.from_list("azules", ["#ffffff", "#cce3fd", "#84b9f3", "#338ced", "#1b64be", "#0f3d7a"])

plt.rcParams.update({
    "font.family": "serif", "font.size": 9, "axes.edgecolor": BASE, "axes.labelcolor": TINTA,
    "xtick.color": TINTA_2, "ytick.color": TINTA_2, "axes.spines.top": False,
    "axes.spines.right": False, "axes.grid": True, "grid.color": REJILLA, "grid.linewidth": 0.6,
    "axes.axisbelow": True, "pdf.fonttype": 42, "savefig.bbox": "tight",
})


def coma(x, d=2):
    return f"{x:.{d}f}".replace(".", ",")


def guardar(fig, nombre):
    fig.savefig(SALIDA / f"{nombre}.pdf")
    plt.close(fig)
    print("  ", nombre)


# exactitud por nivel
def exactitud_por_nivel():
    metricas = [("causa", "acierto_estricto", "Causa raíz"), ("categoria", "acierto_categoria", "Categoría"),
                ("origen", "acierto_origen", "Origen (código o datos)")]
    fig, ejes = plt.subplots(1, 3, figsize=(6.3, 2.3), sharey=True)
    x = range(len(NIVELES))
    for ax, (k, kb, titulo) in zip(ejes, metricas):
        m = [T["por_nivel"][n][k][0] for n in NIVELES]
        lo = [T["por_nivel"][n][k][0] - T["por_nivel"][n][k][1] for n in NIVELES]
        hi = [T["por_nivel"][n][k][2] - T["por_nivel"][n][k][0] for n in NIVELES]
        base = T["linea_base"][kb]
        ax.axhline(base, color=BASE, lw=1.2, ls=(0, (4, 3)))
        ax.text(3.55, base + 0.015, "línea base", color=TINTA_2, fontsize=7, va="bottom", ha="right")
        ax.errorbar(x, m, yerr=[lo, hi], color=AZUL, lw=2, marker="o", ms=5, capsize=2.5,
                    mec="white", mew=1)
        for xi, v in zip(x, m):
            ax.text(xi + 0.12, v - 0.035, coma(v), ha="left", va="top", fontsize=7, color=TINTA)
        ax.set_title(titulo, fontsize=9, color=TINTA)
        ax.set_xticks(list(x), NIVELES)
        ax.set_xlim(-0.3, 3.6)
        ax.set_ylim(0, 1.05)
        ax.set_yticks([0, .25, .5, .75, 1], ["0", "0,25", "0,50", "0,75", "1"])
    ejes[0].set_ylabel("Exactitud")
    guardar(fig, "res_exactitud_niveles")


# exactitud contra costo
def costo_exactitud():
    fig, ax = plt.subplots(figsize=(3.6, 2.6))
    xs = [T["costo"][n]["usd"][0] * 1000 for n in NIVELES]
    ys = [T["por_nivel"][n]["causa"][0] for n in NIVELES]
    ax.scatter(xs, ys, s=40, color=AZUL, edgecolor="white", linewidth=1.5, zorder=2)
    for n, xv, yv in zip(NIVELES, xs, ys):
        ax.annotate(f"{n} ({coma(yv)})", (xv, yv), textcoords="offset points", xytext=(6, -3),
                    fontsize=7.5, color=TINTA)
    ax.set_xlabel("Costo medio por diagnóstico (milésimas de USD)")
    ax.set_ylabel("Exactitud de causa raíz")
    ax.set_xlim(min(xs) - 0.1, max(xs) + 0.25)
    ax.set_ylim(0.3, 1)
    ax.xaxis.set_major_formatter(lambda v, _: coma(v))
    ax.yaxis.set_major_formatter(lambda v, _: coma(v))
    guardar(fig, "res_costo_exactitud")


# confusión N1 y N4 (mayoría por caso)
def confusion():
    fig, ejes = plt.subplots(1, 2, figsize=(6.3, 3.0), gridspec_kw={"wspace": 0.25})
    cols = CATS + ["sin_mayoria"]
    for ax, n in zip(ejes, ["N1", "N4"]):
        M = [[T["H3"][n]["matriz"][i][j] for j in cols] for i in CATS]
        ax.imshow(M, cmap=AZULES, vmin=0, vmax=20)
        for i, fila in enumerate(M):
            for j, v in enumerate(fila):
                if v:
                    ax.text(j, i, v, ha="center", va="center", fontsize=7.5,
                            color="white" if v >= 11 else TINTA,
                            fontweight="bold" if (i != j and j < 6 and v >= 5) else "normal")
        ax.set_xticks(range(len(cols)), CATS + ["s/m"])
        ax.set_yticks(range(len(CATS)), CATS)
        if n == "N1":
            ax.set_ylabel("Categoría real")
        ax.set_title(f"Nivel {n}", fontsize=9, color=TINTA)
        ax.grid(False)
        for s in ax.spines.values():
            s.set_visible(False)
        ax.tick_params(length=0)
    fig.supxlabel("Categoría asignada por la mayoría de las repeticiones (s/m: sin mayoría)",
                  fontsize=9, y=0.02)
    guardar(fig, "res_confusion")


# exactitud por categoría y nivel
def por_categoria():
    fig, ax = plt.subplots(figsize=(3.4, 2.7))
    M = [T["grupos"][c]["causa"] for c in CATS]
    ax.imshow(M, cmap=AZULES, vmin=0, vmax=1, aspect="auto")
    for i, fila in enumerate(M):
        for j, v in enumerate(fila):
            ax.text(j, i, coma(v), ha="center", va="center", fontsize=7.5,
                    color="white" if v >= 0.55 else TINTA)
    ax.set_xticks(range(4), NIVELES)
    ax.set_yticks(range(len(CATS)), CATS)
    ax.set_xlabel("Nivel de evidencia")
    ax.set_ylabel("Categoría real")
    ax.grid(False)
    for s in ax.spines.values():
        s.set_visible(False)
    ax.tick_params(length=0)
    guardar(fig, "res_categoria_nivel")


# ambiguos y atajo
def ambiguos():
    fig, ejes = plt.subplots(1, 2, figsize=(6.3, 2.3), sharey=True)
    pares = [(("no_ambiguo", "síntoma no ambiguo"), ("ambiguo", "síntoma ambiguo")),
             (("atajo", "resoluble por atajo"), ("no_atajo", "no resoluble por atajo"))]
    x = list(range(4))
    for ax, ((k1, e1), (k2, e2)) in zip(ejes, pares):
        for (k, e), color, mk in [((k1, e1), AZUL, "o"), ((k2, e2), NARANJA, "s")]:
            ys = T["grupos"][k]["causa"]
            ax.plot(x, ys, color=color, lw=2, marker=mk, ms=5, mec="white", mew=1,
                    label=f"{e} (n={T['grupos'][k]['n']})")
            desplaz = 0.04 if k in (k1,) and abs(T["grupos"][k1]["causa"][-1] - T["grupos"][k2]["causa"][-1]) < 0.08 else 0
            ax.text(3.12, ys[-1] + desplaz, coma(ys[-1]), fontsize=7, va="center", color=TINTA)
        ax.set_xticks(x, NIVELES)
        ax.set_xlim(-0.2, 3.4)
        ax.set_ylim(0, 1.05)
        ax.set_yticks([0, .25, .5, .75, 1], ["0", "0,25", "0,50", "0,75", "1"])
        ax.legend(fontsize=7, frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.14), ncol=1)
    ejes[0].set_ylabel("Exactitud de causa raíz")
    guardar(fig, "res_ambiguos")


if __name__ == "__main__":
    SALIDA.mkdir(exist_ok=True)
    print("Figuras en", SALIDA)
    exactitud_por_nivel()
    costo_exactitud()
    confusion()
    por_categoria()
    ambiguos()
