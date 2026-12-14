"""Fallas de datos: f(tablas, rnd, fraccion) -> (tabla, columna)."""


def texto(tabla, columna, formato):
    """D1: la columna llega como texto con formato no numérico."""
    def f(tablas, rnd, fraccion):
        for fila in tablas[tabla]:
            if fila.get(columna) is not None and rnd.random() < fraccion:
                fila[columna] = formato(fila[columna])
        return tabla, columna
    return f


def escala(tabla, columna, factor):
    """D1: la columna llega como entero en otra escala (p. ej. 15 en vez de 0.15)."""
    def f(tablas, rnd, fraccion):
        for fila in tablas[tabla]:
            if fila.get(columna) is not None and rnd.random() < fraccion:
                fila[columna] = int(round(fila[columna] * factor))
        return tabla, columna
    return f


def renombrar(tabla, columna, nuevo):
    """D2: la fuente renombra la columna."""
    def f(tablas, rnd, fraccion):
        for fila in tablas[tabla]:
            fila[nuevo] = fila.pop(columna)
        return tabla, columna
    return f


def eliminar(tabla, columna):
    """D2: la fuente deja de enviar la columna."""
    def f(tablas, rnd, fraccion):
        for fila in tablas[tabla]:
            fila.pop(columna, None)
        return tabla, columna
    return f


def nulos(tabla, columna):
    """D3: una fracción de registros llega con la columna en nulo."""
    def f(tablas, rnd, fraccion):
        for fila in tablas[tabla]:
            if rnd.random() < fraccion:
                fila[columna] = None
        return tabla, columna
    return f


def renombrar_parcial(tabla, columna, nuevo):
    """Solo una fracción de registros llega con el nombre nuevo."""
    def f(tablas, rnd, fraccion):
        filas = tablas[tabla]
        marcados = [rnd.random() < fraccion for _ in filas]
        if not any(marcados):
            marcados[0] = True
        if all(marcados):
            marcados[-1] = False
        for fila, m in zip(filas, marcados):
            if m:
                fila[nuevo] = fila.pop(columna)
        return tabla, columna
    return f
