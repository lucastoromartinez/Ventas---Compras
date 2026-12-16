import re
from itertools import combinations
from math import comb

import pandas as pd
from rapidfuzz import fuzz

from proveedores import mapa_nombre_a_cuit


# ─────────────────────────────────────────────
# NORMALIZACIÓN
# ─────────────────────────────────────────────

_FORMAS_SOCIETARIAS = [
    (r"\bSOCIEDAD ANONIMA UNIPERSONAL\b", "SAU"),
    (r"\bSOCIEDAD ANONIMA\b", "SA"),
    (r"\bSOCIEDAD DE RESPONSABILIDAD LIMITADA\b", "SRL"),
    (r"\bSOCIEDAD POR ACCIONES SIMPLIFICADA\b", "SAS"),
    (r"\bS A U\b", "SAU"),
    (r"\bS A S\b", "SAS"),
    (r"\bS R L\b", "SRL"),
    (r"\bS A\b", "SA"),
]


def _nombre_comparable(nombre) -> str:
    """
    Unifica la forma societaria para la comparación fuzzy: 'STYLUS SOCIEDAD
    ANONIMA', 'STYLUS S.A.' y 'STYLUS SA' quedan todos como 'STYLUS SA'.
    """
    s = str(nombre).upper()
    s = re.sub(r"[.,\-]", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    for patron, reemplazo in _FORMAS_SOCIETARIAS:
        s = re.sub(patron, reemplazo, s)
    return s


# ─────────────────────────────────────────────
# FORMATO DEL EXCEL
# ─────────────────────────────────────────────

FORMATO_IMPORTE = "#,##0.00"
_PALABRAS_IMPORTE = ("importe", "monto", "debe", "haber", "saldo", "diferencia", "base calculo")


def es_columna_importe(encabezado) -> bool:
    """True si el encabezado es de un importe (Debe, Haber, Importe, Monto ..., Diferencia, etc.)."""
    texto = str(encabezado).strip().lower()
    return any(p in texto for p in _PALABRAS_IMPORTE)


def _texto(valor) -> str:
    """Nombre de proveedor como texto; vacío si no viene."""
    if valor is None or (not isinstance(valor, str) and pd.isna(valor)):
        return ""
    s = str(valor).strip()
    return "" if s.upper() in {"", "NAN", "NONE"} else s


def normalizar_cuit(serie: pd.Series) -> pd.Series:
    """Deja solo los dígitos del CUIT; vacío si no viene."""
    return serie.apply(lambda x: re.sub(r"\D", "", _texto(x)))


def cuit_por_tercero(terceros: pd.Series, padron: dict) -> pd.Series:
    """
    Busca el CUIT de cada 'Tercero' en el padrón de proveedores: primero por
    nombre exacto (sin importar mayúsculas) y, si no aparece, comparando con
    la forma societaria unificada ('BANCO X SAU' contra 'Banco X S A U').
    Ante nombres repetidos queda el primer CUIT encontrado.
    """
    nombre_a_cuit = mapa_nombre_a_cuit(padron)
    comparable_a_cuit = {}
    for nombre, cuit in nombre_a_cuit.items():
        comparable_a_cuit.setdefault(_nombre_comparable(nombre), cuit)

    def _buscar(tercero):
        t = _texto(tercero)
        if not t:
            return None
        return nombre_a_cuit.get(t.upper()) or comparable_a_cuit.get(_nombre_comparable(t))

    return terceros.apply(_buscar)


# ─────────────────────────────────────────────
# CRUCE (mismo criterio para todos los módulos de impuestos)
# ─────────────────────────────────────────────

def cruzar_impuestos(
    df_arca: pd.DataFrame,
    df_sistema: pd.DataFrame,
    *,
    col_cuit_arca: str,
    col_importe_arca: str,
    col_importe_sistema: str,
    col_cuit_sistema: str | None = None,
    col_nombre_arca: str | None = None,
    col_nombre_sistema: str | None = None,
    padron: dict | None = None,
    tolerancia_importe: float = 1.0,
    score_nombre_min: int = 70,
    cols_comprobante: tuple[str, str, str, str] | None = None,
    cols_fecha: tuple[str, str] | None = None,
    solo_agrupado: set | None = None,
    revisar_comprobante: bool = False,
    buscar_combinaciones: bool = True,
    pct_diferencia_revisar: float = 1.0,
):
    """
    Cruza las líneas del organismo (df_arca) contra el sistema. Es el mismo
    criterio para todos los módulos de impuestos:

    Uno a uno (mismo importe, con tolerancia_importe):
      PASO 1 - CUIT + Importe.
      PASO 2 - CUIT vía padrón + Importe: el nombre que el padrón tiene para
               el CUIT del organismo coincide con 'Tercero' del sistema.
      PASO 3 - Nombre + Importe: score >= score_nombre_min. Las líneas sin
               nombre no participan. Con revisar_comprobante, si los dos
               CUIT existen y son distintos no es match: con el mismo
               comprobante va a revisar ('CUIT'), si no sigue libre.
      PASO 4 - (solo si revisar_comprobante) CUIT + mismo comprobante con
               importe distinto: no es match, va a revisar.

    Agrupado (todas las líneas del proveedor que siguen faltando):
      PASO 5 - Varias líneas del organismo contra una del sistema.
      PASO 6 - Varias líneas del sistema contra una del organismo.
      En los dos, el proveedor se identifica por CUIT, después por CUIT vía
      padrón y por último por nombre (score >= score_nombre_min, solo si la
      línea trae nombre). Se suma todo lo que sigue faltando de ese
      proveedor y se compara contra el importe de la otra línea.
      PASO 7 - Todas las líneas del sistema contra todas las del organismo
               del mismo proveedor (varias contra varias), con la misma
               identificación del proveedor.
      PASO 8 - Línea del sistema sin proveedor (sin CUIT ni nombre) contra
               el total de cada proveedor del organismo: matchea solo si
               cierra un único proveedor.
      PASO 9 - (buscar_combinaciones) Combinaciones dentro del proveedor:
               un subconjunto de sus líneas libres del organismo contra un
               subconjunto de las del sistema que cierre al centavo. Solo
               matchea si la combinación es la única posible para esas
               líneas (ver _combinaciones_del_proveedor).

      PASO 10 - (revisar_comprobante y buscar_combinaciones) Errores de
               carga del mismo proveedor: un dedazo (1 a 1: un dígito de
               más o de menos, un dígito cambiado o dos dígitos vecinos
               invertidos) o una diferencia de hasta pct_diferencia_revisar
               % (1 a 1 y después grupos de 2 o 3 líneas contra 1). No es
               match: va a revisar, y solo si ninguna de sus líneas tiene
               otra explicación posible (ver _errores_del_proveedor).

    En el PASO 4, antes de mandar a revisar, prueba si la diferencia son
    notas de crédito libres del mismo CUIT (factura del sistema + NC =
    línea del organismo, o al revés): si cierra al centavo y de una única
    forma, es match 'cuit_neto_nc'.

    Si hay más de un candidato uno a uno, desempata por el mismo comprobante
    (cols_comprobante = pto venta / número del organismo y del sistema),
    después por la fecha más cercana (cols_fecha = organismo, sistema) y
    por último por el comprobante más parecido.

    Las líneas del sistema en solo_agrupado no participan del uno a uno.

    Retorna:
        (matches, revisar)
        - matches: lista de ([idx organismo], [idx sistema], tipo, score)
        - revisar: lista de (idx organismo, idx sistema, comentario)
    """
    if padron is None:
        padron = {}
    solo_agrupado = set(solo_agrupado or ())

    tol = tolerancia_importe
    imp_a = pd.to_numeric(df_arca[col_importe_arca], errors="coerce").fillna(0).round(2)
    imp_s = pd.to_numeric(df_sistema[col_importe_sistema], errors="coerce").fillna(0).round(2)

    cuit_a = normalizar_cuit(df_arca[col_cuit_arca])
    cuit_s = (
        normalizar_cuit(df_sistema[col_cuit_sistema]) if col_cuit_sistema
        else pd.Series("", index=df_sistema.index)
    )

    def _comparables(df, col):
        if col is None:
            return pd.Series("", index=df.index)
        return df[col].apply(lambda x: _nombre_comparable(_texto(x)) if _texto(x) else "")

    nombre_a = _comparables(df_arca, col_nombre_arca)
    nombre_s = _comparables(df_sistema, col_nombre_sistema)

    padron_comparable = {}
    for cuit, nombre in padron.items():
        padron_comparable[re.sub(r"\D", "", str(cuit))] = _nombre_comparable(nombre)

    def _cierra(total, importe):
        return abs(round(total, 2) - importe) <= tol

    # ── desempate ──
    def _norm_digitos(serie):
        def limpiar(x):
            s = re.sub(r"\D", "", _texto(x))
            return str(int(s)) if s else ""
        return serie.apply(limpiar)

    if cols_comprobante:
        pv_a = _norm_digitos(df_arca[cols_comprobante[0]])
        nc_a = _norm_digitos(df_arca[cols_comprobante[1]])
        pv_s = _norm_digitos(df_sistema[cols_comprobante[2]])
        nc_s = _norm_digitos(df_sistema[cols_comprobante[3]])

    if cols_fecha:
        fecha_a = pd.to_datetime(df_arca[cols_fecha[0]], errors="coerce")
        fecha_s = pd.to_datetime(df_sistema[cols_fecha[1]], errors="coerce")

    def _desempatar(a, candidatos):
        candidatos = sorted(candidatos)
        if len(candidatos) <= 1:
            return candidatos[0]

        if cols_comprobante:
            pa, na = pv_a.loc[a], nc_a.loc[a]
            for nivel in (
                [i for i in candidatos if na and pv_s.loc[i] == pa and nc_s.loc[i] == na],
                [i for i in candidatos if na and nc_s.loc[i] == na],
                [i for i in candidatos if pa and pv_s.loc[i] == pa],
            ):
                if nivel:
                    return nivel[0]

        if cols_fecha and pd.notna(fecha_a.loc[a]):
            def _distancia(i):
                f = fecha_s.loc[i]
                return (pd.isna(f), abs((f - fecha_a.loc[a]).days) if pd.notna(f) else 0, i)
            return min(candidatos, key=_distancia)

        if cols_comprobante:
            concat_a = f"{pa}{na}"
            return max(candidatos, key=lambda i: (fuzz.ratio(concat_a, f"{pv_s.loc[i]}{nc_s.loc[i]}"), -i))

        return candidatos[0]

    matches = []
    revisar = []
    a_libres = set(df_arca.index)
    s_libres = set(df_sistema.index)

    def _registrar(a_lista, s_lista, tipo, score):
        matches.append((list(a_lista), list(s_lista), tipo, score))
        a_libres.difference_update(a_lista)
        s_libres.difference_update(s_lista)

    def _uno_a_uno(condicion, tipo):
        for a in sorted(a_libres):
            candidatos = [
                s for s in s_libres
                if s not in solo_agrupado
                and abs(imp_s.loc[s] - imp_a.loc[a]) <= tol
                and condicion(a, s)
            ]
            if candidatos:
                _registrar([a], [_desempatar(a, candidatos)], tipo, 100)

    # PASO 1: CUIT + Importe
    _uno_a_uno(lambda a, s: cuit_a.loc[a] != "" and cuit_s.loc[s] == cuit_a.loc[a], "cuit")

    # PASO 2: CUIT vía padrón + Importe
    _uno_a_uno(
        lambda a, s: bool(padron_comparable.get(cuit_a.loc[a]))
        and nombre_s.loc[s] == padron_comparable[cuit_a.loc[a]],
        "cuit_padron",
    )

    # PASO 3: Nombre + Importe. Con revisar_comprobante, si los dos lados
    # traen CUIT y son distintos no es match: si además coincide el
    # comprobante, el sistema lo imputó a otro proveedor y va a revisar con
    # comentario 'CUIT'; si no coincide, sigue libre.
    controlar_cuit = revisar_comprobante and bool(cols_comprobante)

    def _cuit_distinto(a, s):
        return controlar_cuit and cuit_a.loc[a] and cuit_s.loc[s] and cuit_a.loc[a] != cuit_s.loc[s]

    def _mismo_comprobante(a, s):
        return bool(nc_a.loc[a]) and pv_a.loc[a] == pv_s.loc[s] and nc_a.loc[a] == nc_s.loc[s]

    for a in sorted(a_libres):
        if not nombre_a.loc[a]:
            continue
        candidatos = [
            s for s in s_libres
            if s not in solo_agrupado
            and nombre_s.loc[s]
            and abs(imp_s.loc[s] - imp_a.loc[a]) <= tol
        ]
        if not candidatos:
            continue
        puntajes = {s: fuzz.token_sort_ratio(nombre_a.loc[a], nombre_s.loc[s]) for s in candidatos}
        validos = {s: sc for s, sc in puntajes.items() if sc >= score_nombre_min}
        if not validos:
            continue
        mismo_cuit = {s: sc for s, sc in validos.items() if not _cuit_distinto(a, s)}
        if mismo_cuit:
            mejor = max(mismo_cuit.values())
            empatados = [s for s, sc in mismo_cuit.items() if sc == mejor]
            _registrar([a], [_desempatar(a, empatados)], "nombre", mejor)
            continue
        otro_cuit = sorted(s for s in validos if _mismo_comprobante(a, s))
        if otro_cuit:
            revisar.append((a, otro_cuit[0], "CUIT"))
            a_libres.discard(a)
            s_libres.discard(otro_cuit[0])

    def _neto_con_nc(a, s):
        """
        Factura del mismo comprobante con importe distinto: prueba si la
        diferencia la explican NC libres del mismo CUIT (hasta 3) de un lado.
        Devuelve ([idx organismo], [idx sistema]) si hay una única forma.
        """
        cuit = cuit_a.loc[a]
        soluciones = []
        ncs_s = [i for i in sorted(s_libres) if i != s and cuit_s.loc[i] == cuit and imp_s.loc[i] < 0]
        ncs_a = [i for i in sorted(a_libres) if i != a and cuit_a.loc[i] == cuit and imp_a.loc[i] < 0]
        for k in range(1, 4):
            for sub in combinations(ncs_s, k):
                if abs(imp_s.loc[s] + imp_s.loc[list(sub)].sum() - imp_a.loc[a]) <= TOL_COMBINACION:
                    soluciones.append(([a], [s, *sub]))
            for sub in combinations(ncs_a, k):
                if abs(imp_a.loc[a] + imp_a.loc[list(sub)].sum() - imp_s.loc[s]) <= TOL_COMBINACION:
                    soluciones.append(([a, *sub], [s]))
        return soluciones[0] if len(soluciones) == 1 else None

    # PASO 4: CUIT + mismo comprobante, importe distinto (error de carga)
    if revisar_comprobante and cols_comprobante:
        for a in sorted(a_libres):
            if a not in a_libres or not (cuit_a.loc[a] and pv_a.loc[a] and nc_a.loc[a]):
                continue
            candidatos = sorted(
                s for s in s_libres
                if cuit_s.loc[s] == cuit_a.loc[a]
                and pv_s.loc[s] == pv_a.loc[a]
                and nc_s.loc[s] == nc_a.loc[a]
            )
            if candidatos:
                neto = _neto_con_nc(a, candidatos[0]) if buscar_combinaciones else None
                if neto:
                    _registrar(neto[0], neto[1], "cuit_neto_nc", 100)
                    continue
                revisar.append((a, candidatos[0], "Importe"))
                a_libres.discard(a)
                s_libres.discard(candidatos[0])

    # ── agrupado ──
    def _grupo_del_proveedor(cuit, nombre, libres, cuit_libres, nombre_libres, importe_libres, importe):
        """
        Busca, entre las líneas libres del otro lado, todas las del mismo
        proveedor cuya suma cierre 'importe'. Devuelve (grupo, tipo, score).
        """
        if cuit:
            grupo = [i for i in libres if cuit_libres.loc[i] == cuit]
            if grupo and _cierra(importe_libres.loc[grupo].sum(), importe):
                return grupo, "cuit", 100

        # CUIT vía padrón: el nombre del padrón para el CUIT de un lado
        # coincide con el nombre del otro lado
        if nombre:
            por_cuit = {}
            for i in libres:
                if cuit_libres.loc[i] and padron_comparable.get(cuit_libres.loc[i]) == nombre:
                    por_cuit.setdefault(cuit_libres.loc[i], []).append(i)
            for grupo in por_cuit.values():
                if _cierra(importe_libres.loc[grupo].sum(), importe):
                    return grupo, "cuit_padron", 100
        if cuit and padron_comparable.get(cuit):
            grupo = [i for i in libres if nombre_libres.loc[i] == padron_comparable[cuit]]
            if grupo and _cierra(importe_libres.loc[grupo].sum(), importe):
                return grupo, "cuit_padron", 100

        # Nombre: el proveedor del otro lado se agrupa por CUIT o, sin CUIT,
        # por nombre; las líneas sin nombre no participan
        if nombre:
            grupos = {}
            for i in libres:
                if not nombre_libres.loc[i]:
                    continue
                clave = cuit_libres.loc[i] or nombre_libres.loc[i]
                grupos.setdefault(clave, []).append(i)

            puntuados = []
            for grupo in grupos.values():
                score = max(fuzz.token_sort_ratio(nombre, nombre_libres.loc[i]) for i in grupo)
                if score >= score_nombre_min:
                    puntuados.append((score, grupo))
            for score, grupo in sorted(puntuados, key=lambda x: -x[0]):
                if _cierra(importe_libres.loc[grupo].sum(), importe):
                    return grupo, "nombre", score

        return None, None, None

    # PASO 5: varias líneas del organismo contra una del sistema
    for s in sorted(s_libres):
        if imp_s.loc[s] == 0:
            continue
        grupo, tipo, score = _grupo_del_proveedor(
            cuit_s.loc[s], nombre_s.loc[s], sorted(a_libres), cuit_a, nombre_a, imp_a, imp_s.loc[s]
        )
        if grupo:
            _registrar(grupo, [s], f"{tipo}_sumarizado", score)

    # PASO 6: varias líneas del sistema contra una del organismo
    for a in sorted(a_libres):
        if imp_a.loc[a] == 0:
            continue
        grupo, tipo, score = _grupo_del_proveedor(
            cuit_a.loc[a], nombre_a.loc[a], sorted(s_libres), cuit_s, nombre_s, imp_s, imp_a.loc[a]
        )
        if grupo:
            _registrar([a], grupo, f"{tipo}_sumarizado_sistema", score)

    # PASO 7: todas las líneas del sistema contra todas las del organismo del
    # mismo proveedor (varias contra varias)
    grupos_sistema = {}
    for s in sorted(s_libres):
        clave = cuit_s.loc[s] or nombre_s.loc[s]
        if clave:
            grupos_sistema.setdefault(clave, []).append(s)
    for grupo_s in grupos_sistema.values():
        if len(grupo_s) < 2 or not set(grupo_s) <= s_libres:
            continue
        total_s = round(imp_s.loc[grupo_s].sum(), 2)
        if total_s == 0:
            continue
        primera = grupo_s[0]
        grupo_a, tipo, score = _grupo_del_proveedor(
            cuit_s.loc[primera], nombre_s.loc[primera], sorted(a_libres), cuit_a, nombre_a, imp_a, total_s
        )
        if grupo_a and len(grupo_a) >= 2:
            _registrar(grupo_a, grupo_s, f"{tipo}_sumarizado_total", score)

    # PASO 8: línea del sistema sin proveedor (sin CUIT ni nombre) contra el
    # total de un único proveedor
    for s in sorted(s_libres):
        if cuit_s.loc[s] or nombre_s.loc[s] or imp_s.loc[s] == 0:
            continue
        por_cuit = {}
        for a in sorted(a_libres):
            if cuit_a.loc[a]:
                por_cuit.setdefault(cuit_a.loc[a], []).append(a)
        que_cierran = [g for g in por_cuit.values() if _cierra(imp_a.loc[g].sum(), imp_s.loc[s])]
        if len(que_cierran) == 1:
            _registrar(que_cierran[0], [s], "importe_proveedor_sumarizado", 100)

    def _por_proveedor():
        """
        Líneas libres (importe distinto de 0) agrupadas por proveedor:
        {(tipo, valor): ([idx organismo], [idx sistema])}. El organismo se
        agrupa por CUIT (o nombre si no trae); el sistema va al CUIT del
        organismo si coincide y, si no, al proveedor de nombre más parecido
        (>= score_nombre_min).
        """
        proveedores = {}
        for a in sorted(a_libres):
            if imp_a.loc[a] == 0:
                continue
            clave = ("cuit", cuit_a.loc[a]) if cuit_a.loc[a] else (("nombre", nombre_a.loc[a]) if nombre_a.loc[a] else None)
            if clave:
                proveedores.setdefault(clave, ([], []))[0].append(a)

        nombre_por_clave = {}
        for (tipo_clave, valor), (lineas_a, _) in proveedores.items():
            nombre_por_clave[(tipo_clave, valor)] = (
                padron_comparable.get(valor) if tipo_clave == "cuit" else valor
            ) or nombre_a.loc[lineas_a[0]]
        cuits = {v for t, v in proveedores if t == "cuit"}

        for s in sorted(s_libres):
            if imp_s.loc[s] == 0:
                continue
            clave = ("cuit", cuit_s.loc[s]) if cuit_s.loc[s] in cuits else None
            if clave is None and nombre_s.loc[s]:
                puntajes = [
                    (fuzz.token_sort_ratio(nombre_s.loc[s], nom), k)
                    for k, nom in nombre_por_clave.items() if nom
                ]
                puntajes = [p for p in puntajes if p[0] >= score_nombre_min]
                if puntajes:
                    clave = max(puntajes, key=lambda p: (p[0], -len(p[1][1])))[1]
            if clave:
                proveedores[clave][1].append(s)
        return {k: v for k, v in proveedores.items() if v[0] and v[1]}

    # PASO 9: combinaciones dentro del mismo proveedor (subconjunto contra
    # subconjunto, al centavo y sin ambigüedad)
    if buscar_combinaciones:
        for (tipo_clave, _), (lineas_a, lineas_s) in _por_proveedor().items():
            for grupo_a, grupo_s in _combinaciones_del_proveedor(lineas_a, lineas_s, imp_a, imp_s):
                score = 100
                if tipo_clave == "nombre":
                    score = max(
                        fuzz.token_sort_ratio(nombre_a.loc[i], nombre_s.loc[j])
                        for i in grupo_a for j in grupo_s
                    )
                _registrar(grupo_a, grupo_s, f"{tipo_clave}_combinacion", score)

    # PASO 10: errores de carga del mismo proveedor (dedazo o diferencia
    # chica) van a revisar, sin ambigüedad
    if revisar_comprobante and buscar_combinaciones and pct_diferencia_revisar:
        for lineas_a, lineas_s in _por_proveedor().values():
            for grupo_a, grupo_s, comentario in _errores_del_proveedor(
                lineas_a, lineas_s, imp_a, imp_s, pct_diferencia_revisar
            ):
                n = max(len(grupo_a), len(grupo_s))
                for k in range(n):
                    revisar.append((
                        grupo_a[k] if k < len(grupo_a) else None,
                        grupo_s[k] if k < len(grupo_s) else None,
                        comentario,
                    ))
                a_libres.difference_update(grupo_a)
                s_libres.difference_update(grupo_s)

    return matches, revisar


# ─────────────────────────────────────────────
# COMBINACIONES DENTRO DE UN PROVEEDOR (PASO 9)
# ─────────────────────────────────────────────

TOL_COMBINACION = 0.01        # al centavo, independiente del slider
MAX_LINEAS_COMBINACION = 5    # líneas por lado en una combinación chica
MAX_EXCLUIDAS_COMBINACION = 3 # "todo el proveedor menos hasta 3 líneas"
MAX_SUBCONJUNTOS = 150_000    # tope de subconjuntos por lado
MAX_SOLUCIONES = 300          # más que esto = ambiguo, no matchea


def _sumas_subconjuntos(indices, importes):
    """
    {centavos: [frozenset de índices]} con los subconjuntos de hasta
    MAX_LINEAS_COMBINACION líneas y, si hay más líneas, todo menos hasta
    MAX_EXCLUIDAS_COMBINACION. Con muchas líneas baja los tamaños para no
    pasar MAX_SUBCONJUNTOS.
    """
    n = len(indices)
    centavos = {i: int(round(float(importes.loc[i]) * 100)) for i in indices}
    total = sum(centavos.values())
    todos = frozenset(indices)

    max_k = 0
    usados = 0
    for k in range(1, min(MAX_LINEAS_COMBINACION, n) + 1):
        if usados + comb(n, k) > MAX_SUBCONJUNTOS:
            break
        usados += comb(n, k)
        max_k = k
    max_excl = -1
    if n > max_k:
        for k in range(0, min(MAX_EXCLUIDAS_COMBINACION, n - max_k - 1) + 1):
            if usados + comb(n, k) > MAX_SUBCONJUNTOS:
                break
            usados += comb(n, k)
            max_excl = k

    sumas = {}
    for k in range(1, max_k + 1):
        for sub in combinations(indices, k):
            valor = sum(centavos[i] for i in sub)
            if valor:
                sumas.setdefault(valor, []).append(frozenset(sub))
    for k in range(0, max_excl + 1):
        for excl in combinations(indices, k):
            valor = total - sum(centavos[i] for i in excl)
            if valor:
                sumas.setdefault(valor, []).append(todos - frozenset(excl))
    return sumas


def _soluciones(sumas_a, sumas_s):
    """Pares (subconjunto organismo, subconjunto sistema) que cierran al centavo."""
    tol = int(round(TOL_COMBINACION * 100))
    soluciones = set()
    for valor, subs_a in sumas_a.items():
        for d in range(-tol, tol + 1):
            for sub_s in sumas_s.get(valor + d, ()):
                for sub_a in subs_a:
                    soluciones.add((sub_a, sub_s))
                    if len(soluciones) > MAX_SOLUCIONES:
                        return None
    return soluciones


def _combinaciones_del_proveedor(lineas_a, lineas_s, imp_a, imp_s):
    """
    Busca, dentro de las líneas libres de un proveedor, combinaciones
    organismo/sistema que cierren al centavo. Una combinación se acepta solo
    si cualquier otra que use alguna de sus líneas la contiene entera (es
    decir, es la suma de ella con otras): si hay dos formas distintas de
    explicar las mismas líneas, no matchea. Devuelve una lista de
    (grupo organismo, grupo sistema), disjuntos entre sí.
    """
    libres_a, libres_s = list(lineas_a), list(lineas_s)
    elegidas = []
    while libres_a and libres_s:
        soluciones = _soluciones(
            _sumas_subconjuntos(libres_a, imp_a), _sumas_subconjuntos(libres_s, imp_s)
        )
        if not soluciones:
            break
        orden = sorted(soluciones, key=lambda p: (len(p[0]) + len(p[1]), sorted(p[0]), sorted(p[1])))
        elegida = None
        for sub_a, sub_s in orden:
            if all(
                (otra_a.isdisjoint(sub_a) and otra_s.isdisjoint(sub_s))
                or (otra_a >= sub_a and otra_s >= sub_s)
                for otra_a, otra_s in soluciones
            ):
                elegida = (sub_a, sub_s)
                break
        if elegida is None:
            break
        elegidas.append((sorted(elegida[0]), sorted(elegida[1])))
        libres_a = [i for i in libres_a if i not in elegida[0]]
        libres_s = [i for i in libres_s if i not in elegida[1]]
    return elegidas


# ─────────────────────────────────────────────
# ERRORES DE CARGA DENTRO DE UN PROVEEDOR (PASO 10)
# ─────────────────────────────────────────────

MAX_LINEAS_GRUPO_ERROR = 3    # grupos de hasta 3 líneas contra 1
MAX_POOL_GRUPO_ERROR = 30     # con más líneas libres de un lado, solo dedazos


def _fmt_ar(valor: float) -> str:
    return f"{valor:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def es_dedazo(x: float, y: float) -> bool:
    """
    Los dos importes (en centavos, sin signo) difieren en un dígito de más
    o de menos, un dígito cambiado o dos dígitos vecinos invertidos. Tienen
    que tener el mismo signo.
    """
    if x == 0 or y == 0 or (x < 0) != (y < 0):
        return False
    a, b = str(abs(int(round(x * 100)))), str(abs(int(round(y * 100))))
    if a == b:
        return False
    if len(a) == len(b):
        dif = [i for i in range(len(a)) if a[i] != b[i]]
        if len(dif) == 1:
            return True
        return (
            len(dif) == 2 and dif[1] == dif[0] + 1
            and a[dif[0]] == b[dif[1]] and a[dif[1]] == b[dif[0]]
        )
    if abs(len(a) - len(b)) == 1:
        largo, corto = (a, b) if len(a) > len(b) else (b, a)
        return any(largo[:i] + largo[i + 1:] == corto for i in range(len(largo)))
    return False


def _pct_diferencia(x: float, y: float) -> float | None:
    """Diferencia porcentual sobre el mayor; None si los signos no coinciden."""
    if x == 0 or y == 0 or (x < 0) != (y < 0):
        return None
    return abs(x - y) / max(abs(x), abs(y)) * 100


def _errores_del_proveedor(lineas_a, lineas_s, imp_a, imp_s, pct_max):
    """
    Pares organismo/sistema de un mismo proveedor que parecen errores de
    carga. Va por tamaño: primero 1 a 1 (dedazo o diferencia <= pct_max %),
    después 2 líneas contra 1 y 3 contra 1 (solo diferencia). Si el
    proveedor tiene más de MAX_POOL_GRUPO_ERROR líneas libres de un lado,
    solo busca dedazos. En cada tamaño
    se acepta un candidato solo si ninguna de sus líneas aparece en otro
    candidato de ese tamaño. Devuelve [(grupo organismo, grupo sistema,
    comentario)].
    """
    libres_a, libres_s = list(lineas_a), list(lineas_s)
    elegidos = []

    def _aceptar(candidatos):
        usos = {}
        for grupo_a, grupo_s, _ in candidatos:
            for i in grupo_a:
                usos[("a", i)] = usos.get(("a", i), 0) + 1
            for j in grupo_s:
                usos[("s", j)] = usos.get(("s", j), 0) + 1
        for grupo_a, grupo_s, comentario in candidatos:
            if all(usos[("a", i)] == 1 for i in grupo_a) and all(usos[("s", j)] == 1 for j in grupo_s):
                elegidos.append((list(grupo_a), list(grupo_s), comentario))
                for i in grupo_a:
                    libres_a.remove(i)
                for j in grupo_s:
                    libres_s.remove(j)

    # Con muchas líneas libres siempre hay alguna a menos de pct_max % de
    # otra por casualidad: ahí solo se buscan dedazos.
    if len(libres_a) > MAX_POOL_GRUPO_ERROR or len(libres_s) > MAX_POOL_GRUPO_ERROR:
        pct_max = -1

    # 1 a 1
    candidatos = []
    for a in libres_a:
        for s in libres_s:
            x, y = float(imp_a.loc[a]), float(imp_s.loc[s])
            pct = _pct_diferencia(x, y)
            if pct is not None and pct <= pct_max:
                candidatos.append(([a], [s], f"Diferencia {_fmt_ar(y - x)} ({_fmt_ar(pct)}%)"))
            elif es_dedazo(x, y):
                candidatos.append(([a], [s], f"Dedazo: sistema {_fmt_ar(y)} / organismo {_fmt_ar(x)}"))
    _aceptar(candidatos)

    # grupos de 2 y 3 líneas de un lado contra 1 del otro
    for k in range(2, MAX_LINEAS_GRUPO_ERROR + 1 if pct_max >= 0 else 2):
        candidatos = []
        if len(libres_s) <= MAX_POOL_GRUPO_ERROR:
            for a in libres_a:
                for grupo_s in combinations(libres_s, k):
                    x, y = float(imp_a.loc[a]), float(imp_s.loc[list(grupo_s)].sum())
                    pct = _pct_diferencia(x, y)
                    if pct is not None and pct <= pct_max:
                        candidatos.append(([a], list(grupo_s), f"Diferencia {_fmt_ar(y - x)} ({_fmt_ar(pct)}%) - grupo"))
        if len(libres_a) <= MAX_POOL_GRUPO_ERROR:
            for s in libres_s:
                for grupo_a in combinations(libres_a, k):
                    x, y = float(imp_a.loc[list(grupo_a)].sum()), float(imp_s.loc[s])
                    pct = _pct_diferencia(x, y)
                    if pct is not None and pct <= pct_max:
                        candidatos.append((list(grupo_a), [s], f"Diferencia {_fmt_ar(y - x)} ({_fmt_ar(pct)}%) - grupo"))
        _aceptar(candidatos)

    return elegidos


def armar_resultados(
    df_arca: pd.DataFrame,
    df_sistema: pd.DataFrame,
    matches: list,
    excluidos_arca: set | None = None,
    excluidos_sistema: set | None = None,
):
    """
    Arma las hojas del cruce a partir de los matches de cruzar_impuestos.

    Retorna:
        (df_match_sistema, df_match_arca, df_falta_sistema, df_falta_arca)
        - df_falta_sistema: líneas del organismo sin match
        - df_falta_arca: líneas del sistema sin match
    """
    cols_extra = ["id_match", "match_tipo", "match_score"]
    filas_sistema, filas_arca = [], []
    for id_match, (a_lista, s_lista, tipo, score) in enumerate(matches, start=1):
        for df, lista, filas in ((df_sistema, s_lista, filas_sistema), (df_arca, a_lista, filas_arca)):
            for i in lista:
                fila = df.loc[i].copy()
                fila["id_match"] = id_match
                fila["match_tipo"] = tipo
                fila["match_score"] = score
                filas.append(fila)

    def _df(filas, df):
        if not filas:
            return pd.DataFrame(columns=list(df.columns) + cols_extra)
        out = pd.DataFrame(filas).reset_index(drop=True)
        return out[[c for c in out.columns if c not in cols_extra] + cols_extra]

    usados_a = {i for a_lista, _, _, _ in matches for i in a_lista} | set(excluidos_arca or ())
    usados_s = {i for _, s_lista, _, _ in matches for i in s_lista} | set(excluidos_sistema or ())

    return (
        _df(filas_sistema, df_sistema),
        _df(filas_arca, df_arca),
        df_arca.loc[[i for i in df_arca.index if i not in usados_a]].reset_index(drop=True),
        df_sistema.loc[[i for i in df_sistema.index if i not in usados_s]].reset_index(drop=True),
    )


# ─────────────────────────────────────────────
# REVISAR Y NETEOS (sobre los faltantes del cruce)
# ─────────────────────────────────────────────

SUF_SISTEMA = " SIS"
SEPARADOR = " "


def es_separador(encabezado) -> bool:
    """Columna separadora en blanco de Revisar_Comprobante (encabezado vacío)."""
    return encabezado is None or str(encabezado).strip() == ""


def quitar_sufijo(encabezado, sufijos) -> str:
    """Encabezado sin el sufijo de lado (' AGIP', ' ARB', ' SIS'), para elegir el formato."""
    texto = str(encabezado).strip()
    for suf in sufijos:
        if texto.endswith(suf):
            return texto[: -len(suf)].strip()
    return texto


def tabla_revisar_comprobante(
    df_arca: pd.DataFrame,
    df_sistema: pd.DataFrame,
    revisar: list,
    suf_organismo: str = " AGIP",
    suf_sistema: str = SUF_SISTEMA,
) -> pd.DataFrame:
    """
    Arma la hoja de comprobantes a revisar (mismo comprobante con importe
    distinto, o imputado a otro CUIT): 'Comentario' en la primera columna,
    después las columnas del organismo (sufijo suf_organismo), una columna
    separadora en blanco y las del sistema (sufijo suf_sistema).
    """
    cols_arca = [f"{str(c).strip()}{suf_organismo}" for c in df_arca.columns]
    cols_sistema = [f"{str(c).strip()}{suf_sistema}" for c in df_sistema.columns]
    columnas = ["Comentario"] + cols_arca + [SEPARADOR] + cols_sistema
    vacio_arca = [None] * len(df_arca.columns)
    vacio_sistema = [None] * len(df_sistema.columns)
    filas = [
        [comentario]
        + (vacio_arca if a is None else list(df_arca.loc[a]))
        + [None]
        + (vacio_sistema if s is None else list(df_sistema.loc[s]))
        for a, s, comentario in revisar
    ]
    return pd.DataFrame(filas, columns=columnas)


def netear_faltantes(
    df: pd.DataFrame,
    col_importe: str,
    col_fecha: str | None,
    col_nombre: str | None = None,
    tolerancia_dias: int = 31,
    tolerancia_importe: float = 0.01,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Saca de los faltantes los pares de líneas del mismo proveedor que se
    cancelan entre sí (una positiva y una negativa por el mismo importe)
    con fechas a no más de tolerancia_dias de distancia (31: dentro del
    período). Por ejemplo, una factura y la nota de crédito que la anula. Si el archivo no trae fecha
    (col_fecha None), alcanza con el mismo proveedor y el mismo importe.

    El proveedor se identifica por CUIT; si la línea no tiene CUIT, por
    col_nombre. Para cada línea negativa se elige la positiva de fecha más
    cercana.

    Retorna:
        (df sin los pares neteados, df con los pares y su 'id_neteo')
    """
    df = df.reset_index(drop=True)
    vacio = df.iloc[0:0].assign(id_neteo=pd.Series(dtype="int64"))
    if df.empty or col_importe not in df.columns:
        return df, vacio
    usar_fecha = col_fecha is not None
    if usar_fecha and col_fecha not in df.columns:
        return df, vacio

    col_cuit = next(
        (c for c in df.columns if str(c).replace(".", "").strip().upper() == "CUIT"),
        None
    )

    def _clave(i):
        if col_cuit is not None:
            cuit = re.sub(r"\D", "", _texto(df.loc[i, col_cuit]))
            if cuit:
                return cuit
        if col_nombre is not None and col_nombre in df.columns and _texto(df.loc[i, col_nombre]):
            return re.sub(r"\s+", "", _texto(df.loc[i, col_nombre])).upper()
        return ""

    claves = {i: _clave(i) for i in df.index}
    importes = pd.to_numeric(df[col_importe], errors="coerce")
    if usar_fecha:
        fechas = pd.to_datetime(df[col_fecha], errors="coerce", dayfirst=True)

    def _dias(pos, neg):
        return abs((fechas.loc[pos] - fechas.loc[neg]).days) if usar_fecha else 0

    usados = set()
    pares = []
    for neg in df.index:
        if importes.loc[neg] >= 0 or not claves[neg]:
            continue
        if usar_fecha and pd.isna(fechas.loc[neg]):
            continue
        candidatos = [
            pos for pos in df.index
            if pos not in usados
            and importes.loc[pos] > 0
            and claves[pos] == claves[neg]
            and abs(importes.loc[pos] + importes.loc[neg]) <= tolerancia_importe
            and (not usar_fecha or (pd.notna(fechas.loc[pos]) and _dias(pos, neg) <= tolerancia_dias))
        ]
        if not candidatos:
            continue
        pos = min(candidatos, key=lambda i: (_dias(i, neg), i))
        usados.update([pos, neg])
        pares.append((pos, neg))

    filas = []
    for id_neteo, (pos, neg) in enumerate(pares, start=1):
        for i in (pos, neg):
            fila = df.loc[i].copy()
            fila["id_neteo"] = id_neteo
            filas.append(fila)

    df_neteos = pd.DataFrame(filas).reset_index(drop=True) if filas else vacio
    df_restante = df.loc[[i for i in df.index if i not in usados]].reset_index(drop=True)
    return df_restante, df_neteos


def separar_diferencias(
    df_falta_sistema: pd.DataFrame,
    df_falta_arca: pd.DataFrame,
    *,
    col_cuit_arca: str,
    col_importe_arca: str,
    col_nombre_arca: str | None,
    col_cuit_sistema: str = "CUIT",
    col_importe_sistema: str = "Importe",
    col_nombre_sistema: str | None = "Tercero",
    etiqueta: str = "AGIP",
    score_nombre_min: int = 70,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """
    Marca los proveedores (por CUIT) que tienen líneas sin match de ambos
    lados: el organismo informa y el sistema registró, pero los importes no
    cierran. Como ningún comprobante coincide (esos ya fueron a
    Revisar_Comprobante), lo normal es que falten de verdad de los dos
    lados, así que las líneas siguen en los faltantes con 'id_revisar' y el
    resumen por proveedor queda solo como informativo. Una línea del sistema
    sin CUIT se asigna al proveedor del organismo de nombre más parecido
    (score >= score_nombre_min).

    df_falta_sistema son líneas del organismo y df_falta_arca líneas del
    sistema.

    Retorna:
        - df_falta_sistema y df_falta_arca con la columna 'id_revisar'
          (vacía si el proveedor no falta de ambos lados)
        - df_revisar: una fila por proveedor con 'Importe Sistema',
          'Monto <etiqueta>', 'Diferencia' (Sistema - organismo) y
          'Comentario' ('Dif: Registrado de Más' / 'Dif: Registrado de Menos')
    """
    col_monto = f"Monto {etiqueta}"
    col_lineas = f"Líneas {etiqueta}"
    cols_revisar = [
        "id_revisar", "CUIT", "Tercero", "Razon Social",
        "Líneas Sistema", "Importe Sistema", col_lineas, col_monto,
        "Diferencia", "Comentario",
    ]
    vacio = (df_falta_sistema, df_falta_arca, pd.DataFrame(columns=cols_revisar))
    if df_falta_sistema.empty or df_falta_arca.empty:
        return vacio

    cuit_arca = normalizar_cuit(df_falta_sistema[col_cuit_arca])
    cuit_sistema = normalizar_cuit(df_falta_arca[col_cuit_sistema])

    # Líneas del sistema sin CUIT: proveedor del organismo por nombre
    if col_nombre_arca and col_nombre_sistema:
        nombres_arca = {}
        for i, cuit in cuit_arca.items():
            nombre = _texto(df_falta_sistema.loc[i, col_nombre_arca])
            if cuit and nombre:
                nombres_arca.setdefault(cuit, _nombre_comparable(nombre))
        for i in cuit_sistema.index[cuit_sistema == ""]:
            nombre = _texto(df_falta_arca.loc[i, col_nombre_sistema])
            if not nombre or not nombres_arca:
                continue
            puntajes = {
                cuit: fuzz.token_sort_ratio(_nombre_comparable(nombre), nombre_a)
                for cuit, nombre_a in nombres_arca.items()
            }
            mejor = max(puntajes, key=puntajes.get)
            if puntajes[mejor] >= score_nombre_min:
                cuit_sistema.loc[i] = mejor

    cuits_ambos = [c for c in pd.unique(cuit_sistema) if c and c in set(cuit_arca)]
    if not cuits_ambos:
        return vacio

    def _primer_nombre(lineas, col):
        if col is None or col not in lineas.columns:
            return ""
        nombres = [_texto(v) for v in lineas[col] if _texto(v)]
        return nombres[0] if nombres else ""

    filas_revisar = []
    id_s = pd.Series(pd.NA, index=df_falta_arca.index, dtype="Int64")
    id_a = pd.Series(pd.NA, index=df_falta_sistema.index, dtype="Int64")
    for id_revisar, cuit in enumerate(cuits_ambos, start=1):
        lineas_s = df_falta_arca[cuit_sistema == cuit]
        lineas_a = df_falta_sistema[cuit_arca == cuit]

        importe_s = round(pd.to_numeric(lineas_s[col_importe_sistema], errors="coerce").sum(), 2)
        monto_a = round(pd.to_numeric(lineas_a[col_importe_arca], errors="coerce").sum(), 2)
        diferencia = round(importe_s - monto_a, 2)
        if diferencia > 0:
            comentario = "Dif: Registrado de Más"
        elif diferencia < 0:
            comentario = "Dif: Registrado de Menos"
        else:
            comentario = "Sin diferencia"

        filas_revisar.append({
            "id_revisar": id_revisar,
            "CUIT": cuit,
            "Tercero": _primer_nombre(lineas_s, col_nombre_sistema),
            "Razon Social": _primer_nombre(lineas_a, col_nombre_arca),
            "Líneas Sistema": len(lineas_s),
            "Importe Sistema": importe_s,
            col_lineas: len(lineas_a),
            col_monto: monto_a,
            "Diferencia": diferencia,
            "Comentario": comentario,
        })
        id_s[cuit_sistema == cuit] = id_revisar
        id_a[cuit_arca == cuit] = id_revisar

    return (
        df_falta_sistema.assign(id_revisar=id_a).reset_index(drop=True),
        df_falta_arca.assign(id_revisar=id_s).reset_index(drop=True),
        pd.DataFrame(filas_revisar, columns=cols_revisar),
    )


def revisar_faltantes(
    df_falta_sistema: pd.DataFrame,
    df_falta_arca: pd.DataFrame,
    *,
    col_cuit_arca: str,
    col_importe_arca: str,
    col_fecha_arca: str | None,
    col_nombre_arca: str | None,
    col_fecha_sistema: str | None = "Fecha",
    col_cuit_sistema: str = "CUIT",
    col_importe_sistema: str = "Importe",
    col_nombre_sistema: str | None = "Tercero",
    etiqueta: str = "AGIP",
    df_revisar_comprobante: pd.DataFrame | None = None,
    score_nombre_min: int = 70,
):
    """
    Mismo tratamiento de los faltantes para todos los módulos de impuestos:
    1. Netea, de cada lado, la factura y la nota de crédito del mismo
       proveedor que se cancelan entre sí.
    2. Marca con 'id_revisar' los proveedores con faltantes de ambos lados
       (resumen en Revisar_Proveedor); las líneas siguen en los faltantes.

    df_falta_sistema son líneas del organismo y df_falta_arca líneas del
    sistema.

    Retorna:
        (df_falta_sistema, df_falta_arca, hojas, stats)
        - hojas: dict nombre de hoja -> DataFrame con Revisar y Neteos (solo
          las que tienen filas)
        - stats: 'revisar_comprobante', 'revisar_proveedor', 'neteos'
    """
    df_falta_arca, df_neteos_sistema = netear_faltantes(
        df_falta_arca, col_importe=col_importe_sistema, col_fecha=col_fecha_sistema, col_nombre=col_nombre_sistema
    )
    df_falta_sistema, df_neteos_arca = netear_faltantes(
        df_falta_sistema, col_importe=col_importe_arca, col_fecha=col_fecha_arca, col_nombre=col_nombre_arca
    )

    df_falta_sistema, df_falta_arca, df_revisar = separar_diferencias(
        df_falta_sistema, df_falta_arca,
        col_cuit_arca=col_cuit_arca, col_importe_arca=col_importe_arca, col_nombre_arca=col_nombre_arca,
        col_cuit_sistema=col_cuit_sistema, col_importe_sistema=col_importe_sistema,
        col_nombre_sistema=col_nombre_sistema, etiqueta=etiqueta, score_nombre_min=score_nombre_min,
    )

    if df_revisar_comprobante is None:
        df_revisar_comprobante = pd.DataFrame()

    hojas = {
        "Revisar_Comprobante": df_revisar_comprobante,
        "Revisar_Proveedor": df_revisar,
        "Neteos_Sistema": df_neteos_sistema,
        f"Neteos_{etiqueta}": df_neteos_arca,
    }
    hojas = {nombre: df for nombre, df in hojas.items() if not df.empty}

    stats = {
        "revisar_comprobante": len(df_revisar_comprobante),
        "revisar_proveedor": len(df_revisar),
        "neteos": len(df_neteos_sistema) + len(df_neteos_arca),
    }
    return df_falta_sistema, df_falta_arca, hojas, stats
