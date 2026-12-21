"""
Reporting: actualización semanal del Status de Gastos de cada sociedad.

Parte del último status auditado (con las imputaciones manuales) y de la nueva
bajada del sistema, y devuelve el mismo libro con:
- los renglones existentes actualizados con los datos del sistema, sin tocar
  Almacén, Económico, UN, fórmulas ni ajustes manuales;
- las altas agregadas al final, clasificadas y con la fecha de incorporación;
- los documentos que desaparecieron de la bajada conservados y señalados;
- las tablas dinámicas extendidas a las filas nuevas (se recalculan al abrir);
- un bloque nuevo en REVISION con el control de la actualización.

Se edita el libro base con openpyxl en vez de regenerarlo, para conservar
formatos, fórmulas, tablas dinámicas y pestañas manuales (Almacenes de Ronda).
"""

import re
import unicodedata
from copy import copy
from datetime import date, datetime
from io import BytesIO

import openpyxl
from openpyxl.formula.translate import Translator
from openpyxl.styles import Font, PatternFill

from manuales_cuentas import (
    ALMACEN_UN,
    CUENTAS_AMBIGUAS,
    MANUAL_ECONOMICO,
    REFERENCIA_ECONOMICO,
)

SOCIEDADES = ["ERSA", "EASA", "9DD", "RONDA"]
PENDIENTE = "pendiente clasificación"

# Columnas A:W de la bajada del sistema (por posición: hay dos "%Dto").
COLUMNAS_SISTEMA = [
    "Serie", "Número", "Su factura", "Fecha", "Nombre", "%Dto", "%Dto PP",
    "Suma Dtos", "Base Imponible", "Impuestos", "Contrapartida Compra",
    "Serie Alb", "Número Alb", "Linea", "Referencia", "Descripción", "Talla",
    "Color", "Uds.", "Precio", "%Dto", "Total", "Almacén",
]
(C_SERIE, C_NUMERO, C_FACTURA, C_FECHA, C_NOMBRE, _, _, _, _, _, C_CUENTA,
 C_SERIE_ALB, C_NUMERO_ALB, C_LINEA, C_REFERENCIA, C_DESCRIPCION, _, _,
 C_UDS, C_PRECIO, _, C_TOTAL, C_ALMACEN) = range(23)

AMARILLO = PatternFill("solid", fgColor="FFF2CC")
GRIS = PatternFill("solid", fgColor="C0C0C0")
FMT_IMPORTE = "#,##0.00"
FMT_FECHA = "dd/mm/yyyy"


# ───────────────────────────── NORMALIZACIÓN ─────────────────────────────

def _sin_tildes(s):
    return "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c))


def _enc(v):
    """Encabezado comparable: sin tildes, minúsculas, sin espacios extra."""
    return re.sub(r"\s+", " ", _sin_tildes(str(v or "")).strip().lower())


def _txt(v):
    if v is None:
        return ""
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    return re.sub(r"\s+", " ", str(v)).strip()


def _cuenta(v):
    """La cuenta viene como texto en la bajada y a veces como número en la base."""
    return _txt(v)


def _num(v):
    try:
        return round(float(v), 2)
    except (TypeError, ValueError):
        return 0.0


def _comparable(v):
    """Valor para decidir si un campo del sistema cambió (5121000009 == '5121000009')."""
    if v is None or (isinstance(v, str) and not v.strip()):
        return ""
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, (int, float)):
        return round(float(v), 2)
    s = _txt(v)
    try:
        return round(float(s), 2) if re.fullmatch(r"-?\d+(\.\d+)?", s) else s
    except ValueError:
        return s


def _es_formula(v):
    return isinstance(v, str) and v.startswith("=")


def _valor_formula(formula):
    """Evalúa fórmulas puramente aritméticas (=-10487*60) cuando no hay valor cacheado."""
    expr = formula.lstrip("=+").replace(",", ".")
    if re.fullmatch(r"[\d\s.+\-*/()]+", expr):
        try:
            return float(eval(expr, {"__builtins__": {}}, {}))  # solo dígitos y operadores
        except Exception:
            return None
    return None


# ───────────────────────────── CARGA ─────────────────────────────

def _leer_bytes(archivo):
    if hasattr(archivo, "getvalue"):
        return archivo.getvalue()
    if hasattr(archivo, "read"):
        return archivo.read()
    with open(archivo, "rb") as f:
        return f.read()


def _hoja_detalle(wb):
    """La hoja de detalle es la que tiene 'Contrapartida Compra' y 'Económico' en la fila 1."""
    for ws in wb.worksheets:
        encabezados = [_enc(c.value) for c in ws[1]]
        if "contrapartida compra" in encabezados and "economico" in encabezados:
            return ws
    return None


def _hoja_resumen(wb, detalle):
    for ws in wb.worksheets:
        if ws is not detalle and getattr(ws, "_pivots", None):
            return ws
    for ws in wb.worksheets:
        if _enc(ws.title) == "resumen":
            return ws
    return None


def _columnas_extra(ws):
    """Posición (0-based) de las columnas manuales a partir de la fila de encabezados."""
    cols = {}
    for i, c in enumerate(ws[1]):
        e = _enc(c.value)
        if e == "economico":
            cols["economico"] = i
        elif e == "un":
            cols["un"] = i
        elif e.startswith("bajada de incorporacion"):
            cols["incorporacion"] = i
        elif e == "nuevos":
            cols["nuevos"] = i
    return cols


def _ultima_fila_datos(ws):
    for r in range(ws.max_row, 1, -1):
        if any(ws.cell(r, c).value not in (None, "") for c in (C_SERIE + 1, C_NUMERO + 1, C_FACTURA + 1)):
            return r
    return 1


def cargar_bajada(archivo):
    """Renglones de detalle de la bajada (sin la fila de total general)."""
    wb = openpyxl.load_workbook(BytesIO(_leer_bytes(archivo)), data_only=True, read_only=True)
    for ws in wb.worksheets:
        filas = list(ws.iter_rows(values_only=True))
        for h, fila in enumerate(filas[:10]):
            if "contrapartida compra" in [_enc(v) for v in fila]:
                encabezado = [_enc(v) for v in fila[:23]]
                esperado = [_enc(v) for v in COLUMNAS_SISTEMA]
                if encabezado != esperado:
                    raise ValueError(
                        "La bajada no tiene las columnas esperadas (Serie … Total, Almacén) en el orden del sistema."
                    )
                renglones = []
                for n, f in enumerate(filas[h + 1:], start=h + 2):
                    f = list(f[:23]) + [None] * (23 - len(f[:23]))
                    if not any(_txt(f[i]) for i in (C_SERIE, C_NUMERO, C_FACTURA)):
                        continue  # fila de total general o vacía
                    renglones.append({"fila": n, "v": f})
                return renglones
    raise ValueError("No encontré en la bajada una hoja con la columna 'Contrapartida Compra'.")


def leer_ventas(archivo_base):
    """
    Celdas de venta bruta editables del RESUMEN (constantes, no fórmulas), para
    que la página las muestre. Devuelve (lista de {celda, unidad, valor}, título).
    """
    wb = openpyxl.load_workbook(BytesIO(_leer_bytes(archivo_base)))
    det = _hoja_detalle(wb)
    res = _hoja_resumen(wb, det) if det else None
    if res is None:
        return [], None
    col_vb = None
    for c in res[1]:
        if c.value and re.match(r"^(vb|ventas brutas)\b", _enc(c.value)):
            col_vb = c.column
            break
    if col_vb is None:
        return [], None
    ventas = []
    for r in range(2, min(res.max_row, 40) + 1):
        unidad = res.cell(r, col_vb + 2).value
        valor = res.cell(r, col_vb).value
        if not unidad or re.match(r"^(sub)?total", _enc(unidad)):
            continue
        if _es_formula(valor):
            # Sumas cargadas a mano (=36240000+10577500) sí son ventas; las que
            # referencian otras celdas (subtotales) no.
            valor = _valor_formula(valor)
            if valor is None:
                continue
        ventas.append({"celda": res.cell(r, col_vb).coordinate, "unidad": str(unidad), "valor": valor})
    return ventas, res.cell(1, col_vb).value


# ───────────────────────────── CLASIFICACIÓN ─────────────────────────────

def _historial(filas_base):
    """(cuenta, referencia) → Económico, cuando la base lo imputó siempre igual."""
    vistos = {}
    for f in filas_base:
        eco = _txt(f["eco"])
        if not eco or _enc(eco) == _enc(PENDIENTE):
            continue
        clave = (_cuenta(f["v"][C_CUENTA]), _txt(f["v"][C_REFERENCIA]).upper())
        vistos.setdefault(clave, set()).add(eco)
    return {k: next(iter(v)) for k, v in vistos.items() if len(v) == 1}


def clasificar(renglon, sociedad, historial):
    """Devuelve (Económico, origen, motivo si queda pendiente)."""
    cuenta = _cuenta(renglon[C_CUENTA])
    ref = _txt(renglon[C_REFERENCIA]).upper()
    por_ref = REFERENCIA_ECONOMICO.get(sociedad, {})
    if ref in por_ref:
        return por_ref[ref], "manual (referencia)", ""
    # El manual por cuenta manda sobre el historial: si no, una imputación vieja
    # del status (p. ej. "RRPP Enter" en 5180100001) se arrastra a las altas.
    manual = MANUAL_ECONOMICO.get(sociedad, {})
    if cuenta in manual:
        return manual[cuenta], "manual (cuenta)", ""
    if (cuenta, ref) in historial:
        return historial[(cuenta, ref)], "historial del status", ""
    if not cuenta:
        return PENDIENTE, "", "sin cuenta contrapartida"
    ambigua = CUENTAS_AMBIGUAS.get(sociedad, {}).get(cuenta)
    if ambigua:
        return PENDIENTE, "", "manual ambiguo: " + " / ".join(ambigua)
    return PENDIENTE, "", "cuenta sin manual"


# ───────────────────────────── CRUCE ─────────────────────────────

def _clave_exacta(v):
    return tuple(_txt(v[i]) for i in (C_SERIE, C_NUMERO, C_SERIE_ALB, C_NUMERO_ALB, C_LINEA))


def _clave_renumerado(v):
    """Mismo renglón aunque cambie la numeración interna (caso 9DD 0007-00002569)."""
    return (_txt(v[C_NOMBRE]).upper(), _txt(v[C_FACTURA]), _comparable(v[C_FECHA]), _txt(v[C_LINEA]),
            _txt(v[C_REFERENCIA]).upper(), _num(v[C_UDS]), _num(v[C_PRECIO]), _num(v[C_TOTAL]))


def _clave_parcial(v):
    """Mismo documento y línea con algún importe o dato cambiado."""
    return (_txt(v[C_NOMBRE]).upper(), _txt(v[C_FACTURA]), _txt(v[C_LINEA]), _txt(v[C_REFERENCIA]).upper())


PASOS_CRUCE = [
    ("exacto", _clave_exacta),
    ("cambio de numeración", _clave_renumerado),
    ("coincidencia parcial", _clave_parcial),
]


def cruzar(filas_base, renglones_bajada):
    """
    Cruce encadenado uno a uno. Cada paso trabaja solo con lo que quedó sin
    pareja en el anterior. Devuelve (pares [(i_base, j_bajada, criterio)],
    base sin pareja, bajada sin pareja).
    """
    libres_b = set(range(len(filas_base)))
    libres_n = set(range(len(renglones_bajada)))
    pares = []
    for criterio, clave in PASOS_CRUCE:
        idx_n = {}
        for j in sorted(libres_n):
            idx_n.setdefault(clave(renglones_bajada[j]["v"]), []).append(j)
        for i in sorted(libres_b):
            k = clave(filas_base[i]["v"])
            if idx_n.get(k):
                j = idx_n[k].pop(0)
                pares.append((i, j, criterio))
                libres_b.discard(i)
                libres_n.discard(j)
    return pares, sorted(libres_b), sorted(libres_n)


# ───────────────────────────── ESCRITURA ─────────────────────────────

def _copiar_estilo(origen, destino):
    if origen.has_style:
        destino._style = copy(origen._style)


def _reemplazar_fecha_titulo(texto, fecha):
    return re.sub(r"\bAL \d{1,2}-\d{1,2}-\d{2,4}", f"AL {fecha:%d-%m-%y}", texto)


def _extender_tablas_dinamicas(wb, detalle, ultima_fila):
    n = 0
    for ws in wb.worksheets:
        for pv in getattr(ws, "_pivots", []):
            fuente = pv.cache.cacheSource.worksheetSource
            if fuente is None or (fuente.sheet and fuente.sheet != detalle.title):
                continue
            if fuente.ref:
                fuente.ref = re.sub(r"(\D+)\d+$", rf"\g<1>{ultima_fila}", fuente.ref)
                pv.cache.refreshOnLoad = True
                n += 1
    return n


def _escribir_bloque(ws, fila, titulo, encabezados, filas, formatos=None):
    """Escribe una sección de REVISION y devuelve la próxima fila libre."""
    ws.cell(fila, 1, titulo).font = Font(bold=True)
    fila += 1
    for c, h in enumerate(encabezados, start=1):
        celda = ws.cell(fila, c, h)
        celda.font = Font(bold=True)
        celda.fill = GRIS
    fila += 1
    if not filas:
        ws.cell(fila, 1, "Sin casos")
        return fila + 2
    for f in filas:
        for c, v in enumerate(f, start=1):
            celda = ws.cell(fila, c, v)
            if formatos and formatos.get(c):
                celda.number_format = formatos[c]
        fila += 1
    return fila + 1


# ───────────────────────────── PIPELINE ─────────────────────────────

def correr_reporting(archivo_base, archivo_bajada, sociedad, fecha_corte,
                     ventas=None, primera_del_mes=False):
    """
    archivo_base: último status auditado (o, si primera_del_mes, el status del
        mes anterior, que solo se usa como formato y como historial de imputaciones).
    archivo_bajada: bajada del sistema del corte.
    sociedad: ERSA, EASA, 9DD o RONDA (elige el manual).
    fecha_corte: date del corte; va en "Bajada de incorporación" y en los títulos.
    ventas: {celda del RESUMEN: venta bruta} solo con los valores que cambian.
    Devuelve (bytes_xlsx, stats).
    """
    sociedad = sociedad.upper()
    if sociedad not in SOCIEDADES:
        raise ValueError(f"Sociedad desconocida: {sociedad}")
    if isinstance(fecha_corte, datetime):
        fecha_corte = fecha_corte.date()
    avisos = []

    datos_base = _leer_bytes(archivo_base)
    wb = openpyxl.load_workbook(BytesIO(datos_base))
    wb_valores = openpyxl.load_workbook(BytesIO(datos_base), data_only=True)
    det = _hoja_detalle(wb)
    if det is None:
        raise ValueError(
            "El status base no tiene una hoja con las columnas 'Contrapartida Compra' y 'Económico'. "
            "Tiene que ser el último status auditado, no una bajada del sistema."
        )
    det_val = wb_valores[det.title]
    cols = _columnas_extra(det)
    resumen = _hoja_resumen(wb, det)

    # Sociedad del archivo: los títulos dicen "TOTAL GASTOS ERSA AL ..." / "CONTROL ... RONDA".
    textos = " ".join(str(c.value) for ws in wb.worksheets for c in ws[1] if isinstance(c.value, str)).upper()
    otras = [s for s in SOCIEDADES if s != sociedad and re.search(rf"\b{s}\b", textos)]
    if otras and not re.search(rf"\b{sociedad}\b", textos):
        raise ValueError(f"El status base parece de {', '.join(otras)}, no de {sociedad}.")

    # ── Base
    ultima = _ultima_fila_datos(det)
    filas_base = []
    for r in range(2, ultima + 1):
        v = [det.cell(r, c + 1).value for c in range(23)]
        if not any(_txt(v[i]) for i in (C_SERIE, C_NUMERO, C_FACTURA)):
            continue
        vv = [det_val.cell(r, c + 1).value for c in range(23)]
        total = vv[C_TOTAL]
        if total is None and _es_formula(v[C_TOTAL]):
            total = _valor_formula(v[C_TOTAL])
        filas_base.append({
            "fila": r, "v": [vv[i] if _es_formula(v[i]) else v[i] for i in range(23)],
            "crudo": v, "total": _num(total),
            "eco": det.cell(r, cols["economico"] + 1).value,
        })

    historial = _historial(filas_base)
    if not primera_del_mes and filas_base:
        sin_eco = sum(1 for f in filas_base if not _txt(f["eco"]))
        if sin_eco == len(filas_base):
            raise ValueError(
                "El status base no tiene ninguna imputación en Económico. "
                "Subí el último status auditado con las correcciones manuales."
            )
        if sin_eco:
            avisos.append(f"El status base tiene {sin_eco} renglones con Económico vacío: se dejaron como estaban.")

    # ── Bajada
    bajada = cargar_bajada(archivo_bajada)
    if not bajada:
        raise ValueError("La bajada no tiene renglones de detalle.")
    total_bajada = round(sum(_num(r["v"][C_TOTAL]) for r in bajada), 2)

    fecha_max_base = max((f["v"][C_FECHA] for f in filas_base if isinstance(f["v"][C_FECHA], datetime)), default=None)
    fecha_max_baj = max((r["v"][C_FECHA] for r in bajada if isinstance(r["v"][C_FECHA], datetime)), default=None)
    if not primera_del_mes and fecha_max_base and fecha_max_baj and fecha_max_baj < fecha_max_base:
        avisos.append("La bajada tiene documentos más viejos que la base: revisá que sea la bajada nueva.")

    if primera_del_mes:
        # El status anterior solo aporta formato e historial: se vacía el detalle.
        estilo_fila = [copy(det.cell(2, c)._style) for c in range(1, det.max_column + 1)]
        formulas_fila = {c: det.cell(2, c).value for c in range(1, det.max_column + 1)
                         if c > 23 and _es_formula(det.cell(2, c).value)}
        det.delete_rows(2, det.max_row)
        if "REVISION" in wb.sheetnames:
            del wb["REVISION"]
        pares, ausentes, nuevos = [], [], list(range(len(bajada)))
        filas_base_vigentes = []
        siguiente = 2
    else:
        estilo_fila = [copy(det.cell(ultima, c)._style) for c in range(1, det.max_column + 1)]
        formulas_fila = {c: det.cell(ultima, c).value for c in range(1, det.max_column + 1)
                         if c > 23 and _es_formula(det.cell(ultima, c).value)}
        pares, ausentes, nuevos = cruzar(filas_base, bajada)
        filas_base_vigentes = filas_base
        siguiente = ultima + 1
        if len(ausentes) > 0.2 * len(filas_base):
            avisos.append(
                f"{len(ausentes)} de {len(filas_base)} renglones de la base no están en la bajada: "
                "revisá que la bajada sea de la misma sociedad y período."
            )

    # ── Actualizar existentes
    cambios, almacenes, formulas_conservadas = [], [], []
    por_criterio = {}
    for i, j, criterio in pares:
        fb, rn = filas_base_vigentes[i], bajada[j]
        por_criterio[criterio] = por_criterio.get(criterio, 0) + 1
        r = fb["fila"]
        for c in range(23):
            nuevo = rn["v"][c]
            crudo = fb["crudo"][c]
            if c == C_ALMACEN:
                if _comparable(crudo) != _comparable(nuevo):
                    almacenes.append([r, rn["fila"], _txt(rn["v"][C_NOMBRE]), _txt(rn["v"][C_FACTURA]),
                                      _txt(crudo), _txt(nuevo)])
                continue
            if _es_formula(crudo):
                if _comparable(fb["v"][c]) != _comparable(nuevo):
                    formulas_conservadas.append([r, det.cell(r, c + 1).coordinate, crudo, nuevo])
                continue
            if _comparable(crudo) != _comparable(nuevo):
                det.cell(r, c + 1).value = nuevo
                cambios.append([r, rn["fila"], _txt(rn["v"][C_NOMBRE]), _txt(rn["v"][C_FACTURA]),
                                COLUMNAS_SISTEMA[c], crudo, nuevo, criterio])

    # ── Altas
    altas, pendientes, pendientes_un = [], [], []
    mapa_un = ALMACEN_UN.get(sociedad, {})
    codigos_almacenes = None
    if "Almacenes" in wb.sheetnames:
        codigos_almacenes = {_txt(c.value) for c in wb["Almacenes"]["A"][1:] if c.value}
    if "nuevos" in cols:
        for r in range(2, siguiente):
            det.cell(r, cols["nuevos"] + 1).value = None
    fila_modelo = siguiente - 1 if siguiente > 2 else None
    for j in nuevos:
        rn = bajada[j]
        r = siguiente
        siguiente += 1
        for c in range(1, det.max_column + 1):
            if c - 1 < len(estilo_fila):
                det.cell(r, c)._style = copy(estilo_fila[c - 1])
        for c in range(23):
            det.cell(r, c + 1).value = rn["v"][c]
        eco, origen, motivo = clasificar(rn["v"], sociedad, historial)
        celda_eco = det.cell(r, cols["economico"] + 1)
        celda_eco.value = eco
        if eco == PENDIENTE:
            celda_eco.fill = AMARILLO
            pendientes.append([r, _txt(rn["v"][C_NOMBRE]), _txt(rn["v"][C_FACTURA]), _cuenta(rn["v"][C_CUENTA]),
                               _txt(rn["v"][C_REFERENCIA]), _txt(rn["v"][C_DESCRIPCION]), motivo,
                               _num(rn["v"][C_TOTAL])])
        # Columnas con fórmula en el último renglón (UN de Ronda con BUSCARV): se trasladan.
        for c, f in formulas_fila.items():
            origen_coord = det.cell(fila_modelo or 2, c).coordinate if fila_modelo else det.cell(2, c).coordinate
            det.cell(r, c).value = Translator(f, origin=origen_coord).translate_formula(det.cell(r, c).coordinate)
        un = ""
        if "un" in cols and (cols["un"] + 1) not in formulas_fila:
            un = mapa_un.get(_txt(rn["v"][C_ALMACEN]), PENDIENTE)
            celda_un = det.cell(r, cols["un"] + 1)
            celda_un.value = un
            if un == PENDIENTE:
                celda_un.fill = AMARILLO
                pendientes_un.append([r, _txt(rn["v"][C_NOMBRE]), _txt(rn["v"][C_FACTURA]),
                                      _txt(rn["v"][C_ALMACEN]), "Almacén sin UN en el manual de " + sociedad])
        elif codigos_almacenes is not None and _txt(rn["v"][C_ALMACEN]) not in codigos_almacenes:
            pendientes_un.append([r, _txt(rn["v"][C_NOMBRE]), _txt(rn["v"][C_FACTURA]),
                                  _txt(rn["v"][C_ALMACEN]), "Código que no está en la pestaña Almacenes"])
        if "incorporacion" in cols:
            celda = det.cell(r, cols["incorporacion"] + 1)
            celda.value = datetime(fecha_corte.year, fecha_corte.month, fecha_corte.day)
            celda.number_format = FMT_FECHA
        if "nuevos" in cols:
            celda = det.cell(r, cols["nuevos"] + 1)
            celda.value = "Nuevo"
            celda.fill = AMARILLO
        altas.append([r, _txt(rn["v"][C_NOMBRE]), _txt(rn["v"][C_FACTURA]), _cuenta(rn["v"][C_CUENTA]),
                      _txt(rn["v"][C_REFERENCIA]), eco, origen or "pendiente",
                      _txt(rn["v"][C_ALMACEN]), un, _num(rn["v"][C_TOTAL])])
    ultima_final = siguiente - 1

    if det.auto_filter.ref:
        det.auto_filter.ref = re.sub(r"(\D+)\d+$", rf"\g<1>{ultima_final}", det.auto_filter.ref)
    tablas = _extender_tablas_dinamicas(wb, det, ultima_final)

    # ── RESUMEN: títulos y ventas
    if resumen is not None:
        for c in resumen[1]:
            if isinstance(c.value, str) and _enc(c.value).startswith("total"):
                c.value = _reemplazar_fecha_titulo(c.value, fecha_corte)
        if ventas:
            for celda, valor in ventas.items():
                resumen[celda].value = valor
            for c in resumen[1]:
                if isinstance(c.value, str) and re.match(r"^(vb|vn) al", _enc(c.value)):
                    c.value = _reemplazar_fecha_titulo(c.value, fecha_corte)
        else:
            avisos.append("No se cargaron ventas nuevas: los porcentajes usan las ventas del corte anterior.")

    # ── Totales y control
    total_base = round(sum(f["total"] for f in filas_base_vigentes), 2)
    total_altas = round(sum(_num(bajada[j]["v"][C_TOTAL]) for j in nuevos), 2)
    total_pares = 0.0
    for i, j, _c in pares:
        fb = filas_base_vigentes[i]
        total_pares += fb["total"] if _es_formula(fb["crudo"][C_TOTAL]) else _num(bajada[j]["v"][C_TOTAL])
    total_ausentes = round(sum(filas_base_vigentes[i]["total"] for i in ausentes), 2)
    total_status = round(total_pares + total_ausentes + total_altas, 2)
    diferencia = round(total_status - total_bajada, 2)
    nc = [bajada[j] for j in nuevos if _num(bajada[j]["v"][C_TOTAL]) < 0]
    if abs(diferencia) > 0.01:
        avisos.append(
            "El status no coincide con la bajada por "
            f"{diferencia:,.2f}".replace(",", "@").replace(".", ",").replace("@", ".")
            + " (fórmulas manuales conservadas y documentos ausentes, detallados en REVISION)."
        )

    # ── REVISION
    rev = wb["REVISION"] if "REVISION" in wb.sheetnames else wb.create_sheet("REVISION")
    fila = rev.max_row + 2 if rev.max_row > 1 else 1
    rev.cell(fila, 1, f"CONTROL DE ACTUALIZACIÓN {sociedad} AL {fecha_corte:%d-%m-%Y}").font = Font(bold=True, size=12)
    fila += 1
    control = [
        ("Renglones status base", 0 if primera_del_mes else len(filas_base)),
        ("Renglones bajada (sin total general)", len(bajada)),
        ("Vinculados exactos", por_criterio.get("exacto", 0)),
        ("Vinculados por cambio de numeración", por_criterio.get("cambio de numeración", 0)),
        ("Vinculados por coincidencia parcial", por_criterio.get("coincidencia parcial", 0)),
        ("Renglones nuevos", len(nuevos)),
        ("Altas clasificadas", len(nuevos) - len(pendientes)),
        ("Pendientes de Económico", len(pendientes)),
        ("Pendientes de UN / almacén", len(pendientes_un)),
        ("Renglones anteriores ausentes", len(ausentes)),
        ("Campos de sistema modificados", len(cambios)),
        ("Almacenes manuales conservados", len(almacenes)),
        ("Fórmulas manuales conservadas", len(formulas_conservadas)),
        ("Renglones finales", ultima_final - 1),
        ("Total status base", total_base),
        ("Importe neto de altas", total_altas),
        ("Total bajada del sistema", total_bajada),
        ("Total status actualizado", total_status),
        ("Diferencia contra sistema", diferencia),
        ("Notas de crédito nuevas (renglones)", len(nc)),
        ("Notas de crédito nuevas (importe)", round(sum(_num(r["v"][C_TOTAL]) for r in nc), 2)),
    ]
    fila = _escribir_bloque(rev, fila, "Resumen", ["Concepto", "Cantidad / Importe"],
                            [list(x) for x in control], {2: FMT_IMPORTE})
    fila = _escribir_bloque(
        rev, fila, "ALTAS DE ESTA BAJADA",
        ["Fila", "Proveedor", "Factura", "Cuenta", "Referencia", "Económico", "Origen", "Almacén", "UN", "Total"],
        altas, {10: FMT_IMPORTE})
    fila = _escribir_bloque(
        rev, fila, "PENDIENTES DE CLASIFICACIÓN",
        ["Fila", "Proveedor", "Factura", "Cuenta", "Referencia", "Descripción", "Motivo", "Total"],
        pendientes, {8: FMT_IMPORTE})
    if "un" in cols or codigos_almacenes is not None:
        fila = _escribir_bloque(rev, fila, "PENDIENTES DE UN / ALMACÉN",
                                ["Fila", "Proveedor", "Factura", "Almacén", "Motivo"], pendientes_un)
    fila = _escribir_bloque(
        rev, fila, "CAMBIOS EN DOCUMENTOS EXISTENTES",
        ["Fila", "Fila bajada", "Proveedor", "Factura", "Campo", "Dato anterior", "Dato actualizado", "Cruce"],
        cambios)
    fila = _escribir_bloque(
        rev, fila, "DOCUMENTOS ANTERIORES AUSENTES EN LA BAJADA (se conservan)",
        ["Fila", "Proveedor", "Factura", "Cuenta", "Económico", "Total"],
        [[filas_base_vigentes[i]["fila"], _txt(filas_base_vigentes[i]["v"][C_NOMBRE]),
          _txt(filas_base_vigentes[i]["v"][C_FACTURA]), _cuenta(filas_base_vigentes[i]["v"][C_CUENTA]),
          _txt(filas_base_vigentes[i]["eco"]), filas_base_vigentes[i]["total"]] for i in ausentes],
        {6: FMT_IMPORTE})
    fila = _escribir_bloque(
        rev, fila, "ALMACENES MANUALES CONSERVADOS",
        ["Fila", "Fila bajada", "Proveedor", "Factura", "Almacén status", "Almacén bajada"], almacenes)
    _escribir_bloque(
        rev, fila, "FÓRMULAS MANUALES CONSERVADAS",
        ["Fila", "Celda", "Fórmula", "Valor en la bajada"], formulas_conservadas)
    for letra, ancho in zip("ABCDEFGHIJ", (38, 34, 16, 14, 18, 30, 26, 14, 18, 16)):
        rev.column_dimensions[letra].width = max(rev.column_dimensions[letra].width or 0, ancho)

    buf = BytesIO()
    wb.save(buf)
    stats = {
        "nombre": f"Status_Gastos_{sociedad}_al_{fecha_corte:%d-%m-%Y}.xlsx",
        "renglones_base": 0 if primera_del_mes else len(filas_base),
        "renglones_bajada": len(bajada),
        "vinculados": len(pares),
        "altas": len(nuevos),
        "clasificadas": len(nuevos) - len(pendientes),
        "pendientes": len(pendientes),
        "pendientes_un": len(pendientes_un),
        "ausentes": len(ausentes),
        "modificados": len(cambios),
        "almacenes_conservados": len(almacenes),
        "formulas_conservadas": len(formulas_conservadas),
        "tablas_dinamicas": tablas,
        "total_status": total_status,
        "total_bajada": total_bajada,
        "diferencia": diferencia,
        "warnings": avisos,
    }
    return buf.getvalue(), stats


def fecha_desde_nombre(nombre):
    """'ersa al 26-11-26.xlsx' → date(2026, 11, 26). None si no hay fecha."""
    m = re.search(r"(\d{1,2})[-_.](\d{1,2})[-_.](\d{2,4})", nombre or "")
    if not m:
        return None
    d, mes, a = (int(x) for x in m.groups())
    a = a + 2000 if a < 100 else a
    try:
        return date(a, mes, d)
    except ValueError:
        return None
