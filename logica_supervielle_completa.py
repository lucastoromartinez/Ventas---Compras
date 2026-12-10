"""
logica_supervielle_completa.py — Conciliación completa Banco Supervielle

Usa el motor de logica_hipotecario_completa (cruce 0 a 19, hoja CC, pendientes
anteriores, retroactivos, foto del mayor, pendientes por persona), como BBVA, y aporta
solo lo propio del banco:

  - Lectura del extracto de Supervielle: una tabla Fecha, Hora, Concepto, Detalle, Débito,
    Crédito, Saldo (hasta mar-26 sin Hora: la Fecha trae la hora). Viene en orden
    descendente y el Saldo de cada renglón es el saldo después del movimiento. No trae
    encabezado con cuenta, empresa ni período.
  - Cuenta: sale del nombre del archivo ("... cta 4513-3.xlsx" -> "Cta 4513-3"); si no,
    del parámetro cuenta. La conciliación anterior trae las dos cuentas en la misma hoja
    ("CTA 4513-3", "CTA 4513-2"): se elige el bloque de esa cuenta.
  - Período: los meses de los movimientos (del día 1 al último del mes). Supervielle cobra
    los gastos del mes el primer día hábil del siguiente, así que cada archivo mensual trae
    pocos movimientos, todos de los primeros días.
  - Categoría por concepto: coberturas y transferencias propias, gastos bancarios
    (comisiones, IVA, percepciones, impuesto a los débitos y créditos, sellos, intereses,
    y sus devoluciones) y transferencias recibidas de terceros (cobranzas).

ERSA tiene la 4513-2 (la que cubre) y la 4513-3 (donde se debitan los gastos, que se
cubren desde la 4513-2 con "Débito/Crédito Cobertura-Transferencia"). Cada cuenta se
concilia por separado, con su mayor y su extracto.

Entrada para la app:
  correr_conciliacion_supervielle(archivo_mayor, archivo_extracto,
                                  archivo_conciliacion_anterior=None, analista="", ...)
"""

import re

import numpy as np
import pandas as pd

import logica_hipotecario_completa as motor
from logica_hipotecario_completa import COL_DEB, COL_CRED, COL_SALDO, CUITS_PROPIOS

BANCO = "Supervielle"

# Por concepto (sin acentos, minúsculas, sin espacios: motor._norm)
RE_COBERTURA = r"cobertura"
RE_GB = (r"^(?:impuesto|percepcion|iva|comision|intereses|contras|devolucion|sellos|remuneracion|"
         r"impuestoalossellos|impuestoalvaloragregado)")
RE_PRESTAMO = r"prestamo"   # "Pago Automático de Préstamo", "Pago de Préstamo" (9dD)
RE_TRANSF = r"transferencia|interbanc"   # "CRED BCA ELECTR INTERBANC EXEN"


def _texto(v) -> str:
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return ""
    return str(v).strip()


def cuenta_de_nombre(nombre) -> str:
    """'01-2026 Movimientos Banco Supervielle ERSA cta 4513-2.xlsx' -> 'Cta 4513-2'."""
    m = re.search(r"(?i)cta\.?\s*(\d{3,})\s*[-/]\s*(\d)", _texto(nombre))
    return f"Cta {m.group(1)}-{m.group(2)}" if m else ""


def _fila_titulos(crudo: pd.DataFrame) -> int | None:
    for i in range(min(len(crudo), 30)):
        fila = [motor._norm(_texto(v)) for v in crudo.iloc[i].tolist()]
        if "fecha" in fila and "concepto" in fila and "saldo" in fila:
            return i
    return None


def normalize_extracto_supervielle(df: pd.DataFrame) -> pd.DataFrame:
    """Extracto Supervielle -> mismas columnas que normalize_extracto_hipotecario, en orden
    ascendente, con 'saldo en $'. En .attrs: desde, hasta, saldo_inicial, saldo_final, consistente."""
    # load_excel_file toma la primera fila del archivo como títulos: se la devuelve a los datos
    crudo = pd.concat([pd.DataFrame([list(df.columns)], columns=df.columns), df], ignore_index=True)
    fila_tit = _fila_titulos(crudo)
    if fila_tit is None:
        raise ValueError("No se encontró la tabla de movimientos del extracto Supervielle "
                         "(renglón con Fecha, Concepto y Saldo).")
    tabla = crudo.iloc[fila_tit + 1:].copy()
    tabla.columns = [motor._norm(_texto(c)) or f"col{j}" for j, c in enumerate(crudo.iloc[fila_tit])]
    faltan = {"fecha", "concepto", "debito", "credito", "saldo"} - set(tabla.columns)
    if faltan:
        raise ValueError(f"Columnas faltantes en el extracto Supervielle: {faltan}. Disponibles: {list(tabla.columns)}")
    tabla = tabla[tabla["fecha"].map(_texto) != ""]

    fecha_txt = tabla["fecha"].map(_texto)
    # '2026-01-02 01:41:12' (fecha con hora, hasta mar-26) o '01/07/2026' (con columna Hora)
    iso = fecha_txt.str.match(r"^\d{4}-\d{2}-\d{2}")
    fecha = pd.to_datetime(fecha_txt.where(iso), errors="coerce").fillna(
        pd.to_datetime(fecha_txt.where(~iso), dayfirst=True, errors="coerce"))
    # Supervielle guarda los ceros como 4,9e-324: se redondea a centavos
    deb = motor._a_numero(tabla["debito"]).fillna(0).abs().round(2)
    cred = motor._a_numero(tabla["credito"]).fillna(0).round(2)
    out = pd.DataFrame({
        "fecha": fecha.dt.normalize(),
        "fecha valor": fecha.dt.normalize(),
        "descripcion": tabla["concepto"].map(_texto),
        "codigo": "",
        "detalle": tabla.get("detalle", pd.Series("", index=tabla.index)).map(_texto),
        "sucursal": "",
        "documento": "",
        COL_CRED: cred,
        COL_DEB: deb,
        "_saldo": motor._a_numero(tabla["saldo"]).round(2),
    })
    out = out[out["fecha"].notna()]
    out["importe"] = (out[COL_CRED] - out[COL_DEB]).round(2)
    # Orden ascendente conservando el orden del banco dentro del día (el archivo es descendente)
    out = out.iloc[::-1].reset_index(drop=True)
    out = out.sort_values("fecha", kind="stable").reset_index(drop=True)

    # Saldos: el Saldo del renglón es el saldo después del movimiento
    if len(out):
        anclas = (out["_saldo"] - out["importe"].cumsum()).dropna()
        saldo_inicial = float(anclas.iloc[0]) if len(anclas) else 0.0
        consistente = bool(len(anclas) and (anclas - saldo_inicial).abs().max() < 0.01)
    else:
        saldo_inicial, consistente = 0.0, True
    out[COL_SALDO] = saldo_inicial + out["importe"].cumsum()
    saldo_final = saldo_inicial + float(out["importe"].sum())

    # Categoría por concepto
    desc = out["descripcion"].map(motor._norm)
    texto = out["descripcion"] + " " + out["detalle"]
    cuit = out["detalle"].str.extract(r"DOCUMENTO:\s*(\d{11})")[0]
    propio = texto.str.contains("|".join(CUITS_PROPIOS + ["CUENTAS PROPIAS"]), case=False, regex=True)
    cobertura = desc.str.contains(RE_COBERTURA)
    es_gb = desc.str.contains(RE_GB, regex=True)
    transf = desc.str.contains(RE_TRANSF)
    prestamo = desc.str.contains(RE_PRESTAMO)
    out["categoria_banco"] = np.select(
        [cobertura, es_gb, prestamo, transf & propio, transf & (out["importe"] > 0), transf],
        ["Transf. entre cuentas", "Gastos Bancarios", "Prestamo", "Transf. entre cuentas", "Cobranzas",
         "Transf. entre cuentas"], "")

    # Tercero: nombre y CUIT que trae la transferencia ("NOMBRE: ... DOCUMENTO: 30716161591")
    nombre = out["detalle"].str.extract(r"NOMBRE:\s*(.*?)\s+DOCUMENTO:")[0]
    out["tercero"] = nombre.fillna(cuit).fillna("")
    out["referencia"] = out["detalle"]
    out["observaciones"] = ""
    out = out.drop(columns=["_saldo"])

    if len(out):
        desde = out["fecha"].min().to_period("M").start_time
        hasta = out["fecha"].max().to_period("M").end_time.normalize()
    else:
        desde = hasta = None
    out.attrs.update({"desde": desde, "hasta": hasta, "saldo_inicial": saldo_inicial, "saldo_final": saldo_final,
                      "consistente": consistente, "sin_movimientos": out.empty})
    return out


def correr_conciliacion_supervielle(archivo_mayor, archivo_extracto, archivo_conciliacion_anterior=None,
                                    analista="", razon_social=None, cuenta=None,
                                    archivos_conciliaciones_previas=None):
    """Cruce + conciliación completa de una cuenta Supervielle. Devuelve (bytes del Excel, stats);
    en stats["pendientes_xlsx"] van los bytes del libro de pendientes por persona."""
    cuenta = cuenta or cuenta_de_nombre(getattr(archivo_extracto, "name", ""))
    b_ext = motor._a_bytes(archivo_extracto)
    enc = normalize_extracto_supervielle(motor.load_excel_file(motor.BytesIO(b_ext))).attrs
    if enc.get("sin_movimientos"):
        raise ValueError("El extracto no tiene movimientos: Supervielle no informa el saldo ni el período "
                         "en el archivo, así que no se puede conciliar con un extracto vacío.")
    buf, stats = motor.correr_conciliacion_completa(
        motor._a_bytes(archivo_mayor), b_ext, archivo_conciliacion_anterior=archivo_conciliacion_anterior,
        analista=analista, razon_social=razon_social, banco=BANCO, cuenta=cuenta or None,
        archivos_conciliaciones_previas=archivos_conciliaciones_previas,
        normalizar_extracto=normalize_extracto_supervielle, senas=False,
        gb_mes_estricto=True)
    # Sin cuenta en el nombre del archivo: la que eligió el motor en la conciliación anterior
    # (por el saldo del extracto; Ronda ene-26 "... Supervielle RONDA.xlsx")
    elegida = stats.get("cuenta") or ""
    stats["cuenta"] = cuenta or (elegida if re.search(r"\d", elegida) else "")   # 9dD: bloque "Cuenta"
    if not enc.get("consistente", True):
        stats["aviso_extracto"] = ("Los saldos del extracto no cierran con los movimientos: revisar que el "
                                   "archivo esté completo (puede faltar algún renglón).")
    return buf, stats
