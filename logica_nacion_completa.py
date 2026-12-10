"""
logica_nacion_completa.py — Conciliación completa Banco de la Nación Argentina

Usa el motor de logica_hipotecario_completa (cruce 0 a 19, hoja CC, pendientes
anteriores, retroactivos, foto del mayor, pendientes por persona), como BBVA,
Supervielle y Santander, y aporta solo lo propio del banco:

  - Lectura del extracto de "BNA + Empresas" (Últimos movimientos): un renglón "Banco Nación
    [BNA + Empresas]" y una tabla Fecha, Comprobante, Concepto, Importe (o Monto), Saldo, con
    importes en texto ("$ -1.500,00"). Viene en orden descendente y el Saldo de cada renglón es
    el saldo ANTES del movimiento (el saldo final es Saldo − Importe del primer renglón).
  - Cuenta: el extracto no la trae; sale del nombre del archivo ("... ERSA CTA 0483.xlsx" ->
    "Cta 0483") o del parámetro cuenta. La conciliación anterior trae las dos cuentas en la
    misma hoja ("CTA 9651", "CTA 0483"): se elige el bloque por los dígitos.
  - Período: los meses de los movimientos (del día 1 al último del mes).
  - Categoría por concepto (el extracto no trae código de operación).

ERSA tiene la 0483 (casi solo gastos; la fondea la 9651 o un Debin propio) y la 9651 (cobros
de clientes, cuotas del préstamo, transferencias a otras cuentas propias). Cada cuenta se
concilia por separado, con su mayor y su extracto.

Entrada para la app:
  correr_conciliacion_nacion(archivo_mayor, archivo_extracto,
                             archivo_conciliacion_anterior=None, analista="", ...)
"""

import re

import numpy as np
import pandas as pd

import logica_hipotecario_completa as motor
from logica_hipotecario_completa import COL_DEB, COL_CRED, COL_SALDO, CUITS_PROPIOS

BANCO = "Nación"

# Conceptos (normalizados con motor._norm: minúsculas, sin espacios ni signos)
# Gastos: gravamen Ley 25.413, comisiones, IVA, percepción ARCIBA, retención IVA RG 2408,
# intereses, SIRCREB
RE_GB = r"^(?:gravamen|comis|comtransf|iva|percepcion|reten|intereses|regrecsircreb|sircreb|sellos|impuesto)"
RE_PRESTAMO = r"prestamo"
# Transferencias entre cuentas del mismo titular: "DEB.TRAN.INTERBMISMO TIT", "CRED BE O BCO-MIS TIT
# IBK", "TRANSF.INTER.MMO.TITULAR"
RE_MISMO_TITULAR = r"mismotit|mistit|mmotit"
# De otro titular: "C BE TR O/BCO-DIS TIT IBK", "TRANSF.INT.DIST.TITULAR"
RE_DISTINTO_TITULAR = r"distit"
RE_TRANSF = r"tran|debin|crbe|credbe"
RE_ACRED_TARJETA = r"^crliq"   # "CR LIQ MASTER DEB 24H": liquidación de tarjeta


def _texto(v) -> str:
    return "" if v is None or (isinstance(v, float) and np.isnan(v)) or str(v) in ("nan", "None") else str(v).strip()


def cuenta_de_nombre(nombre) -> str:
    """'01-2026 Movimientos Banco NACION ERSA CTA 0483.xlsx' -> 'Cta 0483'."""
    m = re.search(r"(?i)\bcta\.?\s*(\d[\d\-/]{2,})", _texto(nombre))
    return f"Cta {m.group(1).strip('-/')}" if m else ""


def _fila_titulos(crudo: pd.DataFrame) -> int | None:
    for i in range(min(len(crudo), 30)):
        norm = [motor._norm(_texto(v)) for v in crudo.iloc[i].tolist()]
        if "fecha" in norm and "concepto" in norm and any(n.startswith("saldo") for n in norm):
            return i
    return None


def normalize_extracto_nacion(df: pd.DataFrame) -> pd.DataFrame:
    """Extracto Nación -> mismas columnas que normalize_extracto_hipotecario, en orden
    ascendente, con 'saldo en $'. En .attrs: cuenta, desde, hasta, saldo_inicial, saldo_final, consistente."""
    # load_excel_file toma la primera fila del archivo como títulos: se la devuelve a los datos
    crudo = pd.concat([pd.DataFrame([list(df.columns)], columns=df.columns), df], ignore_index=True)
    fila_tit = _fila_titulos(crudo)
    if fila_tit is None:
        raise ValueError("No se encontró la tabla de movimientos del extracto Nación "
                         "(renglón con Fecha, Concepto y Saldo).")
    tabla = crudo.iloc[fila_tit + 1:].copy()
    cols = []
    for j, c in enumerate(crudo.iloc[fila_tit]):
        n = motor._norm(_texto(c))
        n = "importe" if n.startswith("importe") or n.startswith("monto") else "saldo" if n.startswith("saldo") else n
        cols.append(n or f"col{j}")
    tabla.columns = cols
    faltan = {"fecha", "concepto", "importe", "saldo"} - set(tabla.columns)
    if faltan:
        raise ValueError(f"Columnas faltantes en el extracto Nación: {faltan}. Disponibles: {list(tabla.columns)}")
    tabla = tabla[tabla["concepto"].map(_texto) != ""]

    fecha_txt = tabla["fecha"].map(_texto)
    iso = fecha_txt.str.match(r"^\d{4}-\d{2}-\d{2}")
    fecha = pd.to_datetime(fecha_txt.where(iso), errors="coerce").fillna(
        pd.to_datetime(fecha_txt.where(~iso), dayfirst=True, errors="coerce"))
    importe = motor._a_numero(tabla["importe"]).fillna(0).round(2)
    concepto = tabla["concepto"].map(_texto)
    # "C BE TR O/BCO-DIS TIT IBK - CUIT/CUIL: 30551470578": concepto y detalle
    partes = concepto.str.split(r"\s+-\s+", n=1, expand=True).reindex(columns=[0, 1])
    out = pd.DataFrame({
        "fecha": fecha.dt.normalize(),
        "fecha valor": fecha.dt.normalize(),
        "descripcion": partes[0].fillna("").str.strip(),
        "codigo": "",
        "detalle": partes[1].fillna("").str.strip(),
        "documento": tabla.get("comprobante", pd.Series("", index=tabla.index)).map(
            lambda v: re.sub(r"\.0$", "", _texto(v))),
        COL_CRED: importe.clip(lower=0),
        COL_DEB: (-importe).clip(lower=0),
        "importe": importe,
        "_saldo": motor._a_numero(tabla["saldo"]).round(2),
    })
    out = out[out["fecha"].notna()]
    # Orden ascendente conservando el orden del banco dentro del día (el archivo es descendente)
    out = out.iloc[::-1].reset_index(drop=True)
    out = out.sort_values("fecha", kind="stable").reset_index(drop=True)

    # Saldos: el Saldo del renglón es el saldo antes del movimiento
    if len(out):
        anclas = (out["_saldo"] - out["importe"].cumsum().shift(fill_value=0.0)).dropna()
        saldo_inicial = float(anclas.iloc[0]) if len(anclas) else 0.0
        consistente = bool(len(anclas) and (anclas - saldo_inicial).abs().max() < 0.01)
    else:
        saldo_inicial, consistente = 0.0, True
    out[COL_SALDO] = saldo_inicial + out["importe"].cumsum()
    saldo_final = saldo_inicial + float(out["importe"].sum())

    # Categoría por concepto
    desc = out["descripcion"].map(motor._norm)
    cuit = out["detalle"].str.extract(r"(?<!\d)(\d{11})(?!\d)")[0].fillna("")
    propio = cuit.isin(CUITS_PROPIOS)
    transf = desc.str.contains(RE_TRANSF + "|" + RE_DISTINTO_TITULAR, regex=True)
    credito = out["importe"] > 0
    out["categoria_banco"] = np.select(
        [desc.str.contains(RE_GB, regex=True),
         desc.str.contains(RE_PRESTAMO, regex=True),
         desc.str.contains(RE_MISMO_TITULAR, regex=True) | (transf & propio),
         desc.str.contains(RE_ACRED_TARJETA, regex=True),
         transf & credito,
         transf],
        ["Gastos Bancarios", "Prestamo", "Transf. entre cuentas", "Acred. Fiserv", "Cobranzas", "Proveedores"], "")
    # Reversiones: un movimiento sin categoría que devuelve otro del mismo extracto por el mismo
    # importe toma su categoría y se compensan ("VS. NO GRAVADOS L.25413" -109.098,84 contra
    # "CR LIQ MASTER DEB 24H" 109.098,84, 0483 sep-26: la manual los deja fuera)
    for i in out.index[out["categoria_banco"] == ""]:
        par = out[(out["categoria_banco"] != "") & ((out["importe"] + out.at[i, "importe"]).abs() < 0.005)]
        if len(par) == 1:
            out.at[i, "categoria_banco"] = par["categoria_banco"].iloc[0]

    out["tercero"] = cuit
    out["referencia"] = out["detalle"]
    out["observaciones"] = ""
    out = out.drop(columns=["_saldo"])

    if len(out):
        desde = out["fecha"].min().to_period("M").start_time
        hasta = out["fecha"].max().to_period("M").end_time.normalize()
    else:
        desde = hasta = None
    out.attrs.update({"cuenta": "", "desde": desde, "hasta": hasta, "saldo_inicial": saldo_inicial,
                      "saldo_final": saldo_final, "consistente": consistente, "sin_movimientos": out.empty})
    return out


def correr_conciliacion_nacion(archivo_mayor, archivo_extracto, archivo_conciliacion_anterior=None,
                               analista="", razon_social=None, cuenta=None,
                               archivos_conciliaciones_previas=None):
    """Cruce + conciliación completa de una cuenta Nación. Devuelve (bytes del Excel, stats);
    en stats["pendientes_xlsx"] van los bytes del libro de pendientes por persona."""
    b_ext = motor._a_bytes(archivo_extracto)
    enc = normalize_extracto_nacion(motor.load_excel_file(motor.BytesIO(b_ext))).attrs
    if enc.get("sin_movimientos"):
        raise ValueError("El extracto no tiene movimientos: Nación informa el saldo solo en cada renglón, "
                         "así que no se puede conciliar con un extracto vacío.")
    cuenta = cuenta or cuenta_de_nombre(getattr(archivo_extracto, "name", ""))
    buf, stats = motor.correr_conciliacion_completa(
        motor._a_bytes(archivo_mayor), b_ext, archivo_conciliacion_anterior=archivo_conciliacion_anterior,
        analista=analista, razon_social=razon_social, banco=BANCO, cuenta=cuenta or None,
        archivos_conciliaciones_previas=archivos_conciliaciones_previas,
        normalizar_extracto=normalize_extracto_nacion, senas=False, gb_mes_estricto=True)
    stats["cuenta"] = cuenta or stats.get("cuenta") or ""
    if not enc.get("consistente", True):
        stats["aviso_extracto"] = ("Los saldos del extracto no cierran con los movimientos: revisar que el "
                                   "archivo esté completo (puede faltar algún renglón).")
    return buf, stats
