"""
logica_santander_completa.py — Conciliación completa Banco Santander

Usa el motor de logica_hipotecario_completa (cruce 0 a 19, hoja CC, pendientes
anteriores, retroactivos, foto del mayor, pendientes por persona), como BBVA y
Supervielle, y aporta solo lo propio del banco:

  - Lectura del extracto "descargaUltimosMovimientos" de Santander: un renglón
    "Cuenta Corriente en Pesos Nro. 432-000469/9" y una tabla Fecha, Suc. Origen,
    Desc. Sucursal, Cod. Operativo, Referencia, Concepto, Importe Pesos, Saldo Pesos
    (en algunos meses "Importe" y "Saldo"). Viene en orden descendente; el Saldo de cada
    renglón es el saldo después del movimiento. Al pie trae la fecha y hora de descarga.
  - Cuenta: la del encabezado ("432-000469/9" -> "Cta 469-9", como la rotula el equipo);
    si no, la del nombre del archivo ("... Cta 469-9 ERSA.xlsx") o el parámetro cuenta.
    La conciliación anterior trae las dos cuentas en la misma hoja ("CTA 432-000469/9",
    "CTA 210-002618/5"): se elige el bloque de esa cuenta.
  - Período: los meses de los movimientos (del día 1 al último del mes).
  - Categoría por código de operación (Cod. Operativo), con la descripción de respaldo.

ERSA tiene la 469-9 (paga a Quilmes con fondos que transfiere desde otras cuentas y
debita las cuotas de los préstamos) y la 618-5 (cobros de IRSA, débitos de Fiserv, tarjeta).
Cada cuenta se concilia por separado, con su mayor y su extracto.

Entrada para la app:
  correr_conciliacion_santander(archivo_mayor, archivo_extracto,
                                archivo_conciliacion_anterior=None, analista="", ...)
"""

import re

import numpy as np
import pandas as pd

import logica_hipotecario_completa as motor
from logica_hipotecario_completa import COL_DEB, COL_CRED, COL_SALDO, CUITS_PROPIOS

BANCO = "Santander"

# Códigos de operación (Cod. Operativo) del extracto Santander
CODIGOS_GB = {
    "1922": "Percepción IIBB CABA", "1923": "Percepción IIBB CABA",
    "2960": "Comisión por servicio de cuenta", "3489": "Comisión servicio cuenta dólares",
    "3253": "IVA percepción RG 2408", "4760": "IVA percepción RG 2408 alícuota reducida",
    "3254": "IVA 21%", "4600": "IVA 10,5%",
    "3662": "Impuesto de sellos",
    "4633": "Impuesto Ley 25.413 débito", "4637": "Impuesto Ley 25.413 crédito",
    "4755": "Intereses por descubierto",
    "1734": "SIRCREB", "1742": "SIRCREB",   # Régimen de recaudación SIRCREB (Ronda)
}
CODIGOS_PRESTAMO = {"3338"}   # Cobro de préstamo: contra los asientos "Pago Cuota nn/nn"
# Transferencias entre cuentas propias: Transf Online Banking Emp Propia (1580 sale, 1581 entra),
# Pagos Ctas Propias Interbanking (2393) y las coberturas de saldo deudor (3779 / 3780)
CODIGOS_PROPIAS = {"1580", "1581", "2393", "3779", "3780"}
# Pago de la tarjeta corporativa (Pago Tarjeta de Crédito Visa): el mayor lo registra con
# "Pago S/F" de serie TP, como las transferencias entre cuentas (igual que BBVA)
CODIGOS_PAGO_TARJETA = {"2041", "1325"}
# Pago Deuda Recaudaciones (Quilmes, 4275) y Débito Comercio Fiserv (2571): este último es el
# cobro de POSNET por las terminales ("Pago comercios first data"), no una acreditación de cupones;
# el mayor lo registra como "Pago S/F" a POSNET S.R.L (serie CA) o "Debito FISERV"
CODIGOS_PAGO_PROVEEDOR = {"4275", "2571"}
# Acreditación a comercio Fiserv (2604, cupones de tarjeta). Cuando la cuenta las recibe (Ronda),
# los Débito Comercio Fiserv (2571) son descuentos de esas liquidaciones: el mayor registra el neto
# ("Acreditación TC mm-aaaa"), así que van a "Acred. Fiserv" y no a Proveedores
CODIGOS_ACRED_FISERV = {"2604"}
CODIGO_DEBITO_FISERV = "2571"
# Pago a proveedores recibido (216) y transferencia recibida (4806): cobranzas, salvo de cuenta propia
CODIGOS_RECIBIDOS = {"216", "4806"}
RE_TRANSF = r"transf|interbank|cci"   # sin código: transferencias (propias por CUIT)


def _texto(v) -> str:
    return "" if v is None or (isinstance(v, float) and np.isnan(v)) or str(v) in ("nan", "None") else str(v).strip()


def _cuenta_santander(texto) -> str:
    """'Cuenta Corriente en Pesos Nro. 432-000469/9' -> 'Cta 469-9'."""
    m = re.search(r"(\d{3,})\s*/\s*(\d)\b", _texto(texto))
    return f"Cta {m.group(1)[-3:]}-{m.group(2)}" if m else ""


def cuenta_de_nombre(nombre) -> str:
    """'01-2026 Movimientos Banco Santander Cta 469-9 ERSA.xlsx' -> 'Cta 469-9'."""
    m = re.search(r"(?i)cta\.?\s*(\d{3,})\s*[-/]\s*(\d)", _texto(nombre))
    return f"Cta {m.group(1)[-3:]}-{m.group(2)}" if m else ""


def _leer_tabla(crudo: pd.DataFrame) -> tuple[str, int | None]:
    """Cuenta del encabezado y renglón de títulos de la tabla."""
    cuenta = ""
    for i in range(min(len(crudo), 30)):
        fila = [_texto(v) for v in crudo.iloc[i].tolist()]
        if not cuenta:
            cuenta = next((_cuenta_santander(v) for v in fila if motor._norm(v).startswith("cuentacorriente")
                           or motor._norm(v).startswith("cajadeahorro")), "")
        norm = [motor._norm(v) for v in fila]
        if "fecha" in norm and "concepto" in norm and any(n.startswith("saldo") for n in norm):
            return cuenta, i
    return cuenta, None


def normalize_extracto_santander(df: pd.DataFrame) -> pd.DataFrame:
    """Extracto Santander -> mismas columnas que normalize_extracto_hipotecario, en orden
    ascendente, con 'saldo en $'. En .attrs: cuenta, desde, hasta, saldo_inicial, saldo_final, consistente."""
    # load_excel_file toma la primera fila del archivo como títulos: se la devuelve a los datos
    crudo = pd.concat([pd.DataFrame([list(df.columns)], columns=df.columns), df], ignore_index=True)
    cuenta, fila_tit = _leer_tabla(crudo)
    if fila_tit is None:
        raise ValueError("No se encontró la tabla de movimientos del extracto Santander "
                         "(renglón con Fecha, Concepto y Saldo).")
    tabla = crudo.iloc[fila_tit + 1:].copy()
    cols = []
    for j, c in enumerate(crudo.iloc[fila_tit]):
        n = motor._norm(_texto(c))
        n = "importe" if n.startswith("importe") else "saldo" if n.startswith("saldo") else n
        cols.append(n or f"col{j}")
    tabla.columns = cols
    faltan = {"fecha", "concepto", "importe", "saldo"} - set(tabla.columns)
    if faltan:
        raise ValueError(f"Columnas faltantes en el extracto Santander: {faltan}. Disponibles: {list(tabla.columns)}")
    # Renglones de movimientos: con concepto (al pie viene la fecha de descarga sola)
    tabla = tabla[tabla["concepto"].map(_texto) != ""]

    fecha_txt = tabla["fecha"].map(_texto)
    iso = fecha_txt.str.match(r"^\d{4}-\d{2}-\d{2}")
    fecha = pd.to_datetime(fecha_txt.where(iso), errors="coerce").fillna(
        pd.to_datetime(fecha_txt.where(~iso), dayfirst=True, errors="coerce"))
    importe = motor._a_numero(tabla["importe"]).fillna(0).round(2)
    concepto = tabla["concepto"].map(_texto)
    # "Pago Deuda Recaudaciones Basicas P  - Pago A Recaudacion Distribuidores Cmq": concepto y detalle
    partes = concepto.str.split(r"\s+-\s+", n=1, expand=True).reindex(columns=[0, 1])
    codigo = tabla.get("codoperativo", pd.Series("", index=tabla.index)).map(
        lambda v: re.sub(r"\.0$", "", _texto(v)))
    out = pd.DataFrame({
        "fecha": fecha.dt.normalize(),
        "fecha valor": fecha.dt.normalize(),
        "descripcion": partes[0].fillna("").str.strip(),
        "codigo": codigo,
        "detalle": partes[1].fillna("").str.strip(),
        "sucursal": tabla.get("descsucursal", pd.Series("", index=tabla.index)).map(_texto),
        "documento": tabla.get("referencia", pd.Series("", index=tabla.index)).map(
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

    # Saldos: el Saldo del renglón es el saldo después del movimiento
    if len(out):
        anclas = (out["_saldo"] - out["importe"].cumsum()).dropna()
        saldo_inicial = float(anclas.iloc[0]) if len(anclas) else 0.0
        consistente = bool(len(anclas) and (anclas - saldo_inicial).abs().max() < 0.01)
    else:
        saldo_inicial, consistente = 0.0, True
    out[COL_SALDO] = saldo_inicial + out["importe"].cumsum()
    saldo_final = saldo_inicial + float(out["importe"].sum())

    # Categoría por código de operación; sin código conocido, por descripción
    cod = out["codigo"]
    desc = out["descripcion"].map(motor._norm)
    texto = out["descripcion"] + " " + out["detalle"]
    propio = texto.str.contains("|".join(CUITS_PROPIOS) + r"|emp propia|ctas propias", case=False, regex=True)
    transf = desc.str.contains(RE_TRANSF, regex=True)
    acred_fiserv = cod.isin(CODIGOS_ACRED_FISERV)
    acred_fiserv |= (cod == CODIGO_DEBITO_FISERV) & acred_fiserv.any()
    out["categoria_banco"] = np.select(
        [acred_fiserv,
         cod.isin(CODIGOS_GB.keys()),
         cod.isin(CODIGOS_PRESTAMO) | desc.str.contains("prestamo"),
         cod.isin(CODIGOS_PROPIAS) | desc.str.contains("cobertura"),
         cod.isin(CODIGOS_PAGO_TARJETA) | desc.str.contains("pagotarjeta"),
         cod.isin(CODIGOS_PAGO_PROVEEDOR),
         transf & propio,
         (cod.isin(CODIGOS_RECIBIDOS) | transf) & (out["importe"] > 0),
         transf],
        ["Acred. Fiserv", "Gastos Bancarios", "Prestamo", "Transf. entre cuentas", "Transf. entre cuentas", "Proveedores", "Transf. entre cuentas", "Cobranzas", "Proveedores"], "")

    # Tercero: el nombre que trae el detalle ("Irsa Inversione 30525322749 Pag O A Proveed",
    # "A Entretenimientos Recole / Varios - Var / 30716161591")
    det = out["detalle"]
    cuit = det.str.extract(r"(?<!\d)(\d{11})(?!\d)")[0]
    nombre = det.str.extract(r"^(?:A |De )?(.*?)\s*(?:/|\d{11}|$)")[0].str.strip()
    nombre = nombre.where(nombre.fillna("").str.contains(r"[A-Za-z]{3}"))   # "0432-039000217501": préstamo
    out["tercero"] = nombre.fillna(cuit).fillna("")
    out["referencia"] = out["detalle"]
    out["observaciones"] = ""
    out = out.drop(columns=["_saldo"])

    if len(out):
        desde = out["fecha"].min().to_period("M").start_time
        hasta = out["fecha"].max().to_period("M").end_time.normalize()
    else:
        desde = hasta = None
    out.attrs.update({"cuenta": cuenta, "desde": desde, "hasta": hasta, "saldo_inicial": saldo_inicial,
                      "saldo_final": saldo_final, "consistente": consistente, "sin_movimientos": out.empty})
    return out


def correr_conciliacion_santander(archivo_mayor, archivo_extracto, archivo_conciliacion_anterior=None,
                                  analista="", razon_social=None, cuenta=None,
                                  archivos_conciliaciones_previas=None):
    """Cruce + conciliación completa de una cuenta Santander. Devuelve (bytes del Excel, stats);
    en stats["pendientes_xlsx"] van los bytes del libro de pendientes por persona."""
    b_ext = motor._a_bytes(archivo_extracto)
    enc = normalize_extracto_santander(motor.load_excel_file(motor.BytesIO(b_ext))).attrs
    if enc.get("sin_movimientos"):
        raise ValueError("El extracto no tiene movimientos: Santander informa el saldo solo en cada renglón, "
                         "así que no se puede conciliar con un extracto vacío.")
    cuenta = cuenta or enc.get("cuenta") or cuenta_de_nombre(getattr(archivo_extracto, "name", ""))
    # "Debito FISERV" del mayor (ERSA ene-26) es un pago, como el "Pago S/F" a POSNET
    ficha = motor.FISERV_DEBITO_ES_PAGO.set(True)
    try:
        buf, stats = motor.correr_conciliacion_completa(
            motor._a_bytes(archivo_mayor), b_ext, archivo_conciliacion_anterior=archivo_conciliacion_anterior,
            analista=analista, razon_social=razon_social, banco=BANCO, cuenta=cuenta or None,
            archivos_conciliaciones_previas=archivos_conciliaciones_previas,
            normalizar_extracto=normalize_extracto_santander, senas=False,
            gb_mes_estricto=True, tolerancia_proveedores=1.0)
    finally:
        motor.FISERV_DEBITO_ES_PAGO.reset(ficha)
    stats["cuenta"] = cuenta or stats.get("cuenta") or ""
    if not enc.get("consistente", True):
        stats["aviso_extracto"] = ("Los saldos del extracto no cierran con los movimientos: revisar que el "
                                   "archivo esté completo (puede faltar algún renglón).")
    return buf, stats
