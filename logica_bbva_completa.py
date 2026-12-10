"""
logica_bbva_completa.py — Conciliación completa Banco BBVA (Francés)

Usa el motor de logica_hipotecario_completa (cruce 0 a 19, hoja CC, pendientes
anteriores, retroactivos, foto del mayor, pendientes por persona) y aporta solo lo
propio del banco:

  - Lectura del extracto "Movimientos Históricos" de BBVA: encabezado con Empresa,
    Cuenta, Saldo y "Movimientos de: aaaa-mm-dd a aaaa-mm-dd"; tabla Fecha, Fecha Valor,
    Concepto, Codigo, Número Documento, Oficina, Crédito, Débito (negativo), Detalle.
    Viene en orden descendente y sin saldo por renglón. Desde nov-26 BBVA también baja un
    formato con "Nro de cheque" y "Saldo Parcial" (saldo antes de cada movimiento) sin Detalle,
    y con "Movimientos de: dd-mm-aaaa" (un solo día).
  - Saldos: el renglón con "Saldo Disponible: x" (uno por día) es el saldo de cierre de
    ese día por Fecha. Con eso se reconstruye el saldo de cada renglón y el saldo inicial
    y final del período. El "Saldo:" del encabezado es el saldo al momento de bajar el
    archivo: solo se usa si el período no tiene movimientos (cuenta sin uso).
  - Categoría por código de operación (columna Codigo).

Cada cuenta (ERSA: 685-8 de señas y 686-5 sin movimientos; Ronda: 468-5 y 469-2) se concilia por separado,
con su mayor y su extracto. La conciliación anterior puede traer las dos cuentas en la
misma hoja: se elige el bloque de la cuenta del extracto.

Entrada para la app:
  correr_conciliacion_bbva(archivo_mayor, archivo_extracto,
                           archivo_conciliacion_anterior=None, analista="", ...)
"""

import re

import numpy as np
import pandas as pd

import logica_hipotecario_completa as motor
from logica_hipotecario_completa import COL_DEB, COL_CRED, COL_SALDO, COBRANZAS_SENAS, CUITS_PROPIOS

BANCO = "BBVA"

# Códigos de operación del extracto BBVA
CODIGOS_GB = {
    "609": "Ley 25.413 (débitos y créditos)",
    "589": "Impuesto Ley 25.413",
    "997": "Comisión mantenimiento de cuenta",
    "236": "IVA tasa general",
    "286": "Percepción IVA",
    "175": "Percepción IIBB CABA",
    "101": "Comisión mantenimiento de cuenta (COMISION MAN / COM MANT MENS)",
    "030": "Impuesto de sellos",
    "026": "Interés por saldo deudor",
    "122": "Interés de acuerdo en descubierto",
    "758": "IVA R.I.",
    "221": "Comisión emisión (COMI EMISION, 9dD)",
    "241": "Comisión por transferencia (COMISION TRA)",
}
# Débito de la cuota de un préstamo del banco (UG-DEBITO CU): contra los asientos "Pago Cuota"
CODIGOS_PRESTAMO = {"767"}
# Cupones de tarjeta (9dD): CUPON. ARGEN (213), MAE-ACREDITA (215), CUPONES CABA (456) y
# "cupones" (919), con sus reversiones. El mayor los registra juntos en un asiento mensual
# "Acreditación TC mm-aaaa": se concilian por total del mes, como Acred. Fiserv en Hipotecario.
CODIGOS_ACRED_TC = {"213", "215", "456", "919"}
# Pago de la tarjeta corporativa (PAGO VISA-IN, 515): el mayor lo registra con "Pago S/F" de serie
# TP, como las transferencias entre cuentas; así se cruza contra ese asiento aunque se cargue después
CODIGOS_PAGO_TARJETA = {"515"}
# Transferencias recibidas: TRANSF.BANEL (136), TRF IN COEL (129), Banca Móvil (266 y 263),
# Datanet (983); también todo crédito con "CTA.ORIGEN" en el detalle. Si el mayor registra señas
# (ERSA) se concilian por total contra los asientos "Acreditación Señas", como en Hipotecario EASA;
# si no (Ronda), son transferencias entre cuentas propias o cobranzas (ver correr_conciliacion_bbva).
CODIGOS_TRANSF_RECIBIDA = {"136", "129", "263", "266", "983"}
# Por descripción, para cuando el código no viene (o el formato cambia): comisiones, sellos,
# intereses, IVA, percepciones e impuesto a los débitos y créditos
RE_GB = r"^(?:LEY NRO|IMPUESTO LEY|IMPUESTO SELLOS|SELLADO|COM\b|COM\.|COM MANT|COMI\b|COMISION|INTERES|INT\.COB|IVA\b|PERC)"


def _texto(v) -> str:
    return "" if v is None or (isinstance(v, float) and np.isnan(v)) or str(v) in ("nan", "None") else str(v).strip()


def _numero_ar(v) -> float | None:
    """'1.319.837,78' -> 1319837.78"""
    t = re.sub(r"[^\d,.\-]", "", _texto(v))
    if not t:
        return None
    if "," in t:
        t = t.replace(".", "").replace(",", ".")
    try:
        return float(t)
    except ValueError:
        return None


def _cuenta_bbva(texto) -> str:
    """'346-310685/8(CC $)' -> 'Cta 685-8' (como la rotula el equipo en la CC)."""
    m = re.search(r"(\d+)\s*/\s*(\d)", _texto(texto))
    return f"Cta {m.group(1)[-3:]}-{m.group(2)}" if m else ""


def leer_encabezado(df: pd.DataFrame) -> tuple[dict, int | None]:
    """Datos del encabezado y número de fila (0-based en df) del renglón de títulos de la tabla."""
    enc, fila_tit = {}, None
    for i in range(min(len(df), 30)):
        fila = [_texto(v) for v in df.iloc[i].tolist()]
        clave = motor._norm(fila[0]) if fila else ""
        valor = next((v for v in fila[1:] if v), "")
        if clave.startswith("empresa"):
            enc["empresa"] = valor
            m = re.search(r"\((\d{11})\)", valor)
            enc["cuit"] = m.group(1) if m else None
        elif clave.startswith("cuenta"):
            enc["cuenta_texto"], enc["cuenta"] = valor, _cuenta_bbva(valor)
        elif clave.startswith("saldo"):
            enc["saldo"] = _numero_ar(valor)
        elif clave.startswith("movimientosde"):
            f = re.findall(r"\d{4}-\d{2}-\d{2}|\d{2}[-/]\d{2}[-/]\d{4}", valor)
            if f:
                fechas = [pd.to_datetime(x, dayfirst=not x[:4].isdigit()) for x in f]
                enc["desde"], enc["hasta"] = fechas[0], fechas[-1]
        elif clave == "fecha" and any(motor._norm(v) == "concepto" for v in fila):
            fila_tit = i
            break
    return enc, fila_tit


def normalize_extracto_bbva(df: pd.DataFrame) -> pd.DataFrame:
    """Extracto BBVA -> mismas columnas que normalize_extracto_hipotecario, en orden ascendente,
    con 'saldo en $' reconstruido. En .attrs: desde, hasta, saldo_inicial, saldo_final,
    consistente, cuenta, empresa."""
    # load_excel_file toma la primera fila del archivo como títulos: se la devuelve a los datos
    crudo = pd.concat([pd.DataFrame([list(df.columns)], columns=df.columns), df], ignore_index=True)
    enc, fila_tit = leer_encabezado(crudo)
    if fila_tit is None:
        raise ValueError("No se encontró la tabla de movimientos del extracto BBVA (renglón con Fecha y Concepto).")
    tabla = crudo.iloc[fila_tit + 1:].copy()
    tabla.columns = [motor._norm(_texto(c)) or f"col{j}" for j, c in enumerate(crudo.iloc[fila_tit])]
    faltan = {"fecha", "concepto", "credito", "debito"} - set(tabla.columns)
    if faltan:
        raise ValueError(f"Columnas faltantes en el extracto BBVA: {faltan}. Disponibles: {list(tabla.columns)}")
    tabla = tabla[tabla["fecha"].map(_texto) != ""]
    # La columna sin título que sigue a Detalle trae el "Saldo Disponible"; el formato nuevo trae
    # "Saldo Parcial" por renglón
    col_sd = [c for c in tabla.columns if c.startswith("col")]
    col_sp = next((c for c in tabla.columns if c.startswith("saldoparcial")), None)

    out = pd.DataFrame({
        "fecha": pd.to_datetime(tabla["fecha"].map(_texto), dayfirst=True, errors="coerce"),
        "fecha valor": pd.to_datetime(tabla.get("fechavalor", pd.Series(index=tabla.index, dtype=str)).map(_texto),
                                      dayfirst=True, errors="coerce"),
        "descripcion": tabla["concepto"].map(_texto),
        "codigo": tabla.get("codigo", pd.Series("", index=tabla.index)).map(_texto).str.replace(r"\.0$", "", regex=True),
        "detalle": tabla.get("detalle", pd.Series("", index=tabla.index)).map(_texto),
        "sucursal": tabla.get("oficina", pd.Series("", index=tabla.index)).map(_texto),
        "documento": tabla.get("numerodocumento", tabla.get("nrodecheque", pd.Series("", index=tabla.index))).map(_texto),
        COL_CRED: motor._a_numero(tabla["credito"]),
        COL_DEB: motor._a_numero(tabla["debito"]).abs(),
        "_sd": (tabla[col_sd[0]].map(_texto) if col_sd else pd.Series("", index=tabla.index)),
        "_sp": (motor._a_numero(tabla[col_sp]) if col_sp else pd.Series(np.nan, index=tabla.index)),
    })
    out = out[out["fecha"].notna()]
    out["importe"] = out[COL_CRED] - out[COL_DEB]
    # Orden ascendente conservando el orden del banco dentro del día
    out = out.iloc[::-1].reset_index(drop=True)
    out = out.sort_values("fecha", kind="stable").reset_index(drop=True)

    # Saldos: "Saldo Disponible" = saldo al cierre del día (por Fecha)
    sd = out["_sd"].str.extract(r"(?i)saldo\s+disponible\s*:\s*([\d.,\-]+)")[0].map(_numero_ar)
    acum = out["importe"].cumsum()
    cierre = acum.groupby(out["fecha"]).transform("last")                # acumulado al cierre del día
    anclas = (sd - cierre).dropna()                                       # = saldo inicial del período
    if anclas.empty and out["_sp"].notna().any():
        # "Saldo Parcial": saldo antes de cada movimiento (o después, según la descarga): se usa
        # la lectura que cierra en todos los renglones
        sp = out["_sp"]
        lecturas = [(sp - (acum - out["importe"])).dropna(), (sp - acum).dropna()]
        anclas = min(lecturas, key=lambda a: float((a - a.iloc[0]).abs().max()))
    consistente = True
    if len(anclas):
        saldo_inicial = float(anclas.iloc[0])
        consistente = bool((anclas - saldo_inicial).abs().max() < 0.01)
    elif enc.get("saldo") is not None:
        # Sin "Saldo Disponible": se toma el saldo del encabezado como saldo final (puede incluir
        # movimientos posteriores al período: se marca como no verificado)
        saldo_inicial = float(enc["saldo"]) - float(out["importe"].sum())
        consistente = out.empty
    else:
        raise ValueError("El extracto BBVA no trae 'Saldo Disponible' ni saldo en el encabezado.")
    out[COL_SALDO] = saldo_inicial + acum
    saldo_final = saldo_inicial + float(out["importe"].sum())

    # Categoría por código de operación
    desc = out["descripcion"].str.upper()
    texto = (out["descripcion"] + " " + out["detalle"])
    propio = texto.str.contains("|".join(CUITS_PROPIOS), regex=True)
    es_gb = out["codigo"].isin(CODIGOS_GB) | desc.str.contains(RE_GB, regex=True)
    prestamo = out["codigo"].isin(CODIGOS_PRESTAMO) | desc.str.startswith("UG-DEBITO CU")
    cupon = out["codigo"].isin(CODIGOS_ACRED_TC) | desc.str.contains(r"^(?:CUPON|MAE-ACREDITA)", regex=True)
    es_transf = (out["codigo"].isin(CODIGOS_TRANSF_RECIBIDA)
                 | desc.str.contains(r"TRANSF|TRF\b|DNET CREDITO", regex=True)
                 | out["detalle"].str.upper().str.contains(r"CTA\.(?:ORIGEN|DESTINO)", regex=True))
    recibida = es_transf & (out["importe"] > 0)
    enviada = es_transf & (out["importe"] < 0)
    pago_tarjeta = out["codigo"].isin(CODIGOS_PAGO_TARJETA) | desc.str.startswith("PAGO VISA")
    # Gastos antes que cuentas propias: "COMISION TRA 30716161591" trae un CUIT propio y es un gasto
    out["categoria_banco"] = np.select([es_gb, propio, prestamo, cupon, recibida, enviada | pago_tarjeta],
                                       ["Gastos Bancarios", "Transf. entre cuentas", "Prestamo", "Acred. Fiserv",
                                        COBRANZAS_SENAS, "Transf. entre cuentas"], "")

    # Tercero: CUIT del ordenante (TRANSF.BANEL / TRF IN COEL) o el nombre que trae Datanet
    cuit = out["descripcion"].str.extract(r"(\d{11})")[0]
    nombre_dnet = out["detalle"].str.extract(r"\s{2,}([A-Za-zÁÉÍÓÚÑ][^\d]*)$")[0].str.strip()
    out["tercero"] = nombre_dnet.fillna(cuit).fillna("")
    out["referencia"] = out["detalle"]
    out["observaciones"] = ""
    out = out.drop(columns=["_sd", "_sp"])

    desde = enc.get("desde") if enc.get("desde") is not None else (out["fecha"].min() if len(out) else None)
    hasta = enc.get("hasta") if enc.get("hasta") is not None else (out["fecha"].max() if len(out) else None)
    out.attrs.update({"desde": desde, "hasta": hasta, "saldo_inicial": saldo_inicial, "saldo_final": saldo_final,
                      "consistente": consistente, "cuenta": enc.get("cuenta"), "empresa": enc.get("empresa"),
                      "cuit": enc.get("cuit"), "sin_movimientos": out.empty})
    return out


ETIQUETAS_BBVA = {COBRANZAS_SENAS: "Señas", "Acred. Fiserv": "Acreditaciones Tc"}


def persona_bbva(cat):
    """Señas a MERI (como el equipo arma los pendientes de BBVA); el resto como Hipotecario."""
    c = motor._norm(cat)
    if "sena" in c or "cobranza" in c:
        return "MERI"
    return motor._persona_de_categoria(cat)


SOCIEDADES_POR_CUIT = {"30716161591": "ERSA", "30718257510": "EASA", "30717516288": "Ronda",
                       "30716981076": "9dD", "30719170699": "Patagonia"}


def razon_social_de_cuit(cuit):
    """La razón social sale del CUIT que BBVA pone en el encabezado (Empresa: ...(30716161591))."""
    return SOCIEDADES_POR_CUIT.get(str(cuit or ""))


def mayor_tiene_senas(b_mayor: bytes) -> bool:
    """ERSA registra las señas en bloque ("Acrediitación Señas del dd/mm AL dd/mm"); Ronda no tiene
    señas: sus créditos son transferencias desde cuentas propias de otros bancos."""
    try:
        hoja = pd.read_excel(motor.BytesIO(b_mayor), header=None, dtype=str)
    except Exception:
        return True
    textos = pd.Series(hoja.to_numpy().ravel()).dropna().astype(str)
    return bool(textos.str.contains(r"\bse[ñn]as?\b", case=False, regex=True).any())


def _clasificar_recibidas(ext: pd.DataFrame) -> pd.DataFrame:
    """Sin señas: un crédito recibido es transferencia entre cuentas si el ordenante es la propia
    empresa (Datanet trae el nombre: 'PASEO RONDA', o el CUIT, o viene de otra cuenta BBVA propia
    'CTA.ORIGEN') y si no, cobranza."""
    ext = ext.copy()
    rec = ext["categoria_banco"].eq(COBRANZAS_SENAS)
    nombre = re.sub(r"\(.*", "", str(ext.attrs.get("empresa") or "")).upper().split()
    nombre = " ".join(w for w in nombre if w not in ("SA", "S.A.", "SRL", "SAS"))[:15].strip()
    texto = (ext["descripcion"] + " " + ext["detalle"]).str.upper()
    propia = texto.str.contains("CTA.ORIGEN", regex=False)
    if nombre:
        propia |= texto.str.contains(re.escape(nombre), regex=True)
    if ext.attrs.get("cuit"):
        propia |= texto.str.contains(str(ext.attrs["cuit"]), regex=False)
    ext.loc[rec, "categoria_banco"] = np.where(propia[rec], "Transf. entre cuentas", "Cobranzas")
    return ext


def correr_conciliacion_bbva(archivo_mayor, archivo_extracto, archivo_conciliacion_anterior=None,
                             analista="", razon_social=None, cuenta=None, archivos_conciliaciones_previas=None):
    """Cruce + conciliación completa de una cuenta BBVA. Devuelve (bytes del Excel, stats); en
    stats["pendientes_xlsx"] van los bytes del libro de pendientes por persona."""
    b_ext = motor._a_bytes(archivo_extracto)
    enc = normalize_extracto_bbva(motor.load_excel_file(motor.BytesIO(b_ext))).attrs
    cuenta = cuenta or enc.get("cuenta") or None
    razon_social = razon_social or razon_social_de_cuit(enc.get("cuit"))
    b_may = motor._a_bytes(archivo_mayor)
    senas = mayor_tiene_senas(b_may)
    normalizar = normalize_extracto_bbva if senas else (lambda df: _clasificar_recibidas(normalize_extracto_bbva(df)))
    buf, stats = motor.correr_conciliacion_completa(
        b_may, b_ext, archivo_conciliacion_anterior=archivo_conciliacion_anterior,
        analista=analista, razon_social=razon_social, banco=BANCO, cuenta=cuenta,
        archivos_conciliaciones_previas=archivos_conciliaciones_previas,
        normalizar_extracto=normalizar, senas=senas,
        etiquetas=ETIQUETAS_BBVA, persona_de=persona_bbva)
    stats["cuenta"] = cuenta
    if enc.get("sin_movimientos"):
        stats["aviso_extracto"] = ("El extracto no tiene movimientos en el período: el saldo del extracto es el "
                                   "'Saldo:' del encabezado, que BBVA informa al momento de bajar el archivo. Si la "
                                   "cuenta tuvo movimientos después del cierre, ese saldo no es el del cierre.")
    elif not enc.get("consistente", True):
        stats["aviso_extracto"] = ("Los 'Saldo Disponible' del extracto no cierran con los movimientos: revisar que "
                                   "el archivo esté completo (puede faltar algún renglón).")
    return buf, stats
