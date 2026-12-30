"""Conciliación Rappi — submódulo EASA.

Parte del cruce de facturas contra liquidaciones (logica_rappi) y sigue desde
el cuadro de conceptos: cruza las ventas de Rappi contra Dean y HIO, cruza las
facturas y las acreditaciones contra el mayor de recaudación, y deja armado el
cuadro de pendientes del mes siguiente. Devuelve el mismo zip del cruce más el
libro 'Conciliacion.xlsx'.

Input del mes siguiente: el Conciliacion.xlsx completo que devuelve la app. Se
lee la hoja 'Conciliación' y, sólo si llegan facturas atrasadas, la hoja
'Cuadro de conceptos'. (Un Excel con la sola hoja de conciliación también se
acepta, pero sin el reemplazo automático de facturas atrasadas.)

Formatos que se leen del cuadro de pendientes:
- Facturas: 'A-nnnn-nnnnnnnn Periodo dd-mm-aaaa al dd-mm-aaaa' (las provisorias
  tipo 'VARACC21023015 Periodo …' se aceptan; al llegar la definitiva hay que
  corregirles el número a mano).
- Liquidaciones a acreditar: 'Liquidacion dd/mm/aaaa a dd/mm/aaaa'.

Revisión 28/10/2026 (cierre de septiembre):
- El cuadro de pendientes puede traer todos los meses apilados: se trabaja
  sobre el último bloque y el resto se conserva como histórico.
- El mayor se recorta al último día del mes (venía con asientos de octubre).
- Las acreditaciones pendientes se leen sólo del bloque 'Acreditaciones de …
  Registradas en …' del último mes (antes tomaba líneas de meses viejos).
- Cruce de facturas por período: si el mayor tiene más importe que las
  facturas del período (otras ya registradas), o ninguna combinación explica
  la diferencia, la factura pasa al cruce por número en vez de quedar como
  'diferencia'.
- Las facturas no asignadas que ya están en el pendientes, o que son de un
  período posterior al mes, no se vuelven a imputar.
- Facturas atrasadas: cuando llega la factura de una liquidación de un mes
  anterior, se sacan del pendientes los conceptos que cubre, se pone la
  factura con su período y la diferencia va a 'Diferencia Percepción de IVA'
  (el reemplazo que antes se hacía a mano). Vinculación por período y total
  (margen 2%); si no hay una única liquidación posible, avisa y no toca nada.
- Conciliacion.xlsx incluye la hoja 'Cuadro de conceptos', con las
  liquidaciones de meses anteriores que siguen sin factura al final.
- Las líneas 'Ventas mm-aaaa …' que un cierre anterior agregó debajo del saldo
  se sacan cuando esas ventas ya están registradas en el mayor.
- El bloque del mes se arma con una línea por concepto (sumado) en orden
  alfabético, como el cuadro manual; la 'Diferencia de centavos' va al pie del
  bloque 'Diferencia de Venta y extracto' del mes.

Revisión 02/11/2026:
- Extracto bancario como input opcional (archivo_banco). Rappi transfiere cada
  liquidación por separado, así que se cruza transferencia contra liquidación:
  las no cobradas quedan en 'Acreditaciones de … Registradas en …' y las
  transferencias sin liquidación van al bloque 'Acreditaciones Rappi sin
  liquidación' ('Acreditación Rappi sin liquidación dd/mm/aaaa Comprobante N').
  El mes siguiente esas líneas se compensan con pagos netos o con la
  liquidación que las explique. Sin extracto, todo funciona como antes y ese
  bloque se arrastra sin cambios. Hoja 'Cruce banco' con el detalle.
"""

import calendar
import datetime as dt
import io
import itertools
import re
import unicodedata
import zipfile
from collections import Counter

import numpy as np
import pandas as pd
from openpyxl.styles import Font, PatternFill

from logica_rappi import (
    construir_stats_rappi,
    cuadro_conceptos_a_df,
    diferencias_por_concepto,
    escribir_salidas_rappi,
    procesar_rappi,
)

MESES_ES = ["", "Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio", "Julio",
            "Agosto", "Septiembre", "Octubre", "Noviembre", "Diciembre"]

TOLERANCIA_FACTURA = 0.01
TOLERANCIA_ACREDITACION = 5
CUIT_EASA = "30718257510"   # los comprobantes emitidos a otro CUIT se descartan

MAX_FILAS_COMBINACION_COMPLETA = 15
MAX_TAM_COMBINACION_RECORTADA = 3


def _avisar(advertencias, mensaje):
    if advertencias is not None:
        advertencias.append(mensaje)


def _normalizar(texto):
    if texto is None:
        return ''
    sin_tildes = unicodedata.normalize('NFKD', str(texto))
    sin_tildes = ''.join(c for c in sin_tildes if not unicodedata.combining(c))
    return re.sub(r'[^a-z0-9]', '', sin_tildes.lower())


def _buscar_col(df, *claves, obligatoria=True, nombre_humano=None):
    claves_norm = [_normalizar(c) for c in claves]
    for col in df.columns:
        col_norm = _normalizar(col)
        if all(k in col_norm for k in claves_norm):
            return col
    if obligatoria:
        raise ValueError(
            f"No se encontró la columna '{nombre_humano or ' '.join(claves)}'. "
            f"Columnas del archivo: {list(df.columns)}"
        )
    return None


def _renombrar_columnas(df, mapa):
    renombres = {}
    for canonico, claves in mapa.items():
        if canonico in df.columns:
            continue
        col = _buscar_col(df, *claves, obligatoria=True, nombre_humano=canonico)
        renombres[col] = canonico
    return df.rename(columns=renombres)


def _leer_bytes(archivo):
    if hasattr(archivo, 'getvalue'):
        return archivo.getvalue()
    try:
        archivo.seek(0)
    except (AttributeError, OSError):
        pass
    return archivo.read()


def _como_archivo(datos, nombre=None):
    buf = io.BytesIO(datos)
    if nombre:
        buf.name = nombre
    return buf


def _tiene_columnas(df, grupos_clave):
    return all(_buscar_col(df, *claves, obligatoria=False) is not None for claves in grupos_clave)


def _leer_reporte(archivo, etiqueta, grupos_clave=()):
    datos = _leer_bytes(archivo)
    df = pd.read_excel(_como_archivo(datos))

    if not grupos_clave or _tiene_columnas(df, grupos_clave):
        return df

    crudo = pd.read_excel(_como_archivo(datos), header=None, nrows=15)
    for i in range(len(crudo)):
        fila = [_normalizar(v) for v in crudo.iloc[i].tolist()]
        if all(any(all(_normalizar(k) in celda for k in claves) for celda in fila)
               for claves in grupos_clave):
            return pd.read_excel(_como_archivo(datos), header=i)

    esperadas = ', '.join(' '.join(claves) for claves in grupos_clave)
    raise ValueError(
        f"El archivo cargado en «{etiqueta}» no parece ser ese reporte: no tiene "
        f"las columnas esperadas ({esperadas}). Columnas encontradas: {list(df.columns)}. "
        "Revisá que no se haya mezclado con otro de los archivos."
    )


def _leer_pendientes(archivo, etiqueta):
    """Acepta el Conciliacion.xlsx completo que devuelve la app (toma la hoja
    'Conciliación') o un Excel con esa sola hoja (toma la primera)."""
    datos = _leer_bytes(archivo)
    hojas = pd.ExcelFile(_como_archivo(datos)).sheet_names
    hoja = next((h for h in hojas if _normalizar(h) == "conciliacion"), hojas[0])
    df = pd.read_excel(_como_archivo(datos), sheet_name=hoja, header=None)

    if df.shape[1] < 4:
        raise ValueError(
            f"El archivo cargado en «{etiqueta}» tiene {df.shape[1]} columna/s: el cuadro "
            "de pendientes necesita al menos 4 (el texto va en la segunda y el monto en la cuarta)."
        )

    texto = df.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else _normalizar(x))
    if not texto.str.startswith("saldosegunmayorcontable").any():
        raise ValueError(
            f"El archivo cargado en «{etiqueta}» no parece el cuadro de pendientes: "
            "no tiene la línea 'Saldo según Mayor Contable'. "
            "Revisá que no se haya mezclado con otro de los archivos."
        )

    return df


def separar_historico_y_ultimo_bloque(df_pendientes, advertencias=None):
    """El archivo de conciliación acumula un bloque por mes (cada uno arranca
    con una fecha y 'Saldo según Mayor Contable al ...'). Se trabaja sólo sobre
    el último bloque; el resto queda como histórico y se vuelve a escribir tal
    cual adelante del bloque nuevo. Devuelve (historico, ultimo_bloque)."""
    texto = df_pendientes.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else _normalizar(x))
    idx_saldo = [i for i, t in texto.items() if t.startswith("saldosegunmayorcontable")]
    inicio = idx_saldo[-1]
    # La fila de fecha que encabeza el bloque va con él.
    if inicio > 0 and isinstance(df_pendientes.iloc[inicio - 1, 1], (pd.Timestamp, dt.date, dt.datetime)):
        inicio -= 1
    elif inicio > 1 and df_pendientes.iloc[inicio - 1].isna().all() and \
            isinstance(df_pendientes.iloc[inicio - 2, 1], (pd.Timestamp, dt.date, dt.datetime)):
        inicio -= 2
    if len(idx_saldo) > 1:
        _avisar(advertencias,
                f"El cuadro de pendientes trae {len(idx_saldo)} meses apilados: se tomó el último "
                f"(fila {inicio + 1}) y los anteriores se conservan como histórico.")
    historico = df_pendientes.iloc[:inicio].reset_index(drop=True)
    ultimo = df_pendientes.iloc[inicio:].reset_index(drop=True)
    return historico, ultimo


def filtrar_mayor_hasta_fin_de_mes(recaudacion, anio, mes_numero, advertencias=None):
    """El mayor suele exportarse con asientos del mes siguiente (facturas que
    se registran en los primeros días de octubre, por ejemplo). Todo lo
    posterior al último día del mes que se concilia queda afuera: si no, el
    saldo final no es el del cierre y facturas todavía no registradas al cierre
    aparecen como cobradas."""
    df = recaudacion.copy()
    col_fecha = next((c for c in df.columns if _normalizar(c) == 'fecha'), None) or \
        _buscar_col(df, 'fecha', nombre_humano='Fecha')
    fechas = pd.to_datetime(df[col_fecha], errors='coerce', dayfirst=True)
    tope = pd.Timestamp(anio, mes_numero, calendar.monthrange(anio, mes_numero)[1])
    posteriores = fechas > tope
    if posteriores.any():
        _avisar(advertencias,
                f"Mayor: se excluyeron {int(posteriores.sum())} asiento/s posteriores al "
                f"{tope:%d/%m/%Y} (quedan para el mes siguiente).")
    return df[~posteriores].reset_index(drop=True)


def _normalizar_id(serie):
    def _conv(x):
        if pd.isna(x):
            return None
        s = str(x).strip()
        if re.match(r'^\d+\.0$', s):
            s = s.split('.')[0]
        return s
    return serie.apply(_conv)


def _hasta_fecha(serie, tope):
    fechas = pd.to_datetime(serie, errors='coerce')
    if fechas.empty:
        return pd.Series([], dtype=bool, index=serie.index)
    return fechas <= tope


def _buscar_subset(registros_df, objetivo_valor, col_valor="Importe", advertencias=None):
    registros = list(registros_df.itertuples())
    objetivo = round(abs(objetivo_valor), 2)

    tam_max = len(registros)
    if tam_max > MAX_FILAS_COMBINACION_COMPLETA:
        tam_max = MAX_TAM_COMBINACION_RECORTADA
        _avisar(advertencias,
                f"Hay {len(registros)} filas para explicar {objetivo}: se probaron "
                f"combinaciones de hasta {tam_max} filas para no colgar el proceso.")

    for tam in range(1, tam_max + 1):
        encontrados = [c for c in itertools.combinations(registros, tam)
                       if round(sum(getattr(r, col_valor) for r in c), 2) == objetivo]
        if encontrados:
            if len(encontrados) > 1:
                _avisar(advertencias,
                        f"{len(encontrados)} combinaciones de {tam} fila/s explican "
                        f"{objetivo}: se tomó la primera.")
            return [r.Index for r in encontrados[0]]
    return None


def importar_ventas_rappi(archivos_liq):
    dfs = []
    for nombre, datos in archivos_liq:
        try:
            df = pd.read_excel(_como_archivo(datos), sheet_name="Detalle", header=1)
        except ValueError:
            continue
        if "Tipo de transacción" not in df.columns:
            continue
        mask_orden = df["Tipo de transacción"].astype(str).str.strip().str.upper() == "ORDEN"
        df_filtrado = df[mask_orden].copy()
        df_filtrado["_archivo_origen"] = nombre
        dfs.append(df_filtrado)

    return pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()


def depurar_venta_rappi(df):
    df = df.copy()

    meses = {'ene': '01', 'feb': '02', 'mar': '03', 'abr': '04',
             'may': '05', 'jun': '06', 'jul': '07', 'ago': '08',
             'sep': '09', 'oct': '10', 'nov': '11', 'dic': '12'}

    def parsear_fecha_hora(texto):
        if pd.isna(texto):
            return pd.NaT
        if isinstance(texto, pd.Timestamp):
            return texto

        texto = str(texto).strip().lower()
        primer_digito = re.search(r'\d', texto)
        if not primer_digito:
            return pd.NaT
        texto_recortado = texto[primer_digito.start():]

        m = re.match(
            r'(\d{1,2})\s+([a-zñáéíóú]+)\.\s+(\d{4}),\s+(\d{1,2}):(\d{2}):(\d{2})\s*(a|p)\.\s*m\.',
            texto_recortado
        )
        if not m:
            return pd.to_datetime(texto, errors="coerce")

        dia, mes_abr, anio, hora, minuto, segundo, periodo = m.groups()
        mes = meses[mes_abr[:3]]
        hora = int(hora)
        if periodo == 'p' and hora != 12:
            hora += 12
        if periodo == 'a' and hora == 12:
            hora = 0
        return pd.Timestamp(f"{anio}-{mes}-{dia.zfill(2)} {hora:02d}:{minuto}:{segundo}")

    fecha_hora = df["Fecha de creación orden"].apply(parsear_fecha_hora)

    idx_col = df.columns.get_loc("Fecha de creación orden")
    df = df.drop(columns=["Fecha de creación orden"])
    df.insert(idx_col, "Hora", fecha_hora.dt.strftime("%H:%M:%S"))
    df.insert(idx_col, "Fecha", fecha_hora.dt.normalize())

    def a_objeto_id(serie):
        return serie.apply(lambda x: str(int(x)) if pd.notna(x) else None).astype(object)

    for col in ["ID de la órden", "ID del paidlot", "ID de la tienda"]:
        if col in df.columns:
            df[col] = a_objeto_id(df[col])

    for col in df.select_dtypes(include="float64").columns:
        df[col] = df[col].round(2)

    idx_venta_bruta = df.columns.get_loc("Venta Bruta")
    df.insert(
        idx_venta_bruta + 1,
        "Venta Neta",
        (df["Venta Bruta"] + df["Descuento de Producto asumido por el aliado"]).round(2)
    )

    return df


def depurar_dean_rappi(df, advertencias=None):
    df = _renombrar_columnas(df.copy(), {
        'Fecha':    ('fecha',),
        'Online':   ('online',),
        'Efectivo': ('efectivo',),
    })

    fecha_hora = pd.to_datetime(df["Fecha"], dayfirst=True, errors="coerce")

    idx_col = df.columns.get_loc("Fecha")
    df = df.drop(columns=["Fecha"])
    df.insert(idx_col, "Hora", fecha_hora.dt.strftime("%H:%M:%S"))
    df.insert(idx_col, "Fecha", fecha_hora.dt.normalize())

    filas_antes = len(df)
    df = df[df["Fecha"].notna()].reset_index(drop=True)
    if filas_antes != len(df):
        _avisar(advertencias, f"Dean: se descartaron {filas_antes - len(df)} filas sin fecha.")

    idx_efectivo = df.columns.get_loc("Efectivo")
    df.insert(idx_efectivo + 1, "Importe", df["Online"].fillna(0) + df["Efectivo"].fillna(0))

    for col in df.select_dtypes(include="float64").columns:
        df[col] = df[col].round(2)

    return df


def cruzar_hio_documento_metodo(df_hio_documento, df_hio_metodo):
    df_hio_metodo = _renombrar_columnas(df_hio_metodo.copy(), {
        'Serie / Número': ('serie',),
        'Medio Pago':     ('medio', 'pago'),
    })
    df_hio_documento = _renombrar_columnas(df_hio_documento.copy(), {
        'Serie / Número': ('serie',),
    })

    df_hio_metodo = df_hio_metodo[
        df_hio_metodo["Medio Pago"].astype(str).str.upper().str.contains("RAPPI", na=False)
    ].copy()

    df_hio_documento["Serie / Número"] = df_hio_documento["Serie / Número"].astype(str).str.strip()
    df_hio_metodo["Serie / Número"] = df_hio_metodo["Serie / Número"].astype(str).str.strip()

    df_hio_documento["_matched"] = False
    df_hio_metodo["_matched"] = False

    for i, row_doc in df_hio_documento.iterrows():
        candidatos = df_hio_metodo[
            (df_hio_metodo["Serie / Número"] == row_doc["Serie / Número"]) &
            (~df_hio_metodo["_matched"])
        ]
        if not candidatos.empty:
            j = candidatos.index[0]
            df_hio_documento.at[i, "_matched"] = True
            df_hio_metodo.at[j, "_matched"] = True

    match_documento = df_hio_documento[df_hio_documento["_matched"]].drop(columns="_matched")
    falta_documento = df_hio_documento[~df_hio_documento["_matched"]].drop(columns="_matched")
    falta_metodo = df_hio_metodo[~df_hio_metodo["_matched"]].drop(columns="_matched")

    return match_documento, falta_documento, falta_metodo


def cruzar_dean(df_venta_rappi_dep, df_dean_dep):
    df_rappi_dean = df_venta_rappi_dep[
        df_venta_rappi_dep["Nombre de la tienda"].astype(str).str.contains("Dean", case=False, na=False)
    ].copy()
    df_dean = _renombrar_columnas(df_dean_dep.copy(), {
        'Nº Transacción': ('transacc',),
    })

    df_rappi_dean["ID de la órden"] = _normalizar_id(df_rappi_dean["ID de la órden"])
    df_dean["Nº Transacción"] = _normalizar_id(df_dean["Nº Transacción"])

    df_rappi_dean["_matched"] = False
    df_dean["_matched"] = False
    df_rappi_dean["Importe Dean"] = np.nan

    for i, row_dean in df_dean.iterrows():
        candidatos = df_rappi_dean[
            (df_rappi_dean["ID de la órden"] == row_dean["Nº Transacción"]) &
            (~df_rappi_dean["_matched"])
        ]
        if not candidatos.empty:
            j = candidatos.index[0]
            df_dean.at[i, "_matched"] = True
            df_rappi_dean.at[j, "_matched"] = True
            df_rappi_dean.at[j, "Importe Dean"] = row_dean["Importe"]

    df_rappi_dean["Diferencia"] = (
        df_rappi_dean["Importe Dean"] - df_rappi_dean["Venta Neta"]
    ).round(2)

    match_dean1 = df_dean[df_dean["_matched"]].drop(columns="_matched")
    match_rappi_dean1 = df_rappi_dean[df_rappi_dean["_matched"]].drop(columns="_matched")
    falta_rappi_dean1 = df_dean[~df_dean["_matched"]].drop(columns="_matched")
    falta_dean1 = df_rappi_dean[~df_rappi_dean["_matched"]].drop(
        columns=["_matched", "Importe Dean", "Diferencia"])

    return match_dean1, match_rappi_dean1, falta_rappi_dean1, falta_dean1


def cruzar_hio(df_hio, df_venta_rappi_dep):
    df_rappi_hio = df_venta_rappi_dep[
        ~df_venta_rappi_dep["Nombre de la tienda"].astype(str).str.contains(
            "dean|atalaya", case=False, na=False, regex=True
        )
    ].copy()
    df_hio = _renombrar_columnas(df_hio.copy(), {
        'Localizador': ('localizador',),
        'Venta':       ('venta',),
    })

    df_rappi_hio["ID de la órden"] = _normalizar_id(df_rappi_hio["ID de la órden"])
    df_hio["Localizador"] = _normalizar_id(df_hio["Localizador"])

    df_rappi_hio["_matched"] = False
    df_hio["_matched"] = False
    df_rappi_hio["Importe Hio"] = np.nan

    for i, row_hio in df_hio.iterrows():
        candidatos = df_rappi_hio[
            (df_rappi_hio["ID de la órden"] == row_hio["Localizador"]) &
            (~df_rappi_hio["_matched"])
        ]
        if not candidatos.empty:
            j = candidatos.index[0]
            df_hio.at[i, "_matched"] = True
            df_rappi_hio.at[j, "_matched"] = True
            df_rappi_hio.at[j, "Importe Hio"] = row_hio["Venta"]

    df_rappi_hio["Diferencia"] = (
        df_rappi_hio["Importe Hio"] - df_rappi_hio["Venta Neta"]
    ).round(2)

    # Un localizador repetido en HIO es la misma orden facturada dos veces: el
    # primer documento cruza y los demás quedan en falta, marcados para que el
    # cruce por fecha + monto no los empareje con otra orden.
    usados = set(df_hio.loc[df_hio["_matched"], "Localizador"].dropna())
    df_hio["_repetido"] = ~df_hio["_matched"] & df_hio["Localizador"].isin(usados)

    match_hio = df_hio[df_hio["_matched"]].drop(columns=["_matched", "_repetido"])
    match_hio_rappi1 = df_rappi_hio[df_rappi_hio["_matched"]].drop(columns="_matched")
    falta_rappi_hio1 = df_hio[~df_hio["_matched"]].drop(columns="_matched")
    falta_hio1 = df_rappi_hio[~df_rappi_hio["_matched"]].drop(
        columns=["_matched", "Importe Hio", "Diferencia"])

    return match_hio, match_hio_rappi1, falta_rappi_hio1, falta_hio1


def cruzar_hio_fecha_venta(falta_rappi_hio1, falta_hio1):
    def _hora_a_timedelta(serie):
        def _conv(x):
            if pd.isna(x):
                return pd.NaT
            if isinstance(x, dt.time):
                return pd.Timedelta(hours=x.hour, minutes=x.minute, seconds=x.second)
            return pd.to_timedelta(str(x), errors="coerce")
        return serie.apply(_conv)

    df_hio = falta_rappi_hio1.copy()
    df_rappi = falta_hio1.copy()

    df_hio["Fecha"] = pd.to_datetime(df_hio["Fecha"], errors="coerce").dt.normalize()
    df_rappi["Fecha"] = pd.to_datetime(df_rappi["Fecha"], errors="coerce").dt.normalize()

    df_hio["Venta"] = df_hio["Venta"].round(2)
    df_rappi["Venta Neta"] = df_rappi["Venta Neta"].round(2)

    df_hio["_hora_td"] = _hora_a_timedelta(df_hio["Hora"])
    df_rappi["_hora_td"] = _hora_a_timedelta(df_rappi["Hora"])

    df_hio["_matched"] = False
    df_rappi["_matched"] = False
    df_rappi["Importe Hio"] = np.nan

    if "_repetido" not in df_hio.columns:
        df_hio["_repetido"] = False

    for i, row_hio in df_hio.iterrows():
        if row_hio["_repetido"]:
            continue   # localizador repetido en HIO: va directo a falta
        candidatos = df_rappi[
            (df_rappi["Fecha"] == row_hio["Fecha"]) &
            (df_rappi["Venta Neta"] == row_hio["Venta"]) &
            (~df_rappi["_matched"])
        ]
        if candidatos.empty:
            continue
        if len(candidatos) == 1:
            j = candidatos.index[0]
        else:
            diffs = (candidatos["_hora_td"] - row_hio["_hora_td"]).abs()
            j = diffs.idxmin()

        df_hio.at[i, "_matched"] = True
        df_rappi.at[j, "_matched"] = True
        df_rappi.at[j, "Importe Hio"] = row_hio["Venta"]

    df_rappi["Diferencia"] = (df_rappi["Importe Hio"] - df_rappi["Venta Neta"]).round(2)

    match_hio2 = df_hio[df_hio["_matched"]].drop(columns=["_matched", "_hora_td", "_repetido"])
    match_hio_rappi2 = df_rappi[df_rappi["_matched"]].drop(columns=["_matched", "_hora_td"])
    falta_rappi_hio2 = df_hio[~df_hio["_matched"]].drop(columns=["_matched", "_hora_td", "_repetido"])
    falta_hio2 = df_rappi[~df_rappi["_matched"]].drop(
        columns=["_matched", "_hora_td", "Importe Hio", "Diferencia"])

    return match_hio2, match_hio_rappi2, falta_rappi_hio2, falta_hio2


def calcular_total_dean(df_venta_rappi_dep, df_dean_dep):
    rappi_dean = df_venta_rappi_dep[
        df_venta_rappi_dep["Nombre de la tienda"].astype(str).str.contains("dean", case=False, na=False)
    ]
    if rappi_dean.empty and df_dean_dep.empty:
        return None
    return round(rappi_dean["Venta Neta"].sum() - df_dean_dep["Importe"].sum(), 2)


def calcular_total_hio(match_hio_rappi1, falta_rappi_hio2, falta_hio2):
    """Rappi − HIO abierto por cruce: (Rappi − HIO) de lo cruzado por localizador
    + Rappi sin HIO − HIO sin Rappi (lo cruzado sin localizador es por importe
    exacto, da 0). Es igual al total Rappi − total HIO."""
    if match_hio_rappi1.empty and falta_rappi_hio2.empty and falta_hio2.empty:
        return None
    diferencia_localizador = match_hio_rappi1["Diferencia"].sum()   # HIO − Rappi
    hio_sin_rappi = falta_rappi_hio2["Venta"].sum()
    rappi_sin_hio = falta_hio2["Venta Neta"].sum()
    return round(-diferencia_localizador + rappi_sin_hio - hio_sin_rappi, 2)


def calcular_venta_dean(df_dean_dep):
    return round(df_dean_dep["Importe"].sum(), 2)


def calcular_venta_hio(df_hio):
    return round(df_hio["Venta"].sum(), 2)


PATRON_FACTURA_NUM = re.compile(r'^A-\d{4}-\d{8}$')
PATRON_FACTURA_CTA_DIA = re.compile(r'^[A-Za-z]+\d+$')
PATRON_LIQUIDACION = re.compile(r'^Liquidacion (\d{2})/(\d{2})/(\d{4}) a (\d{2})/(\d{2})/(\d{4})$')
PATRON_FECHA_PAGO = re.compile(r'^Fecha de Pago (\d{2})/(\d{2})/(\d{4})$')
# '<Nro Factura> Periodo dd-mm-aaaa al dd-mm-aaaa' (como se escribe en el pendientes)
PATRON_FACTURA_CON_PERIODO = re.compile(
    r'^(A-\d{4}-\d{8}|[A-Za-z]+\d+)\s+Periodo\s+(?:del\s+)?(\d{2}-\d{2}-\d{4})\s+al\s+(\d{2}-\d{2}-\d{4})$'
)


def _texto_concepto(row):
    return str(row["Concepto"]).strip() if pd.notna(row["Concepto"]) else ""


def extraer_facturas_cuadro_conceptos(df_cuadro_conceptos):
    periodo_actual, fecha_pago_actual = None, None
    filas = []

    for idx, row in df_cuadro_conceptos.iterrows():
        texto = _texto_concepto(row)
        monto = row["Monto"]

        if texto == "Facturas no asignadas":
            periodo_actual, fecha_pago_actual = None, None
            continue
        if texto == "":
            continue

        m_liq = PATRON_LIQUIDACION.match(texto)
        if m_liq:
            d1, m1, a1, d2, m2, a2 = m_liq.groups()
            periodo_actual = f"Periodo {d1}-{m1}-{a1} al {d2}-{m2}-{a2}"
            continue

        m_pago = PATRON_FECHA_PAGO.match(texto)
        if m_pago:
            dp, mp, ap = m_pago.groups()
            fecha_pago_actual = pd.Timestamp(int(ap), int(mp), int(dp))
            continue

        # Una factura no asignada puede venir con su período escrito al lado
        # ('A-0002-02046013 Periodo 01-10-2026 al 04-10-2026'): se usa ese.
        m_fac = PATRON_FACTURA_CON_PERIODO.match(texto)
        if m_fac:
            nro, periodo_propio = m_fac.group(1), f"Periodo {m_fac.group(2)} al {m_fac.group(3)}"
        else:
            nro, periodo_propio = texto, None

        if PATRON_FACTURA_NUM.match(nro) or PATRON_FACTURA_CTA_DIA.match(nro):
            formato = "numerico" if PATRON_FACTURA_NUM.match(nro) else "cuentas_al_dia"
            filas.append({
                "Orden": idx,
                "Nro Factura": nro,
                "Importe": round(float(monto), 2),
                "Formato": formato,
                "Periodo": periodo_actual or periodo_propio,
                "Fecha de Pago": fecha_pago_actual,
                "Asignada": periodo_actual is not None,
            })

    return pd.DataFrame(
        filas, columns=["Orden", "Nro Factura", "Importe", "Formato", "Periodo", "Fecha de Pago", "Asignada"]
    ).reset_index(drop=True)


def depurar_facturas_no_asignadas(facturas_periodo_actual, facturas_pendientes, anio, mes_numero,
                                  advertencias=None):
    """Las facturas que no matchearon con ninguna liquidación del mes pueden ser
    de dos clases que no corresponden a este cierre:
    - las que ya figuran en el cuadro de pendientes del mes anterior (se cruzan
      por ese lado; si quedaran acá también, se contarían dos veces);
    - las de períodos posteriores al mes (se subieron facturas de octubre al
      conciliar septiembre): van al mes que viene.
    Las demás (sin liquidación y sin período posterior) se dejan, con aviso."""
    df = facturas_periodo_actual.copy()
    if df.empty:
        return df

    ya_pendientes = set(facturas_pendientes["Nro Factura"]) if facturas_pendientes is not None else set()
    tope = pd.Timestamp(anio, mes_numero, calendar.monthrange(anio, mes_numero)[1])

    def _inicio_periodo(p):
        m = re.match(r'^Periodo (\d{2})-(\d{2})-(\d{4})', str(p))
        return pd.Timestamp(int(m.group(3)), int(m.group(2)), int(m.group(1))) if m else pd.NaT

    no_asignada = ~df["Asignada"].astype(bool)
    repetida = no_asignada & df["Nro Factura"].isin(ya_pendientes)
    posterior = no_asignada & (df["Periodo"].apply(_inicio_periodo) > tope)
    sin_dato = no_asignada & ~repetida & ~posterior

    if repetida.any():
        _avisar(advertencias,
                f"Facturas no asignadas que ya estaban en el cuadro de pendientes (se cruzan por ahí): "
                f"{', '.join(df.loc[repetida, 'Nro Factura'])}.")
    if posterior.any():
        _avisar(advertencias,
                f"Facturas de períodos posteriores al {tope:%d/%m/%Y}, se dejan para el mes siguiente: "
                f"{', '.join(df.loc[posterior, 'Nro Factura'])}.")
    if sin_dato.any():
        _avisar(advertencias,
                f"Facturas sin liquidación del mes (se cruzan igual contra el mayor): "
                f"{', '.join(df.loc[sin_dato, 'Nro Factura'])}.")

    return df[~repetida & ~posterior].reset_index(drop=True)


def extraer_conceptos_cuadro_conceptos(df_cuadro_conceptos):
    tienda_actual, periodo_actual, fecha_pago_actual = None, None, None
    filas = []

    for idx, row in df_cuadro_conceptos.iterrows():
        texto = _texto_concepto(row)
        monto = row["Monto"]

        if texto == "Facturas no asignadas":
            tienda_actual, periodo_actual, fecha_pago_actual = None, None, None
            continue
        if texto == "":
            continue

        m_liq = PATRON_LIQUIDACION.match(texto)
        if m_liq:
            d1, m1, a1, d2, m2, a2 = m_liq.groups()
            periodo_actual = f"Periodo {d1}-{m1}-{a1} al {d2}-{m2}-{a2}"
            continue

        m_pago = PATRON_FECHA_PAGO.match(texto)
        if m_pago:
            dp, mp, ap = m_pago.groups()
            fecha_pago_actual = pd.Timestamp(int(ap), int(mp), int(dp))
            continue

        if pd.isna(monto):
            tienda_actual = texto
            continue

        if texto == "Valor total a transferir":
            continue
        if PATRON_FACTURA_NUM.match(texto) or PATRON_FACTURA_CTA_DIA.match(texto) \
                or PATRON_FACTURA_CON_PERIODO.match(texto):
            continue

        filas.append({
            "Orden": idx,
            "Concepto": texto,
            "Monto": round(float(monto), 2),
            "Tienda": tienda_actual,
            "Periodo": periodo_actual,
            "Fecha de Pago": fecha_pago_actual,
        })

    return pd.DataFrame(
        filas, columns=["Orden", "Concepto", "Monto", "Tienda", "Periodo", "Fecha de Pago"]
    ).reset_index(drop=True)


def extraer_liquidaciones_cuadro_conceptos(df_cuadro_conceptos):
    tienda_actual, concepto_actual, fecha_pago_actual = None, None, None
    filas = []

    for idx, row in df_cuadro_conceptos.iterrows():
        texto = _texto_concepto(row)
        monto = row["Monto"]

        if texto == "Facturas no asignadas":
            break
        if texto == "":
            continue

        if PATRON_LIQUIDACION.match(texto):
            concepto_actual = texto
            continue

        m_pago = PATRON_FECHA_PAGO.match(texto)
        if m_pago:
            dp, mp, ap = m_pago.groups()
            fecha_pago_actual = pd.Timestamp(int(ap), int(mp), int(dp))
            continue

        if texto == "Valor total a transferir":
            filas.append({
                "Orden": idx,
                "Tienda": tienda_actual,
                "Concepto": concepto_actual,
                "Fecha de Pago": fecha_pago_actual,
                "Importe": round(float(monto), 2),
            })
            continue

        if pd.isna(monto):
            tienda_actual = texto

    return pd.DataFrame(
        filas, columns=["Orden", "Tienda", "Concepto", "Fecha de Pago", "Importe"]
    ).reset_index(drop=True)


def detectar_mes_cuadro_conceptos(df_cuadro_conceptos, advertencias=None):
    meses = []
    for _, row in df_cuadro_conceptos.iterrows():
        m = PATRON_LIQUIDACION.match(_texto_concepto(row))
        if m:
            meses.append((int(m.group(3)), int(m.group(2))))

    if not meses:
        return None, None

    (anio, mes), cantidad = Counter(meses).most_common(1)[0]
    if len(set(meses)) > 1:
        _avisar(advertencias,
                f"El cuadro tiene liquidaciones de {len(set(meses))} meses distintos: "
                f"se tomó {mes:02d}/{anio} ({cantidad} de {len(meses)} liquidaciones).")
    return anio, mes


def _resolver_mes(anio, mes_numero, cuadro_conceptos, advertencias=None):
    if anio is not None and mes_numero is not None:
        return anio, mes_numero
    if cuadro_conceptos is None:
        raise ValueError("Pasá anio y mes_numero, o cuadro_conceptos para detectarlos.")
    anio, mes_numero = detectar_mes_cuadro_conceptos(cuadro_conceptos, advertencias)
    if anio is None:
        raise ValueError("No se pudo detectar el mes: el cuadro no tiene liquidaciones.")
    return anio, mes_numero


def _preparar_recaudacion(recaudacion):
    df_rec = _renombrar_columnas(recaudacion.copy(), {
        'Comentario':  ('comentario',),
        'Haber':       ('haber',),
        'Su factura':  ('sufactura',),
    })
    df_rec["Su factura"] = df_rec["Su factura"].astype(str).str.strip()
    df_rec.loc[df_rec["Su factura"].isin(["nan", "None", ""]), "Su factura"] = None
    return df_rec


def _homologar_factura(nro):
    m = re.match(r'^A-(\d{4}-\d{8})$', str(nro).strip())
    return m.group(1) if m else None


def cruzar_facturas_periodo_actual(recaudacion, facturas_periodo_actual, advertencias=None):
    def _digitos(texto):
        return re.sub(r'\D', '', str(texto))

    sin_periodo = facturas_periodo_actual[facturas_periodo_actual["Periodo"].isna()].copy()
    con_periodo = facturas_periodo_actual[facturas_periodo_actual["Periodo"].notna()].copy()

    df_rec = _preparar_recaudacion(recaudacion)

    es_periodo_txt = df_rec["Comentario"].astype(str).str.strip().str.lower().str.startswith("periodo")
    resumen = df_rec[es_periodo_txt].groupby("Comentario", as_index=False)["Haber"].sum()
    resumen["Haber"] = resumen["Haber"].round(2)
    resumen["_digitos"] = resumen["Comentario"].apply(_digitos)

    def _buscar_haber_periodo(digitos_periodo):
        c = resumen[resumen["_digitos"].apply(lambda d: bool(d) and digitos_periodo.startswith(d))]
        return c["Haber"].sum() if not c.empty else None

    filas_match, filas_diferencia, candidatas = [], [], []

    for periodo, grupo in con_periodo.groupby("Periodo"):
        importe_total = round(grupo["Importe"].sum(), 2)
        haber = _buscar_haber_periodo(_digitos(periodo))
        if haber is None:
            candidatas.append(grupo)
            continue
        diff = round(haber - importe_total, 2)
        if abs(diff) <= TOLERANCIA_FACTURA:
            filas_match.append({"Periodo": periodo, "Nro Factura": None,
                                "Importe": importe_total, "Haber": haber})
            continue
        # Si el mayor tiene MÁS que las facturas del grupo, el excedente es de
        # otras facturas del mismo período ya registradas: el total por período
        # no sirve y se pasa al cruce por número. Si tiene MENOS, se busca qué
        # facturas faltan; si ninguna combinación lo explica, también se pasa
        # al cruce por número en lugar de darlo por diferencia.
        idx_faltante = _buscar_subset(grupo, diff, advertencias=advertencias) if diff < 0 else None
        if idx_faltante is None:
            candidatas.append(grupo)
            continue
        candidatas.append(grupo.loc[idx_faltante])
        # Cruce parcial: las que cruzaron van una por una (ver cruzar_facturas_pendientes).
        for _, f in grupo.drop(index=idx_faltante).iterrows():
            filas_match.append({"Periodo": periodo, "Nro Factura": f["Nro Factura"],
                                "Importe": f["Importe"], "Haber": f["Importe"]})

    candidatas.append(sin_periodo)
    df_candidatas = pd.concat(candidatas, ignore_index=True) if candidatas else \
        pd.DataFrame(columns=facturas_periodo_actual.columns)

    haber_por_factura = df_rec.dropna(subset=["Su factura"]).groupby("Su factura")["Haber"].sum()

    pre_falta = []
    for _, fila in df_candidatas.iterrows():
        key = _homologar_factura(fila["Nro Factura"])
        if key is None or key not in haber_por_factura.index:
            pre_falta.append({"Orden": fila["Orden"], "Periodo": fila["Periodo"],
                              "Nro Factura": fila["Nro Factura"], "Importe": fila["Importe"],
                              "Fecha de Pago": fila["Fecha de Pago"]})
            continue
        haber = round(haber_por_factura[key], 2)
        diff = round(haber - fila["Importe"], 2)
        if abs(diff) <= TOLERANCIA_FACTURA:
            filas_match.append({"Periodo": fila["Periodo"], "Nro Factura": fila["Nro Factura"],
                                "Importe": fila["Importe"], "Haber": haber})
        else:
            filas_diferencia.append({"Periodo": fila["Periodo"], "Nro Factura": fila["Nro Factura"],
                                     "Diferencia": diff})

    agregados = (df_rec[es_periodo_txt & df_rec["Su factura"].isna()]
                 .groupby("Comentario", as_index=False)["Haber"].sum())
    agregados["Haber"] = agregados["Haber"].round(2)

    pool = pd.DataFrame(pre_falta, columns=["Orden", "Periodo", "Nro Factura", "Importe", "Fecha de Pago"])
    usados = set()

    if not pool.empty:
        for _, fila_agg in agregados.iterrows():
            disponibles = pool[~pool.index.isin(usados)]
            if disponibles.empty:
                break
            idx_match = _buscar_subset(disponibles, fila_agg["Haber"],
                                       col_valor="Importe", advertencias=advertencias)
            if idx_match is None:
                continue
            usados.update(idx_match)
            for _, f in pool.loc[idx_match].iterrows():
                filas_match.append({"Periodo": f["Periodo"], "Nro Factura": f["Nro Factura"],
                                    "Importe": f["Importe"], "Haber": f["Importe"]})

    falta = pool[~pool.index.isin(usados)].reset_index(drop=True)
    match = pd.DataFrame(filas_match, columns=["Periodo", "Nro Factura", "Importe", "Haber"])
    diferencia = pd.DataFrame(filas_diferencia, columns=["Periodo", "Nro Factura", "Diferencia"])

    return match, falta, diferencia


def extraer_facturas_pendientes(df_pendientes):
    patron_completo = re.compile(
        r'^(A-\d{4}-\d{8}|[A-Za-z]+\d+)\s+Periodo\s+(?:del\s+)?(\d{2}-\d{2}-\d{4})\s+al\s+(\d{2}-\d{2}-\d{4})$'
    )

    texto = df_pendientes.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else str(x).strip())
    monto = pd.to_numeric(df_pendientes.iloc[:, 3], errors="coerce")

    filas = []
    for idx, t in texto.items():
        m = patron_completo.match(t)
        if not m or pd.isna(monto[idx]):
            continue
        nro_factura, periodo = m.group(1), f"Periodo {m.group(2)} al {m.group(3)}"
        formato = "numerico" if PATRON_FACTURA_NUM.match(nro_factura) else (
            "cuentas_al_dia" if PATRON_FACTURA_CTA_DIA.match(nro_factura) else None
        )
        filas.append({
            "Nro Factura": nro_factura,
            "Periodo": periodo,
            "Importe": round(abs(monto[idx]), 2),
            "Formato": formato,
        })

    return pd.DataFrame(filas, columns=["Nro Factura", "Periodo", "Importe", "Formato"]).reset_index(drop=True)


def cruzar_facturas_pendientes(recaudacion, facturas_pendientes, advertencias=None):
    patron_fecha = re.compile(r'(\d{1,2})[/-](\d{1,2})(?:[/-]\d{2,4})?')

    def _clave_periodo(texto):
        fechas = patron_fecha.findall(str(texto))
        if len(fechas) < 2:
            return None
        (d1, m1), (d2, m2) = fechas[0], fechas[1]
        return f"{int(d1):02d}{int(m1):02d}_{int(d2):02d}{int(m2):02d}"

    df_rec = _preparar_recaudacion(recaudacion)
    df_rec["_clave_periodo"] = df_rec["Comentario"].apply(_clave_periodo)

    resumen_recaudacion = (
        df_rec.dropna(subset=["_clave_periodo"])
        .groupby("_clave_periodo", as_index=False)["Haber"].sum()
    )
    resumen_recaudacion["Haber"] = resumen_recaudacion["Haber"].round(2)
    haber_por_clave = resumen_recaudacion.set_index("_clave_periodo")["Haber"]

    filas_match, filas_diferencia, candidatas_etapa2 = [], [], []

    for periodo, grupo in facturas_pendientes.groupby("Periodo"):
        importe_total = round(grupo["Importe"].sum(), 2)
        clave = _clave_periodo(periodo)
        haber = haber_por_clave.get(clave) if clave else None

        if haber is None:
            candidatas_etapa2.append(grupo)
            continue

        diff = round(haber - importe_total, 2)
        if abs(diff) <= TOLERANCIA_FACTURA:
            filas_match.append({"Periodo": periodo, "Nro Factura": None,
                                "Importe": importe_total, "Haber": haber})
            continue

        # Si el mayor tiene MÁS que las facturas del grupo, el excedente es de
        # otras facturas del mismo período ya registradas: el total por período
        # no sirve y se pasa al cruce por número. Si tiene MENOS, se busca qué
        # facturas faltan; si ninguna combinación lo explica, también se pasa
        # al cruce por número en lugar de darlo por diferencia.
        idx_faltante = _buscar_subset(grupo, diff, advertencias=advertencias) if diff < 0 else None
        if idx_faltante is None:
            candidatas_etapa2.append(grupo)
            continue

        candidatas_etapa2.append(grupo.loc[idx_faltante])
        # Cruce parcial del período: las que cruzaron van una por una (con
        # número). Con 'Nro Factura' vacío actualizar_pendientes_mes_anterior
        # daría por cobrado el período entero, también las que faltan.
        for _, f in grupo.drop(index=idx_faltante).iterrows():
            filas_match.append({"Periodo": periodo, "Nro Factura": f["Nro Factura"],
                                "Importe": f["Importe"], "Haber": f["Importe"]})

    df_candidatas = pd.concat(candidatas_etapa2, ignore_index=True) if candidatas_etapa2 else \
        pd.DataFrame(columns=["Nro Factura", "Periodo", "Importe", "Formato"])

    haber_por_factura = df_rec.dropna(subset=["Su factura"]).groupby("Su factura")["Haber"].sum()

    filas_falta_pre_etapa3 = []
    for _, fila in df_candidatas.iterrows():
        key = _homologar_factura(fila["Nro Factura"])
        if key is None or key not in haber_por_factura.index:
            filas_falta_pre_etapa3.append({"Periodo": fila["Periodo"],
                                           "Nro Factura": fila["Nro Factura"],
                                           "Importe": fila["Importe"]})
            continue

        haber = round(haber_por_factura[key], 2)
        diff = round(haber - fila["Importe"], 2)
        if abs(diff) <= TOLERANCIA_FACTURA:
            filas_match.append({"Periodo": fila["Periodo"], "Nro Factura": fila["Nro Factura"],
                                "Importe": fila["Importe"], "Haber": haber})
        else:
            filas_diferencia.append({"Periodo": fila["Periodo"], "Nro Factura": fila["Nro Factura"],
                                     "Diferencia": diff})

    agregados = (
        df_rec[df_rec["_clave_periodo"].notna() & df_rec["Su factura"].isna()]
        .groupby("_clave_periodo", as_index=False)["Haber"].sum()
    )
    agregados["Haber"] = agregados["Haber"].round(2)

    pool_falta = pd.DataFrame(filas_falta_pre_etapa3, columns=["Periodo", "Nro Factura", "Importe"])
    usados = set()

    if not pool_falta.empty:
        for _, fila_agg in agregados.iterrows():
            disponibles = pool_falta[~pool_falta.index.isin(usados)]
            if disponibles.empty:
                break
            idx_match = _buscar_subset(disponibles, fila_agg["Haber"],
                                       col_valor="Importe", advertencias=advertencias)
            if idx_match is None:
                continue
            usados.update(idx_match)
            for _, f in pool_falta.loc[idx_match].iterrows():
                filas_match.append({"Periodo": f["Periodo"], "Nro Factura": f["Nro Factura"],
                                    "Importe": f["Importe"], "Haber": f["Importe"]})

    falta = pool_falta[~pool_falta.index.isin(usados)].reset_index(drop=True)
    match = pd.DataFrame(filas_match, columns=["Periodo", "Nro Factura", "Importe", "Haber"])
    diferencia = pd.DataFrame(filas_diferencia, columns=["Periodo", "Nro Factura", "Diferencia"])

    return match, falta, diferencia


def extraer_acreditaciones_pendientes(pendientes_mes_anterior):
    """Sólo las liquidaciones del bloque 'Acreditaciones de <mes> Registradas
    en <mes siguiente>' (no cualquier 'Liquidacion ...' que ande por el cuadro),
    en el formato 'Liquidacion dd/mm/aaaa a dd/mm/aaaa'."""
    patron_header = re.compile(r'^Acreditaciones de .+ Registradas en .+$', re.IGNORECASE)

    texto = pendientes_mes_anterior.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else str(x).strip())
    monto = pd.to_numeric(pendientes_mes_anterior.iloc[:, 3], errors="coerce")

    filas, dentro = [], False
    for idx, t in texto.items():
        if patron_header.match(t) and not t.lower().startswith("gastos"):
            dentro = True
            continue
        if not dentro:
            continue
        if PATRON_LIQUIDACION.match(t) and pd.notna(monto[idx]):
            filas.append({"Concepto": t, "Importe": round(abs(monto[idx]), 2)})
        else:
            dentro = False
    return pd.DataFrame(filas, columns=["Concepto", "Importe"]).reset_index(drop=True)


def separar_acreditaciones_negativas(liquidaciones_mes_actual):
    negativas = liquidaciones_mes_actual[liquidaciones_mes_actual["Importe"] < 0].reset_index(drop=True)
    positivas = liquidaciones_mes_actual[liquidaciones_mes_actual["Importe"] >= 0].reset_index(drop=True)
    return positivas, negativas


def cruzar_acreditaciones(recaudacion, liquidaciones_mes_actual, acred_mes_anterior,
                          anio, mes_numero, advertencias=None):
    patron_acred = re.compile(rf'acreditaci[oó]n\s+rappi\s+{mes_numero:02d}[-/]{anio}', re.IGNORECASE)
    df_rec = _renombrar_columnas(recaudacion.copy(), {
        'Comentario': ('comentario',),
        'Haber':      ('haber',),
    })
    comentario = df_rec["Comentario"].astype(str)
    total_mayor = round(df_rec.loc[comentario.str.contains(patron_acred, na=False), "Haber"].sum(), 2)

    ultimo_dia_mes = pd.Timestamp(anio, mes_numero, calendar.monthrange(anio, mes_numero)[1])

    positivas, negativas = separar_acreditaciones_negativas(liquidaciones_mes_actual)
    es_del_mes = _hasta_fecha(positivas["Fecha de Pago"], ultimo_dia_mes)

    corriente = positivas[es_del_mes][["Concepto", "Importe"]].reset_index(drop=True)
    acred_pendientes_mes_siguiente = (
        positivas[~es_del_mes][["Concepto", "Importe"]].reset_index(drop=True)
    )
    anterior = acred_mes_anterior[["Concepto", "Importe"]].reset_index(drop=True)

    esperado = round(corriente["Importe"].sum() + anterior["Importe"].sum(), 2)
    diferencia = round(total_mayor - esperado, 2)

    acreditacion_faltante = pd.DataFrame(columns=["Concepto", "Importe"])
    idx_falta_ant, idx_falta_cor = [], []

    if abs(diferencia) > TOLERANCIA_ACREDITACION:
        pool = pd.concat(
            [anterior.assign(_origen="anterior"), corriente.assign(_origen="corriente")],
            ignore_index=True
        )
        registros = list(pool.itertuples())
        objetivo = round(abs(diferencia), 2)
        encontrado = None

        tam_max = len(registros)
        if tam_max > MAX_FILAS_COMBINACION_COMPLETA:
            tam_max = MAX_TAM_COMBINACION_RECORTADA

        for tam in range(1, tam_max + 1):
            candidatos = [
                c for c in itertools.combinations(registros, tam)
                if abs(round(sum(r.Importe for r in c), 2) - objetivo) <= TOLERANCIA_ACREDITACION
            ]
            if candidatos:
                if len(candidatos) > 1:
                    _avisar(advertencias,
                            f"Acreditaciones: {len(candidatos)} combinaciones de {tam} explican "
                            f"{objetivo}, se tomó la primera.")
                encontrado = candidatos[0]
                break

        if encontrado is None:
            _avisar(advertencias,
                    f"No se encontró qué liquidación explica la diferencia de acreditaciones "
                    f"de {diferencia:,.2f}.")
        else:
            acreditacion_faltante = pd.DataFrame(
                [{"Concepto": r.Concepto, "Importe": r.Importe} for r in encontrado]
            )
            idx_falta_ant = [r.Index for r in encontrado if r._origen == "anterior"]
            idx_falta_cor = [r.Index - len(anterior) for r in encontrado if r._origen == "corriente"]

    acred_match_mes_anterior = anterior.drop(index=idx_falta_ant).reset_index(drop=True)
    acred_match_mes_corriente = corriente.drop(index=idx_falta_cor).reset_index(drop=True)

    resumen = {
        'total_mayor': total_mayor,
        'esperado':    esperado,
        'diferencia':  diferencia,
        'negativas':   len(negativas),
    }

    return (acred_match_mes_anterior, acred_match_mes_corriente,
            acred_pendientes_mes_siguiente, acreditacion_faltante, resumen)


def _encabezar_bloque_con_fecha(df, anio, mes_numero):
    """Si el bloque arranca con una celda de fecha (como en el cuadro manual),
    la actualiza al último día del mes; si no, la agrega."""
    df = df.reset_index(drop=True)
    fecha = pd.Timestamp(anio, mes_numero, calendar.monthrange(anio, mes_numero)[1])
    primera = df.iloc[0, 1] if len(df) else None
    if isinstance(primera, (pd.Timestamp, dt.date, dt.datetime)):
        df.iloc[0, 1] = fecha
        return df
    return pd.concat([_bloque(df, [fecha], [None]), df], ignore_index=True)


def _fila_vacia(df, k=1):
    return pd.DataFrame([[None] * df.shape[1]] * k, columns=df.columns).astype(object)


def _bloque(df, textos, montos):
    b = pd.DataFrame([[None] * df.shape[1] for _ in textos], columns=df.columns).astype(object)
    b.iloc[:, 1] = textos
    b.iloc[:, 3] = montos
    return b


def _texto_col(df):
    return df.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else str(x).strip())


def actualizar_pendientes_mes_anterior(df_pendientes_raw, facturas_pendientes,
                                       match_facturas_pendientes):
    facturas_individuales = set(
        match_facturas_pendientes.loc[match_facturas_pendientes["Nro Factura"].notna(), "Nro Factura"]
    )

    periodos_completos = set(
        match_facturas_pendientes.loc[match_facturas_pendientes["Nro Factura"].isna(), "Periodo"]
    )
    if periodos_completos:
        facturas_individuales |= set(
            facturas_pendientes.loc[facturas_pendientes["Periodo"].isin(periodos_completos), "Nro Factura"]
        )

    patron_numerico = re.compile(r'^A-\d{4}-\d{8}')
    patron_cuentas_dia = re.compile(r'^[A-Za-z]+\d+')

    def _extraer_nro_factura(texto):
        texto = str(texto).strip()
        m = patron_numerico.match(texto)
        if m:
            return m.group()
        m = patron_cuentas_dia.match(texto)
        return m.group() if m else None

    nro_factura_por_fila = _texto_col(df_pendientes_raw).apply(_extraer_nro_factura)
    filas_a_sacar = nro_factura_por_fila.isin(facturas_individuales)

    return df_pendientes_raw[~filas_a_sacar].reset_index(drop=True)


def agregar_seccion_mes(df_pendientes_actualizado, conceptos_mes_actual,
                        falta_facturas_periodo_actual, anio=None, mes_numero=None,
                        cuadro_conceptos=None, con_anio=True, advertencias=None,
                        acreditaciones_negativas=None, agrupar_conceptos=True):
    anio, mes_numero = _resolver_mes(anio, mes_numero, cuadro_conceptos, advertencias)

    encabezado_mes = f"{MESES_ES[mes_numero]} {anio}" if con_anio else MESES_ES[mes_numero]
    if _texto_col(df_pendientes_actualizado).eq(encabezado_mes).any():
        _avisar(advertencias, f"'{encabezado_mes}' ya estaba en el cuadro de pendientes, no se duplicó.")
        return df_pendientes_actualizado

    df = df_pendientes_actualizado.reset_index(drop=True)
    ultimo_dia_mes = pd.Timestamp(anio, mes_numero, calendar.monthrange(anio, mes_numero)[1])
    nombre_mes_siguiente = MESES_ES[1] if mes_numero == 12 else MESES_ES[mes_numero + 1]

    texto = _texto_col(df)

    idx_total = [i for i, t in texto.items() if t.lower().startswith("total saldo del mes")]
    pos_total = idx_total[0] if idx_total else len(df)

    patron_gfr = re.compile(r'^Gastos Faltan Registrar Acreditaciones de .+ Registradas en .+$',
                            re.IGNORECASE)
    idx_gfr = [i for i, t in texto.items() if patron_gfr.match(t) and i > pos_total]

    bloque_viejo = _fila_vacia(df, 0)
    ini_gfr = fin_gfr = None
    if idx_gfr:
        ini_gfr = idx_gfr[0]
        fin_gfr = ini_gfr + 1
        while fin_gfr < len(df) and not df.iloc[fin_gfr].isna().all():
            fin_gfr += 1
        bloque_viejo = df.iloc[ini_gfr:fin_gfr].copy()

    def _texto_factura(fila):
        periodo = fila["Periodo"]
        if pd.isna(periodo) or not periodo:
            return str(fila["Nro Factura"])
        return f'{fila["Nro Factura"]} {periodo}'

    def _combinar_y_ordenar(conceptos, facturas):
        """Con agrupar_conceptos=True se arma como el cuadro manual: una línea
        por concepto (sumado entre liquidaciones) y las facturas una por una,
        todo ordenado alfabéticamente. Si no, se intercalan en el orden del
        cuadro de conceptos (una línea por liquidación y concepto)."""
        if agrupar_conceptos:
            items = []
            if len(conceptos):
                sumas = conceptos.groupby("Concepto", sort=True)["Monto"].sum()
                items += [(c, c, round(m, 2)) for c, m in sumas.items()]
            items += [(_texto_factura(f), _texto_factura(f), f["Importe"]) for _, f in facturas.iterrows()]
            items.sort(key=lambda x: str(x[0]).casefold())
            return items
        items = [(f["Orden"], f["Concepto"], f["Monto"]) for _, f in conceptos.iterrows()]
        items += [(f["Orden"], _texto_factura(f), f["Importe"]) for _, f in facturas.iterrows()]
        items.sort(key=lambda x: x[0])
        return items

    es_del_mes_c = _hasta_fecha(conceptos_mes_actual["Fecha de Pago"], ultimo_dia_mes)
    es_del_mes_f = _hasta_fecha(falta_facturas_periodo_actual["Fecha de Pago"], ultimo_dia_mes)

    items_mes = _combinar_y_ordenar(conceptos_mes_actual[es_del_mes_c],
                                    falta_facturas_periodo_actual[es_del_mes_f])
    items_siguiente = _combinar_y_ordenar(conceptos_mes_actual[~es_del_mes_c],
                                          falta_facturas_periodo_actual[~es_del_mes_f])

    bloque_mes = _bloque(
        df,
        [encabezado_mes, "Gastos Faltan Registrar"] + [t for _, t, _ in items_mes],
        [None, None] + [-round(m, 2) for _, _, m in items_mes]
    )

    bloque_negativas = _fila_vacia(df, 0)
    if acreditaciones_negativas is not None and len(acreditaciones_negativas):
        bloque_negativas = _bloque(
            df,
            [f'Acreditaciones Negativas {encabezado_mes}'] +
            [f'Acreditaciones Negativas {fila["Concepto"]}'
             for _, fila in acreditaciones_negativas.iterrows()],
            [None] + [-round(fila["Importe"], 2)
                      for _, fila in acreditaciones_negativas.iterrows()]
        )

    bloque_siguiente = _fila_vacia(df, 0)
    if items_siguiente:
        bloque_siguiente = _bloque(
            df,
            [f"Gastos Faltan Registrar Acreditaciones de {MESES_ES[mes_numero].lower()} "
             f"Registradas en {nombre_mes_siguiente}"] + [t for _, t, _ in items_siguiente],
            [None] + [-round(m, 2) for _, _, m in items_siguiente]
        )

    antes = df.iloc[:pos_total].copy()
    while len(antes) and antes.iloc[-1].isna().all():
        antes = antes.iloc[:-1]

    partes = [antes]
    if len(bloque_viejo):
        partes += [_fila_vacia(df), bloque_viejo]
    partes += [_fila_vacia(df), bloque_mes]
    if len(bloque_negativas):
        partes += [_fila_vacia(df), bloque_negativas]
    partes += [_fila_vacia(df, 2)]

    if ini_gfr is not None:
        partes.append(df.iloc[pos_total:ini_gfr].copy())
        if len(bloque_siguiente):
            partes.append(bloque_siguiente)
        partes.append(df.iloc[fin_gfr:].copy())
    else:
        partes.append(df.iloc[pos_total:].copy())
        if len(bloque_siguiente):
            partes += [_fila_vacia(df), bloque_siguiente]

    return pd.concat(partes, ignore_index=True)


def actualizar_acreditaciones_pendientes(pendientes_actualizado2, acred_match_mes_anterior,
                                         acred_pendientes_mes_siguiente, acreditacion_faltante,
                                         anio=None, mes_numero=None, cuadro_conceptos=None,
                                         advertencias=None, sin_liquidacion=None, reintegros=None):
    """Rehace el bloque 'Acreditaciones de <mes> Registradas en <mes sig>' y, a
    continuación, el de 'Acreditaciones Rappi sin liquidación' (sólo existe si
    se cargó el extracto bancario en este cierre o en uno anterior)."""
    anio, mes_numero = _resolver_mes(anio, mes_numero, cuadro_conceptos, advertencias)
    pendientes_actualizado2 = sacar_bloque_sin_liquidacion(pendientes_actualizado2)
    pendientes_actualizado2 = sacar_bloque_reintegros(pendientes_actualizado2)

    patron_header = re.compile(r'^Acreditaciones de .+ Registradas en .+$', re.IGNORECASE)
    patron_liq = re.compile(r'^Liquidaci[oó]n .+$', re.IGNORECASE)

    texto = _texto_col(pendientes_actualizado2)
    idx_header = [i for i, t in texto.items()
                  if patron_header.match(t) and not t.lower().startswith("gastos")]

    nombre_mes = MESES_ES[mes_numero]
    nombre_mes_siguiente = MESES_ES[1] if mes_numero == 12 else MESES_ES[mes_numero + 1]
    encabezado = f"Acreditaciones de {nombre_mes} Registradas en {nombre_mes_siguiente}"

    bloque_items = [(f["Concepto"], f["Importe"]) for _, f in acreditacion_faltante.iterrows()]
    bloque_items += [(f["Concepto"], f["Importe"]) for _, f in acred_pendientes_mes_siguiente.iterrows()]

    bloque = _bloque(
        pendientes_actualizado2,
        [encabezado] + [c for c, _ in bloque_items],
        [None] + [-round(m, 2) for _, m in bloque_items]
    )
    if sin_liquidacion is not None and len(sin_liquidacion):
        bloque = pd.concat([bloque, _fila_vacia(pendientes_actualizado2), _bloque(
            pendientes_actualizado2,
            [TITULO_SIN_LIQUIDACION] + list(sin_liquidacion["Concepto"]),
            [None] + [round(m, 2) for m in sin_liquidacion["Importe"]])], ignore_index=True)
    if reintegros:
        bloque = pd.concat([bloque, _fila_vacia(pendientes_actualizado2), _bloque(
            pendientes_actualizado2,
            [TITULO_REINTEGROS] + [t for t, _ in reintegros],
            [None] + [round(m, 2) for _, m in reintegros])], ignore_index=True)

    if not idx_header:
        _avisar(advertencias, "No se encontró el bloque de acreditaciones: se agregó al final.")
        return pd.concat([pendientes_actualizado2, _fila_vacia(pendientes_actualizado2), bloque],
                         ignore_index=True)

    pos = idx_header[0]
    fin = pos + 1
    while fin < len(texto) and patron_liq.match(texto[fin]):
        fin += 1

    return pd.concat([pendientes_actualizado2.iloc[:pos], bloque,
                      pendientes_actualizado2.iloc[fin:]], ignore_index=True)


def agregar_diferencia_venta(pendientes_actualizado3, total_dean, total_hio,
                             anio=None, mes_numero=None, cuadro_conceptos=None,
                             advertencias=None):
    anio, mes_numero = _resolver_mes(anio, mes_numero, cuadro_conceptos, advertencias)

    encabezado = f"Diferencia de Venta y extracto {MESES_ES[mes_numero]} {anio}"

    df = pendientes_actualizado3.reset_index(drop=True)
    texto = _texto_col(df)
    if texto.eq(encabezado).any():
        _avisar(advertencias, f"'{encabezado}' ya estaba en el cuadro de pendientes, no se duplicó.")
        return df

    textos, montos = [encabezado], [None]
    if total_dean is not None:
        textos.append("Total D&D")
        montos.append(round(total_dean, 2))
    if total_hio is not None:
        textos.append("Total HIO")
        montos.append(round(total_hio, 2))

    # La línea de centavos del mes cierra este bloque; actualizar_saldo_mayor
    # le pone el valor.
    textos.append("Diferencia de centavos")
    montos.append(0)

    idx_dv = [i for i, t in texto.items() if t.lower().startswith("diferencia de venta y extracto")]
    if not idx_dv:
        _avisar(advertencias,
                "No se encontró ningún bloque 'Diferencia de Venta y extracto': se agregó al final.")
        antes = df.copy()
        while len(antes) and antes.iloc[-1].isna().all():
            antes = antes.iloc[:-1]
        return pd.concat([antes, _fila_vacia(df), _bloque(df, textos, montos)], ignore_index=True)

    # Va a continuación del último bloque de diferencias de venta (hasta su
    # primera fila en blanco), no al final del archivo, donde puede haber
    # restos sueltos del cuadro manual.
    fin = idx_dv[-1] + 1
    while fin < len(df) and not df.iloc[fin].isna().all():
        fin += 1

    # Una 'Diferencia de centavos' suelta después del último bloque (la que
    # dejó el cierre anterior cuando no tuvo bloque propio) se reemplaza por la
    # de este mes: la cadena de totales es acumulada, así que no se pierde nada.
    resto = df.iloc[fin:].copy()
    sueltas = _texto_col(resto).str.lower().str.startswith("diferencia de centavos")
    if sueltas.any():
        _avisar(advertencias,
                f"Se reemplazó {int(sueltas.sum())} línea/s 'Diferencia de centavos' suelta/s "
                f"por la de {MESES_ES[mes_numero]}.")
        resto = resto[~sueltas]
    while len(resto) and resto.iloc[0].isna().all():
        resto = resto.iloc[1:]

    partes = [df.iloc[:fin], _fila_vacia(df), _bloque(df, textos, montos)]
    if len(resto):
        partes += [_fila_vacia(df), resto]
    return pd.concat(partes, ignore_index=True)


def actualizar_saldo_mayor(pendientes_actualizado4, recaudacion, venta_dean, venta_hio,
                           anio, mes_numero, advertencias=None):
    ultimo_dia = calendar.monthrange(anio, mes_numero)[1]
    fecha_str = f"{ultimo_dia:02d}/{mes_numero:02d}/{anio}"
    etiqueta_hio = f"Ventas {mes_numero:02d}-{anio} HIO"
    etiqueta_dean = f"Ventas D&D {mes_numero:02d}-{anio} (online TC)"
    mes_siguiente = MESES_ES[1] if mes_numero == 12 else MESES_ES[mes_numero + 1]

    df_rec = _renombrar_columnas(recaudacion.copy(), {
        'Comentario': ('comentario',),
        'Saldo':      ('saldo',),
    })
    comentario = df_rec["Comentario"].astype(str).str.strip()
    saldos = df_rec["Saldo"].dropna()
    if saldos.empty:
        raise ValueError("El mayor de recaudación no tiene ningún saldo cargado.")
    saldo_final = round(float(saldos.iloc[-1]), 2)

    df = pendientes_actualizado4.reset_index(drop=True)

    def _fila(texto_celda, monto):
        return _bloque(df, [texto_celda], [monto])

    def _pos(prefijo, ultima=False):
        t = df.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else str(x).strip().lower())
        idx = [i for i, v in t.items() if v.startswith(prefijo)]
        if not idx:
            return None
        return idx[-1] if ultima else idx[0]

    def _suma(desde, hasta):
        return round(pd.to_numeric(df.iloc[desde:hasta, 3], errors="coerce").sum(), 2)

    pos_saldo = _pos("saldo según mayor contable")
    if pos_saldo is None:
        raise ValueError("No se encontró la línea 'Saldo según Mayor Contable' en el cuadro de pendientes.")
    df.iloc[pos_saldo, 1] = f"Saldo según Mayor Contable al {fecha_str}"
    df.iloc[pos_saldo, 3] = saldo_final

    # Líneas de ventas que un cierre anterior agregó porque todavía no estaban
    # en el mayor: si ya se registraron, se sacan (si no, se contarían dos
    # veces); si siguen faltando, se dejan.
    texto_df = df.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else str(x).strip())
    es_venta = texto_df.str.match(r'^Ventas\b.*\d{2}-\d{4}', na=False)
    ya_en_mayor = es_venta & texto_df.isin(set(comentario))
    if ya_en_mayor.any():
        _avisar(advertencias,
                f"Se sacaron {int(ya_en_mayor.sum())} línea/s de ventas de cierres anteriores que "
                f"ya están registradas en el mayor: {', '.join(texto_df[ya_en_mayor])}.")
        df = df[~ya_en_mayor].reset_index(drop=True)
        pos_saldo = _pos("saldo según mayor contable")

    faltantes = []
    if not comentario.eq(etiqueta_hio).any():
        faltantes.append((etiqueta_hio, round(venta_hio, 2)))
    if not comentario.eq(etiqueta_dean).any():
        faltantes.append((etiqueta_dean, round(venta_dean, 2)))

    if faltantes:
        bloque = pd.concat([_fila(t, m) for t, m in faltantes], ignore_index=True)
        df = pd.concat([df.iloc[:pos_saldo + 1], bloque, df.iloc[pos_saldo + 1:]], ignore_index=True)
        _avisar(advertencias,
                f"Las ventas del mes no estaban cargadas en el mayor: se agregaron "
                f"{len(faltantes)} línea/s al cuadro.")

    # La línea 'Diferencia de centavos' del mes ya viene en el bloque de
    # 'Diferencia de Venta y extracto' que agrega agregar_diferencia_venta.

    resumen = {'saldo_mayor': saldo_final}

    pos_saldo = _pos("saldo según mayor contable")
    pos_total = _pos("total saldo del mes")
    pos_dif = _pos("diferencia para llegar al saldo")

    if pos_total is not None:
        df.iloc[pos_total, 3] = _suma(pos_saldo, pos_total)
        resumen['total_saldo_mes'] = df.iloc[pos_total, 3]

    pos_acred = _pos("acreditaciones de")
    pos_sa = _pos("saldo acreditar")
    if pos_sa is not None and pos_acred is not None and pos_dif is not None:
        monto_acred = -_suma(pos_acred, pos_dif)
        monto_fmt = f"{monto_acred:,.2f}".replace(",", "@").replace(".", ",").replace("@", ".")
        df.iloc[pos_sa, 1] = f"Saldo Acreditar el próximo mes {mes_siguiente} ({monto_fmt} )"
        resumen['saldo_acreditar'] = monto_acred

    if pos_dif is not None and pos_total is not None:
        df.iloc[pos_dif, 3] = _suma(pos_total, pos_dif)
        resumen['diferencia_saldo'] = df.iloc[pos_dif, 3]

        pos_cent = _pos("diferencia de centavos", ultima=True)
        if pos_cent is not None and pos_cent > pos_dif:
            df.iloc[pos_cent, 3] = round(-_suma(pos_dif, pos_cent), 2)
            resumen['diferencia_centavos'] = df.iloc[pos_cent, 3]

    return df, resumen


# ─────────────────────────────────────────────
# FACTURAS ATRASADAS: reemplazo de conceptos por la factura
# ─────────────────────────────────────────────

# Conceptos que cubre cada tipo de factura (nombres como salen en el cuadro de
# conceptos, sin 'SUM of'). Lo demás (Descuentos por inversión de Rappi DAR,
# Compensaciones, Costo Canceladas, Retenciones) no lo factura Rappi y queda.
CONCEPTOS_FACTURA_SERVICIOS = [
    "Uso y alquiler de plataforma Rappi",
    "Descuento por inversión de Rappi  a aplicar sobre Uso y alquiler de plataforma Rappi DAR",
    "Tarifa transaccional",
    "IVA Uso y alquiler de plataforma Rappi",
    "Descuento por inversión de Rappi a aplicar sobre el IVA Uso y alquiler de plataforma Rappi DAR",
    "Percepcion",
    "Descuento por inversión de Rappi a aplicar sobre la Percepción de BA DAR",
    "Percepcion Cordoba",
    "Descuento por inversión de Rappi a aplicar sobre la Percepción de Córdoba DAR",
    "Percepción Tucuman",
    "Descuento por inversión de Rappi a aplicar sobre la PERCEPCIÓN DE TUCUMAN DAR",
    "Percepción Corrientes",
    "Descuento por inversión de Rappi a aplicar sobre la PERCEPCIÓN DE CORRIENTES DAR",
    "Impuestos Percepción de IVA",
]
CONCEPTOS_FACTURA_PUBLICIDAD = [
    "Cuota de RappiAds",
    "IVA Rappi Ads",
    "Percepción Campañas",
    "Percepción Campañas Tucuman",
    "Percepción Campañas Corrientes",
    "Percepción Campañas Cordoba",
]
_FACT_SERV = {_normalizar(c) for c in CONCEPTOS_FACTURA_SERVICIOS}
_FACT_PUB = {_normalizar(c) for c in CONCEPTOS_FACTURA_PUBLICIDAD}
# Concepto que indica que la liquidación quedó sin factura de ese tipo.
_ANCLA = {"servicios": _normalizar("Uso y alquiler de plataforma Rappi"),
          "publicidad": _normalizar("Cuota de RappiAds")}

TITULO_LIQ_ANTERIORES = "Liquidaciones de meses anteriores sin factura"
TOLERANCIA_FACTURA_ATRASADA = 0.02     # 2% del total de la factura
LINEA_DIFERENCIA_PERCEPCION = "Diferencia Percepción de IVA"
LINEA_DIFERENCIA_SIN_IDENTIFICAR = "Diferencia sin identificar"


def _leer_cuadro_conceptos_anterior(archivo, advertencias=None):
    """Hoja 'Cuadro de conceptos' del Conciliacion.xlsx del mes anterior. Si el
    archivo no la tiene (cierres viejos o un Excel con la sola hoja de
    conciliación) devuelve None y las facturas atrasadas no se reemplazan."""
    datos = _leer_bytes(archivo)
    hojas = pd.ExcelFile(_como_archivo(datos)).sheet_names
    hoja = next((h for h in hojas if _normalizar(h) == "cuadrodeconceptos"), None)
    if hoja is None:
        return None
    df = pd.read_excel(_como_archivo(datos), sheet_name=hoja)
    df = _renombrar_columnas(df, {"Concepto": ("concepto",), "Monto": ("monto",)})
    return df[["Concepto", "Monto"]]


def extraer_liquidaciones_sin_factura(df_cuadro):
    """Del cuadro de conceptos (del mes y de arrastres anteriores), las
    liquidaciones que quedaron sin factura de servicios y/o de publicidad, con
    los importes de los conceptos que esa factura va a cubrir."""
    liqs, actual = [], None
    tienda = None

    def _cerrar():
        if actual is None:
            return
        for tipo, conjunto in (("servicios", _FACT_SERV), ("publicidad", _FACT_PUB)):
            conceptos = [(c, m) for c, m in actual["conceptos"] if _normalizar(c) in conjunto]
            if any(_normalizar(c) == _ANCLA[tipo] for c, _ in conceptos):
                liqs.append({"Tienda": actual["Tienda"], "Liquidacion": actual["Liquidacion"],
                             "Periodo": actual["Periodo"], "Fecha de Pago": actual["Fecha de Pago"],
                             "Tipo": tipo, "Conceptos": conceptos,
                             "Total": round(sum(m for _, m in conceptos), 2)})

    for _, row in df_cuadro.iterrows():
        texto = _texto_concepto(row)
        monto = row["Monto"]
        if texto in ("Facturas no asignadas", TITULO_LIQ_ANTERIORES):
            _cerrar(); actual = None
            continue
        if texto == "":
            continue
        m_liq = PATRON_LIQUIDACION.match(texto)
        if m_liq:
            _cerrar()
            d1, m1, a1, d2, m2, a2 = m_liq.groups()
            actual = {"Tienda": tienda, "Liquidacion": texto,
                      "Periodo": f"Periodo {d1}-{m1}-{a1} al {d2}-{m2}-{a2}",
                      "Fecha de Pago": None, "conceptos": []}
            continue
        m_pago = PATRON_FECHA_PAGO.match(texto)
        if m_pago and actual is not None:
            dp, mp, ap = m_pago.groups()
            actual["Fecha de Pago"] = pd.Timestamp(int(ap), int(mp), int(dp))
            continue
        if pd.isna(monto):
            tienda = texto
            continue
        if actual is not None and texto != "Valor total a transferir":
            actual["conceptos"].append((texto, round(float(monto), 2)))
    _cerrar()
    return liqs


def _rango_bloque(df, inicio):
    """Filas del bloque que arranca en 'inicio' (título) hasta la primera fila
    en blanco."""
    fin = inicio + 1
    while fin < len(df) and not df.iloc[fin].isna().all():
        fin += 1
    return inicio, fin


def _ubicar_bloque_destino(df, liq, anio, mes_numero):
    """Dónde están hoy los conceptos de esa liquidación en el pendientes:
    - se cobró en el mismo mes -> bloque '<Mes> [Año]' / 'Gastos Faltan Registrar';
    - se cobró el mes siguiente (o no se sabe) -> bloque 'Gastos Faltan
      Registrar Acreditaciones de <mes> Registradas en <mes siguiente>'."""
    texto = _texto_col(df)
    mes_ant = 12 if mes_numero == 1 else mes_numero - 1
    anio_ant = anio - 1 if mes_numero == 1 else anio
    fin_mes_ant = pd.Timestamp(anio_ant, mes_ant, calendar.monthrange(anio_ant, mes_ant)[1])

    idx_total = [i for i, t in texto.items() if t.lower().startswith("total saldo del mes")]
    pos_total = idx_total[0] if idx_total else len(df)

    cobrada_en_el_mes = liq["Fecha de Pago"] is not None and liq["Fecha de Pago"] <= fin_mes_ant
    if not cobrada_en_el_mes:
        patron = re.compile(r'^Gastos Faltan Registrar Acreditaciones de .+ Registradas en .+$', re.IGNORECASE)
        idx = [i for i, t in texto.items() if patron.match(t) and i > pos_total]
    else:
        patron = re.compile(rf'^{MESES_ES[mes_ant]}(\s+\d{{4}})?$', re.IGNORECASE)
        idx = [i for i, t in texto.items() if patron.match(t) and i < pos_total]
    return _rango_bloque(df, idx[-1]) if idx else None


def partes_diferencia(liq, nro, periodo_factura, importe, diferencias=None):
    """Renglones en que se abre la diferencia factura − conceptos: los
    explicados por concepto (diferencias_por_concepto) y, si queda resto, uno
    'Diferencia sin identificar <factura> <período>' propio de la factura."""
    diferencia = round(importe - liq["Total"], 2)
    partes = [(r, round(m, 2)) for r, m in (diferencias or [])]
    resto = round(diferencia - sum(m for _, m in partes), 2)
    if abs(resto) >= 0.01 or (abs(resto) >= 0.005 and not partes):
        partes.append((f"{LINEA_DIFERENCIA_SIN_IDENTIFICAR} {nro} {periodo_factura}", resto))
    elif abs(resto) >= 0.005:
        # Redondeo: al renglón más grande, así la suma da exacta.
        k = max(range(len(partes)), key=lambda i: abs(partes[i][1]))
        partes[k] = (partes[k][0], round(partes[k][1] + resto, 2))
    return partes


def _texto_partes(partes):
    return "; ".join(f"{r} {m:,.2f}" for r, m in partes) or "sin diferencia"


def _reemplazar_en_bloque(df, rango, liq, nro, periodo_factura, importe, advertencias,
                          diferencias=None):
    """Saca del bloque los conceptos de la liquidación, agrega la factura y la
    diferencia: un renglón por concepto (se suma al que ya exista, p.ej.
    'Diferencia Percepción de IVA') y lo no explicado en 'Diferencia sin
    identificar <factura>'. Devuelve el df nuevo o None si los conceptos no
    están en el bloque (no toca nada)."""
    ini, fin = rango
    filas = [(df.iloc[i, 1], df.iloc[i, 3]) for i in range(ini, fin)]
    # Títulos al principio del bloque (filas sin monto)
    n_tit = 0
    while n_tit < len(filas) and pd.isna(filas[n_tit][1]):
        n_tit += 1
    titulos = filas[:n_tit]
    # Se agrupan por concepto (un cuadro armado sin agrupar trae el mismo
    # concepto repetido una vez por liquidación).
    items = []
    for t, m in filas[n_tit:]:
        if pd.isna(m):
            continue
        existente = next((it for it in items if _normalizar(it[0]) == _normalizar(t)), None)
        if existente is not None:
            existente[1] += float(m)
        else:
            items.append([str(t).strip(), float(m)])

    # En el pendientes los conceptos van con el signo invertido respecto del
    # cuadro de conceptos: a cada línea se le suma el importe del cuadro.
    for concepto, monto_cuadro in liq["Conceptos"]:
        linea = next((it for it in items if _normalizar(it[0]) == _normalizar(concepto)), None)
        if linea is None:
            _avisar(advertencias,
                    f"Factura {nro}: no se encontró '{concepto}' en el bloque de pendientes de "
                    f"{liq['Liquidacion']}; no se reemplazó, revisar a mano.")
            return None
        linea[1] = linea[1] + monto_cuadro

    items = [it for it in items if abs(it[1]) >= 0.005]

    items.append([f"{nro} {periodo_factura}", -round(importe, 2)])
    for rotulo, monto in partes_diferencia(liq, nro, periodo_factura, importe, diferencias):
        linea = next((it for it in items if _normalizar(it[0]) == _normalizar(rotulo)), None)
        if linea is not None:
            linea[1] += monto
        else:
            items.append([rotulo, monto])
    items = [it for it in items if abs(it[1]) >= 0.005]

    items.sort(key=lambda it: it[0].casefold())
    nuevo = _bloque(df, [t for t, _ in titulos] + [t for t, _ in items],
                    [None] * len(titulos) + [round(m, 6) for _, m in items])
    return pd.concat([df.iloc[:ini], nuevo, df.iloc[fin:]], ignore_index=True)


def aplicar_facturas_atrasadas(pendientes, liqs_sin_factura, facturas_periodo_actual,
                               anio, mes_numero, advertencias=None, detalle_facturas=None):
    """Hace el reemplazo que se hacía a mano: cuando llega la factura de una
    liquidación de un mes anterior, saca del pendientes los conceptos que esa
    factura cubre, pone la factura con su período y suma la diferencia a
    un renglón por concepto ('Diferencia <concepto>', con el detalle del PDF
    en detalle_facturas: {nro: (tipo, df)}) y lo no explicado en 'Diferencia
    sin identificar <factura>'. La factura queda como pendiente y después
    se cruza contra el mayor como cualquier otra.
    Si la liquidación tiene sus conceptos pendientes pero no se pueden
    reemplazar, la factura no se agrega (quedaría contada dos veces).
    Devuelve (pendientes, nros_reemplazados, liqs_que_siguen_sin_factura,
    nros_que_no_se_agregan)."""
    if not liqs_sin_factura or facturas_periodo_actual.empty:
        return pendientes, [], liqs_sin_factura, []

    mes_ant = 12 if mes_numero == 1 else mes_numero - 1
    anio_ant = anio - 1 if mes_numero == 1 else anio
    fin_mes_ant = pd.Timestamp(anio_ant, mes_ant, calendar.monthrange(anio_ant, mes_ant)[1])

    def _fin_periodo(p):
        m = re.match(r'^Periodo \d{2}-\d{2}-\d{4} al (\d{2})-(\d{2})-(\d{4})$', str(p))
        return pd.Timestamp(int(m.group(3)), int(m.group(2)), int(m.group(1))) if m else pd.NaT

    ya_pendientes = set(extraer_facturas_pendientes(pendientes)["Nro Factura"])
    atrasadas = facturas_periodo_actual[
        ~facturas_periodo_actual["Asignada"].astype(bool)
        & ~facturas_periodo_actual["Nro Factura"].isin(ya_pendientes)
        & (facturas_periodo_actual["Periodo"].apply(_fin_periodo) <= fin_mes_ant)
    ]

    restantes = list(liqs_sin_factura)
    reemplazadas, no_agregar = [], []
    for _, fac in atrasadas.iterrows():
        importe = round(float(fac["Importe"]), 2)
        candidatas = [l for l in restantes if l["Periodo"] == fac["Periodo"]
                      and abs(importe - l["Total"]) <= max(TOLERANCIA_FACTURA_ATRASADA * importe, 5)]
        if not candidatas:
            _avisar(advertencias,
                    f"Factura atrasada {fac['Nro Factura']} ({fac['Periodo']}, {importe:,.2f}): no se encontró "
                    f"la liquidación sin factura que le corresponde; revisar a mano.")
            continue
        candidatas.sort(key=lambda l: abs(importe - l["Total"]))
        if len(candidatas) > 1 and abs(abs(importe - candidatas[0]["Total"]) -
                                       abs(importe - candidatas[1]["Total"])) < 1:
            _avisar(advertencias,
                    f"Factura atrasada {fac['Nro Factura']}: coincide con más de una liquidación "
                    f"del {fac['Periodo']}; no se reemplazó, revisar a mano.")
            continue
        liq = candidatas[0]

        difs = diferencias_de_factura(detalle_facturas, fac["Nro Factura"], liq)
        nuevo = reemplazar_en_algun_bloque(
            pendientes, _ubicar_bloque_destino(pendientes, liq, anio, mes_numero),
            liq, fac["Nro Factura"], fac["Periodo"], importe, advertencias, difs)
        if nuevo is None:
            # Sus conceptos siguen pendientes: si se agregara la factura, quedaría
            # contada dos veces.
            no_agregar.append(fac["Nro Factura"])
            continue
        pendientes = nuevo
        restantes.remove(liq)
        reemplazadas.append(fac["Nro Factura"])
        _avisar(advertencias,
                f"Factura atrasada {fac['Nro Factura']} reemplazó los conceptos de {liq['Tienda']} "
                f"{liq['Liquidacion']} ({liq['Tipo']}); diferencia {importe - liq['Total']:,.2f}: "
                + _texto_partes(partes_diferencia(liq, fac['Nro Factura'], fac['Periodo'], importe, difs)) + ".")

    return pendientes, reemplazadas, restantes, no_agregar


def clave_nro_factura(nro):
    """'A-0002-02046013' / '0002-02046013' / 'FC 2-2046013' -> '02046013'."""
    m = re.search(r'(\d+)\D*$', str(nro or ''))
    return m.group(1)[-8:].zfill(8) if m else str(nro)


def detalle_de_facturas(facturas):
    """{clave del número: (tipo, df de líneas)} de las facturas leídas del PDF."""
    return {clave_nro_factura(f.get('nro_factura')): (f.get('tipo'), f.get('df'))
            for f in (facturas or []) if f.get('nro_factura')}


def diferencias_de_factura(detalle_facturas, nro, liq):
    """Diferencias por concepto de la factura contra la liquidación, o [] si
    no hay detalle del PDF (todo queda como 'sin identificar')."""
    tipo_df = (detalle_facturas or {}).get(clave_nro_factura(nro))
    if not tipo_df or tipo_df[1] is None:
        return []
    return diferencias_por_concepto(tipo_df[1], liq["Tipo"], liq["Conceptos"])


def reemplazar_en_algun_bloque(pendientes, rango_principal, liq, nro, periodo, importe,
                               advertencias=None, diferencias=None):
    """Prueba el reemplazo en el bloque esperado y, si ahí no están los
    conceptos, en los otros bloques del mes de la liquidación (una liquidación
    de dos meses atrás tiene sus conceptos en 'Gastos Faltan Registrar
    Acreditaciones de <Mes> …'). Devuelve el pendientes nuevo o None."""
    rangos = ([rango_principal] if rango_principal else []) + bloques_de_la_liquidacion(pendientes, periodo)
    vistos, avisos_intento = set(), []
    for rango in rangos:
        if rango in vistos:
            continue
        vistos.add(rango)
        nuevo = _reemplazar_en_bloque(pendientes, rango, liq, nro, periodo, importe, avisos_intento,
                                      diferencias)
        if nuevo is not None:
            return nuevo
    _avisar(advertencias,
            f"Factura atrasada {nro}: sus conceptos de {liq.get('Tienda')} {liq['Liquidacion']} no se "
            f"encontraron en ningún bloque del pendientes; no se reemplazó ni se agregó, revisar a mano.")
    return None


def cuadro_conceptos_con_arrastre(cuadro_conceptos, liqs_anteriores_sin_factura):
    """La hoja 'Cuadro de conceptos' que se exporta: la del mes y, al final, las
    liquidaciones de meses anteriores que siguen sin factura, para que el mes
    que viene se puedan reemplazar si llega la factura."""
    if not liqs_anteriores_sin_factura:
        return cuadro_conceptos
    filas = [(None, None), (None, None), (TITULO_LIQ_ANTERIORES, None)]
    for l in liqs_anteriores_sin_factura:
        filas.append((l["Tienda"], None))
        filas.append((l["Liquidacion"], None))
        if l["Fecha de Pago"] is not None:
            filas.append((f"Fecha de Pago {l['Fecha de Pago']:%d/%m/%Y}", None))
        filas += [(c, m) for c, m in l["Conceptos"]]
        filas.append((None, None))
    extra = pd.DataFrame(filas, columns=["Concepto", "Monto"])
    return pd.concat([cuadro_conceptos[["Concepto", "Monto"]], extra], ignore_index=True)


# ─────────────────────────────────────────────
# EXTRACTO BANCARIO (INPUT OPCIONAL)
# ─────────────────────────────────────────────
# Rappi transfiere cada liquidación por separado; el mayor las agrupa en pocos
# asientos 'Acreditaciones Rappi mm/aaaa'. Con el extracto se sabe qué
# liquidación se cobró y cuál no, en vez de deducirlo por combinación de
# importes contra el total del mayor. Las transferencias que no corresponden a
# ninguna liquidación quedan como 'Acreditación Rappi sin liquidación' hasta que
# se identifiquen (pago neto de una liquidación posterior, ajuste, etc.).

TITULO_SIN_LIQUIDACION = "Acreditaciones Rappi sin liquidación"
PATRON_SIN_LIQUIDACION = re.compile(
    r'^Acreditaci[oó]n Rappi sin liquidaci[oó]n (\d{2})/(\d{2})/(\d{4})(?:\s+Comprobante\s+(\S+))?\s*$',
    re.IGNORECASE)
TOLERANCIA_BANCO = 0.05            # redondeo entre la transferencia y la liquidación
TOLERANCIA_DESFASAJE_BANCO = 5     # banco vs mayor
MAX_TAM_PAGO_NETO = 4              # acreditaciones sin liquidación que puede descontar un pago


def _importe_banco(valor):
    """Acepta números o texto en formato argentino ('1.661.212,86')."""
    if pd.isna(valor):
        return np.nan
    if isinstance(valor, (int, float, np.number)):
        return float(valor)
    s = str(valor).strip().replace('$', '').replace(' ', '')
    if ',' in s:
        s = s.replace('.', '').replace(',', '.')
    try:
        return float(s)
    except ValueError:
        return np.nan


def leer_movimientos_banco_rappi(archivo, anio, mes_numero, advertencias=None):
    """Transferencias de Rappi del extracto bancario dentro del mes.
    Devuelve DataFrame [Fecha, Importe, Comprobante] ordenado por fecha.
    Columnas: 'fecha', 'créditos' (o 'haber' / 'importe' / 'monto') y,
    si está, 'comprobante'. Si alguna columna de texto menciona RAPPI, se
    toman sólo esas filas; si no, se asume que el archivo es sólo de Rappi."""
    df = _leer_reporte(archivo, 'Extracto bancario (Rappi)', [('fecha',)])
    col_fecha = next((c for c in df.columns if _normalizar(c) == 'fecha'), None) or \
        _buscar_col(df, 'fecha', nombre_humano='Fecha')
    col_importe = None
    for claves in (('credito',), ('haber',), ('importe',), ('monto',)):
        col_importe = _buscar_col(df, *claves, obligatoria=False)
        if col_importe is not None:
            break
    if col_importe is None:
        raise ValueError("El extracto bancario no tiene una columna de créditos/importe. "
                         f"Columnas encontradas: {list(df.columns)}")
    col_comp = _buscar_col(df, 'comprobante', obligatoria=False) or \
        _buscar_col(df, 'referencia', obligatoria=False)

    es_rappi = df.apply(lambda fila: ' '.join(str(v) for v in fila), axis=1)\
        .str.contains('rappi', case=False, na=False)
    if es_rappi.any():
        df = df[es_rappi]
    else:
        _avisar(advertencias, "El extracto bancario no menciona RAPPI en ninguna fila: "
                              "se tomaron todos los créditos como transferencias de Rappi.")

    fechas = pd.to_datetime(df[col_fecha], errors='coerce', dayfirst=True)
    importes = df[col_importe].apply(_importe_banco).round(2)
    inicio = pd.Timestamp(anio, mes_numero, 1)
    fin = pd.Timestamp(anio, mes_numero, calendar.monthrange(anio, mes_numero)[1])
    en_mes = (fechas >= inicio) & (fechas <= fin)
    fuera = (~en_mes & fechas.notna() & (importes > 0)).sum()
    if fuera:
        _avisar(advertencias, f"Extracto bancario: se excluyeron {int(fuera)} transferencia/s "
                              f"fuera de {MESES_ES[mes_numero]} {anio}.")
    sel = en_mes & (importes > 0)
    out = pd.DataFrame({
        "Fecha": fechas[sel].dt.normalize(),
        "Importe": importes[sel],
        "Comprobante": _normalizar_id(df.loc[sel, col_comp]) if col_comp else None,
    })
    return out.sort_values("Fecha", kind="stable").reset_index(drop=True)


def texto_sin_liquidacion(fecha, comprobante=None):
    texto = f"Acreditación Rappi sin liquidación {pd.Timestamp(fecha):%d/%m/%Y}"
    return f"{texto} Comprobante {comprobante}" if comprobante else texto


def extraer_sin_liquidacion_pendientes(pendientes):
    """Líneas 'Acreditación Rappi sin liquidación dd/mm/aaaa Comprobante N' del
    cierre anterior. Importe positivo (ya se acreditó en el mayor sin una
    liquidación que lo respalde)."""
    texto = pendientes.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else str(x).strip())
    monto = pd.to_numeric(pendientes.iloc[:, 3], errors="coerce")
    filas = []
    for i, t in texto.items():
        m = PATRON_SIN_LIQUIDACION.match(t)
        if m and pd.notna(monto[i]):
            filas.append({"Fila": i, "Concepto": t,
                          "Fecha": pd.Timestamp(int(m.group(3)), int(m.group(2)), int(m.group(1))),
                          "Comprobante": m.group(4), "Importe": round(abs(monto[i]), 2)})
    return pd.DataFrame(filas, columns=["Fila", "Concepto", "Fecha", "Comprobante", "Importe"])


def _combinacion(importes, objetivo, tol, tam_max):
    """Primera combinación (índices) de hasta tam_max importes que suma objetivo ± tol."""
    items = list(importes.items())
    for tam in range(1, min(tam_max, len(items)) + 1):
        for c in itertools.combinations(items, tam):
            if abs(round(sum(v for _, v in c), 2) - objetivo) <= tol:
                return [k for k, _ in c]
    return None


def cruzar_liquidaciones_con_banco(depositos, liquidaciones, sin_liq_anterior, total_mayor,
                                   advertencias=None):
    """
    Cruza las transferencias del banco con las liquidaciones a cobrar.

    liquidaciones: DataFrame [Concepto, Importe, Fecha de Pago (puede ser NaT)]
        con las pendientes del mes anterior y las positivas del mes.
    sin_liq_anterior: acreditaciones sin liquidación del cierre anterior.
    total_mayor: 'Acreditaciones Rappi mm/aaaa' del mayor.

    1. Desfasaje banco/mayor: si el banco tiene más que el mayor, las
       transferencias de los últimos días que explican la diferencia se
       registran el mes siguiente (sus liquidaciones siguen pendientes).
    2. Una transferencia por liquidación (importe ± 0,05; primero la de la
       fecha de pago, después la de fecha más cercana).
    3. Pagos netos: transferencia + acreditaciones sin liquidación anteriores
       = liquidación. Y liquidaciones cubiertas sólo por acreditaciones sin
       liquidación anteriores (Rappi pagó antes de liquidar).
    4. Si el mayor tiene más que el banco, las liquidaciones no cobradas que
       explican la diferencia se dan por cobradas (están en el mayor).
    Lo que sobra del banco queda como acreditación sin liquidación.

    Devuelve dict: no_cobradas (índices de liquidaciones), sin_liquidacion
    (DataFrame [Concepto, Importe] a escribir), detalle (hoja de control),
    total_banco, total_mayor, diferencia.
    """
    dep = depositos.copy()
    liq = liquidaciones.copy()
    if "Fecha de Pago" not in liq.columns:
        liq["Fecha de Pago"] = pd.NaT
    liq["Fecha de Pago"] = pd.to_datetime(liq["Fecha de Pago"], errors="coerce")
    ant = sin_liq_anterior.copy().reset_index(drop=True)

    usados_dep, cobradas, usados_ant = set(), {}, set()   # cobradas: idx liq -> descripción
    detalle = []

    # 1. Desfasaje: transferencias del banco que el mayor todavía no registró
    total_banco = round(dep["Importe"].sum(), 2)
    exceso = round(total_banco - total_mayor, 2)
    excluidos = set()
    if exceso > TOLERANCIA_DESFASAJE_BANCO:
        acumulado = 0.0
        for fecha in sorted(dep["Fecha"].unique(), reverse=True):
            grupo = dep.index[dep["Fecha"] == fecha]
            acumulado = round(acumulado + dep.loc[grupo, "Importe"].sum(), 2)
            excluidos |= set(grupo)
            if abs(acumulado - exceso) <= TOLERANCIA_DESFASAJE_BANCO:
                break
            if acumulado > exceso + TOLERANCIA_DESFASAJE_BANCO:
                excluidos = set()
                break
        else:
            excluidos = set()
        if not excluidos:
            # Último intento: una combinación de transferencias de los últimos días
            ult = dep[dep["Fecha"] >= dep["Fecha"].max() - pd.Timedelta(days=3)]["Importe"]
            idx = _combinacion(ult, exceso, TOLERANCIA_DESFASAJE_BANCO, MAX_TAM_COMBINACION_RECORTADA)
            excluidos = set(idx or [])
        if excluidos:
            _avisar(advertencias,
                    f"Banco vs mayor: el banco tiene {exceso:,.2f} más que el mayor; se tomaron como "
                    f"registradas el mes siguiente {len(excluidos)} transferencia/s del "
                    + ", ".join(sorted({f'{f:%d/%m}' for f in dep.loc[sorted(excluidos), 'Fecha']})) + ".")
            for i in sorted(excluidos):
                detalle.append({"Fecha": dep.at[i, "Fecha"], "Comprobante": dep.at[i, "Comprobante"],
                                "Importe banco": dep.at[i, "Importe"], "Liquidación": None,
                                "Importe liquidación": None,
                                "Resultado": "Registrada en el mayor el mes siguiente"})
        usados_dep |= excluidos

    # 2. Una transferencia por liquidación
    orden = liq.sort_values("Fecha de Pago", na_position="first", kind="stable").index
    for misma_fecha in (True, False):
        for i in orden:
            if i in cobradas:
                continue
            fp, importe = liq.at[i, "Fecha de Pago"], liq.at[i, "Importe"]
            cand = dep[~dep.index.isin(usados_dep) & ((dep["Importe"] - importe).abs() <= TOLERANCIA_BANCO)]
            if misma_fecha:
                cand = cand[cand["Fecha"] == fp] if pd.notna(fp) else cand.iloc[0:0]
            if cand.empty:
                continue
            if pd.notna(fp):
                j = (cand["Fecha"] - fp).abs().sort_values(kind="stable").index[0]
            else:
                j = cand.index[0]
            usados_dep.add(j)
            cobradas[i] = "Transferencia"
            detalle.append({"Fecha": dep.at[j, "Fecha"], "Comprobante": dep.at[j, "Comprobante"],
                            "Importe banco": dep.at[j, "Importe"], "Liquidación": liq.at[i, "Concepto"],
                            "Importe liquidación": importe, "Resultado": "Cobrada"})

    # 3a. Pagos netos de acreditaciones sin liquidación anteriores
    for j in dep.index:
        if j in usados_dep or ant.empty:
            continue
        for i in orden:
            if i in cobradas:
                continue
            falta = round(liq.at[i, "Importe"] - dep.at[j, "Importe"], 2)
            if falta <= TOLERANCIA_BANCO:
                continue
            libres = ant.loc[~ant.index.isin(usados_ant), "Importe"]
            idx = _combinacion(libres, falta, TOLERANCIA_BANCO, MAX_TAM_PAGO_NETO)
            if idx is None:
                continue
            usados_dep.add(j)
            usados_ant |= set(idx)
            cobradas[i] = "Pago neto"
            detalle.append({"Fecha": dep.at[j, "Fecha"], "Comprobante": dep.at[j, "Comprobante"],
                            "Importe banco": dep.at[j, "Importe"], "Liquidación": liq.at[i, "Concepto"],
                            "Importe liquidación": liq.at[i, "Importe"],
                            "Resultado": "Cobrada neta de " + ", ".join(ant.loc[idx, "Concepto"])})
            _avisar(advertencias, f"{liq.at[i, 'Concepto']} ({liq.at[i, 'Importe']:,.2f}) se cobró "
                                  f"neta de acreditaciones sin liquidación anteriores por {falta:,.2f}.")
            break

    # 3b. Liquidaciones que ya se habían cobrado como acreditación sin liquidación
    if not ant.empty:
        for i in orden:
            if i in cobradas:
                continue
            libres = ant.loc[~ant.index.isin(usados_ant), "Importe"]
            idx = _combinacion(libres, liq.at[i, "Importe"], TOLERANCIA_BANCO, MAX_TAM_PAGO_NETO)
            if idx is None:
                continue
            usados_ant |= set(idx)
            cobradas[i] = "Cobrada antes"
            detalle.append({"Fecha": None, "Comprobante": None, "Importe banco": None,
                            "Liquidación": liq.at[i, "Concepto"], "Importe liquidación": liq.at[i, "Importe"],
                            "Resultado": "Cobrada antes como " + ", ".join(ant.loc[idx, "Concepto"])})
            _avisar(advertencias, f"{liq.at[i, 'Concepto']} ({liq.at[i, 'Importe']:,.2f}) corresponde a "
                                  "acreditación/es sin liquidación del cierre anterior.")

    # 4. El mayor tiene más que el banco: liquidaciones registradas sin transferencia en el extracto
    nuevas = dep[~dep.index.isin(usados_dep)]
    acreditado = round(dep.loc[[j for j in usados_dep if j not in excluidos], "Importe"].sum()
                       + nuevas["Importe"].sum(), 2)
    falta_banco = round(total_mayor - acreditado, 2)
    explicado_mayor = 0.0
    if falta_banco > TOLERANCIA_DESFASAJE_BANCO:
        pendientes_idx = liq.index[~liq.index.isin(list(cobradas))]
        idx = _combinacion(liq.loc[pendientes_idx, "Importe"], falta_banco,
                           TOLERANCIA_DESFASAJE_BANCO, MAX_TAM_COMBINACION_RECORTADA)
        if idx is not None:
            explicado_mayor = round(liq.loc[idx, "Importe"].sum(), 2)
            for i in idx:
                cobradas[i] = "Mayor"
                detalle.append({"Fecha": None, "Comprobante": None, "Importe banco": None,
                                "Liquidación": liq.at[i, "Concepto"], "Importe liquidación": liq.at[i, "Importe"],
                                "Resultado": "Registrada en el mayor sin transferencia en el extracto"})
            _avisar(advertencias, f"Banco vs mayor: el mayor tiene {falta_banco:,.2f} más que el banco; se "
                                  f"tomaron como cobradas {len(idx)} liquidación/es que lo explican. "
                                  "Revisar que el extracto esté completo.")
        else:
            _avisar(advertencias, f"Banco vs mayor: el mayor tiene {falta_banco:,.2f} más que las "
                                  "transferencias del extracto y ninguna liquidación lo explica.")

    # Lo que sobra del banco: acreditaciones sin liquidación (nuevas + arrastradas)
    sin_liq = [(texto_sin_liquidacion(r.Fecha, r.Comprobante), round(r.Importe, 2))
               for r in nuevas.itertuples()]
    for r in nuevas.itertuples():
        detalle.append({"Fecha": r.Fecha, "Comprobante": r.Comprobante, "Importe banco": r.Importe,
                        "Liquidación": None, "Importe liquidación": None,
                        "Resultado": "Sin liquidación (identificar en el portal de Rappi)"})
    arrastradas = ant[~ant.index.isin(usados_ant)]
    sin_liq = [(r.Concepto, r.Importe) for r in arrastradas.itertuples()] + sin_liq
    if len(nuevas):
        _avisar(advertencias, f"Extracto bancario: {len(nuevas)} transferencia/s de Rappi por "
                              f"{nuevas['Importe'].sum():,.2f} no corresponden a ninguna liquidación: "
                              f"quedan como '{TITULO_SIN_LIQUIDACION}'.")

    for i in liq.index:
        if i not in cobradas:
            detalle.append({"Fecha": None, "Comprobante": None, "Importe banco": None,
                            "Liquidación": liq.at[i, "Concepto"], "Importe liquidación": liq.at[i, "Importe"],
                            "Resultado": "No cobrada en el mes"})

    no_cobradas = [i for i in liq.index if i not in cobradas]
    return {
        "no_cobradas": no_cobradas,
        "sin_liquidacion": pd.DataFrame(sin_liq, columns=["Concepto", "Importe"]),
        "detalle": pd.DataFrame(detalle, columns=["Fecha", "Comprobante", "Importe banco", "Liquidación",
                                                  "Importe liquidación", "Resultado"]),
        "total_banco": total_banco,
        "total_mayor": total_mayor,
        "diferencia": round(total_mayor - acreditado - explicado_mayor, 2),
    }


def sacar_bloque_sin_liquidacion(df):
    """Saca el bloque 'Acreditaciones Rappi sin liquidación' (encabezado, líneas
    y la fila vacía que lo precede) para volver a escribirlo actualizado."""
    texto = df.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else str(x).strip())
    sacar = set()
    for i, t in texto.items():
        if t.lower() == TITULO_SIN_LIQUIDACION.lower():
            sacar.add(i)
            if i > 0 and df.loc[i - 1].isna().all():
                sacar.add(i - 1)
        elif PATRON_SIN_LIQUIDACION.match(t):
            sacar.add(i)
    return df.drop(index=sorted(sacar)).reset_index(drop=True)


# ─────────────────────────────────────────────
# FACTURAS SALDADAS DESPUÉS DEL CIERRE (INFORMATIVO)
# ─────────────────────────────────────────────
# El mayor suele exportarse entero. Lo posterior al cierre no entra en la
# conciliación del mes, pero sirve para saber cuáles de las facturas que quedan
# pendientes ya se registraron después. No cambia saldos ni pendientes: se
# anota al lado de la factura (columna E de 'Conciliación') y en una hoja propia.

COLUMNA_NOTA_SALDADA = 4            # columna E de la hoja Conciliación
PREFIJO_NOTA_SALDADA = "Saldada el "
HOJA_SALDADAS = "Saldadas después del cierre"
COLUMNAS_SALDADAS = ["Nro Factura", "Periodo", "Importe", "Fecha", "Asiento",
                     "Comentario", "Importe asiento", "Cruce"]
MAX_FACTURAS_COMBINACION_POSTERIOR = 6


def _clave_factura(nro):
    """'A-0002-01921352' / 'NC A-0002-…' / 'FC 2-1919486' / '0002-01921352'
    -> '0002-01921352'."""
    t = re.sub(r'^NC\s+', '', str(nro).strip(), flags=re.IGNORECASE)
    m = re.match(r'^A-(\d{4})-(\d{8})', t)
    if m:
        return f'{m.group(1)}-{m.group(2)}'
    m = re.match(r'^(?:FC\s*)?(\d{1,4})-(\d{1,8})$', t, re.IGNORECASE)
    if m:
        return f'{int(m.group(1)):04d}-{int(m.group(2)):08d}'
    return None


def _clave_periodo_texto(texto):
    """'ddmm_ddmm' de 'Periodo 01-08-2026 al 02-08-20', 'DEL 27/07 AL 31/07' o
    '2026-08-03 al 2026-08-09'."""
    t = str(texto)
    m = re.search(r'(\d{4})-(\d{2})-(\d{2})\s*al\s*(\d{4})-(\d{2})-(\d{2})', t)
    if m:
        return f'{m.group(3)}{m.group(2)}_{m.group(6)}{m.group(5)}'
    f = re.findall(r'(\d{1,2})[/-](\d{1,2})(?:[/-]\d{2,4})?', t)
    if len(f) < 2:
        return None
    (d1, m1), (d2, m2) = f[0], f[1]
    return f'{int(d1):02d}{int(m1):02d}_{int(d2):02d}{int(m2):02d}'


def asientos_de_gastos(recaudacion, desde=None, hasta=None):
    """Asientos del mayor que no son acreditaciones, ventas ni saldo anterior,
    con Haber (facturas) o Debe (notas de crédito), entre las fechas dadas."""
    df = recaudacion.copy()
    col_fecha = next((c for c in df.columns if _normalizar(c) == 'fecha'), None) or \
        _buscar_col(df, 'fecha', nombre_humano='Fecha')
    fechas = pd.to_datetime(df[col_fecha], errors='coerce', dayfirst=True)
    dentro = fechas.notna()
    if desde is not None:
        dentro &= fechas >= desde
    if hasta is not None:
        dentro &= fechas <= hasta
    df = df[dentro].copy()
    if df.empty:
        return pd.DataFrame(columns=["_fecha", "Asiento", "Comentario", "Haber", "Debe", "Su factura"])
    col = {canon: _buscar_col(df, *claves, obligatoria=False)
           for canon, claves in {"Comentario": ("comentario",), "Haber": ("haber",), "Debe": ("debe",),
                                 "Su factura": ("sufactura",), "Asiento": ("asiento",)}.items()}
    if col["Comentario"] is None or col["Haber"] is None:
        return pd.DataFrame(columns=["_fecha", "Asiento", "Comentario", "Haber", "Debe", "Su factura"])
    numero = lambda c: pd.to_numeric(df[col[c]], errors="coerce").fillna(0).round(2) if col[c] else 0.0
    out = pd.DataFrame({
        "_fecha": fechas[dentro],
        "Asiento": df[col["Asiento"]] if col["Asiento"] else None,
        "Comentario": df[col["Comentario"]].astype(str).str.strip(),
        "Haber": numero("Haber"),
        "Debe": numero("Debe"),
        "Su factura": df[col["Su factura"]] if col["Su factura"] else None,
    })
    es_gasto = ~out["Comentario"].str.contains(r'acreditaci|saldo anterior|^ventas', case=False, regex=True)
    return out[es_gasto & ((out["Haber"] > 0) | (out["Debe"] > 0))].reset_index(drop=True)


def mayor_posterior_al_cierre(recaudacion, anio, mes_numero):
    """Asientos de gastos con fecha posterior al último día del mes."""
    tope = pd.Timestamp(anio, mes_numero, calendar.monthrange(anio, mes_numero)[1])
    return asientos_de_gastos(recaudacion, desde=tope + pd.Timedelta(days=1))


def buscar_saldadas_despues_del_cierre(posterior, facturas, columna="Haber"):
    """Comprobantes pendientes que aparecen en el mayor: 1) por número ('Su
    factura'); 2) asientos sin número, por período: la combinación de
    comprobantes de ese período que suma el asiento. columna = 'Haber' para
    facturas, 'Debe' para notas de crédito."""
    vacio = pd.DataFrame(columns=COLUMNAS_SALDADAS)
    if posterior is None or posterior.empty or facturas is None or facturas.empty:
        return vacio
    posterior = posterior[posterior[columna] > 0]
    fac = facturas[["Nro Factura", "Periodo", "Importe"]].reset_index(drop=True).copy()
    fac["_sf"] = fac["Nro Factura"].apply(_clave_factura)
    fac["_clave"] = fac["Periodo"].apply(
        lambda p: _clave_periodo_texto(p) if isinstance(p, str) and p else None)
    usadas, filas = set(), []

    def _agregar(i, asiento, cruce):
        usadas.add(i)
        filas.append({"Nro Factura": fac.at[i, "Nro Factura"], "Periodo": fac.at[i, "Periodo"],
                      "Importe": fac.at[i, "Importe"], "Fecha": asiento["_fecha"],
                      "Asiento": asiento["Asiento"], "Comentario": asiento["Comentario"],
                      "Importe asiento": asiento[columna], "Cruce": cruce})

    sf_mayor = posterior["Su factura"].apply(lambda x: _clave_factura(x) if pd.notna(x) else None)
    for j, asiento in posterior[sf_mayor.notna()].iterrows():
        cand = fac[(fac["_sf"] == sf_mayor[j]) & ~fac.index.isin(usadas)]
        if cand.empty:
            continue
        i = cand.index[0]
        dif = round(asiento[columna] - fac.at[i, "Importe"], 2)
        cruce = "Nº de factura" if abs(dif) <= TOLERANCIA_FACTURA else \
            f"Nº de factura (diferencia {dif:,.2f})"
        _agregar(i, asiento, cruce)

    for j, asiento in posterior[sf_mayor.isna()].iterrows():
        clave = _clave_periodo_texto(asiento["Comentario"])
        if clave is None:
            continue
        cand = fac[(fac["_clave"] == clave) & ~fac.index.isin(usadas)]
        if cand.empty:
            continue
        idx = _combinacion(cand["Importe"], round(asiento[columna], 2), TOLERANCIA_FACTURA,
                           MAX_FACTURAS_COMBINACION_POSTERIOR)
        for i in idx or []:
            _agregar(i, asiento, "Período (asiento sin Nº de factura)")

    if not filas:
        return vacio
    return pd.DataFrame(filas, columns=COLUMNAS_SALDADAS).sort_values(
        ["Fecha", "Nro Factura"]).reset_index(drop=True)


def anotar_saldadas(df, saldadas, desde=0):
    """Escribe en la columna E, al lado de cada comprobante del bloque vigente
    (filas >= desde), dónde quedó saldado. Borra antes las notas de cierres
    anteriores para que no queden desactualizadas."""
    df = df.copy()
    while df.shape[1] <= COLUMNA_NOTA_SALDADA:
        df[f"_col{df.shape[1]}"] = None
    col = df.columns[COLUMNA_NOTA_SALDADA]
    df[col] = df[col].astype(object)
    notas_viejas = df[col].apply(lambda x: isinstance(x, str) and x.startswith(PREFIJO_NOTA_SALDADA))
    df.loc[notas_viejas & (df.index >= desde), col] = None
    if saldadas is None or saldadas.empty:
        return df
    texto = df.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else str(x).strip())
    for _, s in saldadas.iterrows():
        fecha = pd.Timestamp(s["Fecha"]).strftime("%d/%m/%Y") if pd.notna(s["Fecha"]) else "?"
        asiento = f" (asiento {s['Asiento']})" if pd.notna(s["Asiento"]) and s["Asiento"] is not None else ""
        nota = f"{PREFIJO_NOTA_SALDADA}{fecha}{asiento}"
        nro = str(s["Nro Factura"])
        for i in texto.index[(texto.index >= desde) & texto.apply(
                lambda t: t == nro or t.startswith(nro + " "))]:
            df.at[i, col] = nota
    return df


# ─────────────────────────────────────────────
# NOTAS DE CRÉDITO Y REINTEGROS
# ─────────────────────────────────────────────
# Rappi anula facturas ya descontadas en liquidaciones con notas de crédito y a
# veces refactura el período. Cada nota va al bloque del mes en positivo (resta
# gasto) hasta que se registre en el Debe del mayor. Lo que Rappi anuló y no
# volvió a facturar (notas de crédito − facturas sin liquidación del mes) es
# plata que tiene que devolver: va como 'Reintegro a cobrar' junto a las
# acreditaciones, y se arrastra hasta que aparece la transferencia.

TITULO_REINTEGROS = "Reintegros a cobrar a Rappi"
HOJA_NOTAS_CREDITO = "Notas de crédito"
PATRON_NC_PENDIENTE = re.compile(
    r'^NC\s+(A-\d{4}-\d{8})(?:\s+\(anula\s+(A-\d{4}-\d{8})\))?'
    r'(?:\s+(Periodo\s+(?:del\s+)?\d{2}-\d{2}-\d{4}\s+al\s+\d{2}-\d{2}-\d{4}))?\s*$', re.IGNORECASE)
PATRON_REINTEGRO = re.compile(r'^(Reintegro|Refacturaci[oó]n a descontar)\b', re.IGNORECASE)
COLUMNAS_NC = ["Nro Factura", "Anula", "Periodo", "Importe"]


def _fmt_ar(x):
    return f"{x:,.2f}".replace(",", "@").replace(".", ",").replace("@", ".")


def notas_credito_a_df(notas):
    """Las notas de crédito de procesar_rappi como DataFrame. 'Nro Factura' es
    el texto con que van al pendientes ('NC A-… (anula A-…)')."""
    filas = []
    for nc in notas or []:
        ini = pd.to_datetime(nc.get("inicio_periodo"), errors="coerce")
        fin = pd.to_datetime(nc.get("fin_periodo"), errors="coerce")
        periodo = (f"Periodo {ini:%d-%m-%Y} al {fin:%d-%m-%Y}"
                   if pd.notna(ini) and pd.notna(fin) else None)
        anula = nc.get("factura_anulada")
        filas.append({"Nro Factura": f"NC {nc['nro_factura']}" + (f" (anula {anula})" if anula else ""),
                      "Anula": anula, "Periodo": periodo,
                      "Importe": round(abs(float(nc.get("total_factura") or 0)), 2)})
    return pd.DataFrame(filas, columns=COLUMNAS_NC)


def extraer_nc_pendientes(df):
    """Notas de crédito del pendientes ('NC A-… (anula A-…) Periodo …')."""
    texto = df.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else str(x).strip())
    monto = pd.to_numeric(df.iloc[:, 3], errors="coerce")
    filas = []
    for i, t in texto.items():
        m = PATRON_NC_PENDIENTE.match(t)
        if m and pd.notna(monto[i]):
            periodo = re.sub(r'\bdel\s+', '', m.group(3)) if m.group(3) else None
            filas.append({"Fila": i, "Nro Factura": t.split(" Periodo")[0].strip(),
                          "Anula": m.group(2), "Periodo": periodo, "Importe": round(abs(monto[i]), 2)})
    return pd.DataFrame(filas, columns=["Fila"] + COLUMNAS_NC)


def filas_nc_para_bloque(ncs, anio, mes_numero):
    """Las notas de crédito con la forma de las facturas que van al bloque del
    mes: importe en negativo (el bloque invierte el signo, quedan en positivo)."""
    fin = pd.Timestamp(anio, mes_numero, calendar.monthrange(anio, mes_numero)[1])
    if ncs is None or ncs.empty:
        return pd.DataFrame(columns=["Nro Factura", "Periodo", "Importe", "Fecha de Pago"])
    return pd.DataFrame({"Nro Factura": ncs["Nro Factura"], "Periodo": ncs["Periodo"],
                         "Importe": -ncs["Importe"], "Fecha de Pago": fin})


def extraer_reintegros_pendientes(df):
    """Líneas del bloque 'Reintegros a cobrar a Rappi' del cierre anterior."""
    texto = df.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else str(x).strip())
    monto = pd.to_numeric(df.iloc[:, 3], errors="coerce")
    filas = [{"Fila": i, "Concepto": t, "Importe": round(float(monto[i]), 2)}
             for i, t in texto.items() if PATRON_REINTEGRO.match(t) and pd.notna(monto[i])]
    return pd.DataFrame(filas, columns=["Fila", "Concepto", "Importe"])


def sacar_bloque_reintegros(df):
    """Saca el bloque de reintegros (título, líneas y la fila vacía previa)
    para volver a escribirlo actualizado."""
    texto = df.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else str(x).strip())
    sacar = set()
    for i, t in texto.items():
        if t.lower() == TITULO_REINTEGROS.lower():
            sacar.add(i)
            if i > 0 and df.loc[i - 1].isna().all():
                sacar.add(i - 1)
        elif PATRON_REINTEGRO.match(t):
            sacar.add(i)
    return df.drop(index=sorted(sacar)).reset_index(drop=True)


def reintegro_del_mes(ncs_nuevas, refacturacion, anio, mes_numero):
    """(texto, importe) del reintegro del mes, o None si no hubo notas de
    crédito. Importe en negativo = a cobrar (como las liquidaciones)."""
    if ncs_nuevas is None or ncs_nuevas.empty:
        return None
    total_nc = round(ncs_nuevas["Importe"].sum(), 2)
    total_ref = round(float(refacturacion["Importe"].abs().sum()) if refacturacion is not None
                      and len(refacturacion) else 0.0, 2)
    neto = round(total_nc - total_ref, 2)
    if abs(neto) < 0.005:
        return None
    detalle = f"NC {_fmt_ar(total_nc)} − refacturación {_fmt_ar(total_ref)}"
    if neto > 0:
        return (f"Reintegro a cobrar a Rappi {MESES_ES[mes_numero]} {anio} ({detalle})", -neto)
    return (f"Refacturación a descontar por Rappi {MESES_ES[mes_numero]} {anio} ({detalle})", -neto)


def cobrar_reintegros_con_banco(reintegros, sin_liquidacion, advertencias=None):
    """Un reintegro pendiente se da por cobrado si una transferencia sin
    liquidación lo explica (±TOLERANCIA_ACREDITACION). Devuelve
    (reintegros, sin_liquidacion) sin los que se compensaron."""
    if not reintegros or sin_liquidacion is None or sin_liquidacion.empty:
        return reintegros, sin_liquidacion
    sin_liq = sin_liquidacion.reset_index(drop=True)
    # Con cobros parciales anotados en positivo, Rappi paga el neto.
    neto = round(sum(m for _, m in reintegros), 2)
    if neto < 0 and any(m > 0 for _, m in reintegros):
        cand = sin_liq[(sin_liq["Importe"].abs() + neto).abs() <= TOLERANCIA_ACREDITACION]
        if len(cand):
            _avisar(advertencias, f"Reintegros cobrados por el neto de {_fmt_ar(-neto)} con "
                                  f"«{sin_liq.at[cand.index[0], 'Concepto']}».")
            return [], sin_liq.drop(index=cand.index[0]).reset_index(drop=True)
    usados, quedan = set(), []
    for texto, importe in reintegros:
        objetivo = round(abs(importe), 2)
        cand = sin_liq[~sin_liq.index.isin(usados)
                       & ((sin_liq["Importe"].abs() - objetivo).abs() <= TOLERANCIA_ACREDITACION)]
        if importe < 0 and len(cand):
            j = cand.index[0]
            usados.add(j)
            _avisar(advertencias, f"Reintegro cobrado: «{texto}» con «{sin_liq.at[j, 'Concepto']}».")
        else:
            quedan.append((texto, importe))
    return quedan, sin_liq.drop(index=sorted(usados)).reset_index(drop=True)


def hoja_notas_credito(ncs_nuevas, ncs_registradas, recaudacion_completa, sin_nc=()):
    """Detalle para la hoja 'Notas de crédito': las nuevas del mes que faltan
    registrar, las que ya están en el mayor y las devoluciones sin NC."""
    gastos = asientos_de_gastos(recaudacion_completa)
    por_numero = {}
    for _, a in gastos[gastos["Haber"] > 0].iterrows():
        k = _clave_factura(a["Su factura"]) if pd.notna(a["Su factura"]) else None
        if k and k not in por_numero:
            por_numero[k] = a

    def _anulada(nro):
        a = por_numero.get(_clave_factura(nro)) if nro else None
        if a is None:
            return "sin Nº en el mayor"
        return f"{pd.Timestamp(a['_fecha']):%d/%m/%Y} asiento {a['Asiento']}"

    filas = []
    for _, n in (ncs_nuevas if ncs_nuevas is not None else pd.DataFrame(columns=COLUMNAS_NC)).iterrows():
        filas.append({"Nota de crédito": n["Nro Factura"], "Anula": n["Anula"], "Periodo": n["Periodo"],
                      "Importe": n["Importe"], "Factura anulada en el mayor": _anulada(n["Anula"]),
                      "Estado": "Nueva del mes, pendiente de registrar"})
    for _, n in (ncs_registradas if ncs_registradas is not None else pd.DataFrame(columns=COLUMNAS_SALDADAS)).iterrows():
        filas.append({"Nota de crédito": n["Nro Factura"], "Anula": None, "Periodo": n["Periodo"],
                      "Importe": n["Importe"], "Factura anulada en el mayor": None,
                      "Estado": f"Registrada en el mayor {pd.Timestamp(n['Fecha']):%d/%m/%Y} "
                                f"asiento {_nro_asiento(n['Asiento'])}"})
    for texto, importe in sin_nc:
        filas.append({"Nota de crédito": texto, "Importe": importe,
                      "Estado": "Devuelta en el mayor, falta la nota de crédito"})
    return pd.DataFrame(filas, columns=["Nota de crédito", "Anula", "Periodo", "Importe",
                                        "Factura anulada en el mayor", "Estado"])


def bloques_de_la_liquidacion(df, periodo):
    """Bloques del pendientes donde pueden estar los conceptos de una
    liquidación de un mes anterior, según el mes de su período: el del mes
    ('<Mes> [Año]' / 'Gastos Faltan Registrar <Mes> [Año]') y el de las
    cobradas después ('Gastos Faltan Registrar Acreditaciones de <Mes> …')."""
    m = re.match(r'^Periodo \d{2}-\d{2}-\d{4} al \d{2}-(\d{2})-\d{4}$', str(periodo))
    if not m:
        return []
    mes = MESES_ES[int(m.group(1))].lower()
    texto = df.iloc[:, 1].apply(lambda x: "" if pd.isna(x) else str(x).strip().lower())
    patrones = [re.compile(rf'^gastos faltan registrar acreditaciones de {mes}\b'),
                re.compile(rf'^(gastos faltan registrar\s+)?{mes}(\s+\d{{4}})?$')]
    rangos = []
    for patron in patrones:
        for i in [i for i, t in texto.items() if patron.match(t)]:
            rangos.append(_rango_bloque(df, i))
    return rangos


def _fin_periodo_texto(periodo):
    m = re.match(r'^Periodo \d{2}-\d{2}-\d{4} al (\d{2})-(\d{2})-(\d{4})$', str(periodo))
    return pd.Timestamp(int(m.group(3)), int(m.group(2)), int(m.group(1))) if m else pd.NaT


def facturas_sin_liquidacion(facturas_mes, reemplazadas, anio, mes_numero):
    """Facturas no asignadas de períodos anteriores al mes que no reemplazaron
    conceptos: ninguna liquidación las descontó (refacturación)."""
    if facturas_mes is None or facturas_mes.empty:
        return pd.DataFrame(columns=["Nro Factura", "Periodo", "Importe"])
    inicio = pd.Timestamp(anio, mes_numero, 1)
    sel = (~facturas_mes["Asignada"].astype(bool)
           & ~facturas_mes["Nro Factura"].isin(list(reemplazadas or []))
           & (facturas_mes["Periodo"].apply(_fin_periodo_texto) < inicio))
    return facturas_mes.loc[sel, ["Nro Factura", "Periodo", "Importe"]].reset_index(drop=True)


# Asientos con fecha de un mes ya cerrado que se cargaron después del cierre, y
# devoluciones del Debe que sólo dicen 'Devolución Pago' (sin número ni período).

TITULO_DEVOLUCIONES_SIN_NC = "Devoluciones registradas sin nota de crédito"
PATRON_DEVOLUCION_SIN_NC = re.compile(
    r'^Devoluci[oó]n sin NC \d{2}/\d{2}/\d{4} asiento (\S+)'
    r'(?:\s+(Periodo \d{2}-\d{2}-\d{4} al \d{2}-\d{2}-\d{4}))?$', re.IGNORECASE)
TOLERANCIA_SALDO_INICIAL = 1
MAX_NC_COMBINACION = 12


def _leer_mayor_anterior(archivo):
    """Hoja 'Mayor' del Conciliacion.xlsx del mes anterior (None si no la trae)."""
    datos = _leer_bytes(archivo)
    hojas = pd.ExcelFile(_como_archivo(datos)).sheet_names
    hoja = next((h for h in hojas if _normalizar(h) == "mayor"), None)
    return None if hoja is None else pd.read_excel(_como_archivo(datos), sheet_name=hoja)


def _nro_asiento(x):
    try:
        return str(int(float(x)))
    except (TypeError, ValueError):
        return str(x).strip()


def _fechas_mayor(df):
    col = next((c for c in df.columns if _normalizar(c) == 'fecha'), None) or \
        _buscar_col(df, 'fecha', nombre_humano='Fecha')
    return pd.to_datetime(df[col], errors='coerce', dayfirst=True)


def asientos_retroactivos(recaudacion, mayor_anterior, anio, mes_numero):
    """Asientos de gastos con fecha anterior al mes que no estaban en el mayor
    con que se cerró el mes anterior. Si ese mayor no venía entero, sólo se
    mira desde su primera fecha (de lo previo no se sabe qué tenía)."""
    inicio = pd.Timestamp(anio, mes_numero, 1)
    vacio = asientos_de_gastos(recaudacion, desde=pd.Timestamp.max)
    if mayor_anterior is None or mayor_anterior.empty:
        return vacio
    desde = _fechas_mayor(mayor_anterior).min()
    if pd.isna(desde):
        return vacio
    clave = lambda a: (_nro_asiento(a["Asiento"]), a["_fecha"], a["Debe"], a["Haber"])
    conocidos = Counter(clave(a) for _, a in asientos_de_gastos(mayor_anterior).iterrows())
    actuales = asientos_de_gastos(recaudacion, desde=desde, hasta=inicio - pd.Timedelta(days=1))
    nuevos = []
    for i, a in actuales.iterrows():
        k = clave(a)
        if conocidos[k] > 0:
            conocidos[k] -= 1
        else:
            nuevos.append(i)
    return actuales.loc[nuevos].reset_index(drop=True)


def controlar_saldo_inicial(pendientes, recaudacion, retroactivos, anio, mes_numero, advertencias=None):
    """Compara el saldo del cierre anterior con el que hoy tiene el mayor a esa
    fecha. Si difieren, alguien cargó o cambió asientos de un mes cerrado."""
    texto = _texto_col(pendientes).str.lower()
    fila = next((i for i, t in texto.items() if t.startswith("saldo según mayor contable")), None)
    cierre = pd.to_numeric(pendientes.iloc[fila, 3], errors="coerce") if fila is not None else None
    col_saldo = _buscar_col(recaudacion, 'saldo', obligatoria=False)
    if cierre is None or pd.isna(cierre) or col_saldo is None:
        return None
    previos = recaudacion.loc[~(_fechas_mayor(recaudacion) >= pd.Timestamp(anio, mes_numero, 1)), col_saldo]
    previos = pd.to_numeric(previos, errors="coerce").dropna()
    if previos.empty:
        return None
    diferencia = round(float(previos.iloc[-1]) - float(cierre), 2)
    if abs(diferencia) <= TOLERANCIA_SALDO_INICIAL:
        return diferencia
    explicado = round(float(retroactivos["Debe"].sum() - retroactivos["Haber"].sum()), 2)
    mensaje = (f"El mayor cambió después del cierre anterior: el saldo de cierre era {_fmt_ar(float(cierre))} "
               f"y ahora es {_fmt_ar(float(previos.iloc[-1]))} (diferencia {_fmt_ar(diferencia)}).")
    if len(retroactivos):
        mensaje += " Asientos cargados después con fecha anterior: " + "; ".join(
            f"{_nro_asiento(a['Asiento'])} del {a['_fecha']:%d/%m/%Y} «{a['Comentario']}» "
            f"{_fmt_ar(a['Debe'] - a['Haber'])}" for _, a in retroactivos.iterrows()) + "."
    resto = round(diferencia - explicado, 2)
    if abs(resto) > TOLERANCIA_SALDO_INICIAL:
        mensaje += (f" Quedan {_fmt_ar(resto)} sin ubicar: subí el mayor entero (sin 'Saldo anterior') "
                    "para poder encontrarlos.")
    _avisar(advertencias, mensaje)
    return diferencia


def _facturas_reemplazo_probables(ncs_usadas, falta, facturas):
    """Refacturas del período que no tienen la NC de su original. Rappi
    refactura todo el período en la misma proporción: si con esa proporción
    cada NC tiene su refactura y las que sobran explican lo que falta, son
    esas. Es una pista (se informa como 'probable'), no un cruce."""
    fac = [(f["Nro Factura"], f["Importe"]) for _, f in facturas.iterrows()]
    importes = [n for n in ncs_usadas if n > 0]
    if not importes or falta <= 0:
        return []
    for _, base in fac:
        r = base / importes[0]
        if not 0.8 <= r <= 1:
            continue
        libres = list(fac)
        for n in importes:
            cand = [f for f in libres if abs(f[1] / n - r) <= 0.01]
            if not cand:
                break
            libres.remove(min(cand, key=lambda f: abs(f[1] / n - r)))
        else:
            if libres and abs(sum(v for _, v in libres) / falta - r) <= 0.01:
                return [nro for nro, _ in libres]
    return []


def cruzar_devoluciones_por_importe(debitos, creditos, ncs, facturas):
    """Débitos sin número ni período contra las notas de crédito, por importe:
      1. Qué asientos de su misma fecha anula el débito completo; por cada uno,
         las NC de su período que suman ese importe.
      2. Si no anula asientos enteros, las NC de un período que suman el débito.
      3. Lo que queda: las NC libres del período se imputan al asiento anulado y
         el faltante es una devolución sin nota de crédito. No se usan NC cuya
         factura original sigue pendiente (todavía no estaba en el mayor).
    Devuelve (registradas, sin_nc)."""
    libres = ncs.reset_index(drop=True).copy()
    libres["_clave"] = libres["Periodo"].apply(
        lambda p: _clave_periodo_texto(p) if isinstance(p, str) and p else None)
    anuladas = set(ncs["Anula"].dropna().apply(_clave_factura))
    numeros_pend = facturas["Nro Factura"].apply(_clave_factura)
    original_pendiente = libres["Anula"].apply(
        lambda n: bool(n) and _clave_factura(n) in set(numeros_pend.dropna()))
    usadas, registradas, parciales, sin_nc, usados_haber = set(), [], [], [], set()

    def _usar(indices, debito, cruce):
        for i in indices:
            usadas.add(i)
            registradas.append({
                "Nro Factura": libres.at[i, "Nro Factura"], "Periodo": libres.at[i, "Periodo"],
                "Importe": libres.at[i, "Importe"], "Fecha": debito["_fecha"],
                "Asiento": debito["Asiento"], "Comentario": debito["Comentario"],
                "Importe asiento": debito["Debe"], "Cruce": cruce})

    def _exacta(objetivo, clave=None):
        for k in [clave] if clave else sorted(libres["_clave"].dropna().unique()):
            cand = libres[(libres["_clave"] == k) & ~libres.index.isin(usadas)]
            tope = MAX_NC_COMBINACION if len(cand) <= 18 else 4
            idx = _combinacion(cand["Importe"], round(objetivo, 2), TOLERANCIA_FACTURA, tope)
            if idx:
                return idx
        return None

    for _, d in debitos.iterrows():
        mismos = creditos[(creditos["_fecha"] == d["_fecha"]) & ~creditos.index.isin(usados_haber)]
        anulados = _combinacion(mismos["Haber"], d["Debe"], TOLERANCIA_FACTURA,
                                8 if len(mismos) <= 18 else 4)
        if anulados:
            usados_haber |= set(anulados)
            for j in anulados:
                h = creditos.loc[j]
                clave = _clave_periodo_texto(h["Comentario"])
                idx = _exacta(h["Haber"], clave)
                if idx:
                    _usar(idx, d, f"Importe (anula el asiento {_nro_asiento(h['Asiento'])})")
                else:
                    parciales.append((d, h, clave))
            continue
        idx = _exacta(d["Debe"])
        if idx:
            _usar(idx, d, "Importe (notas de crédito del período)")
        elif re.search(r'devoluci|nota de cr[eé]dito', d["Comentario"], re.IGNORECASE):
            sin_nc.append({"Fecha": d["_fecha"], "Asiento": _nro_asiento(d["Asiento"]), "Anula asiento": None,
                           "Periodo": None, "Importe": d["Debe"], "Probables": []})

    for d, h, clave in parciales:
        cand = libres[(libres["_clave"] == clave) & ~libres.index.isin(usadas) & ~original_pendiente] \
            if clave else libres.iloc[0:0]
        if round(cand["Importe"].sum(), 2) > h["Haber"]:
            cand = cand.iloc[0:0]
        falta = round(h["Haber"] - cand["Importe"].sum(), 2)
        _usar(cand.index, d, f"Período (parte del asiento {_nro_asiento(h['Asiento'])})")
        del_periodo = facturas[facturas["Periodo"].apply(
            lambda p: isinstance(p, str) and _clave_periodo_texto(p) == clave)
            & ~numeros_pend.isin(anuladas)] if clave else facturas.iloc[0:0]
        m = re.search(r'(\d{2}-\d{2}-)(\d{4}) al (\d{2}-\d{2}-)', h["Comentario"])
        sin_nc.append({
            "Fecha": d["_fecha"], "Asiento": _nro_asiento(d["Asiento"]),
            "Anula asiento": _nro_asiento(h["Asiento"]),
            "Periodo": f"Periodo {m.group(1)}{m.group(2)} al {m.group(3)}{m.group(2)}" if m else None,
            "Importe": falta,
            "Probables": _facturas_reemplazo_probables(list(cand["Importe"]), falta, del_periodo)})
    return pd.DataFrame(registradas, columns=COLUMNAS_SALDADAS), sin_nc


def extraer_devoluciones_sin_nc(df):
    """Líneas del bloque 'Devoluciones registradas sin nota de crédito'."""
    monto = pd.to_numeric(df.iloc[:, 3], errors="coerce")
    filas = []
    for i, t in _texto_col(df).items():
        m = PATRON_DEVOLUCION_SIN_NC.match(t)
        if m and pd.notna(monto[i]):
            filas.append({"Fila": i, "Concepto": t, "Asiento": m.group(1), "Periodo": m.group(2),
                          "Importe": round(abs(float(monto[i])), 2)})
    return pd.DataFrame(filas, columns=["Fila", "Concepto", "Asiento", "Periodo", "Importe"])


def _texto_devolucion(s):
    return (f"Devolución sin NC {s['Fecha']:%d/%m/%Y} asiento {s['Asiento']}"
            + (f" {s['Periodo']}" if s["Periodo"] else ""))


def escribir_devoluciones_sin_nc(df, sacar, nuevas):
    """Actualiza el bloque (antes de 'Total Saldo del mes'): saca las filas
    resueltas y agrega las nuevas en negativo, con la pista en la columna E."""
    if not sacar and not nuevas:
        return df
    df = df.drop(index=list(sacar)).reset_index(drop=True)
    lineas = _bloque(df, [_texto_devolucion(s) for s in nuevas], [-s["Importe"] for s in nuevas])
    if df.shape[1] > COLUMNA_NOTA_SALDADA:
        lineas.iloc[:, COLUMNA_NOTA_SALDADA] = [
            "Probable: NC de las originales de " + ", ".join(s["Probables"]) if s["Probables"] else None
            for s in nuevas]
    texto = _texto_col(df)
    titulo = next((i for i, t in texto.items() if t.lower() == TITULO_DEVOLUCIONES_SIN_NC.lower()), None)
    if titulo is not None:
        fin = titulo + 1
        while fin < len(df) and PATRON_DEVOLUCION_SIN_NC.match(texto[fin]):
            fin += 1
        if fin == titulo + 1 and not nuevas:
            return df.drop(index=titulo).reset_index(drop=True)
        return pd.concat([df.iloc[:fin], lineas, df.iloc[fin:]], ignore_index=True)
    if not nuevas:
        return df
    pos = next((i for i, t in texto.items() if t.lower().startswith("total saldo del mes")), len(df))
    return pd.concat([df.iloc[:pos], _bloque(df, [TITULO_DEVOLUCIONES_SIN_NC], [None]), lineas,
                      _fila_vacia(df, 2), df.iloc[pos:]], ignore_index=True)


def preparar_notas_credito(pendientes, piezas, recaudacion_mes, anio, mes_numero, advertencias=None,
                           mayor_anterior=None, excluir_asientos=()):
    """Cruza las notas de crédito (pendientes y nuevas) contra el Debe del mes y
    contra los asientos con fecha anterior cargados después del cierre. Devuelve
    un dict: pendientes (sin las registradas y con las devoluciones sin NC),
    nuevas (todas las del mes, para el reintegro), para_bloque (las nuevas que
    no están en el mayor), registradas, reintegros y sin_nc. excluir_asientos:
    números de asientos del Debe que ya se explicaron por otro lado."""
    ncs_nuevas = notas_credito_a_df(piezas.get('notas_credito'))
    ncs_ant = extraer_nc_pendientes(pendientes)
    repetidas = ncs_nuevas["Nro Factura"].isin(set(ncs_ant["Nro Factura"]))
    if repetidas.any():
        _avisar(advertencias, "Notas de crédito que ya estaban en el pendientes (no se duplican): "
                              + ", ".join(ncs_nuevas.loc[repetidas, "Nro Factura"]) + ".")
        ncs_nuevas = ncs_nuevas[~repetidas].reset_index(drop=True)

    retroactivos = asientos_retroactivos(recaudacion_mes, mayor_anterior, anio, mes_numero)
    controlar_saldo_inicial(pendientes, recaudacion_mes, retroactivos, anio, mes_numero, advertencias)

    # Devoluciones sin NC de cierres anteriores: se resuelven con las NC que
    # llegan (ya están en el Debe, así que esas NC no van al bloque del mes).
    partes, sacar = [], []
    libres = ncs_nuevas
    for _, linea in extraer_devoluciones_sin_nc(pendientes).iterrows():
        cand = libres[libres["Periodo"] == linea["Periodo"]] if linea["Periodo"] else libres
        idx = _combinacion(cand["Importe"], linea["Importe"], TOLERANCIA_FACTURA, 4)
        if not idx:
            continue
        sacar.append(linea["Fila"])
        partes.append(libres.loc[idx, ["Nro Factura", "Periodo", "Importe"]].assign(
            Fecha=pd.to_datetime(linea["Concepto"].split()[3], dayfirst=True), Asiento=linea["Asiento"],
            Comentario=linea["Concepto"], Cruce="Devolución sin NC de un cierre anterior",
            **{"Importe asiento": linea["Importe"]})[COLUMNAS_SALDADAS])
        libres = libres.drop(index=idx)
        _avisar(advertencias, f"«{linea['Concepto']}» quedó respaldada por "
                              + ", ".join(partes[-1]["Nro Factura"]) + ".")

    todas = pd.concat([ncs_ant[COLUMNAS_NC], libres[COLUMNAS_NC]], ignore_index=True)
    inicio = pd.Timestamp(anio, mes_numero, 1)
    fin = pd.Timestamp(anio, mes_numero, calendar.monthrange(anio, mes_numero)[1])
    del_mes = asientos_de_gastos(recaudacion_mes, desde=inicio, hasta=fin)
    debitos = pd.concat([d for d in (retroactivos, del_mes) if len(d)] or [del_mes], ignore_index=True)
    debitos = debitos[(debitos["Debe"] > 0) & ~debitos["Asiento"].apply(_nro_asiento).isin(set(excluir_asientos))]
    por_numero = buscar_saldadas_despues_del_cierre(debitos, todas, columna="Debe")
    partes.append(por_numero)
    debitos = debitos[~debitos["Asiento"].isin(set(por_numero["Asiento"]))]
    creditos = asientos_de_gastos(recaudacion_mes)
    por_importe, sin_nc = cruzar_devoluciones_por_importe(
        debitos, creditos[creditos["Haber"] > 0],
        todas[~todas["Nro Factura"].isin(set(por_numero["Nro Factura"]))],
        extraer_facturas_pendientes(pendientes))
    partes.append(por_importe)
    registradas = pd.concat([p for p in partes if len(p)] or [por_numero], ignore_index=True)

    if len(registradas):
        _avisar(advertencias, f"{len(registradas)} nota/s de crédito por {_fmt_ar(registradas['Importe'].sum())} "
                              "ya están registradas en el mayor y no quedan pendientes.")
    for s in sin_nc:
        _avisar(advertencias, f"Falta la nota de crédito de {_fmt_ar(s['Importe'])}: {_texto_devolucion(s)}"
                + (f" (anula el asiento {s['Anula asiento']})" if s["Anula asiento"] else "") + "."
                + (" Probablemente sean las que anulan las originales de " + ", ".join(s["Probables"]) + "."
                   if s["Probables"] else ""))

    ya = set(registradas["Nro Factura"])
    sacar += list(ncs_ant.loc[ncs_ant["Nro Factura"].isin(ya), "Fila"])
    pendientes = escribir_devoluciones_sin_nc(pendientes, sacar, sin_nc)

    reintegros = [(r.Concepto, r.Importe) for r in extraer_reintegros_pendientes(pendientes).itertuples()]
    if reintegros:
        _avisar(advertencias, f"Siguen sin cobrar {len(reintegros)} reintegro/s de Rappi de cierres "
                              f"anteriores por {_fmt_ar(-sum(m for _, m in reintegros))}.")
    return {"pendientes": pendientes, "nuevas": ncs_nuevas,
            "para_bloque": ncs_nuevas[~ncs_nuevas["Nro Factura"].isin(ya)].reset_index(drop=True),
            "registradas": registradas, "reintegros": reintegros,
            "sin_nc": [(r.Concepto, r.Importe) for r in extraer_devoluciones_sin_nc(pendientes).itertuples()]}


TOPE_DIFERENCIA_CENTAVOS = 100


def avisar_posibles_duplicados(recaudacion, anio, mes_numero, advertencias=None):
    """Avisa los asientos del mes con igual período e importe en el Haber: pueden
    ser la misma factura registrada dos veces. No cambia nada del cruce. Si
    tienen números de factura distintos son facturas distintas.
    Devuelve una lista de dicts: clave ('ddmm_ddmm'), asientos, importe (de cada
    uno) y de_mas (lo que sobraría si están repetidos)."""
    gastos = asientos_de_gastos(recaudacion, desde=pd.Timestamp(anio, mes_numero, 1))
    gastos = gastos[gastos["Haber"] > 0]
    grupos = {}
    for _, a in gastos.iterrows():
        clave = _clave_periodo_texto(a["Comentario"])
        if clave:
            grupos.setdefault((clave, a["Haber"]), []).append(a)
    pares = []
    for (clave, importe), filas in grupos.items():
        numeros = [_clave_factura(a["Su factura"]) for a in filas if pd.notna(a["Su factura"])]
        asientos = list(dict.fromkeys(_nro_asiento(a["Asiento"]) for a in filas))
        if len(asientos) < 2 or (len(numeros) == len(filas) and len(set(numeros)) == len(numeros)):
            continue
        pares.append({"clave": clave, "asientos": asientos, "importe": round(importe, 2),
                      "de_mas": round(importe * (len(asientos) - 1), 2)})
    if pares:
        _avisar(advertencias, f"Posibles facturas duplicadas en el mayor por {_fmt_ar(sum(d['de_mas'] for d in pares))}, "
                              "revisar con Contabilidad: " + "; ".join(
                                  f"asientos {' y '.join(d['asientos'])}, período {d['clave'][:2]}/{d['clave'][2:4]} al "
                                  f"{d['clave'][5:7]}/{d['clave'][7:9]}, {_fmt_ar(d['importe'])}" for d in pares) + ".")
    return pares


def avisar_diferencia_final(diferencia, advertencias=None):
    """La 'Diferencia de centavo' absorbe lo que nadie explicó: si no son
    centavos, la conciliación no está cerrada."""
    if diferencia is not None and pd.notna(diferencia) and abs(diferencia) > TOPE_DIFERENCIA_CENTAVOS:
        _avisar(advertencias, f"La conciliación no cierra: quedan {_fmt_ar(float(diferencia))} sin explicar en "
                              "'Diferencia de centavo'.")


def resumen_notas_credito(ncs_nuevas, ncs_registradas, refacturacion, reintegros, sin_nc=()):
    return {
        'nuevas': len(ncs_nuevas), 'total_nuevas': round(float(ncs_nuevas["Importe"].sum()), 2),
        'registradas': len(ncs_registradas),
        'refacturacion': round(float(refacturacion["Importe"].abs().sum()), 2) if len(refacturacion) else 0.0,
        'reintegros': [(t, round(-m, 2)) for t, m in reintegros],
        'sin_nc': list(sin_nc),
    }


AMARILLO = PatternFill(start_color="FFFFFF00", end_color="FFFFFF00", fill_type="solid")
NEGRITA = Font(bold=True)

_MESES_TITULO = ("enero", "febrero", "marzo", "abril", "mayo", "junio", "julio",
                 "agosto", "septiembre", "octubre", "noviembre", "diciembre")
_PATRON_MES_TITULO = re.compile(rf"^({'|'.join(_MESES_TITULO)})(\s+\d{{4}})?$", re.IGNORECASE)


def _es_titulo(texto):
    t = str(texto).strip().lower()
    if not t:
        return False
    if _PATRON_MES_TITULO.match(t):
        return True
    return t.startswith((
        "gastos faltan registrar",
        "acreditaciones de",
        "devoluciones registradas sin nota",
        "total saldo del mes",
        "saldo acreditar",
        "diferencia de venta y extracto",
    ))


def _nombre_hoja_valido(nombre, advertencias=None):
    limpio = re.sub(r'[:\\/?*\[\]]', '-', nombre).strip()
    if len(limpio) > 31:
        limpio = limpio[:31].strip()
    if limpio != nombre:
        _avisar(advertencias, f"Hoja renombrada: '{nombre}' -> '{limpio}'")
    return limpio


def construir_conciliacion_xlsx(conciliacion, recaudacion, df_dean_dep, df_hio,
                                df_venta_rappi_dep, match_rappi_dean1, falta_rappi_dean1,
                                falta_dean1, match_hio_rappi1, match_hio2, match_hio_rappi2,
                                falta_rappi_hio2, falta_hio2, advertencias=None,
                                cuadro_conceptos=None, cruce_banco=None, saldadas=None,
                                notas_credito=None):
    hojas = [
        ("Conciliación", conciliacion),
        ("Mayor", recaudacion),
        ("Dean", df_dean_dep),
        ("HIO Combinado", df_hio),
        ("Cuadro de conceptos", cuadro_conceptos if cuadro_conceptos is not None
         else pd.DataFrame(columns=["Concepto", "Monto"])),
        ("Rappi", df_venta_rappi_dep),
        ("Match Dean", match_rappi_dean1),
        ("Falta Rappi (Sobra Dean)", falta_rappi_dean1),
        ("Falta Dean (sobra Rappi)", falta_dean1),
        ("Match HIO (Localizador)", match_hio_rappi1),
        ("Match HIO - HIO (sin Localiz)", match_hio2),
        ("Match HIO - Rappi (sin Localiz)", match_hio_rappi2),
        ("Falta Rappi (sobra HIO)", falta_rappi_hio2),
        ("Falta HIO (sobra Rappi)", falta_hio2),
    ]
    if cruce_banco is not None:
        hojas.insert(5, ("Cruce banco", cruce_banco))
    if saldadas is not None and len(saldadas):
        hojas.insert(5, (HOJA_SALDADAS, saldadas))
    if notas_credito is not None and len(notas_credito):
        hojas.insert(5, (HOJA_NOTAS_CREDITO, notas_credito))
    con_encabezado = {nombre for nombre, _ in hojas if nombre != "Conciliación"}

    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        nombres_usados = {}
        for nombre, df in hojas:
            nombre_final = _nombre_hoja_valido(nombre, advertencias)
            df.to_excel(writer, sheet_name=nombre_final, index=False,
                        header=nombre in con_encabezado)
            nombres_usados[nombre] = nombre_final

        for nombre in con_encabezado:
            ws = writer.sheets[nombres_usados[nombre]]
            for celda in ws[1]:
                celda.font = NEGRITA
            ws.freeze_panes = "A2"

        ws = writer.sheets[nombres_usados["Conciliación"]]
        for fila in range(1, ws.max_row + 1):
            texto = ws.cell(fila, 2).value
            if texto is not None and _es_titulo(texto):
                ws.cell(fila, 2).font = NEGRITA
                ws.cell(fila, 4).font = NEGRITA
                if str(texto).strip().lower().startswith("total saldo del mes"):
                    ws.cell(fila, 2).fill = AMARILLO
                    ws.cell(fila, 4).fill = AMARILLO

            celda = ws.cell(fila, 4)
            if isinstance(celda.value, (int, float)):
                celda.number_format = "#,##0.00"

        ws.column_dimensions["B"].width = 80
        ws.column_dimensions["D"].width = 18
        ws.column_dimensions["E"].width = 34

    buf.seek(0)
    return buf


def correr_conciliacion_rappi_easa(archivos_liq, archivos_pdf, archivo_hio_documento,
                                   archivo_hio_metodo, archivo_dean, archivo_recaudacion,
                                   archivo_pendientes, archivo_banco=None):
    """archivo_banco (opcional): extracto bancario con las transferencias de
    Rappi del mes. Si se carga, las liquidaciones cobradas se determinan por
    transferencia y lo que no corresponde a ninguna liquidación queda como
    'Acreditación Rappi sin liquidación'. Si no, se sigue cruzando contra el
    total del mayor (y las acreditaciones sin liquidación anteriores se
    arrastran sin cambios)."""
    advertencias = []

    liq_datos = [(getattr(a, 'name', f'liquidacion_{i}.xlsx'), _leer_bytes(a))
                 for i, a in enumerate(archivos_liq)]
    pdf_datos = [(getattr(a, 'name', f'factura_{i}.pdf'), _leer_bytes(a))
                 for i, a in enumerate(archivos_pdf)]

    piezas = procesar_rappi(
        [_como_archivo(datos, nombre) for nombre, datos in liq_datos],
        [_como_archivo(datos, nombre) for nombre, datos in pdf_datos],
        cuit_sociedad=CUIT_EASA,
    )
    advertencias.extend(piezas['advertencias'])
    cuadro_conceptos = cuadro_conceptos_a_df(piezas['cuadro_filas'])

    anio, mes = detectar_mes_cuadro_conceptos(cuadro_conceptos, advertencias)
    if anio is None:
        raise ValueError("No se pudo detectar el mes: el cuadro de conceptos no tiene liquidaciones.")

    df_venta_rappi = importar_ventas_rappi(liq_datos)
    if df_venta_rappi.empty:
        raise ValueError("Las liquidaciones no traen órdenes en la hoja 'Detalle'.")
    df_venta_rappi_dep = depurar_venta_rappi(df_venta_rappi)

    df_dean_rappi = _leer_reporte(archivo_dean, 'Reporte Dean',
                                  [('fecha',), ('transacc',), ('online',), ('efectivo',)])
    df_dean_dep = depurar_dean_rappi(df_dean_rappi, advertencias)

    df_hio_documento = _leer_reporte(archivo_hio_documento, 'Reporte HIO por documento',
                                     [('serie',), ('localizador',), ('venta',)])
    df_hio_metodo = _leer_reporte(archivo_hio_metodo, 'Reporte HIO por método de pago',
                                  [('serie',), ('medio', 'pago')])
    df_hio, falta_documento, falta_metodo = cruzar_hio_documento_metodo(df_hio_documento, df_hio_metodo)

    match_dean1, match_rappi_dean1, falta_rappi_dean1, falta_dean1 = cruzar_dean(
        df_venta_rappi_dep, df_dean_dep)
    match_hio, match_hio_rappi1, falta_rappi_hio1, falta_hio1 = cruzar_hio(
        df_hio, df_venta_rappi_dep)
    match_hio2, match_hio_rappi2, falta_rappi_hio2, falta_hio2 = cruzar_hio_fecha_venta(
        falta_rappi_hio1, falta_hio1)

    total_dean = calcular_total_dean(df_venta_rappi_dep, df_dean_dep)
    total_hio = calcular_total_hio(match_hio_rappi1, falta_rappi_hio2, falta_hio2)
    venta_dean = calcular_venta_dean(df_dean_dep)
    venta_hio = calcular_venta_hio(df_hio)

    df_recaudacion = _leer_reporte(archivo_recaudacion, 'Cuenta recaudación Rappi (mayor)',
                                   [('comentario',), ('haber',), ('saldo',), ('sufactura',)])
    # Sólo asientos hasta el cierre del mes: el mayor suele venir con los
    # primeros días del mes siguiente. Lo posterior se guarda aparte para
    # informar qué facturas pendientes se registraron después del cierre.
    mayor_posterior = mayor_posterior_al_cierre(df_recaudacion, anio, mes)
    df_recaudacion_completo = df_recaudacion
    df_recaudacion = filtrar_mayor_hasta_fin_de_mes(df_recaudacion, anio, mes, advertencias)

    # El archivo acumula todos los meses: se trabaja sobre el último bloque y el
    # resto se conserva como histórico.
    pendientes_completo = _leer_pendientes(archivo_pendientes, 'Cuadro de pendientes del mes anterior')
    historico, pendientes_mes_anterior = separar_historico_y_ultimo_bloque(pendientes_completo, advertencias)

    # Notas de crédito: las de cierres anteriores que se registraron en el Debe
    # del mes salen del pendientes; las nuevas van al bloque del mes. Los
    # reintegros a cobrar se arrastran.
    nc = preparar_notas_credito(pendientes_mes_anterior, piezas, df_recaudacion, anio, mes,
                                advertencias, _leer_mayor_anterior(archivo_pendientes))
    pendientes_mes_anterior, ncs_nuevas = nc["pendientes"], nc["nuevas"]
    ncs_registradas, reintegros = nc["registradas"], nc["reintegros"]

    facturas_periodo_actual = extraer_facturas_cuadro_conceptos(cuadro_conceptos)

    # Facturas que llegan este mes de liquidaciones de meses anteriores: se
    # reemplazan en el pendientes los conceptos que cubren (lo que antes se
    # hacía a mano). El detalle por liquidación sale de la hoja 'Cuadro de
    # conceptos' del cierre anterior.
    cuadro_anterior = _leer_cuadro_conceptos_anterior(archivo_pendientes, advertencias)
    if cuadro_anterior is None:
        liqs_anteriores_sin_factura = []
        _avisar(advertencias, "El cuadro de pendientes no trae la hoja 'Cuadro de conceptos': "
                              "las facturas atrasadas no se reemplazan automáticamente.")
    else:
        liqs_anteriores_sin_factura = extraer_liquidaciones_sin_factura(cuadro_anterior)
    (pendientes_mes_anterior, facturas_reemplazadas,
     liqs_siguen_sin_factura, facturas_no_agregar) = aplicar_facturas_atrasadas(
        pendientes_mes_anterior, liqs_anteriores_sin_factura, facturas_periodo_actual,
        anio, mes, advertencias, detalle_de_facturas(piezas.get('facturas')))
    facturas_periodo_actual = facturas_periodo_actual[
        ~facturas_periodo_actual["Nro Factura"].isin(facturas_no_agregar)].reset_index(drop=True)

    facturas_pendientes = extraer_facturas_pendientes(pendientes_mes_anterior)
    (match_facturas_pendientes, falta_facturas_pendientes,
     diferencia_factura_pendientes) = cruzar_facturas_pendientes(
        df_recaudacion, facturas_pendientes, advertencias)

    facturas_periodo_actual = depurar_facturas_no_asignadas(
        facturas_periodo_actual, facturas_pendientes, anio, mes, advertencias)
    # Facturas de meses anteriores que no descontó ninguna liquidación ni
    # reemplazaron conceptos (refacturación): restan del reintegro.
    refacturacion = facturas_sin_liquidacion(facturas_periodo_actual, facturas_reemplazadas, anio, mes)
    reintegro = reintegro_del_mes(ncs_nuevas, refacturacion, anio, mes)
    if reintegro:
        reintegros.append(reintegro)
        _avisar(advertencias, f"{reintegro[0]}: {_fmt_ar(abs(reintegro[1]))}.")
    (match_facturas_periodo_actual, falta_facturas_periodo_actual,
     diferencia_factura_periodo_actual) = cruzar_facturas_periodo_actual(
        df_recaudacion, facturas_periodo_actual, advertencias)

    conceptos_mes_actual = extraer_conceptos_cuadro_conceptos(cuadro_conceptos)

    liquidaciones_mes_actual = extraer_liquidaciones_cuadro_conceptos(cuadro_conceptos)
    _, acreditaciones_negativas = separar_acreditaciones_negativas(liquidaciones_mes_actual)

    pendientes = actualizar_pendientes_mes_anterior(
        pendientes_mes_anterior, facturas_pendientes, match_facturas_pendientes)
    pendientes = agregar_seccion_mes(
        pendientes, conceptos_mes_actual,
        pd.concat([falta_facturas_periodo_actual, filas_nc_para_bloque(nc["para_bloque"], anio, mes)],
                  ignore_index=True),
        anio=anio, mes_numero=mes, advertencias=advertencias,
        acreditaciones_negativas=acreditaciones_negativas)

    acred_mes_anterior = extraer_acreditaciones_pendientes(pendientes_mes_anterior)
    (acred_match_mes_anterior, acred_match_mes_corriente,
     acred_pendientes_mes_siguiente, acreditacion_faltante,
     resumen_acred) = cruzar_acreditaciones(
        df_recaudacion, liquidaciones_mes_actual, acred_mes_anterior, anio, mes,
        advertencias if archivo_banco is None else [])

    # Extracto bancario (opcional): reemplaza la deducción por combinación de
    # importes por el cruce transferencia por transferencia.
    sin_liq_anterior = extraer_sin_liquidacion_pendientes(pendientes_mes_anterior)
    sin_liquidacion = sin_liq_anterior[["Concepto", "Importe"]]
    cruce_banco = None
    if archivo_banco is not None:
        depositos = leer_movimientos_banco_rappi(archivo_banco, anio, mes, advertencias)
        positivas, _ = separar_acreditaciones_negativas(liquidaciones_mes_actual)
        pool = pd.concat([
            acred_mes_anterior[["Concepto", "Importe"]].assign(**{"Fecha de Pago": pd.NaT, "_origen": "anterior"}),
            positivas[["Concepto", "Importe", "Fecha de Pago"]].assign(_origen="corriente"),
        ], ignore_index=True)
        cruce_banco = cruzar_liquidaciones_con_banco(
            depositos, pool, sin_liq_anterior, resumen_acred['total_mayor'], advertencias)
        no_cob = pool.loc[cruce_banco["no_cobradas"]]
        ultimo_dia = pd.Timestamp(anio, mes, calendar.monthrange(anio, mes)[1])
        del_mes_sig = (no_cob["_origen"] == "corriente") & ~_hasta_fecha(no_cob["Fecha de Pago"], ultimo_dia)
        acreditacion_faltante = no_cob[~del_mes_sig][["Concepto", "Importe"]].reset_index(drop=True)
        acred_pendientes_mes_siguiente = no_cob[del_mes_sig][["Concepto", "Importe"]].reset_index(drop=True)
        sin_liquidacion = cruce_banco["sin_liquidacion"]
        reintegros, sin_liquidacion = cobrar_reintegros_con_banco(reintegros, sin_liquidacion, advertencias)
        resumen_acred['banco'] = cruce_banco["total_banco"]
        resumen_acred['diferencia'] = cruce_banco["diferencia"]
    elif len(sin_liq_anterior):
        _avisar(advertencias, f"Hay {len(sin_liq_anterior)} acreditación/es sin liquidación del cierre "
                              "anterior: sin el extracto bancario se arrastran sin cambios.")

    pendientes = actualizar_acreditaciones_pendientes(
        pendientes, acred_match_mes_anterior, acred_pendientes_mes_siguiente,
        acreditacion_faltante, anio=anio, mes_numero=mes, advertencias=advertencias,
        sin_liquidacion=sin_liquidacion, reintegros=reintegros)
    pendientes = agregar_diferencia_venta(
        pendientes, total_dean, total_hio, anio=anio, mes_numero=mes, advertencias=advertencias)
    conciliacion, resumen_saldo = actualizar_saldo_mayor(
        pendientes, df_recaudacion, venta_dean, venta_hio, anio, mes, advertencias)
    avisar_posibles_duplicados(df_recaudacion, anio, mes, advertencias)
    avisar_diferencia_final(resumen_saldo.get('diferencia_centavos'), advertencias)

    # La fecha que encabeza el bloque pasa a ser el cierre de este mes, y el
    # bloque nuevo se escribe a continuación del histórico (como el cuadro manual).
    conciliacion = _encabezar_bloque_con_fecha(conciliacion, anio, mes)

    # Informativo: facturas que quedan pendientes y ya aparecen en el mayor
    # después del cierre.
    saldadas = buscar_saldadas_despues_del_cierre(
        mayor_posterior, extraer_facturas_pendientes(conciliacion))
    saldadas_nc = buscar_saldadas_despues_del_cierre(
        mayor_posterior, extraer_nc_pendientes(conciliacion), columna="Debe")
    if len(saldadas_nc):
        saldadas = pd.concat([saldadas, saldadas_nc], ignore_index=True)
    conciliacion = anotar_saldadas(conciliacion, saldadas)
    if len(saldadas):
        _avisar(advertencias,
                f"{len(saldadas)} factura/s pendiente/s ya aparecen registradas en el mayor después "
                f"del cierre (ver columna E y la hoja '{HOJA_SALDADAS}').")

    if len(historico):
        conciliacion = pd.concat([historico, _fila_vacia(conciliacion, 2), conciliacion], ignore_index=True)

    buf_conciliacion = construir_conciliacion_xlsx(
        conciliacion, df_recaudacion, df_dean_dep, df_hio, df_venta_rappi_dep,
        match_rappi_dean1, falta_rappi_dean1, falta_dean1, match_hio_rappi1,
        match_hio2, match_hio_rappi2, falta_rappi_hio2, falta_hio2, advertencias,
        cuadro_conceptos=cuadro_conceptos_con_arrastre(cuadro_conceptos, liqs_siguen_sin_factura),
        cruce_banco=None if cruce_banco is None else cruce_banco["detalle"],
        saldadas=saldadas,
        notas_credito=hoja_notas_credito(nc["para_bloque"], ncs_registradas, df_recaudacion_completo, nc["sin_nc"]))

    zip_buf = io.BytesIO()
    with zipfile.ZipFile(zip_buf, 'w', zipfile.ZIP_DEFLATED) as zf:
        escribir_salidas_rappi(zf, piezas)
        zf.writestr('Conciliacion.xlsx', buf_conciliacion.read())
    zip_buf.seek(0)

    stats = construir_stats_rappi(piezas)
    stats['advertencias'] = advertencias
    stats['conciliacion'] = {
        'mes': mes, 'anio': anio, 'nombre_mes': MESES_ES[mes],
        'ventas_rappi': len(df_venta_rappi_dep),
        'match_dean': len(match_dean1), 'falta_rappi_dean': len(falta_rappi_dean1),
        'falta_dean': len(falta_dean1), 'match_hio': len(match_hio),
        'match_hio_fecha': len(match_hio2), 'falta_rappi_hio': len(falta_rappi_hio2),
        'falta_hio': len(falta_hio2), 'hio_sin_metodo': len(falta_documento),
        'hio_sin_documento': len(falta_metodo), 'total_dean': total_dean,
        'total_hio': total_hio, 'venta_dean': venta_dean, 'venta_hio': venta_hio,
        'match_facturas': len(match_facturas_periodo_actual),
        'falta_facturas': len(falta_facturas_periodo_actual),
        'dif_facturas': len(diferencia_factura_periodo_actual),
        'match_pendientes': len(match_facturas_pendientes),
        'falta_pendientes': len(falta_facturas_pendientes),
        'dif_pendientes': len(diferencia_factura_pendientes),
        'acred_mayor': resumen_acred['total_mayor'],
        'acred_esperado': resumen_acred['esperado'],
        'acred_diferencia': resumen_acred['diferencia'],
        'acred_faltantes': len(acreditacion_faltante),
        'acred_negativas': len(acreditaciones_negativas),
        'acred_mes_siguiente': len(acred_pendientes_mes_siguiente),
        'acred_banco': resumen_acred.get('banco'),
        'acred_sin_liquidacion': len(sin_liquidacion),
        'notas_credito': resumen_notas_credito(ncs_nuevas, ncs_registradas, refacturacion, reintegros,
                                               nc["sin_nc"]),
        'saldadas_despues': [
            (s["Nro Factura"], s["Importe"],
             pd.Timestamp(s["Fecha"]).strftime("%d/%m/%Y") if pd.notna(s["Fecha"]) else "")
            for _, s in saldadas.iterrows()],
        **resumen_saldo,
    }
    return zip_buf, stats
