import io
import re
import zipfile
import unicodedata
from datetime import date, datetime
import pandas as pd
import openpyxl
from openpyxl.utils import get_column_letter
import pdfplumber


# ─────────────────────────────────────────────
# IMPORTAR LIQUIDACIONES (múltiples Excel)
# ─────────────────────────────────────────────

def _normalizar(texto):
    """Minúsculas, sin tildes, sin espacios ni signos: para comparar rótulos
    escritos de cualquier manera ('Fecha de Pago', 'FECHA DEPAGO', etc.)."""
    if texto is None:
        return ''
    sin_tildes = unicodedata.normalize('NFKD', str(texto))
    sin_tildes = ''.join(c for c in sin_tildes if not unicodedata.combining(c))
    return re.sub(r'[^a-z0-9]', '', sin_tildes.lower())


FORMATOS_FECHA = ('%Y-%m-%d', '%d/%m/%Y', '%d-%m-%Y', '%Y/%m/%d', '%d/%m/%y')


def _parsear_fecha(valor):
    """Devuelve un date si el valor es una fecha (objeto o texto), si no None."""
    if valor is None:
        return None
    if isinstance(valor, datetime):
        return valor.date()
    if isinstance(valor, date):
        return valor
    texto = str(valor).strip()
    if not texto:
        return None
    for formato in FORMATOS_FECHA:
        try:
            return datetime.strptime(texto, formato).date()
        except ValueError:
            continue
    return None


def _leer_fecha_pago(ws):
    """Hoja 'Resumen': la fecha de pago del encabezado. Se busca el rótulo que
    contenga 'fecha de pago' (sin importar mayúsculas, tildes ni espacios) y,
    si no aparece, se toma la tercera fecha del encabezado (inicio y fin del
    período de venta son las dos primeras)."""
    fila_encabezado = None
    for fila in ws.iter_rows(min_row=1, max_row=30):
        if any(_normalizar(c.value) == 'grupo' for c in fila):
            fila_encabezado = fila[0].row
            break
    ultima_fila = (fila_encabezado - 1) if fila_encabezado else 9

    fechas = []
    for fila in ws.iter_rows(min_row=1, max_row=ultima_fila):
        valores  = [c.value for c in fila]
        etiqueta = any('fechadepago' in _normalizar(v) for v in valores)
        fechas_fila = [f for f in (_parsear_fecha(v) for v in valores) if f]
        if etiqueta and fechas_fila:
            return fechas_fila[0]
        fechas.extend(fechas_fila)

    return fechas[2] if len(fechas) >= 3 else None


def _leer_nombre_tienda(wb):
    """Hoja 'Detalle': encabezados en la fila 2, solo se necesita la fila 3
    (una orden alcanza para identificar la tienda de esta liquidación)."""
    if 'Detalle' not in wb.sheetnames:
        return None
    ws_det = wb['Detalle']
    headers = [c.value for c in ws_det[2]]
    if 'Nombre de la tienda' not in headers:
        return None
    idx = headers.index('Nombre de la tienda')
    fila_datos = [c.value for c in ws_det[3]]
    return fila_datos[idx] if idx < len(fila_datos) else None


def _determinar_reporte(nombre_aliado, nombre_tienda):
    aliado = (nombre_aliado or '').strip().upper()
    tienda = (nombre_tienda or '').strip().upper()
    if 'ENTRETENIMIENTOS AVELLANEDA' in aliado:
        return 'Dean' if 'DEAN & DENNYS' in tienda else 'HIO'
    if 'PASEO RONDA' in aliado:
        return 'Atalaya' if 'ATALAYA' in tienda else 'HIO'
    return 'HIO'


def importar_liquidaciones(archivos):
    liquidaciones = []
    for archivo in archivos:
        wb = openpyxl.load_workbook(io.BytesIO(archivo.read()), data_only=True)
        ws = wb['Resumen']

        id_pago            = ws.cell(row=7, column=4).value
        inicio_periodo_liq = ws.cell(row=3, column=4).value
        fin_periodo_liq    = ws.cell(row=4, column=4).value
        nombre_aliado      = ws.cell(row=6, column=4).value
        nombre_tienda      = _leer_nombre_tienda(wb)
        fecha_pago         = _leer_fecha_pago(ws)

        merged_ranges = list(ws.merged_cells.ranges)
        for rango in merged_ranges:
            if rango.min_col == 2:
                valor = ws.cell(rango.min_row, 2).value
                ws.unmerge_cells(str(rango))
                for fila in range(rango.min_row, rango.max_row + 1):
                    ws.cell(fila, 2).value = valor

        registros = []
        for row in ws.iter_rows(min_row=10, values_only=True):
            if not any(c is not None for c in row):
                continue
            registros.append({
                'Grupo'  : row[1],
                'Valores': row[2],
                'Total'  : row[3],
            })

        df = pd.DataFrame(registros)
        df['Grupo']   = df['Grupo'].ffill()
        df['Valores'] = df['Valores'].ffill()
        df['Total']   = pd.to_numeric(df['Total'], errors='coerce')
        df = df.dropna(subset=['Valores']).reset_index(drop=True)

        fila_total = df[df['Grupo'] == 'Valor total a transferir']
        valor_total_transferir = round(fila_total['Total'].iloc[0], 2) if not fila_total.empty else None

        fila_venta_bruta = df[df['Valores'] == 'SUM of Venta Bruta']
        venta_bruta = round(fila_venta_bruta['Total'].iloc[0], 2) if not fila_venta_bruta.empty else None

        fila_desc_prod = df[df['Valores'] == 'SUM of Descuento de Producto']
        descuento_producto = round(fila_desc_prod['Total'].iloc[0], 2) if not fila_desc_prod.empty else None

        liquidaciones.append({
            'id_pago':                id_pago,
            'inicio_periodo_liq':     inicio_periodo_liq,
            'fin_periodo_liq':        fin_periodo_liq,
            'fecha_pago':             fecha_pago,
            'valor_total_transferir': valor_total_transferir,
            'periodo_str':            f'{inicio_periodo_liq} al {fin_periodo_liq}',
            'reporte':                _determinar_reporte(nombre_aliado, nombre_tienda),
            'venta_bruta':            venta_bruta,
            'descuento_producto':     descuento_producto,
            'df':                     df,
        })
    return liquidaciones


def depurar_liquidaciones(liquidaciones):
    excluir   = ['SUM of Venta Bruta', 'SUM of Descuento de Producto', 'SUM of Subtotal antes de impuestos']
    conservar = ['SUM of Uso y alquiler de plataforma Rappi', 'SUM of Tarifa transaccional']

    for liq in liquidaciones:
        df = liq['df']
        df = df[~df['Valores'].isin(excluir)]
        df = df[df['Grupo'] != 'Valor total a transferir']
        df = df[df['Total'].notna()]
        df = df[(df['Total'] != 0) | (df['Valores'].isin(conservar))]
        df['Total'] = df['Total'].round(2)
        liq['df'] = df.reset_index(drop=True)
    return liquidaciones


def construir_resumen_extracto(liquidaciones):
    filas = [
        {
            'Periodo':               liq.get('periodo_str'),
            'Reporte':               liq.get('reporte'),
            'Venta Bruta':           liq.get('venta_bruta'),
            'Descuento de Producto': liq.get('descuento_producto'),
            'Venta Neta':            liq.get('valor_total_transferir'),
        }
        for liq in liquidaciones
    ]
    return pd.DataFrame(filas, columns=['Periodo', 'Reporte', 'Venta Bruta', 'Descuento de Producto', 'Venta Neta'])


# ─────────────────────────────────────────────
# IMPORTAR FACTURAS (PDFs)
# ─────────────────────────────────────────────

def _nro_factura_desde_nombre_archivo(nombre_archivo):
    """Cuentas al día: la factura sale sin número (línea vacía / " " en el PDF).
    En esos casos se usa el identificador que trae el nombre del archivo
    (p.ej. 'VARACC21023015_27_al_31_07.pdf' -> 'VARACC21023015')."""
    if not nombre_archivo:
        return None
    stem = re.sub(r'\.pdf$', '', nombre_archivo, flags=re.IGNORECASE)
    stem = stem.split('_al_')[0]
    stem = re.sub(r'_\d+$', '', stem)
    return stem or None


def _es_formato_nuevo(words):
    """Facturas Rappi emitidas desde el punto de venta 0002 (sep-2026 en
    adelante): el número viene como 'No.A-0002-01965451' junto a 'Punto de Vta'
    y la fecha como 'Fecha de Emisión:'."""
    return any(w['text'].startswith('No.') and re.search(r'\d{4}-\d{8}$', w['text']) for w in words)


# Formato nuevo: cada código numérico se rotula con el nombre del concepto del
# formato anterior, que es lo que buscan la asignación y los cruces contra la
# liquidación. Solo 75000187 trae descuento: es el DAR, que en la liquidación
# va en "Descuento por inversión de Rappi ... sobre Uso y alquiler ... DAR".
CODIGOS_FORMATO_NUEVO = {
    '75000187': 'AR-Comisiones Restaurant',                   # Uso y alquiler de plataforma Rappi
    '75000190': 'AR-BankFee Restaurantes',                    # Tarifa transaccional
    '75000188': 'Servicios de publicidad indexaccion Rappi',  # Cuota de RappiAds
}


def _parse_factura_nueva(words, nombre_archivo=None):
    """Formato nuevo: los ítems usan códigos numéricos (75000187, 75000190,
    75000188), el precio unitario va en la línea de arriba y hay columna de
    descuento. Devuelve el mismo diccionario que el formato anterior."""
    COL = {'cod': (36, 160), 'cant': (160, 185), 'desc': (185, 370),
           'punit': (370, 430), 'dto': (430, 500), 'ptotal': (500, 600)}
    IMP = {'codigo': (36, 340), 'alicuota': (420, 490), 'impuesto': (490, 600)}

    def x_in(w, rng): return rng[0] <= w['x0'] < rng[1]

    def unir(row_words):
        ordenadas = sorted(row_words, key=lambda w: (round(w['top']), w['x0']))
        return ' '.join(w['text'] for w in ordenadas).strip()

    header_top   = next(w['top'] for w in words if w['text'] == 'Cod.' and w['x0'] < 200)
    subtotal_top = next(w['top'] for w in words if w['text'] == 'Subtotal:')
    det_top      = next(w['top'] for w in words if w['text'] == 'Código' and w['top'] > subtotal_top)
    letras_top   = next(w['top'] for w in words if w['text'] == 'Monto' and w['top'] > det_top)
    total_top    = next(w['top'] for w in words if w['text'] == 'Total:' and w['top'] > subtotal_top)

    # Número de factura: 'No.A-0002-01965451' -> 'A-0002-01965451' (las
    # conciliaciones reconocen las facturas del cuadro por ese formato)
    nro_factura = None
    for w in words:
        m = re.search(r'(A-\d{4}-\d{8})$', w['text'])
        if w['text'].startswith('No.') and m:
            nro_factura = m.group(1)
            break
    if not nro_factura:
        nro_factura = _nro_factura_desde_nombre_archivo(nombre_archivo)

    # PID (solo en las de posicionamiento / publicidad)
    pid = None
    for i, w in enumerate(words):
        if w['text'] == 'PID:' and i + 1 < len(words):
            pid = int(words[i + 1]['text'])
            break

    # Fecha de emisión (puede venir sin cero a la izquierda: '2/10/2026')
    fecha_factura = None
    for i, w in enumerate(words):
        if w['text'] == 'Emisión:':
            for x in words[i + 1:]:
                m = re.match(r'^(\d{1,2})/(\d{1,2})/(\d{4})$', x['text'])
                if abs(x['top'] - w['top']) < 3 and m:
                    fecha_factura = f'{m.group(1).zfill(2)}/{m.group(2).zfill(2)}/{m.group(3)}'
                    break
            break

    tbl_words = [w for w in words if header_top + 3 < w['top'] < subtotal_top - 3]

    date_pattern   = re.compile(r'^\d{4}-\d{2}-\d{2}$')
    dates_found    = [w['text'] for w in tbl_words if date_pattern.match(w['text']) and x_in(w, COL['desc'])]
    inicio_periodo = dates_found[0] if len(dates_found) >= 1 else None
    fin_periodo    = dates_found[1] if len(dates_found) >= 2 else None

    # Cada ítem termina en la línea que trae el P.Total; arriba quedan la
    # descripción y el P.Unit.
    ptotal_anchors = sorted(
        [w for w in tbl_words if x_in(w, COL['ptotal']) and re.match(r'^-?\d', w['text'])],
        key=lambda w: w['top']
    )
    rows = []
    t_start = header_top + 3
    for anchor in ptotal_anchors:
        t_end = anchor['top'] + 3
        rw = [w for w in tbl_words if t_start <= w['top'] < t_end]
        cod_vals  = [w['text'] for w in rw if x_in(w, COL['cod']) and w['text'].isdigit()]
        cant_vals = [w['text'] for w in rw if x_in(w, COL['cant']) and re.match(r'^\d', w['text'])]
        codigo      = cod_vals[0] if cod_vals else ''
        descripcion = unir([w for w in rw if x_in(w, COL['desc']) or (x_in(w, COL['cod']) and not w['text'].isdigit())])
        p_unit      = unir([w for w in rw if x_in(w, COL['punit'])])
        descuento   = unir([w for w in rw if x_in(w, COL['dto'])])
        cod         = f"{codigo} {CODIGOS_FORMATO_NUEVO.get(codigo, '')}".strip()

        # Con descuento, el ítem se abre en bruto (P.Unit) y descuento, como
        # vienen en la liquidación; sin descuento, P.Unit y P.Total coinciden.
        hay_descuento = bool(re.search(r'[1-9]', descuento))
        rows.append({
            'Cod':         cod,
            'Cant':        cant_vals[0] if cant_vals else None,
            'Descripción': descripcion,
            'Imp':         None,
            'P.Unit':      p_unit,
            'P.Total':     p_unit if hay_descuento else anchor['text'],
        })
        if hay_descuento:
            rows.append({
                'Cod':         f'{codigo} Descuento por inversion de Rappi DAR',
                'Cant':        None,
                'Descripción': descripcion,
                'Imp':         None,
                'P.Unit':      f'-{descuento}',
                'P.Total':     f'-{descuento}',
            })
        t_start = t_end
    df_main = pd.DataFrame(rows, columns=['Cod', 'Cant', 'Descripción', 'Imp', 'P.Unit', 'P.Total'])

    imp_words = [w for w in words if det_top + 3 < w['top'] < letras_top - 3]
    ali_anchors = sorted(
        [w for w in imp_words if x_in(w, IMP['alicuota']) and '%' in w['text']],
        key=lambda w: w['top']
    )
    imp_rows = []
    for anchor in ali_anchors:
        rw = [w for w in imp_words if abs(w['top'] - anchor['top']) < 3]
        impuesto = unir([w for w in rw if x_in(w, IMP['impuesto'])])
        imp_rows.append({
            'Cod':         'Detalle de Impuesto',
            'Cant':        None,
            'Descripción': unir([w for w in rw if x_in(w, IMP['codigo'])]),
            'Imp':         anchor['text'],
            'P.Unit':      impuesto,
            'P.Total':     impuesto,
        })

    df = pd.concat([df_main, pd.DataFrame(imp_rows)], ignore_index=True)

    es_publicidad = (
        df_main['Cod'].str.startswith('75000188').any()
        or df_main['Descripción'].str.lower().str.contains('posicionamiento', na=False).any()
    )
    tipo = 'publicidad' if es_publicidad else 'servicios'

    total_words = sorted(
        [w for w in words if abs(w['top'] - total_top) < 3 and w['x0'] > 500],
        key=lambda w: w['x0']
    )
    total_factura = ' '.join(w['text'] for w in total_words) or None

    return {
        'nro_factura':    nro_factura,
        'pid':            pid,
        'tipo':           tipo,
        'fecha_factura':  fecha_factura,
        'inicio_periodo': inicio_periodo,
        'fin_periodo':    fin_periodo,
        'total_factura':  total_factura,
        'df':             df,
    }


PATRON_NOTA_CREDITO = re.compile(r'NOTA\s+DE\s+CR[ÉE]DITO', re.IGNORECASE)


def _datos_comprobante(words):
    """Tipo de comprobante ('FC' o 'NC'), factura que anula una nota de
    crédito ('Factura por Cobrar #A-0002-…') y CUIT del cliente."""
    texto = ' '.join(w['text'] for w in words)
    es_nc = bool(PATRON_NOTA_CREDITO.search(texto))
    anulada = re.search(r'Factura\s+por\s+Cobrar\s*#\s*(A-\d{4}-\d{8})', texto, re.IGNORECASE)
    cuit = re.search(r'(?:DNI/)?CUIT:\s*(\d{2}-?\d{8}-?\d)', texto)
    return {
        'comprobante':     'NC' if es_nc else 'FC',
        'factura_anulada': anulada.group(1) if (es_nc and anulada) else None,
        'cuit_cliente':    cuit.group(1).replace('-', '') if cuit else None,
    }


def _parse_factura(file_obj, nombre_archivo=None):
    with pdfplumber.open(io.BytesIO(file_obj.read())) as pdf:
        words = pdf.pages[0].extract_words()

    datos = _datos_comprobante(words)
    if _es_formato_nuevo(words):
        factura = _parse_factura_nueva(words, nombre_archivo)
    else:
        factura = _parse_factura_vieja(words, nombre_archivo)
    factura.update(datos)
    return factura


def _parse_factura_vieja(words, nombre_archivo=None):

    COL ={'cod':(36,115), 'cant':(115,158), 'desc':(158,379),
           'imp':(379,440), 'punit':(400,500), 'ptotal':(500,600)}
    IMP = {'codigo':(200,257), 'alicuota':(316,363), 'impuesto':(363,520)}

    def x_in(w, rng): return rng[0] <= w['x0'] < rng[1]

    header_top = next(w['top'] for w in words if w['text']=='Cod.' and 50<w['x0']<70)
    obs_top    = next(w['top'] for w in words if w['text']=='Observaciones' and w['x0']<120)
    det_top    = next(w['top'] for w in words if w['text']=='Código' and w['x0']>200)
    total_top  = next(w['top'] for w in words if w['text']=='Total' and 460<w['x0']<510)

    # Número de factura
    nro_factura = None
    for i, w in enumerate(words):
        if w['text'] == 'N°:' and w['x0'] > 450:
            if i + 1 < len(words):
                candidato = words[i + 1]
                # El valor debe estar en la misma línea que "N°:"; si no hay
                # nada ahí, el siguiente word en orden de lectura es la
                # etiqueta "Fecha:" de la línea de abajo, no un número.
                if abs(candidato['top'] - w['top']) < 3:
                    nro_factura = candidato['text']
            break

    # Cuentas al día: la factura puede no traer número (línea vacía en el PDF).
    # En ese caso se usa el identificador del nombre del archivo.
    if not nro_factura or not nro_factura.strip():
        nro_factura = _nro_factura_desde_nombre_archivo(nombre_archivo)

    # PID
    pid = None
    for i, w in enumerate(words):
        if w['text'] == 'PID:':
            if i + 1 < len(words):
                pid = int(words[i + 1]['text'])
            break
        if w['text'] == 'Lot:':
            if i + 1 < len(words):
                pid = int(words[i + 1]['text'])
            break

    # Fecha Factura
    fecha_factura = None
    for i, w in enumerate(words):
        if w['text'] == 'Fecha:' and w['x0'] > 450:
            if i + 1 < len(words):
                fecha_factura = words[i + 1]['text']
            break

    # Inicio y Fin de Periodo (formato YYYY-MM-DD en zona descripción)
    date_pattern   = re.compile(r'^\d{4}-\d{2}-\d{2}$')
    dates_found    = [w['text'] for w in words if date_pattern.match(w['text']) and 150 < w['x0'] < 400]
    inicio_periodo = dates_found[0] if len(dates_found) >= 1 else None
    fin_periodo    = dates_found[1] if len(dates_found) >= 2 else None

    tbl_words = [w for w in words if header_top < w['top'] < obs_top]

    ptotal_anchors = sorted(
        [w for w in tbl_words if x_in(w, COL['ptotal']) and re.match(r'^-?\d', w['text'])],
        key=lambda w: w['top']
    )
    tops = [w['top'] for w in ptotal_anchors] + [obs_top]

    def collect_col(row_words, col_key):
        ws_ = sorted([w for w in row_words if x_in(w, COL[col_key])], key=lambda w:(w['top'],w['x0']))
        lines, cur_t, cur = [], None, []
        for w in ws_:
            if cur_t is None or abs(w['top']-cur_t) > 4:
                if cur: lines.append(' '.join(cur))
                cur, cur_t = [w['text']], w['top']
            else:
                cur.append(w['text'])
        if cur: lines.append(' '.join(cur))
        return ' '.join(lines).strip()

    rows = []
    for i, anchor in enumerate(ptotal_anchors):
        t_start = tops[i] - 3
        t_end   = tops[i+1] - 3
        rw = [w for w in tbl_words if t_start <= w['top'] < t_end]
        cant_vals = [w['text'] for w in rw if x_in(w, COL['cant']) and re.match(r'^\d', w['text'])]
        rows.append({
            'Cod':         collect_col(rw, 'cod'),
            'Cant':        cant_vals[0] if cant_vals else None,
            'Descripción': collect_col(rw, 'desc'),
            'Imp':         collect_col(rw, 'imp'),
            'P.Unit':      collect_col(rw, 'punit'),
            'P.Total':     anchor['text'],
        })
    df_main = pd.DataFrame(rows)

    imp_words = [w for w in words if det_top < w['top'] < total_top]
    ali_anchors = sorted(
        [w for w in imp_words if x_in(w, IMP['alicuota']) and '%' in w['text']],
        key=lambda w: w['top']
    )
    ali_tops = [w['top'] for w in ali_anchors] + [total_top]

    def collect_imp(row_words, col_key):
        ws_ = sorted([w for w in row_words if x_in(w, IMP[col_key])], key=lambda w:(w['top'],w['x0']))
        lines, cur_t, cur = [], None, []
        for w in ws_:
            if cur_t is None or abs(w['top']-cur_t) > 4:
                if cur: lines.append(' '.join(cur))
                cur, cur_t = [w['text']], w['top']
            else:
                cur.append(w['text'])
        if cur: lines.append(' '.join(cur))
        return ' '.join(lines).strip()

    imp_rows = []
    for i, anchor in enumerate(ali_anchors):
        t_start = ali_tops[i-1]+1 if i > 0 else det_top
        t_end   = ali_tops[i+1]-1
        rw = [w for w in imp_words if t_start <= w['top'] <= t_end]
        imp_rows.append({
            'Cod':         'Detalle de Impuesto',
            'Cant':        None,
            'Descripción': collect_imp(rw, 'codigo'),
            'Imp':         collect_imp(rw, 'alicuota'),
            'P.Unit':      collect_imp(rw, 'impuesto'),
            'P.Total':     collect_imp(rw, 'impuesto'),
        })

    df = pd.concat([df_main, pd.DataFrame(imp_rows)], ignore_index=True)

    primera_cod = df['Cod'].iloc[0].replace(' ', '').lower()
    tipo = 'publicidad' if 'serviciosdepublicidad' in primera_cod else 'servicios'

    # Total de la factura (misma fila que la etiqueta "Total", a la derecha)
    total_words = sorted(
        [w for w in words if abs(w['top'] - total_top) < 3 and w['x0'] > 510],
        key=lambda w: w['x0']
    )
    total_factura = ' '.join(w['text'] for w in total_words) or None

    return {
        'nro_factura':    nro_factura,
        'pid':            pid,
        'tipo':           tipo,
        'fecha_factura':  fecha_factura,
        'inicio_periodo': inicio_periodo,
        'fin_periodo':    fin_periodo,
        'total_factura':  total_factura,
        'df':             df,
    }


def importar_facturas(archivos_pdf):
    facturas = []
    for f in archivos_pdf:
        nombre = getattr(f, 'name', None)
        try:
            factura = _parse_factura(f, nombre)
        except StopIteration:
            # Falta alguno de los rótulos que ubican las tablas del PDF.
            raise ValueError(f"{nombre}: formato de factura no reconocido") from None
        facturas.append(factura)
    return facturas


def depurar_facturas(facturas):
    for factura in facturas:
        df = factura['df']
        for col in ['P.Unit', 'P.Total']:
            df[col] = (
                df[col]
                .astype(str)
                .str.replace('$', '', regex=False)
                .str.replace('.', '', regex=False)
                .str.replace(',', '.', regex=False)
                .pipe(pd.to_numeric, errors='coerce')
                .round(2)
            )
        df = df[df['P.Total'].abs() > 0.5].reset_index(drop=True)
        factura['df'] = df

        total_str = factura.get('total_factura')
        valor = (
            str(total_str)
            .replace('$', '')
            .replace('.', '')
            .replace(',', '.')
            .strip()
        ) if total_str else None
        try:
            factura['total_factura'] = round(float(valor), 2) if valor else None
        except ValueError:
            factura['total_factura'] = None
    return facturas


def construir_resumen_facturas(facturas):
    """Igual que el resumen de asignaciones pero sin cruzar contra liquidaciones
    (por lo tanto sin columna 'id_pago'): solo lo que se puede leer directamente
    de las facturas."""
    filas = []
    for factura in facturas:
        inicio_periodo = factura.get('inicio_periodo')
        fin_periodo     = factura.get('fin_periodo')
        fecha_factura   = factura.get('fecha_factura')

        inicio_date = datetime.strptime(inicio_periodo, '%Y-%m-%d').date() if inicio_periodo else None
        fin_date    = datetime.strptime(fin_periodo, '%Y-%m-%d').date() if fin_periodo else None
        periodo = (
            f"Periodo {inicio_date.strftime('%d-%m-%Y')} al {fin_date.strftime('%d-%m-%Y')}"
            if inicio_date and fin_date else None
        )

        filas.append({
            'nro_factura':    factura['nro_factura'],
            'inicio_periodo': inicio_periodo,
            'fin_periodo':    fin_date,
            'fecha_factura':  datetime.strptime(fecha_factura, '%d/%m/%Y').date() if fecha_factura else None,
            'total_factura':  factura.get('total_factura'),
            'Periodo':        periodo,
        })
    columnas = ['nro_factura', 'inicio_periodo', 'fin_periodo', 'fecha_factura', 'total_factura', 'Periodo']
    return pd.DataFrame(filas, columns=columnas)


# ─────────────────────────────────────────────
# ASIGNACIÓN: facturas → liquidaciones
# ─────────────────────────────────────────────

def _mismo_periodo(factura, liq):
    """True/False si se puede comparar; None si a alguno le falta el dato."""
    f_ini, f_fin = factura.get('inicio_periodo'), factura.get('fin_periodo')
    l_ini, l_fin = liq.get('inicio_periodo_liq'), liq.get('fin_periodo_liq')
    if not (f_ini and f_fin and l_ini and l_fin):
        return None
    return f_ini == l_ini and f_fin == l_fin


def _elegir_liquidacion(factura, candidatos):
    """Entre liquidaciones que ya matchean por monto, desambigua por período
    de venta. Si hay más de un candidato y no se puede confirmar cuál es por
    período, no elige ninguno (mejor no asignar que asignar mal)."""
    if len(candidatos) <= 1:
        return candidatos[0] if candidatos else None
    exactos = [liq for liq in candidatos if _mismo_periodo(factura, liq) is True]
    return exactos[0] if len(exactos) == 1 else None


def asignar_facturas(facturas, liquidaciones):
    TOLERANCIA = 1
    advertencias = []
    facturas_sin_asignar = []

    for liq in liquidaciones:
        liq['facturas_publicidad'] = []
        liq['facturas_servicios']  = []
        liq['nros_factura']        = []

    # Liquidaciones ya usadas para una factura de cada tipo: una vez asignada
    # una no vuelve a ofrecerse, así facturas repetidas en monto (misma
    # campaña, semanas distintas) no terminan todas pisando la primera.
    ocupadas_servicios  = set()
    ocupadas_publicidad = set()

    for factura in facturas:
        df_fac  = factura['df']
        tipo    = factura['tipo']
        nro_fac = factura['nro_factura']

        if tipo == 'servicios':
            mask_bank = df_fac['Cod'].str.replace(' ','').str.lower().str.contains('ar-bankfeerestaurantes', na=False)
            mask_com  = df_fac['Cod'].str.replace(' ','').str.lower().str.contains('ar-comisionesrestaurant', na=False)
            val_bank  = abs(df_fac.loc[mask_bank, 'P.Total'].values[0]) if mask_bank.any() else None
            val_com   = abs(df_fac.loc[mask_com,  'P.Total'].values[0]) if mask_com.any()  else None

            candidatos = []
            for liq in liquidaciones:
                if id(liq) in ocupadas_servicios:
                    continue
                df_liq   = liq['df']
                mask_tar = df_liq['Valores'].str.contains('SUM of Tarifa transaccional', na=False)
                mask_uso = df_liq['Valores'].str.contains('SUM of Uso y alquiler de plataforma Rappi', na=False)
                val_tar  = abs(df_liq.loc[mask_tar, 'Total'].values[0]) if mask_tar.any() else None
                val_uso  = abs(df_liq.loc[mask_uso, 'Total'].values[0]) if mask_uso.any() else None

                checks = []
                if val_bank is not None and val_tar is not None:
                    checks.append(abs(val_bank - val_tar) <= TOLERANCIA)
                if val_com is not None and val_uso is not None:
                    checks.append(abs(val_com - val_uso) <= TOLERANCIA)

                if checks and all(checks):
                    candidatos.append(liq)

            liq_elegida = _elegir_liquidacion(factura, candidatos)
            if liq_elegida is not None:
                liq_elegida['facturas_servicios'].append(factura)
                liq_elegida['nros_factura'].append(nro_fac)
                ocupadas_servicios.add(id(liq_elegida))
            else:
                facturas_sin_asignar.append(factura)
                if len(candidatos) > 1:
                    advertencias.append(
                        f"Factura {nro_fac} ({tipo}) coincide en monto con {len(candidatos)} liquidaciones "
                        "y no se pudo distinguir por período de venta"
                    )
                else:
                    advertencias.append(f"Factura {nro_fac} ({tipo}) no encontró liquidación")

        elif tipo == 'publicidad':
            mask_pub = df_fac['Cod'].str.replace(' ','').str.lower().str.contains('serviciosdepublicidadindexaccionrappi', na=False)
            suma_pub = abs(df_fac.loc[mask_pub, 'P.Total'].sum()) if mask_pub.any() else None

            candidatos = []
            for liq in liquidaciones:
                if id(liq) in ocupadas_publicidad:
                    continue
                df_liq   = liq['df']
                mask_ads = df_liq['Valores'].str.contains('SUM of Cuota de RappiAds', na=False)
                val_ads  = abs(df_liq.loc[mask_ads, 'Total'].values[0]) if mask_ads.any() else None

                if suma_pub is not None and val_ads is not None and abs(suma_pub - val_ads) <= TOLERANCIA:
                    candidatos.append(liq)

            liq_elegida = _elegir_liquidacion(factura, candidatos)
            if liq_elegida is not None:
                liq_elegida['facturas_publicidad'].append(factura)
                liq_elegida['nros_factura'].append(nro_fac)
                ocupadas_publicidad.add(id(liq_elegida))
            else:
                facturas_sin_asignar.append(factura)
                if len(candidatos) > 1:
                    advertencias.append(
                        f"Factura {nro_fac} ({tipo}) coincide en monto con {len(candidatos)} liquidaciones "
                        "y no se pudo distinguir por período de venta"
                    )
                else:
                    advertencias.append(f"Factura {nro_fac} ({tipo}) no encontró liquidación")

        else:
            facturas_sin_asignar.append(factura)
            advertencias.append(f"Factura {nro_fac} ({tipo}) no encontró liquidación")

    return liquidaciones, advertencias, facturas_sin_asignar


# ─────────────────────────────────────────────
# CRUCES INTERNOS
# ─────────────────────────────────────────────

def _cruce_publicidad(df_publicidad, df_liquidacion):
    TOLERANCIA = 1

    if df_publicidad.empty:
        return pd.DataFrame(), pd.DataFrame(), df_liquidacion.copy().reset_index(drop=True)

    disponibles_liq = list(df_liquidacion.index)
    idx_match_pub, idx_match_liq = [], []

    mask_pub = df_publicidad['Cod'].str.replace(' ','').str.lower().str.contains('serviciosdepublicidadindexaccionrappi', na=False)
    idx_pub  = df_publicidad[mask_pub].index.tolist()

    if idx_pub:
        suma_pub = df_publicidad.loc[idx_pub, 'P.Total'].sum()
        for j in disponibles_liq:
            if abs(abs(suma_pub) - abs(df_liquidacion.loc[j, 'Total'])) <= TOLERANCIA:
                idx_match_pub.extend(idx_pub)
                idx_match_liq.append(j)
                disponibles_liq.remove(j)
                break

    for i in df_publicidad[~mask_pub].index.tolist():
        val = abs(df_publicidad.loc[i, 'P.Total'])
        for j in disponibles_liq:
            if abs(val - abs(df_liquidacion.loc[j, 'Total'])) <= TOLERANCIA:
                idx_match_pub.append(i)
                idx_match_liq.append(j)
                disponibles_liq.remove(j)
                break

    match_liq = df_liquidacion.loc[idx_match_liq].reset_index(drop=True)
    falta_liq = df_liquidacion.drop(index=idx_match_liq).reset_index(drop=True)
    # Las filas de la factura conservan su índice: procesar_liquidaciones lo usa
    # para saber qué líneas de la factura no encontraron concepto en la liquidación.
    match_pub = df_publicidad.loc[idx_match_pub]
    return match_pub, match_liq, falta_liq


def _cruce_servicios(df_servicios, falta_pub):
    TOLERANCIA = 1

    if df_servicios.empty:
        return pd.DataFrame(), pd.DataFrame(), falta_pub.copy().reset_index(drop=True)

    disponibles_srv = list(df_servicios.index)
    disponibles_liq = list(falta_pub.index)
    idx_match_srv, idx_match_liq = [], []

    for i in list(disponibles_liq):
        val = abs(falta_pub.loc[i, 'Total'])
        for j in disponibles_srv:
            if abs(val - abs(df_servicios.loc[j, 'P.Total'])) <= TOLERANCIA:
                idx_match_liq.append(i)
                idx_match_srv.append(j)
                disponibles_liq.remove(i)
                disponibles_srv.remove(j)
                break

    # Pares base + "Descuento por inversión de Rappi DAR" que Rappi factura
    # como una única línea neta en el Detalle de Impuesto
    # (p.ej. IVA Uso y alquiler, o Percepción IIBB por provincia).
    PARES_DAR = [
        ('SUM of IVA Uso y alquiler de plataforma Rappi',
         'SUM of Descuento por inversión de Rappi a aplicar sobre el IVA Uso y alquiler de plataforma Rappi DAR'),
        ('SUM of Percepcion',
         'SUM of Descuento por inversión de Rappi a aplicar sobre la Percepción de BA DAR'),
        ('SUM of Percepcion Cordoba',
         'SUM of Descuento por inversión de Rappi a aplicar sobre la Percepción de Córdoba DAR'),
        ('SUM of Percepción Tucuman',
         'SUM of Descuento por inversión de Rappi a aplicar sobre la PERCEPCIÓN DE TUCUMAN DAR'),
        ('SUM of Percepción Corrientes',
         'SUM of Descuento por inversión de Rappi a aplicar sobre la PERCEPCIÓN DE CORRIENTES DAR'),
    ]

    for base_label, dsc_label in PARES_DAR:
        resto_liq = falta_pub.loc[disponibles_liq].copy()
        idx_par = resto_liq[resto_liq['Valores'].isin([base_label, dsc_label])].index.tolist()
        if not idx_par:
            continue

        suma_par = resto_liq.loc[idx_par, 'Total'].sum()
        for j in disponibles_srv:
            if abs(abs(suma_par) - abs(df_servicios.loc[j, 'P.Total'])) <= TOLERANCIA:
                idx_match_liq.extend(idx_par)
                idx_match_srv.append(j)
                disponibles_liq = [i for i in disponibles_liq if i not in idx_par]
                disponibles_srv.remove(j)
                break

    resto_liq  = falta_pub.loc[disponibles_liq].copy()
    grupos_sum = resto_liq.groupby('Grupo')['Total'].sum()
    idx_srv2, idx_grupos = [], []

    for grupo, suma in grupos_sum.items():
        for j in disponibles_srv:
            if abs(abs(suma) - abs(df_servicios.loc[j, 'P.Total'])) <= TOLERANCIA:
                idx_srv2.append(j)
                idx_grupos.append(grupo)
                disponibles_srv.remove(j)
                break

    idx_liq_grupo = resto_liq[resto_liq['Grupo'].isin(idx_grupos)].index.tolist()
    todos_liq     = idx_match_liq + idx_liq_grupo
    todos_srv     = idx_match_srv + idx_srv2

    match_liq = falta_pub.loc[todos_liq].reset_index(drop=True)
    falta_fac = falta_pub.drop(index=todos_liq).reset_index(drop=True)
    return df_servicios.loc[todos_srv], match_liq, falta_fac


# ─────────────────────────────────────────────
# PROCESAMIENTO POR LIQUIDACIÓN
# ─────────────────────────────────────────────

# Cruce por concepto de las líneas de factura que no encontraron su importe en
# la liquidación: (texto que identifica la línea, tipo de factura o None para
# ambos, conceptos de la liquidación que la componen). Si el concepto lleva su
# descuento DAR, se compara contra la suma de los dos. El primer concepto da
# nombre a la diferencia ("Diferencia <concepto>"). Los textos se comparan
# normalizados (sin tildes, espacios ni signos) y sirven para los dos formatos
# de factura. Caso conocido: en el formato nuevo Rappi factura la percepción de
# IVA RG 5319 sobre la venta más la tarifa transaccional, pero en la liquidación
# descuenta solo el 1% de la venta.
CRUCES_POR_CONCEPTO = [
    ('5319', None,
     ['Impuestos Percepción de IVA']),
    ('descuentoporinversion', None,
     ['Descuento por inversión de Rappi a aplicar sobre Uso y alquiler de plataforma Rappi DAR']),
    ('descuentosenventas', None,
     ['Descuento por inversión de Rappi a aplicar sobre Uso y alquiler de plataforma Rappi DAR']),
    ('comisiones', None,
     ['Uso y alquiler de plataforma Rappi']),
    ('bankfee', None,
     ['Tarifa transaccional']),
    ('publicidad', None,
     ['Cuota de RappiAds']),
    ('iibb', 'servicios',
     ['Percepcion', 'Descuento por inversión de Rappi a aplicar sobre la Percepción de BA DAR']),
    ('iibb', 'publicidad',
     ['Percepción Campañas']),
    ('iva', 'servicios',
     ['IVA Uso y alquiler de plataforma Rappi',
      'Descuento por inversión de Rappi a aplicar sobre el IVA Uso y alquiler de plataforma Rappi DAR']),
    ('iva', 'publicidad',
     ['IVA Rappi Ads', 'IVA Campañas']),
]
IMPUESTOS_POR_CONCEPTO = {'5319', 'iibb', 'iva'}


def _concepto_liq(valores):
    """'SUM of IVA Rappi Ads' -> 'ivarappiads': para comparar rótulos de la
    liquidación aunque cambien espacios, tildes o el prefijo 'SUM of'."""
    return _normalizar(re.sub(r'^\s*sum\s+of\s+', '', str(valores), flags=re.IGNORECASE))


def _rotulo_diferencia(concepto):
    concepto = re.sub(r'^Impuestos\s+', '', concepto)
    return f'SUM of Diferencia {concepto}'


def _regla_linea_factura(tipo, fila):
    """Regla de CRUCES_POR_CONCEPTO de una línea de factura, o None. Los
    impuestos se reconocen por la descripción y los ítems por el código."""
    es_impuesto = fila['Cod'] == 'Detalle de Impuesto'
    texto = _normalizar(fila['Descripción'] if es_impuesto else fila['Cod'])
    return next((r for r in CRUCES_POR_CONCEPTO
                 if r[0] in texto and r[1] in (None, tipo)
                 and (r[0] in IMPUESTOS_POR_CONCEPTO) == es_impuesto), None)


def diferencias_por_concepto(df_factura, tipo, conceptos):
    """Explica por concepto la diferencia entre una factura y los conceptos de
    la liquidación que cubre (conceptos = [(concepto, monto)] con el signo del
    cuadro de conceptos: gasto en positivo). Devuelve [(rótulo, facturado −
    liquidado)] con un renglón por concepto ('Diferencia IVA Uso y alquiler de
    plataforma Rappi', 'Diferencia Percepción de IVA'…): las líneas de la
    factura que van contra los mismos conceptos se suman. Un concepto de la
    liquidación que la factura no trae da su importe en negativo; una línea de
    la factura sin concepto en la liquidación, la línea entera. Lo que no
    explica (p.ej. sin detalle de la factura) lo resuelve quien llama."""
    grupos = {}   # clave -> [rótulo, facturado, liquidado]
    if df_factura is not None and len(df_factura):
        for _, fila in df_factura.iterrows():
            importe = fila.get('P.Total')
            if pd.isna(importe):
                continue
            regla = _regla_linea_factura(tipo, fila)
            if regla:
                clave = tuple(_normalizar(c) for c in regla[2])
                rotulo = _rotulo_diferencia(regla[2][0])
            else:
                texto = fila['Descripción'] if fila['Cod'] == 'Detalle de Impuesto' else fila['Cod']
                clave = ('#linea', _normalizar(texto))
                rotulo = _rotulo_diferencia(str(texto).strip())
            grupos.setdefault(clave, [rotulo, 0.0, 0.0])[1] += float(importe)
    for concepto, monto in conceptos:
        n = _normalizar(concepto)
        clave = next((k for k in grupos if k[0] != '#linea' and n in k), None)
        if clave is None:
            regla = next((r for r in CRUCES_POR_CONCEPTO if r[1] in (None, tipo)
                          and n in [_normalizar(c) for c in r[2]]), None)
            clave = tuple(_normalizar(c) for c in regla[2]) if regla else (n,)
            grupos.setdefault(clave, [_rotulo_diferencia(regla[2][0] if regla else concepto), 0.0, 0.0])
        grupos[clave][2] += float(monto)
    salida = []
    for rotulo, facturado, liquidado in grupos.values():
        dif = round(facturado - liquidado, 2)
        if abs(dif) >= 0.01:
            salida.append((re.sub(r'^SUM of ', '', rotulo), dif))
    return salida


def _cruce_lineas_sin_match(lineas, falta_liq):
    """Cruza por concepto las líneas de factura (nro_factura, tipo, fila) que no
    encontraron su importe en la liquidación: cada una se empareja con su
    concepto (el de importe más parecido si hay varios) y lo que no coincide
    queda como falta 'Diferencia <concepto>'. Si la liquidación no trae el
    concepto, la diferencia es la línea entera. Los importes de falta van con el
    signo de la liquidación, así el cuadro de conceptos sigue cerrando."""
    falta_liq = falta_liq.copy()
    conceptos = falta_liq['Valores'].map(_concepto_liq)
    match_rows, falta_rows = [], []

    regla_de = _regla_linea_factura

    def unidades(regla):
        """Filas de la liquidación contra las que se compara la línea: de a una si
        el concepto es simple, o todas juntas si va con su descuento DAR."""
        claves = [_normalizar(c) for c in regla[2]]
        filas = [j for j in falta_liq.index if conceptos[j] in claves]
        if len(claves) == 1:
            return [(j,) for j in filas]
        return [tuple(filas)] if filas else []

    reglas = [regla_de(tipo, fila) for _, tipo, fila in lineas]

    # Todas las parejas posibles línea-concepto, de la más parecida en importe a
    # la menos: así una línea chica de otra factura no se queda con el concepto
    # que corresponde a la línea de importe parecido.
    parejas = sorted(
        (abs(abs(falta_liq.loc[list(u), 'Total'].sum()) - abs(fila['P.Total'])), i, u)
        for i, (_, _, fila) in enumerate(lineas) if reglas[i]
        for u in unidades(reglas[i])
    )
    emparejadas, usadas = {}, set()
    for _, i, u in parejas:
        if i not in emparejadas and not usadas.intersection(u):
            emparejadas[i] = u
            usadas.update(u)

    for i, (nro_factura, _, fila) in enumerate(lineas):
        regla   = reglas[i]
        importe = fila['P.Total']
        if regla:
            rotulo = _rotulo_diferencia(regla[2][0])
        else:
            rotulo = _rotulo_diferencia(fila['Descripción'] if fila['Cod'] == 'Detalle de Impuesto' else fila['Cod'])

        if i in emparejadas:
            filas_liq = falta_liq.loc[list(emparejadas[i])]
            match_rows += [{**f.to_dict(), 'nro_factura': nro_factura} for _, f in filas_liq.iterrows()]
            grupo = filas_liq['Grupo'].iloc[0]
            # La liquidación descuenta el concepto con el signo contrario al de la
            # factura: la suma es lo facturado de más (o de menos).
            diferencia = round(filas_liq['Total'].sum() + importe, 2)
        else:
            grupo = 'Impuestos' if fila['Cod'] == 'Detalle de Impuesto' else None
            diferencia = round(importe, 2)

        if abs(diferencia) >= 0.01:
            falta_rows.append({'Grupo': grupo, 'Valores': rotulo,
                               'Total': diferencia, 'nro_factura': nro_factura})

    falta_liq = falta_liq.drop(index=list(usadas))

    match_liq = pd.DataFrame(match_rows)
    if falta_rows:
        falta_liq = pd.concat([falta_liq, pd.DataFrame(falta_rows)], ignore_index=True)
    return match_liq, falta_liq.reset_index(drop=True)


def procesar_liquidaciones(liquidaciones):
    COLUMNAS_FAC = ['Cod', 'Cant', 'Descripción', 'Imp', 'P.Unit', 'P.Total']
    resumen_rows = []

    for liq in liquidaciones:
        df_liq       = liq['df'].copy()
        facturas_pub = liq['facturas_publicidad']
        facturas_srv = liq['facturas_servicios']
        all_match_liq = []
        falta_actual  = df_liq.copy()

        # Líneas de factura que no encontraron su importe en la liquidación
        lineas_sin_match = []

        if not facturas_pub:
            _, _, falta_actual = _cruce_publicidad(pd.DataFrame(columns=COLUMNAS_FAC), falta_actual)
        else:
            for factura in facturas_pub:
                df_pub = factura['df'].copy().reset_index(drop=True)
                match_fac, match_liq, falta_actual = _cruce_publicidad(df_pub, falta_actual)
                lineas_sin_match += [(factura['nro_factura'], factura['tipo'], fila) for _, fila in df_pub.drop(index=match_fac.index).iterrows()]
                if not match_liq.empty:
                    match_liq = match_liq.copy()
                    match_liq['nro_factura'] = factura['nro_factura']
                    all_match_liq.append(match_liq)

        if not facturas_srv:
            _, _, falta_actual = _cruce_servicios(pd.DataFrame(columns=COLUMNAS_FAC), falta_actual)
        else:
            for factura in facturas_srv:
                df_srv = factura['df'].copy().reset_index(drop=True)
                match_fac, match_liq, falta_actual = _cruce_servicios(df_srv, falta_actual)
                lineas_sin_match += [(factura['nro_factura'], factura['tipo'], fila) for _, fila in df_srv.drop(index=match_fac.index).iterrows()]
                if not match_liq.empty:
                    match_liq = match_liq.copy()
                    match_liq['nro_factura'] = factura['nro_factura']
                    all_match_liq.append(match_liq)

        if lineas_sin_match:
            match_liq, falta_actual = _cruce_lineas_sin_match(lineas_sin_match, falta_actual)
            if not match_liq.empty:
                all_match_liq.append(match_liq)

        liq['match_liquidacion'] = (
            pd.concat(all_match_liq, ignore_index=True)
            if all_match_liq
            else pd.DataFrame(columns=list(df_liq.columns) + ['nro_factura'])
        )
        liq['falta_factura'] = falta_actual.copy().reset_index(drop=True)

        # Se invierte el signo de 'Total': la liquidación lo expresa desde la
        # perspectiva de Rappi, acá lo pasamos a la perspectiva de la empresa.
        if not liq['match_liquidacion'].empty:
            liq['match_liquidacion']['Total'] = -liq['match_liquidacion']['Total']
        if not liq['falta_factura'].empty:
            liq['falta_factura']['Total'] = -liq['falta_factura']['Total']

        for factura in facturas_pub + facturas_srv:
            fin_periodo   = factura.get('fin_periodo')
            fecha_factura = factura.get('fecha_factura')
            resumen_rows.append({
                'nro_factura':    factura['nro_factura'],
                'id_pago':        liq['id_pago'],
                'inicio_periodo': factura.get('inicio_periodo'),
                'fin_periodo':    datetime.strptime(fin_periodo, '%Y-%m-%d').date() if fin_periodo else None,
                'fecha_factura':  datetime.strptime(fecha_factura, '%d/%m/%Y').date() if fecha_factura else None,
                'total_factura':  factura.get('total_factura'),
            })

    df_resumen = (
        pd.DataFrame(resumen_rows)
        if resumen_rows
        else pd.DataFrame(columns=['nro_factura', 'id_pago', 'inicio_periodo', 'fin_periodo', 'fecha_factura', 'total_factura'])
    )
    return liquidaciones, df_resumen


# ─────────────────────────────────────────────
# CUADRO DE CONCEPTOS (una hoja, agrupada por liquidación)
# ─────────────────────────────────────────────

def _formatear_fecha_liq(valor):
    if not valor:
        return ''
    fecha = _parsear_fecha(valor)
    return fecha.strftime('%d/%m/%Y') if fecha else str(valor)


def _formatear_nro_factura(nro):
    """Devuelve el número de factura como nnnn-nnnnnnnn (punto de venta y
    comprobante). Si el identificador no es numérico (p.ej. el que sale del
    nombre del archivo en cuentas al día) se deja tal cual."""
    if nro is None:
        return ''
    texto = str(nro).strip()

    m = re.fullmatch(r'(\d{1,4})\s*-\s*(\d{1,8})', texto)
    if m:
        return f'{m.group(1).zfill(4)}-{m.group(2).zfill(8)}'

    solo_digitos = re.sub(r'[\s.]', '', texto)
    if solo_digitos.isdigit() and len(solo_digitos) <= 12:
        pto_vta     = solo_digitos[:-8] if len(solo_digitos) > 8 else ''
        comprobante = solo_digitos[-8:]
        return f'{pto_vta.zfill(4)}-{comprobante.zfill(8)}'

    return texto


def _texto_factura_no_asignada(factura):
    """'A-0002-02046013 Periodo 01-10-2026 al 04-10-2026' si la factura trae
    período; si no, el número solo. La conciliación usa el período para
    reconocer las facturas atrasadas (de liquidaciones de meses anteriores) y
    las de períodos posteriores al mes que se cierra."""
    nro = _formatear_nro_factura(factura['nro_factura'])
    ini = _parsear_fecha(factura.get('inicio_periodo'))
    fin = _parsear_fecha(factura.get('fin_periodo'))
    if not (ini and fin):
        return nro
    return f"{nro} Periodo {ini.strftime('%d-%m-%Y')} al {fin.strftime('%d-%m-%Y')}"


def construir_cuadro_conceptos(liquidaciones, facturas_sin_asignar=None):
    filas = []
    for liq in liquidaciones:
        inicio = _formatear_fecha_liq(liq.get('inicio_periodo_liq'))
        fin    = _formatear_fecha_liq(liq.get('fin_periodo_liq'))
        filas.append((liq.get('reporte'), None))
        filas.append((f'Liquidacion {inicio} a {fin}', None))

        fecha_pago = _formatear_fecha_liq(liq.get('fecha_pago'))
        if fecha_pago:
            filas.append((f'Fecha de Pago {fecha_pago}', None))

        filas.append(('Valor total a transferir', liq.get('valor_total_transferir')))

        for _, row in liq['falta_factura'].iterrows():
            concepto = re.sub(r'^SUM of ', '', str(row['Valores']), flags=re.IGNORECASE)
            filas.append((concepto, row['Total']))

        for factura in liq['facturas_publicidad'] + liq['facturas_servicios']:
            filas.append((_formatear_nro_factura(factura['nro_factura']), factura.get('total_factura')))

        filas.append(None)
        filas.append(None)

    while filas and filas[-1] is None:
        filas.pop()

    # Facturas que no matchearon con ninguna liquidación: van al final, después
    # de dos filas en blanco, bajo el título "Facturas no asignadas".
    if facturas_sin_asignar:
        filas.append(None)
        filas.append(None)
        filas.append(('Facturas no asignadas', None))
        for factura in facturas_sin_asignar:
            filas.append((_texto_factura_no_asignada(factura), factura.get('total_factura')))

    return filas


# ─────────────────────────────────────────────
# FUNCIÓN PRINCIPAL → devuelve ZIP en memoria
# ─────────────────────────────────────────────

def cuadro_conceptos_a_df(cuadro_filas):
    """Las filas del cuadro de conceptos como DataFrame ('Concepto' / 'Monto'),
    con el mismo orden e índice que tienen en el Excel, para poder trabajarlas
    en memoria (la conciliación parte de acá)."""
    registros = [
        {'Concepto': fila[0], 'Monto': fila[1]} if fila is not None
        else {'Concepto': None, 'Monto': None}
        for fila in cuadro_filas
    ]
    return pd.DataFrame(registros, columns=['Concepto', 'Monto'])


def procesar_rappi(archivos_liq, archivos_pdf, cuit_sociedad=None):
    """Corre el cruce de facturas contra liquidaciones y devuelve todas las
    piezas resultantes, sin escribir nada. `correr_rappi` arma el zip con esto,
    y la conciliación lo reusa para seguir trabajando sobre el cuadro.
    Con cuit_sociedad, los comprobantes emitidos a otro CUIT se descartan.
    Las notas de crédito no se asignan a liquidaciones: van aparte en
    'notas_credito' para que la conciliación las trate."""
    liquidaciones = importar_liquidaciones(archivos_liq)
    liquidaciones = depurar_liquidaciones(liquidaciones)

    df_resumen_extracto = construir_resumen_extracto(liquidaciones)

    facturas = importar_facturas(archivos_pdf)
    facturas = depurar_facturas(facturas)

    advertencias_previas = []
    otra_sociedad = []
    if cuit_sociedad:
        otra_sociedad = [f for f in facturas
                         if f.get('cuit_cliente') and f['cuit_cliente'] != str(cuit_sociedad)]
        for f in otra_sociedad:
            advertencias_previas.append(
                f"{f['nro_factura']} está emitida a otro CUIT ({f['cuit_cliente']}): no es de esta "
                "sociedad y no se usa.")
        facturas = [f for f in facturas if f not in otra_sociedad]

    notas_credito = [f for f in facturas if f.get('comprobante') == 'NC']
    facturas = [f for f in facturas if f.get('comprobante') != 'NC']
    for nc in notas_credito:
        anula = f" (anula {nc['factura_anulada']})" if nc.get('factura_anulada') else ""
        advertencias_previas.append(
            f"{nc['nro_factura']} es una nota de crédito{anula}: no se asigna a liquidaciones.")

    liquidaciones, advertencias, facturas_sin_asignar = asignar_facturas(facturas, liquidaciones)
    advertencias = advertencias_previas + advertencias
    liquidaciones, df_resumen = procesar_liquidaciones(liquidaciones)

    cuadro_filas = construir_cuadro_conceptos(liquidaciones, facturas_sin_asignar)

    return {
        'liquidaciones':         liquidaciones,
        'facturas':              facturas,
        'notas_credito':         notas_credito,
        'facturas_otra_sociedad': otra_sociedad,
        'facturas_sin_asignar':  facturas_sin_asignar,
        'advertencias':          advertencias,
        'df_resumen':            df_resumen,
        'df_resumen_extracto':   df_resumen_extracto,
        'cuadro_filas':          cuadro_filas,
    }


def escribir_salidas_rappi(zf, piezas):
    """Escribe en el zip los libros del cruce: una liquidación por archivo, el
    resumen de asignaciones, el cuadro de conceptos y el resumen de extracto."""
    liquidaciones       = piezas['liquidaciones']
    df_resumen          = piezas['df_resumen']
    df_resumen_extracto = piezas['df_resumen_extracto']

    for liq in liquidaciones:
        buf = io.BytesIO()
        with pd.ExcelWriter(buf, engine='openpyxl') as writer:
            liq['match_liquidacion'].to_excel(writer, sheet_name='match_liquidacion', index=False)
            liq['falta_factura'].to_excel(writer, sheet_name='falta_factura', index=False)
        buf.seek(0)
        zf.writestr(f"liquidacion_{liq['id_pago']}.xlsx", buf.read())

    buf_res = io.BytesIO()
    with pd.ExcelWriter(buf_res, engine='openpyxl') as writer:
        df_resumen.to_excel(writer, index=False, sheet_name='Sheet1')
        ws = writer.sheets['Sheet1']
        formatos_col = {
            'fin_periodo':   'DD/MM/YYYY',
            'fecha_factura': 'DD/MM/YYYY',
            'total_factura': '$ #,##0.00',
        }
        for col_name, formato in formatos_col.items():
            if col_name in df_resumen.columns:
                col_letter = get_column_letter(df_resumen.columns.get_loc(col_name) + 1)
                for cell in ws[col_letter][1:]:
                    cell.number_format = formato
    buf_res.seek(0)
    zf.writestr('resumen_asignaciones.xlsx', buf_res.read())

    wb_cuadro = openpyxl.Workbook()
    ws_cuadro = wb_cuadro.active
    ws_cuadro.title = 'cuadro_conceptos'
    ws_cuadro.append(['Concepto', 'Monto'])
    for fila in piezas['cuadro_filas']:
        ws_cuadro.append(list(fila) if fila is not None else [])
    for row in ws_cuadro.iter_rows(min_row=2, min_col=2, max_col=2):
        for cell in row:
            if isinstance(cell.value, (int, float)):
                cell.number_format = '$ #,##0.00'
    buf_cuadro = io.BytesIO()
    wb_cuadro.save(buf_cuadro)
    buf_cuadro.seek(0)
    zf.writestr('cuadro_conceptos.xlsx', buf_cuadro.read())

    buf_extracto = io.BytesIO()
    with pd.ExcelWriter(buf_extracto, engine='openpyxl') as writer:
        df_resumen_extracto.to_excel(writer, index=False, sheet_name='resumen_extracto')
        ws_extracto = writer.sheets['resumen_extracto']
        for col_name in ['Venta Bruta', 'Descuento de Producto', 'Venta Neta']:
            col_letter = get_column_letter(df_resumen_extracto.columns.get_loc(col_name) + 1)
            for cell in ws_extracto[col_letter][1:]:
                cell.number_format = '$ #,##0.00'
    buf_extracto.seek(0)
    zf.writestr('resumen_extracto.xlsx', buf_extracto.read())


def construir_stats_rappi(piezas):
    liquidaciones = piezas['liquidaciones']
    return {
        'n_liquidaciones': len(liquidaciones),
        'n_facturas':      len(piezas['facturas']),
        'advertencias':    piezas['advertencias'],
        'detalle': [
            {
                'id_pago':  liq['id_pago'],
                'match':    len(liq['match_liquidacion']),
                'falta':    len(liq['falta_factura']),
                'facturas': liq['nros_factura'],
            }
            for liq in liquidaciones
        ]
    }


def correr_rappi(archivos_liq, archivos_pdf):
    piezas = procesar_rappi(archivos_liq, archivos_pdf)

    zip_buf = io.BytesIO()
    with zipfile.ZipFile(zip_buf, 'w', zipfile.ZIP_DEFLATED) as zf:
        escribir_salidas_rappi(zf, piezas)
    zip_buf.seek(0)

    return zip_buf, construir_stats_rappi(piezas)


def correr_rappi_resumen_facturas(archivos_pdf):
    """Modo simple: resume las facturas (mismo cálculo que en el cruce) sin
    necesitar liquidaciones ni cruzarlas contra nada."""
    facturas = importar_facturas(archivos_pdf)
    facturas = depurar_facturas(facturas)
    df_resumen_facturas = construir_resumen_facturas(facturas)

    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine='openpyxl') as writer:
        df_resumen_facturas.to_excel(writer, index=False, sheet_name='resumen_facturas')
        ws = writer.sheets['resumen_facturas']
        formatos_col = {
            'fin_periodo':   'DD/MM/YYYY',
            'fecha_factura': 'DD/MM/YYYY',
            'total_factura': '$ #,##0.00',
        }
        for col_name, formato in formatos_col.items():
            if col_name in df_resumen_facturas.columns:
                col_letter = get_column_letter(df_resumen_facturas.columns.get_loc(col_name) + 1)
                for cell in ws[col_letter][1:]:
                    cell.number_format = formato
    buf.seek(0)

    stats = {'n_facturas': len(facturas)}
    return buf, stats
