import pandas as pd
import streamlit as st
from estilos import aplicar_estilos, encabezado
from logica_reporting import SOCIEDADES, correr_reporting, fecha_desde_nombre, leer_ventas

aplicar_estilos()

encabezado(
    "Status de gastos",
    "Suma la nueva bajada al último status auditado y clasifica las altas.",
    "Reporting / Status de gastos",
)

st.markdown("<br>", unsafe_allow_html=True)

col1, col2 = st.columns([1, 1])
with col1:
    sociedad = st.selectbox("Sociedad", SOCIEDADES, key="rep_sociedad")
with col2:
    primera = st.checkbox(
        "Primera bajada del mes",
        key="rep_primera",
        help="El status que subas se usa solo como formato y como historial de imputaciones: "
             "el detalle arranca vacío y entran todos los renglones de la bajada.",
    )

st.markdown(
    f'<div class="upload-label">{"Status del mes anterior (formato)" if primera else "Último status auditado"}</div>',
    unsafe_allow_html=True,
)
archivo_base = st.file_uploader("status_base", type=["xlsx"], label_visibility="collapsed", key="rep_base")

st.markdown("<br>", unsafe_allow_html=True)
st.markdown('<div class="upload-label">Nueva bajada del sistema</div>', unsafe_allow_html=True)
archivo_bajada = st.file_uploader("bajada", type=["xlsx", "xls"], label_visibility="collapsed", key="rep_bajada")

fecha_sugerida = fecha_desde_nombre(archivo_bajada.name) if archivo_bajada else None
fecha_corte = st.date_input(
    "Fecha de corte (va en «Bajada de incorporación» y en los títulos)",
    value=fecha_sugerida, format="DD/MM/YYYY", key=f"rep_fecha_{fecha_sugerida}",
)

# Ventas: se leen del RESUMEN del status base y se pueden corregir acá.
ventas_cambiadas = {}
st.markdown("<br>", unsafe_allow_html=True)
st.markdown('<div class="upload-label">Ventas (opcional)</div>', unsafe_allow_html=True)
if not archivo_base:
    st.caption("Cuando cargues el status aparecen acá las ventas brutas de su RESUMEN, una por unidad, "
               "para actualizarlas. Se usan para el % de gasto sobre ventas.")
else:
    try:
        ventas, titulo_ventas = leer_ventas(archivo_base)
    except Exception as e:
        ventas, titulo_ventas = [], None
        st.error(f"No pude leer el status base: {e}")
    if not ventas:
        st.caption("Este status no tiene bloque de ventas en el RESUMEN (Ronda): no hay nada que cargar.")
    else:
        st.caption(f"Ventas brutas del RESUMEN, hoy {titulo_ventas or 'del corte anterior'}. "
                   "Cambiá solo las que tengas actualizadas; lo que no cambies queda como está. "
                   "En EASA se carga la venta «Neto»; D&D queda en blanco si no se informa.")
        editadas = st.data_editor(
            pd.DataFrame([{"Unidad": v["unidad"], "Venta bruta": v["valor"]} for v in ventas]),
            column_config={
                "Unidad": st.column_config.TextColumn(disabled=True),
                "Venta bruta": st.column_config.NumberColumn(format="%.2f"),
            },
            hide_index=True, use_container_width=True, key=f"rep_ventas_{archivo_base.file_id}",
        )
        for original, nuevo in zip(ventas, editadas["Venta bruta"].tolist()):
            if pd.isna(nuevo):
                nuevo = None
            if nuevo != original["valor"]:
                ventas_cambiadas[original["celda"]] = nuevo

st.markdown("<hr class='divider'>", unsafe_allow_html=True)

todo_ok = bool(archivo_base and archivo_bajada and fecha_corte)
if not archivo_base:
    st.info("Cargá el último status auditado de la sociedad." if not primera
            else "Cargá el status del mes anterior para tomar el formato.")
elif not archivo_bajada:
    st.info("Cargá la nueva bajada del sistema.")
elif not fecha_corte:
    st.info("Indicá la fecha de corte.")

if st.button("Actualizar status", disabled=not todo_ok, use_container_width=True, key="btn_reporting"):
    with st.spinner(f"Actualizando status de {sociedad}..."):
        try:
            buf, stats = correr_reporting(
                archivo_base=archivo_base,
                archivo_bajada=archivo_bajada,
                sociedad=sociedad,
                fecha_corte=fecha_corte,
                ventas=ventas_cambiadas or None,
                primera_del_mes=primera,
            )
            st.session_state["resultado_reporting"] = {"buf": buf, "stats": stats}
        except Exception as e:
            st.session_state.pop("resultado_reporting", None)
            st.error(f"Error al procesar: {e}")


def _ar(x):
    return f"{x:,.2f}".replace(",", "@").replace(".", ",").replace("@", ".")


if "resultado_reporting" in st.session_state:
    r = st.session_state["resultado_reporting"]
    s = r["stats"]

    st.markdown("<hr class='divider'>", unsafe_allow_html=True)
    for w in s["warnings"]:
        st.warning(w)

    def _clase(v, nivel="warn"):
        return nivel if v > 0 else ""

    st.markdown(f"""
    <div class="metric-row">
        <div class="metric-card">
            <div class="metric-value">{s['altas']}</div>
            <div class="metric-label">Renglones nuevos</div>
        </div>
        <div class="metric-card">
            <div class="metric-value">{s['clasificadas']}</div>
            <div class="metric-label">Altas clasificadas</div>
        </div>
        <div class="metric-card {_clase(s['pendientes'])}">
            <div class="metric-value">{s['pendientes']}</div>
            <div class="metric-label">Pendiente clasificación</div>
        </div>
        <div class="metric-card {_clase(s['pendientes_un'])}">
            <div class="metric-value">{s['pendientes_un']}</div>
            <div class="metric-label">Pendientes de UN</div>
        </div>
    </div>
    """, unsafe_allow_html=True)

    st.markdown(f"""
    <div class="metric-row">
        <div class="metric-card">
            <div class="metric-value">{s['vinculados']}</div>
            <div class="metric-label">Renglones existentes</div>
        </div>
        <div class="metric-card {_clase(s['modificados'])}">
            <div class="metric-value">{s['modificados']}</div>
            <div class="metric-label">Datos actualizados</div>
        </div>
        <div class="metric-card {_clase(s['ausentes'], 'error')}">
            <div class="metric-value">{s['ausentes']}</div>
            <div class="metric-label">Ausentes en la bajada</div>
        </div>
        <div class="metric-card {_clase(abs(s['diferencia']) > 0.01)}">
            <div class="metric-value">{_ar(s['diferencia'])[:-3]}</div>
            <div class="metric-label">Diferencia vs sistema</div>
        </div>
    </div>
    """, unsafe_allow_html=True)

    st.caption(f"Total status: $ {_ar(s['total_status'])} · Total bajada: $ {_ar(s['total_bajada'])} · "
               f"{s['tablas_dinamicas']} tablas dinámicas extendidas (se recalculan al abrir el Excel).")

    st.markdown("<br>", unsafe_allow_html=True)
    st.download_button(
        label=f"Descargar {s['nombre']}",
        icon=":material/download:",
        data=r["buf"],
        file_name=s["nombre"],
        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        use_container_width=True,
        on_click="ignore",
    )
