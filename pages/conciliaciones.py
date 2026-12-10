import streamlit as st
from estilos import aplicar_estilos, encabezado
from logica_galicia     import correr_conciliacion_galicia
from logica_galicia_completa import correr_conciliacion_galicia as correr_conciliacion_galicia_completa
from logica_hipotecario import correr_conciliacion_hipotecario
from logica_hipotecario_completa import correr_conciliacion_hipotecario as correr_conciliacion_hipotecario_completa
from logica_bbva_completa import correr_conciliacion_bbva
from logica_cupones     import correr_conciliacion_cupones_plantilla
from logica_fiser       import correr_conciliacion_fiser
from logica_mercadopago import correr_conciliacion_mercadopago

aplicar_estilos()

encabezado(
    "Conciliaciones bancarias",
    "Mayor contra extracto bancario y medios de pago.",
    "Conciliaciones / Bancos",
)

tab_galicia, tab_hipotecario, tab_bbva, tab_cupones, tab_fiser, tab_mp = st.tabs(
    ["Banco Galicia", "Banco Hipotecario", "Banco BBVA", "Cupones", "Fiser", "Mercado Pago"]
)


# ═══════════════════════════════════════════════
# TAB GALICIA
# ═══════════════════════════════════════════════
with tab_galicia:
    st.markdown("<br>", unsafe_allow_html=True)
    modo_galicia = st.radio(
        "Tipo de conciliación",
        ["Cruce", "Conciliación Completa"],
        horizontal=True,
        key="galicia_modo",
    )

    st.markdown("<br>", unsafe_allow_html=True)

    # ─────────────────────────────────────────
    # MODO CONCILIACIÓN COMPLETA (en prueba: logica_galicia_completa.py)
    # ─────────────────────────────────────────
    if modo_galicia == "Conciliación Completa":
        col1, col2 = st.columns(2)
        with col1:
            st.markdown('<div class="upload-label">Mayor</div>', unsafe_allow_html=True)
            archivo_mayor_gc = st.file_uploader("mayor_gc", type=["xlsx","xls"],
                                                 label_visibility="collapsed", key="mayor_gc")
        with col2:
            st.markdown('<div class="upload-label">Extracto Galicia</div>', unsafe_allow_html=True)
            archivo_extracto_gc = st.file_uploader("extracto_gc", type=["xlsx","xls"],
                                                    label_visibility="collapsed", key="extracto_gc")

        st.caption("Conviene exportar el Mayor desde el mes anterior (o desde enero) "
                   "para detectar asientos cargados con fecha ya conciliada.")

        col3, col4 = st.columns(2)
        with col3:
            st.markdown('<div class="upload-label optional">Conciliación anterior</div>', unsafe_allow_html=True)
            archivo_cc_ant_gc = st.file_uploader("cc_ant_gc", type=["xlsx"],
                                                  label_visibility="collapsed", key="cc_ant_gc")
        with col4:
            st.markdown('<div class="upload-label optional">Analista</div>', unsafe_allow_html=True)
            analista_gc = st.text_input("analista_gc", label_visibility="collapsed", key="analista_gc")

        st.markdown("<hr class='divider'>", unsafe_allow_html=True)
        st.markdown('<div class="toggle-box">', unsafe_allow_html=True)
        con_masivos_gc = st.toggle("Incluir Pagos Masivos", value=False, key="toggle_masivos_gc")
        st.markdown('</div>', unsafe_allow_html=True)

        archivo_prov_gc = None
        if con_masivos_gc:
            st.markdown('<div class="upload-label optional">Proveedores Días Masivos</div>', unsafe_allow_html=True)
            archivo_prov_gc = st.file_uploader("prov_gc", type=["xlsx","xls"],
                                                label_visibility="collapsed", key="prov_gc")

        st.markdown("<hr class='divider'>", unsafe_allow_html=True)

        base_ok_gc    = all([archivo_mayor_gc, archivo_extracto_gc])
        masivos_ok_gc = (not con_masivos_gc) or bool(archivo_prov_gc)
        todo_ok_gc    = base_ok_gc and masivos_ok_gc

        if not base_ok_gc:
            st.info("Cargá el Mayor y el Extracto para habilitar la conciliación.")
        elif not masivos_ok_gc:
            st.info("Cargá el archivo de Proveedores Días Masivos para continuar.")
        elif archivo_cc_ant_gc is None:
            st.info("Sin conciliación anterior no se controlan pendientes ni asientos retroactivos.")

        boton_gc = st.button("Conciliar Galicia (completa)", disabled=not todo_ok_gc,
                             use_container_width=True, key="btn_galicia_completa")

        if boton_gc and todo_ok_gc:
            with st.spinner("Procesando conciliación completa Galicia..."):
                try:
                    buf_gc, stats_gc = correr_conciliacion_galicia_completa(
                        archivo_mayor=archivo_mayor_gc,
                        archivo_extracto=archivo_extracto_gc,
                        archivo_proveedores=archivo_prov_gc,
                        archivo_conciliacion_anterior=archivo_cc_ant_gc,
                        analista=analista_gc or "",
                    )
                    st.session_state["resultado_galicia_completa"] = {"buf": buf_gc, "stats": stats_gc}
                except Exception as e:
                    st.error(f"Error al procesar la conciliación completa: {e}")

        if "resultado_galicia_completa" in st.session_state:
            r = st.session_state["resultado_galicia_completa"]
            s = r["stats"]

            def _fmt(v):
                if v is None:
                    return "-"
                return f"{v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")

            st.markdown("<hr class='divider'>", unsafe_allow_html=True)
            if s.get("modo"):
                st.info(f"Modo respecto de la conciliación anterior: {s['modo']}")

            dif = s.get("diferencia") or 0
            clase_dif = "error" if abs(dif) >= 1 else "metric-card"

            st.markdown(f"""
            <div class="metric-row">
                <div class="metric-card">
                    <div class="metric-value">{_fmt(s.get('saldo_mayor_final'))}</div>
                    <div class="metric-label">Saldo contable</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value">{_fmt(s.get('saldo_ext_final'))}</div>
                    <div class="metric-label">Saldo extracto</div>
                </div>
                <div class="metric-card {clase_dif}">
                    <div class="metric-value">{_fmt(s.get('diferencia'))}</div>
                    <div class="metric-label">Diferencia</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value">{s.get('lineas_cc', 0)}</div>
                    <div class="metric-label">Líneas CC</div>
                </div>
            </div>
            """, unsafe_allow_html=True)

            with st.expander("Detalle de la diferencia y pendientes anteriores"):
                st.markdown(
                    f"- Diferencia heredada de la CC anterior: **{_fmt(s.get('dif_heredada'))}**\n"
                    f"- Centavos del cruce: **{_fmt(s.get('dif_cruce'))}**\n"
                    f"- Centavos de apareos: **{_fmt(s.get('dif_redondeo_apareo'))}**\n"
                    f"- Retroactivos identificados: **{_fmt(s.get('retro_identificado'))}**\n"
                    f"- Retroactivos sin identificar: **{_fmt(s.get('retro_no_identificado'))}**\n"
                    f"- Pendientes anteriores registrados: **{s.get('pendientes_anteriores_registrados', 0)}**\n"
                    f"- Pendientes anteriores vigentes: **{s.get('pendientes_anteriores_vigentes', 0)}**"
                )

            st.markdown("<br>", unsafe_allow_html=True)
            st.download_button(
                label="Descargar conciliación completa Galicia",
                icon=":material/download:",
                data=r["buf"],
                file_name="conciliacion_completa_galicia.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
                key="dl_galicia_completa",
            )

            # Libro aparte: pendientes del banco repartidos por persona
            if s.get("pendientes_xlsx"):
                st.download_button(
                    label="Descargar pendientes por persona",
                    icon=":material/download:",
                    data=s["pendientes_xlsx"],
                    file_name="pendientes_galicia.xlsx",
                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    use_container_width=True,
                    key="dl_galicia_pendientes",
                )

    # ─────────────────────────────────────────
    # MODO CRUCE (lógica original, sin cambios)
    # ─────────────────────────────────────────
    else:

        col1, col2 = st.columns(2)
        with col1:
            st.markdown('<div class="upload-label">Mayor</div>', unsafe_allow_html=True)
            archivo_mayor_g = st.file_uploader("mayor_g", type=["xlsx","xls"],
                                                label_visibility="collapsed", key="mayor_g")
        with col2:
            st.markdown('<div class="upload-label">Extracto Galicia</div>', unsafe_allow_html=True)
            archivo_extracto_g = st.file_uploader("extracto_g", type=["xlsx","xls"],
                                                   label_visibility="collapsed", key="extracto_g")

        # Toggle pagos masivos
        st.markdown("<hr class='divider'>", unsafe_allow_html=True)
        st.markdown('<div class="toggle-box">', unsafe_allow_html=True)
        con_masivos = st.toggle("Incluir Pagos Masivos", value=False, key="toggle_masivos")
        st.markdown('</div>', unsafe_allow_html=True)

        archivo_prov_g = None
        if con_masivos:
            st.markdown('<div class="upload-label optional">Proveedores Días Masivos</div>', unsafe_allow_html=True)
            archivo_prov_g = st.file_uploader("prov_g", type=["xlsx","xls"],
                                               label_visibility="collapsed", key="prov_g")

        st.markdown("<hr class='divider'>", unsafe_allow_html=True)

        # Validación: mayor + extracto siempre requeridos; proveedores solo si toggle activo
        base_ok    = all([archivo_mayor_g, archivo_extracto_g])
        masivos_ok = (not con_masivos) or (con_masivos and archivo_prov_g)
        todo_ok_g  = base_ok and masivos_ok

        if not base_ok:
            st.info("Cargá el Mayor y el Extracto para habilitar la conciliación.")
        elif con_masivos and not archivo_prov_g:
            st.info("Cargá el archivo de Proveedores Días Masivos para continuar.")

        boton_g = st.button("Conciliar Galicia", disabled=not todo_ok_g,
                             use_container_width=True, key="btn_galicia")

        if boton_g and todo_ok_g:
            with st.spinner("Procesando Galicia..."):
                try:
                    buf_g, stats_g = correr_conciliacion_galicia(
                        archivo_mayor=archivo_mayor_g,
                        archivo_extracto=archivo_extracto_g,
                        archivo_proveedores=archivo_prov_g,  # None si no hay masivos
                    )
                    st.session_state["resultado_galicia"] = {"buf": buf_g, "stats": stats_g}
                except Exception as e:
                    st.error(f"Error al procesar Galicia: {e}")

        if "resultado_galicia" in st.session_state:
            r = st.session_state["resultado_galicia"]
            s = r["stats"]

            st.markdown("<hr class='divider'>", unsafe_allow_html=True)

            if s.get("con_masivos"):
                st.success("Conciliación con Pagos Masivos incluidos")
            else:
                st.info("ℹ️ Conciliación sin Pagos Masivos")

            clase_fm = "error" if s["falta_mayor"]    > 0 else "metric-card"
            clase_fe = "error" if s["falta_extracto"] > 0 else "metric-card"

            st.markdown(f"""
            <div class="metric-row">
                <div class="metric-card">
                    <div class="metric-value">{s['match_exacto']}</div>
                    <div class="metric-label">Match exacto</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value">{s['match_tolerancia']}</div>
                    <div class="metric-label">Match tolerancia</div>
                </div>
                <div class="metric-card {clase_fm}">
                    <div class="metric-value">{s['falta_mayor']}</div>
                    <div class="metric-label">Faltante mayor</div>
                </div>
                <div class="metric-card {clase_fe}">
                    <div class="metric-value">{s['falta_extracto']}</div>
                    <div class="metric-label">Faltante extracto</div>
                </div>
            </div>
            """, unsafe_allow_html=True)

            st.markdown("<br>", unsafe_allow_html=True)
            st.download_button(
                label="Descargar reporte Galicia",
                icon=":material/download:",
                data=r["buf"],
                file_name="conciliacion_galicia.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
            )


# ═══════════════════════════════════════════════
# TAB HIPOTECARIO
# ═══════════════════════════════════════════════
with tab_hipotecario:
    st.markdown("<br>", unsafe_allow_html=True)
    modo_hipotecario = st.radio(
        "Tipo de conciliación",
        ["Cruce", "Conciliación Completa"],
        horizontal=True,
        key="hipotecario_modo",
    )

    st.markdown("<br>", unsafe_allow_html=True)

    # ─────────────────────────────────────────
    # MODO CONCILIACIÓN COMPLETA (en prueba: logica_hipotecario_completa.py)
    # ─────────────────────────────────────────
    if modo_hipotecario == "Conciliación Completa":
        col1, col2 = st.columns(2)
        with col1:
            st.markdown('<div class="upload-label">Mayor</div>', unsafe_allow_html=True)
            archivo_mayor_hc = st.file_uploader("mayor_hc", type=["xlsx","xls"],
                                                 label_visibility="collapsed", key="mayor_hc")
        with col2:
            st.markdown('<div class="upload-label">Extracto Hipotecario</div>', unsafe_allow_html=True)
            archivo_extracto_hc = st.file_uploader("extracto_hc", type=["xlsx","xls"],
                                                    label_visibility="collapsed", key="extracto_hc")

        st.caption("Conviene exportar el Mayor desde el mes anterior (o desde enero) "
                   "para detectar asientos cargados con fecha ya conciliada.")

        col3, col4 = st.columns(2)
        with col3:
            st.markdown('<div class="upload-label optional">Conciliación anterior</div>', unsafe_allow_html=True)
            archivo_cc_ant_hc = st.file_uploader("cc_ant_hc", type=["xlsx"],
                                                  label_visibility="collapsed", key="cc_ant_hc")
        with col4:
            st.markdown('<div class="upload-label optional">Analista</div>', unsafe_allow_html=True)
            analista_hc = st.text_input("analista_hc", label_visibility="collapsed", key="analista_hc")

        st.markdown("<hr class='divider'>", unsafe_allow_html=True)

        todo_ok_hc = all([archivo_mayor_hc, archivo_extracto_hc])

        if not todo_ok_hc:
            st.info("Cargá el Mayor y el Extracto para habilitar la conciliación.")
        elif archivo_cc_ant_hc is None:
            st.info("Sin conciliación anterior no se controlan pendientes ni asientos retroactivos.")

        boton_hc = st.button("Conciliar Hipotecario (completa)", disabled=not todo_ok_hc,
                             use_container_width=True, key="btn_hipotecario_completa")

        if boton_hc and todo_ok_hc:
            with st.spinner("Procesando conciliación completa Hipotecario..."):
                try:
                    buf_hc, stats_hc = correr_conciliacion_hipotecario_completa(
                        archivo_mayor=archivo_mayor_hc,
                        archivo_extracto=archivo_extracto_hc,
                        archivo_conciliacion_anterior=archivo_cc_ant_hc,
                        analista=analista_hc or "",
                    )
                    st.session_state["resultado_hipotecario_completa"] = {"buf": buf_hc, "stats": stats_hc}
                except Exception as e:
                    st.error(f"Error al procesar la conciliación completa: {e}")

        if "resultado_hipotecario_completa" in st.session_state:
            r = st.session_state["resultado_hipotecario_completa"]
            s = r["stats"]

            def _fmt(v):
                if v is None:
                    return "-"
                return f"{v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")

            st.markdown("<hr class='divider'>", unsafe_allow_html=True)
            if s.get("modo"):
                st.info(f"Modo respecto de la conciliación anterior: {s['modo']}")
            for clave in ("aviso_cuenta", "aviso_mayor", "aviso_posterior"):
                if s.get(clave):
                    st.warning(s[clave])

            dif = s.get("diferencia") or 0
            clase_dif = "error" if abs(dif) >= 1 else "metric-card"

            st.markdown(f"""
            <div class="metric-row">
                <div class="metric-card">
                    <div class="metric-value">{_fmt(s.get('saldo_mayor_final'))}</div>
                    <div class="metric-label">Saldo contable</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value">{_fmt(s.get('saldo_ext_final'))}</div>
                    <div class="metric-label">Saldo extracto</div>
                </div>
                <div class="metric-card {clase_dif}">
                    <div class="metric-value">{_fmt(s.get('diferencia'))}</div>
                    <div class="metric-label">Diferencia</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value">{s.get('lineas_cc', 0)}</div>
                    <div class="metric-label">Líneas CC</div>
                </div>
            </div>
            """, unsafe_allow_html=True)

            with st.expander("Detalle de la diferencia y pendientes anteriores"):
                st.markdown(
                    f"- Diferencia heredada de la CC anterior: **{_fmt(s.get('dif_heredada'))}**\n"
                    f"- Centavos del cruce: **{_fmt(s.get('dif_cruce'))}**\n"
                    f"- Centavos de apareos: **{_fmt(s.get('dif_redondeo_apareo'))}**\n"
                    f"- Retroactivos identificados: **{_fmt(s.get('retro_identificado'))}**\n"
                    f"- Retroactivos sin identificar: **{_fmt(s.get('retro_no_identificado'))}**\n"
                    f"- Pendientes anteriores registrados: **{s.get('pendientes_anteriores_registrados', 0)}**\n"
                    f"- Pendientes anteriores vigentes: **{s.get('pendientes_anteriores_vigentes', 0)}**"
                )

            st.markdown("<br>", unsafe_allow_html=True)
            st.download_button(
                label="Descargar conciliación completa Hipotecario",
                icon=":material/download:",
                data=r["buf"],
                file_name="conciliacion_completa_hipotecario.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
                key="dl_hipotecario_completa",
            )

            # Libro aparte: pendientes del banco repartidos por persona
            if s.get("pendientes_xlsx"):
                st.download_button(
                    label="Descargar pendientes por persona",
                    icon=":material/download:",
                    data=s["pendientes_xlsx"],
                    file_name="pendientes_hipotecario.xlsx",
                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    use_container_width=True,
                    key="dl_hipotecario_pendientes",
                )

    # ─────────────────────────────────────────
    # MODO CRUCE (lógica original, sin cambios)
    # ─────────────────────────────────────────
    else:

        col4, col5 = st.columns(2)
        with col4:
            st.markdown('<div class="upload-label">Mayor</div>', unsafe_allow_html=True)
            archivo_mayor_h = st.file_uploader("mayor_h", type=["xlsx","xls"],
                                                label_visibility="collapsed", key="mayor_h")
        with col5:
            st.markdown('<div class="upload-label">Extracto Hipotecario</div>', unsafe_allow_html=True)
            archivo_extracto_h = st.file_uploader("extracto_h", type=["xlsx","xls"],
                                                   label_visibility="collapsed", key="extracto_h")

        st.markdown("<hr class='divider'>", unsafe_allow_html=True)

        todos_h = all([archivo_mayor_h, archivo_extracto_h])
        if not todos_h:
            st.info("Cargá los dos archivos para habilitar la conciliación.")

        boton_h = st.button("Conciliar Hipotecario", disabled=not todos_h,
                             use_container_width=True, key="btn_hipotecario")

        if boton_h and todos_h:
            with st.spinner("Procesando Hipotecario..."):
                try:
                    buf_h, stats_h = correr_conciliacion_hipotecario(
                        archivo_mayor=archivo_mayor_h,
                        archivo_extracto=archivo_extracto_h,
                    )
                    st.session_state["resultado_hipotecario"] = {"buf": buf_h, "stats": stats_h}
                except Exception as e:
                    st.error(f"Error al procesar Hipotecario: {e}")

        if "resultado_hipotecario" in st.session_state:
            r = st.session_state["resultado_hipotecario"]
            s = r["stats"]

            st.markdown("<hr class='divider'>", unsafe_allow_html=True)

            clase_fm = "error" if s["falta_mayor"]    > 0 else "metric-card"
            clase_fe = "error" if s["falta_extracto"] > 0 else "metric-card"

            st.markdown(f"""
            <div class="metric-row">
                <div class="metric-card">
                    <div class="metric-value">{s['match_exacto']}</div>
                    <div class="metric-label">Match exacto</div>
                </div>
                <div class="metric-card">
                    <div class="metric-value">{s['match_tolerancia']}</div>
                    <div class="metric-label">Match tolerancia</div>
                </div>
                <div class="metric-card {clase_fm}">
                    <div class="metric-value">{s['falta_mayor']}</div>
                    <div class="metric-label">Faltante mayor</div>
                </div>
                <div class="metric-card {clase_fe}">
                    <div class="metric-value">{s['falta_extracto']}</div>
                    <div class="metric-label">Faltante extracto</div>
                </div>
            </div>
            """, unsafe_allow_html=True)

            st.markdown("<br>", unsafe_allow_html=True)
            st.download_button(
                label="Descargar reporte Hipotecario",
                icon=":material/download:",
                data=r["buf"],
                file_name="conciliacion_hipotecario.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
            )


# ═══════════════════════════════════════════════
# TAB BBVA (conciliación completa: logica_bbva_completa.py, motor de Hipotecario)
# ═══════════════════════════════════════════════
with tab_bbva:
    st.markdown("<br>", unsafe_allow_html=True)
    col1, col2 = st.columns(2)
    with col1:
        st.markdown('<div class="upload-label">Mayor de la cuenta</div>', unsafe_allow_html=True)
        archivo_mayor_bbva = st.file_uploader("mayor_bbva", type=["xlsx","xls"],
                                              label_visibility="collapsed", key="mayor_bbva")
    with col2:
        st.markdown('<div class="upload-label">Extracto BBVA (Movimientos Históricos)</div>', unsafe_allow_html=True)
        archivo_extracto_bbva = st.file_uploader("extracto_bbva", type=["xlsx","xls"],
                                                 label_visibility="collapsed", key="extracto_bbva")

    st.caption("Cada cuenta se concilia por separado, con su mayor y su extracto: la cuenta sale del "
               "encabezado del extracto. Conviene exportar el Mayor desde el mes de la conciliación "
               "anterior para detectar asientos cargados con fecha ya conciliada.")

    col3, col4 = st.columns(2)
    with col3:
        st.markdown('<div class="upload-label optional">Conciliación anterior</div>', unsafe_allow_html=True)
        archivo_cc_ant_bbva = st.file_uploader("cc_ant_bbva", type=["xlsx"],
                                               label_visibility="collapsed", key="cc_ant_bbva")
    with col4:
        st.markdown('<div class="upload-label optional">Analista</div>', unsafe_allow_html=True)
        analista_bbva = st.text_input("analista_bbva", label_visibility="collapsed", key="analista_bbva")

    st.markdown("<hr class='divider'>", unsafe_allow_html=True)

    todo_ok_bbva = all([archivo_mayor_bbva, archivo_extracto_bbva])
    if not todo_ok_bbva:
        st.info("Cargá el Mayor y el Extracto para habilitar la conciliación.")
    elif archivo_cc_ant_bbva is None:
        st.info("Sin conciliación anterior no se controlan pendientes ni asientos retroactivos.")

    boton_bbva = st.button("Conciliar BBVA", disabled=not todo_ok_bbva,
                           use_container_width=True, key="btn_bbva")

    if boton_bbva and todo_ok_bbva:
        with st.spinner("Procesando conciliación BBVA..."):
            try:
                buf_bbva, stats_bbva = correr_conciliacion_bbva(
                    archivo_mayor=archivo_mayor_bbva,
                    archivo_extracto=archivo_extracto_bbva,
                    archivo_conciliacion_anterior=archivo_cc_ant_bbva,
                    analista=analista_bbva or "",
                )
                st.session_state["resultado_bbva"] = {"buf": buf_bbva, "stats": stats_bbva}
            except Exception as e:
                st.error(f"Error al procesar la conciliación BBVA: {e}")

    if "resultado_bbva" in st.session_state:
        r = st.session_state["resultado_bbva"]
        s = r["stats"]

        def _fmt(v):
            if v is None:
                return "-"
            return f"{v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")

        st.markdown("<hr class='divider'>", unsafe_allow_html=True)
        if s.get("cuenta"):
            st.info(f"Cuenta: {s['cuenta']}" + (f" — modo respecto de la conciliación anterior: {s['modo']}"
                                                if s.get("modo") else ""))
        for clave in ("aviso_cuenta", "aviso_mayor", "aviso_posterior", "aviso_extracto"):
            if s.get(clave):
                st.warning(s[clave])

        dif = s.get("diferencia") or 0
        clase_dif = "error" if abs(dif) >= 1 else "metric-card"

        st.markdown(f"""
        <div class="metric-row">
            <div class="metric-card">
                <div class="metric-value">{_fmt(s.get('saldo_mayor_final'))}</div>
                <div class="metric-label">Saldo contable</div>
            </div>
            <div class="metric-card">
                <div class="metric-value">{_fmt(s.get('saldo_ext_final'))}</div>
                <div class="metric-label">Saldo extracto</div>
            </div>
            <div class="metric-card {clase_dif}">
                <div class="metric-value">{_fmt(s.get('diferencia'))}</div>
                <div class="metric-label">Diferencia</div>
            </div>
            <div class="metric-card">
                <div class="metric-value">{s.get('lineas_cc', 0)}</div>
                <div class="metric-label">Líneas CC</div>
            </div>
        </div>
        """, unsafe_allow_html=True)

        with st.expander("Detalle de la diferencia y pendientes anteriores"):
            st.markdown(
                f"- Diferencia heredada de la CC anterior: **{_fmt(s.get('dif_heredada'))}**\n"
                f"- Centavos del cruce: **{_fmt(s.get('dif_cruce'))}**\n"
                f"- Centavos de apareos: **{_fmt(s.get('dif_redondeo_apareo'))}**\n"
                f"- Retroactivos identificados: **{_fmt(s.get('retro_identificado'))}**\n"
                f"- Retroactivos sin identificar: **{_fmt(s.get('retro_no_identificado'))}**\n"
                f"- Pendientes anteriores registrados: **{s.get('pendientes_anteriores_registrados', 0)}**\n"
                f"- Pendientes anteriores vigentes: **{s.get('pendientes_anteriores_vigentes', 0)}**"
            )

        sufijo = ("_" + s["cuenta"].replace("Cta ", "").replace(" ", "")) if s.get("cuenta") else ""
        st.markdown("<br>", unsafe_allow_html=True)
        st.download_button(
            label="Descargar conciliación BBVA",
            icon=":material/download:",
            data=r["buf"],
            file_name=f"conciliacion_bbva{sufijo}.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            use_container_width=True,
            key="dl_bbva",
        )
        if s.get("pendientes_xlsx"):
            st.download_button(
                label="Descargar pendientes por persona",
                icon=":material/download:",
                data=s["pendientes_xlsx"],
                file_name=f"pendientes_bbva{sufijo}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                use_container_width=True,
                key="dl_bbva_pendientes",
            )


# ═══════════════════════════════════════════════
# TAB CUPONES
# ═══════════════════════════════════════════════
with tab_cupones:
    st.markdown("<br>", unsafe_allow_html=True)

    con_anterior = st.checkbox(
        "También tengo el mes anterior (para resolver pendientes y diferencias)",
        key="cupones_con_anterior",
    )

    col6, col7 = st.columns(2)
    with col6:
        st.markdown('<div class="upload-label">Extracto Banco (mes actual)</div>', unsafe_allow_html=True)
        archivo_banco_c = st.file_uploader("banco_c", type=["xlsx","xls"],
                                            label_visibility="collapsed", key="banco_c")
    with col7:
        st.markdown('<div class="upload-label">Reporte Nave (mes actual)</div>', unsafe_allow_html=True)
        archivo_nave_c = st.file_uploader("nave_c", type=["xlsx","xls"],
                                           label_visibility="collapsed", key="nave_c")

    archivo_banco_ant = archivo_nave_ant = archivo_nave_acred_mes = None
    if con_anterior:
        col8, col9 = st.columns(2)
        with col8:
            st.markdown('<div class="upload-label">Extracto Banco (mes anterior)</div>', unsafe_allow_html=True)
            archivo_banco_ant = st.file_uploader("banco_ant", type=["xlsx","xls"],
                                                  label_visibility="collapsed", key="banco_ant")
        with col9:
            st.markdown('<div class="upload-label">Reporte Nave (mes anterior)</div>', unsafe_allow_html=True)
            archivo_nave_ant = st.file_uploader("nave_ant", type=["xlsx","xls"],
                                                 label_visibility="collapsed", key="nave_ant")

        con_acred_mes = st.checkbox(
            "También tengo el reporte Nave por fecha de acreditación del mes actual "
            "(resuelve cupones pendientes del mes anterior que se acreditaron dentro de un grupo nuevo)",
            key="cupones_con_acred_mes",
        )
        if con_acred_mes:
            st.markdown('<div class="upload-label">Reporte Nave por fecha de acreditación (mes actual)</div>',
                        unsafe_allow_html=True)
            archivo_nave_acred_mes = st.file_uploader("nave_acred_mes", type=["xlsx","xls"],
                                                        label_visibility="collapsed", key="nave_acred_mes")

    st.markdown("<hr class='divider'>", unsafe_allow_html=True)

    if con_anterior:
        requeridos = [archivo_banco_c, archivo_nave_c, archivo_banco_ant, archivo_nave_ant]
        if con_acred_mes:
            requeridos.append(archivo_nave_acred_mes)
        todos_c = all(requeridos)
        if not todos_c:
            st.info("Cargá los archivos requeridos (mes actual, mes anterior"
                    + (" y Nave por fecha de acreditación" if con_acred_mes else "")
                    + ") para habilitar la conciliación.")
    else:
        todos_c = all([archivo_banco_c, archivo_nave_c])
        if not todos_c:
            st.info("Cargá el Extracto Banco y el Reporte Nave para habilitar la conciliación.")

    boton_c = st.button("Conciliar cupones", disabled=not todos_c,
                         use_container_width=True, key="btn_cupones")

    if boton_c and todos_c:
        with st.spinner("Procesando Cupones..."):
            try:
                buf_c, stats_c = correr_conciliacion_cupones_plantilla(
                    archivo_banco_actual=archivo_banco_c,
                    archivo_nave_actual=archivo_nave_c,
                    archivo_banco_anterior=archivo_banco_ant,
                    archivo_nave_anterior=archivo_nave_ant,
                    archivo_nave_acred_mes=archivo_nave_acred_mes,
                )
                st.session_state["resultado_cupones"] = {"buf": buf_c, "stats": stats_c}
            except Exception as e:
                st.error(f"Error al procesar Cupones: {e}")

    if "resultado_cupones" in st.session_state:
        r = st.session_state["resultado_cupones"]
        s = r["stats"]

        st.markdown("<hr class='divider'>", unsafe_allow_html=True)

        clase_bsn = "error" if s["banco_sin_nave"] > 0 else "metric-card"
        clase_dif = "error" if s["diferencia_banco_vs_nave"] > 0 else "metric-card"

        titulo_meses = s["mes_actual"]
        if s["mes_anterior"]:
            titulo_meses += f" (con pendientes de {s['mes_anterior']})"
        st.caption(titulo_meses)

        st.markdown(f"""
        <div class="metric-row">
            <div class="metric-card">
                <div class="metric-value">{s['conciliado']}</div>
                <div class="metric-label">Conciliado</div>
            </div>
            <div class="metric-card">
                <div class="metric-value">{s['mes_anterior_acreditado']}</div>
                <div class="metric-label">Mes anterior acreditado</div>
            </div>
            <div class="metric-card">
                <div class="metric-value">{s['pendiente_actual']}</div>
                <div class="metric-label">Pendiente por acreditar</div>
            </div>
            <div class="metric-card {clase_dif}">
                <div class="metric-value">{s['diferencia_banco_vs_nave']}</div>
                <div class="metric-label">Diferencia Banco vs Nave</div>
            </div>
            <div class="metric-card {clase_bsn}">
                <div class="metric-value">{s['banco_sin_nave']}</div>
                <div class="metric-label">Banco sin Nave / revisar</div>
            </div>
        </div>
        """, unsafe_allow_html=True)

        st.markdown("<br>", unsafe_allow_html=True)
        st.download_button(
            label="Descargar reporte Cupones",
            icon=":material/download:",
            data=r["buf"],
            file_name="conciliacion_cupones.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            use_container_width=True,
        )


# ═══════════════════════════════════════════════
# TAB FISER
# ═══════════════════════════════════════════════
with tab_fiser:
    st.markdown("<br>", unsafe_allow_html=True)

    col10, col11 = st.columns(2)
    with col10:
        st.markdown('<div class="upload-label">Extracto Banco</div>', unsafe_allow_html=True)
        archivo_banco_f = st.file_uploader("banco_f", type=["xlsx","xls"],
                                            label_visibility="collapsed", key="banco_f")
    with col11:
        st.markdown('<div class="upload-label">Reporte Fiser</div>', unsafe_allow_html=True)
        archivo_fiser_f = st.file_uploader("fiser_f", type=["xlsx","xls"],
                                            label_visibility="collapsed", key="fiser_f")

    st.markdown("<hr class='divider'>", unsafe_allow_html=True)

    todos_f = all([archivo_banco_f, archivo_fiser_f])
    if not todos_f:
        st.info("Cargá el Extracto Banco y el Reporte Fiser para habilitar la conciliación.")

    boton_f = st.button("Conciliar Fiser", disabled=not todos_f,
                         use_container_width=True, key="btn_fiser")

    if boton_f and todos_f:
        with st.spinner("Procesando Fiser..."):
            try:
                buf_f, stats_f = correr_conciliacion_fiser(
                    archivo_banco=archivo_banco_f,
                    archivo_fiser=archivo_fiser_f,
                )
                st.session_state["resultado_fiser"] = {"buf": buf_f, "stats": stats_f}
            except Exception as e:
                st.error(f"Error al procesar Fiser: {e}")

    if "resultado_fiser" in st.session_state:
        r = st.session_state["resultado_fiser"]
        s = r["stats"]

        st.markdown("<hr class='divider'>", unsafe_allow_html=True)

        clase_fb = "error" if s["falta_banco"] > 0 else "metric-card"
        clase_ff = "error" if s["falta_fiser"] > 0 else "metric-card"

        st.markdown(f"""
        <div class="metric-row">
            <div class="metric-card">
                <div class="metric-value">{s['match_exacto']}</div>
                <div class="metric-label">Match exacto</div>
            </div>
            <div class="metric-card">
                <div class="metric-value">{s['match_acumulado']}</div>
                <div class="metric-label">Match acumulado</div>
            </div>
            <div class="metric-card {clase_fb}">
                <div class="metric-value">{s['falta_banco']}</div>
                <div class="metric-label">Falta Banco</div>
            </div>
            <div class="metric-card {clase_ff}">
                <div class="metric-value">{s['falta_fiser']}</div>
                <div class="metric-label">Falta Fiser</div>
            </div>
        </div>
        """, unsafe_allow_html=True)

        st.markdown("<br>", unsafe_allow_html=True)
        st.download_button(
            label="Descargar reporte Fiser",
            icon=":material/download:",
            data=r["buf"],
            file_name="conciliacion_fiser.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            use_container_width=True,
        )


# ═══════════════════════════════════════════════
# TAB MERCADO PAGO
# ═══════════════════════════════════════════════
with tab_mp:
    st.markdown("<br>", unsafe_allow_html=True)

    col12, col13, col14 = st.columns(3)
    with col12:
        st.markdown('<div class="upload-label">Detalle MP (mes actual)</div>', unsafe_allow_html=True)
        archivo_mp = st.file_uploader("mp_detalle", type=["xlsx", "xls"],
                                       label_visibility="collapsed", key="mp_detalle")
    with col13:
        st.markdown('<div class="upload-label">Mayor Mercadopago</div>', unsafe_allow_html=True)
        archivo_mayor_mp = st.file_uploader("mp_mayor", type=["xlsx", "xls"],
                                             label_visibility="collapsed", key="mp_mayor")
    with col14:
        st.markdown('<div class="upload-label">Mayor Recaudación MP</div>', unsafe_allow_html=True)
        archivo_mayor_rec = st.file_uploader("mp_mayor_rec", type=["xlsx", "xls"],
                                              label_visibility="collapsed", key="mp_mayor_rec")

    # Toggle mes anterior (para acreditaciones de fin de mes)
    st.markdown("<hr class='divider'>", unsafe_allow_html=True)
    st.markdown('<div class="toggle-box">', unsafe_allow_html=True)
    con_anterior_mp = st.toggle(
        "Tengo el Detalle MP del mes anterior (resuelve acreditaciones de fin de mes)",
        value=False, key="toggle_mp_anterior",
    )
    st.markdown('</div>', unsafe_allow_html=True)

    archivo_mp_anterior = None
    if con_anterior_mp:
        st.markdown('<div class="upload-label optional">Detalle MP (mes anterior)</div>', unsafe_allow_html=True)
        archivo_mp_anterior = st.file_uploader("mp_detalle_anterior", type=["xlsx", "xls"],
                                                label_visibility="collapsed", key="mp_detalle_anterior")

    # Toggle switch '9dD' (Meitre/Irondriver contra el Mayor de Recaudación)
    st.markdown('<div class="toggle-box">', unsafe_allow_html=True)
    switch_9dd = st.toggle(
        "Switch 9dD — separar Meitre/Irondriver y buscarlos en el Mayor de Recaudación",
        value=False, key="toggle_mp_9dd",
    )
    st.markdown('</div>', unsafe_allow_html=True)

    st.markdown("<hr class='divider'>", unsafe_allow_html=True)

    base_ok_mp = all([archivo_mp, archivo_mayor_mp, archivo_mayor_rec])
    anterior_ok_mp = (not con_anterior_mp) or (con_anterior_mp and archivo_mp_anterior)
    todo_ok_mp = base_ok_mp and anterior_ok_mp

    if not base_ok_mp:
        st.info("Cargá el Detalle MP, el Mayor Mercadopago y el Mayor Recaudación MP para habilitar la conciliación.")
    elif con_anterior_mp and not archivo_mp_anterior:
        st.info("Cargá el Detalle MP del mes anterior para continuar.")

    boton_mp = st.button("Conciliar Mercado Pago", disabled=not todo_ok_mp,
                          use_container_width=True, key="btn_mp")

    if boton_mp and todo_ok_mp:
        with st.spinner("Procesando Mercado Pago..."):
            try:
                buf_mp, stats_mp = correr_conciliacion_mercadopago(
                    archivo_mp=archivo_mp,
                    archivo_mayor_mp=archivo_mayor_mp,
                    archivo_mayor_rec=archivo_mayor_rec,
                    archivo_mp_anterior=archivo_mp_anterior,
                    switch="9dD" if switch_9dd else None,
                )
                st.session_state["resultado_mp"] = {"buf": buf_mp, "stats": stats_mp}
            except Exception as e:
                st.error(f"Error al procesar Mercado Pago: {e}")

    if "resultado_mp" in st.session_state:
        r = st.session_state["resultado_mp"]
        s = r["stats"]

        st.markdown("<hr class='divider'>", unsafe_allow_html=True)

        for adv in s.get("advertencias", []):
            st.warning(adv)

        info_txt = f"Switch: {s['switch']}"
        if s.get("mes_actual"):
            info_txt += f" · Mes detectado: {s['mes_actual']}"
        st.caption(info_txt)

        clase_fm = "error" if s["falta_mayor"] > 0 else "metric-card"
        clase_fmp = "error" if s["falta_mp"] > 0 else "metric-card"
        clase_com = "error" if abs(s["diferencia_comisiones"]) > 0 else "metric-card"
        clase_imp = "error" if abs(s["diferencia_impuestos"]) > 0 else "metric-card"

        st.markdown(f"""
        <div class="metric-row">
            <div class="metric-card">
                <div class="metric-value">{s['n_matches']}</div>
                <div class="metric-label">Matches</div>
            </div>
            <div class="metric-card">
                <div class="metric-value">{s['acreditacion_pendiente']}</div>
                <div class="metric-label">Acreditación pendiente</div>
            </div>
            <div class="metric-card {clase_fm}">
                <div class="metric-value">{s['falta_mayor']}</div>
                <div class="metric-label">Detalle sin matchear</div>
            </div>
            <div class="metric-card {clase_fmp}">
                <div class="metric-value">{s['falta_mp']}</div>
                <div class="metric-label">Mayor sin matchear</div>
            </div>
        </div>
        <div class="metric-row">
            <div class="metric-card {clase_com}">
                <div class="metric-value">{s['diferencia_comisiones']:,.2f}</div>
                <div class="metric-label">Diferencia comisiones</div>
            </div>
            <div class="metric-card {clase_imp}">
                <div class="metric-value">{s['diferencia_impuestos']:,.2f}</div>
                <div class="metric-label">Diferencia impuestos</div>
            </div>
        </div>
        """, unsafe_allow_html=True)

        st.markdown("<br>", unsafe_allow_html=True)
        st.download_button(
            label="Descargar reporte Mercado Pago",
            icon=":material/download:",
            data=r["buf"],
            file_name="conciliacion_mercadopago.xlsx",
            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            use_container_width=True,
        )
