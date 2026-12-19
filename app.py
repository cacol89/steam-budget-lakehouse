import altair as alt
import streamlit as st
import streamlit.components.v1 as components
import pandas as pd
from db_manager import (
    search_steam_games,
    ingest_game_to_lakehouse,
    get_game_price_history,
    add_to_watchlist,
    sync_all_last_seen_prices,
    remove_from_watchlist,
    get_watched_games_with_alerts,
)

st.set_page_config(page_title="Steam Budget Planner (Lakehouse)", page_icon="🎮", layout="wide")

components.html(
    """
    <script>
    const doc = window.parent.document;

    // 1. Style dla przycisku 'Wyczyść' oraz '✕' osadzonego wewnątrz banerów
    let style = doc.getElementById('steam-custom-style');
    if (!style) {
        style = doc.createElement('style');
        style.id = 'steam-custom-style';
        doc.head.appendChild(style);
    }
    style.textContent = `
        .steam-clear-btn {
            background-color: transparent !important;
            border: 1px solid rgba(255, 255, 255, 0.15) !important;
            color: rgba(250, 250, 250, 0.65) !important;
            font-size: 13px !important;
            min-height: 32px !important;
            transition: all 0.15s ease !important;
        }
        .steam-clear-btn:hover {
            border-color: rgba(255, 255, 255, 0.35) !important;
            color: #fafafa !important;
            background-color: rgba(255, 255, 255, 0.05) !important;
        }

        /* Wiersz banera z przyciskiem ✕ nałożonym wewnątrz po prawej stronie */
        .steam-banner-row {
            position: relative !important;
        }
        .steam-banner-row > [data-testid="stColumn"]:first-child,
        .steam-banner-row > [data-testid="column"]:first-child {
            width: 100% !important;
            flex: 1 1 100% !important;
            min-width: 100% !important;
        }
        .steam-banner-row [data-testid="stAlert"] {
            margin-bottom: 0 !important;
        }
        .steam-banner-row [data-testid="stAlert"] > div,
        .steam-banner-row [data-testid="stAlertContainer"] {
            padding-right: 44px !important;
        }
        .steam-banner-close-col {
            position: absolute !important;
            right: 10px !important;
            top: 50% !important;
            transform: translateY(-50%) !important;
            width: auto !important;
            min-width: unset !important;
            flex: 0 0 auto !important;
            z-index: 10 !important;
        }
        .steam-banner-close-btn {
            background-color: transparent !important;
            border: none !important;
            box-shadow: none !important;
            color: rgba(255, 255, 255, 0.65) !important;
            font-size: 14px !important;
            min-height: 28px !important;
            height: 28px !important;
            width: 28px !important;
            min-width: 28px !important;
            padding: 0 !important;
            line-height: 1 !important;
            border-radius: 6px !important;
            transition: all 0.15s ease !important;
        }
        .steam-banner-close-btn:hover {
            background-color: rgba(255, 255, 255, 0.14) !important;
            color: #ffffff !important;
            border: none !important;
        }
    `;

    function tagButtons() {
        doc.querySelectorAll('button').forEach((btn) => {
            const txt = btn.innerText ? btn.innerText.trim() : '';
            if (txt === 'Wyczyść') {
                btn.classList.add('steam-clear-btn');
            } else if (txt === '✕') {
                btn.classList.add('steam-banner-close-btn');
                const col = btn.closest('[data-testid="stColumn"], [data-testid="column"]');
                const row = btn.closest('[data-testid="stHorizontalBlock"]');
                if (col && row) {
                    row.classList.add('steam-banner-row');
                    col.classList.add('steam-banner-close-col');
                }
            }
        });
    }

    tagButtons();

    if (window.parent._steamBtnObserver) {
        window.parent._steamBtnObserver.disconnect();
    }
    window.parent._steamBtnObserver = new MutationObserver(tagButtons);
    window.parent._steamBtnObserver.observe(doc.body, { childList: true, subtree: true });

    // 2. Tooltip po prawej stronie kursora dla listy wyników wyszukiwania
    if (!window.parent._steamTooltipInit) {
        window.parent._steamTooltipInit = true;

        const tooltip = doc.createElement('div');
        tooltip.id = 'custom-steam-tooltip';
        Object.assign(tooltip.style, {
            position: 'fixed',
            display: 'none',
            pointerEvents: 'none',
            zIndex: '2147483647',
            backgroundColor: '#262730',
            color: '#fafafa',
            border: '1px solid #4e505c',
            borderRadius: '6px',
            padding: '6px 10px',
            fontSize: '13px',
            boxShadow: '0 4px 12px rgba(0,0,0,0.4)',
            whiteSpace: 'nowrap'
        });
        doc.body.appendChild(tooltip);

        doc.addEventListener('mousemove', (e) => {
            const option = e.target.closest('li[role="option"]');
            if (option) {
                option.querySelectorAll('[title]').forEach(el => el.removeAttribute('title'));
                tooltip.textContent = option.innerText.trim();
                tooltip.style.display = 'block';
                tooltip.style.left = (e.clientX + 16) + 'px';
                tooltip.style.top = (e.clientY - 12) + 'px';
            } else {
                tooltip.style.display = 'none';
            }
        });
    }
    </script>
    """,
    height=0,
)


# Inicjalizacja stanu sesji
if "chart_game" not in st.session_state:
    st.session_state.chart_game = None
if "clear_search_flag" not in st.session_state:
    st.session_state.clear_search_flag = False

if st.session_state.clear_search_flag:
    st.session_state.search_query_input = ""
    st.session_state.search_results = []
    st.session_state.clear_search_flag = False

if "hide_budget_banner" not in st.session_state:
    st.session_state.hide_budget_banner = False
if "hide_sale_banner" not in st.session_state:
    st.session_state.hide_sale_banner = False
if "hide_drop_banner" not in st.session_state:
    st.session_state.hide_drop_banner = False

# --- PANEL BOCZNY: Budżet i wyszukiwarka ---
with st.sidebar:
    st.header("1. Twój Budżet")
    budget = st.number_input("Podaj swój budżet (PLN):", min_value=0.0, value=200.0, step=10.0)

    st.divider()
    def clear_search():
        st.session_state.search_query_input = ""
        st.session_state.search_results = []

    st.header("2. Dodaj gry ze Steama")
    col_input, col_search = st.columns([4, 1], vertical_alignment="bottom")

    with col_input:
        search_query = st.text_input(
            "Wpisz nazwę gry:",
            placeholder="np. Witcher 3, Cyberpunk...",
            key="search_query_input"
        )

    with col_search:
        search_clicked = st.button(
            "🔍",
            help="Szukaj w Steam API",
            use_container_width=True
        )

    if not search_query.strip():
        st.session_state.search_results = []

    if search_clicked and search_query.strip():
        with st.spinner("Przeszukiwanie sklepu Steam..."):
            st.session_state.search_results = search_steam_games(search_query.strip())

    st.button("Wyczyść", on_click=clear_search, use_container_width=True)

    if st.session_state.get("search_results"):
        options = {
            f"{item['name']} (ID: {item['id']})": item["id"]
            for item in st.session_state.search_results
        }
        selected_label = st.selectbox("Wybierz grę z wyników:", list(options.keys()))

        if st.button("⭐ Dodaj do obserwowanych", type="primary", use_container_width=True):
            app_id = options[selected_label]
            with st.spinner("Pobieranie do Lakehouse i zapisywanie do obserwowanych..."):
                result = ingest_game_to_lakehouse(app_id)
                if result["status"] in ("ingested", "cached"):
                    add_to_watchlist(app_id)
                    st.session_state.clear_search_flag = True
                    st.rerun()
                else:
                    st.error(result["message"])


# --- WIDOK WYKRESU CEN (ostatnie 30 dni z warstwy BRONZE) ---
if st.session_state.chart_game is not None:
    if st.button("← Powrót"):
        st.session_state.chart_game = None
        st.rerun()

    game_info = st.session_state.chart_game
    st.title(f"📈 Historia cen (30 dni): {game_info['name']}")

    try:
        with st.spinner("Pobieranie historii cen z warstwy Bronze..."):
            history_df = get_game_price_history(game_info["app_id"], days=30)

        if not history_df.empty:
            c1, c2, c3 = st.columns(3)
            c1.metric("Najniższa cena (30 dni)", f"{history_df['price_pln'].min():.2f} PLN")
            c2.metric("Najwyższa cena (30 dni)", f"{history_df['price_pln'].max():.2f} PLN")
            c3.metric("Aktualna cena", f"{history_df['price_pln'].iloc[-1]:.2f} PLN")

            chart = (
                alt.Chart(history_df)
                .mark_line(interpolate="step-after", point=True)
                .encode(
                    x=alt.X("timestamp:T", title="Data"),
                    y=alt.Y("price_pln:Q", title="Cena (PLN)", scale=alt.Scale(zero=False)),
                    tooltip=[
                        alt.Tooltip("timestamp:T", title="Data", format="%Y-%m-%d %H:%M"),
                        alt.Tooltip("price_pln:Q", title="Cena (PLN)", format=".2f"),
                        alt.Tooltip("discount_percent:Q", title="Rabat (%)"),
                    ],
                )
                .interactive()
            )
            st.altair_chart(chart, use_container_width=True)

            with st.expander("Pokaż punkty zmian cen"):
                display_df = history_df.copy()
                display_df["timestamp"] = display_df["timestamp"].dt.strftime("%Y-%m-%d %H:%M")
                st.dataframe(display_df, use_container_width=True, hide_index=True)
        else:
            st.warning("Brak danych historycznych dla tej gry w warstwie Bronze.")
    except Exception as e:
        st.error(f"Nie udało się pobrać historii cen: {e}")


# --- GŁÓWNY EKRAN: Analiza budżetu + Kafelki obserwowanych gier ---
else:
    st.title("🎮 Steam Budget Planner – Databricks Lakehouse")

    watched_df = get_watched_games_with_alerts()

    if watched_df is not None and not watched_df.empty:
        # Jednorazowe wykrycie NOWYCH spadków cen na start sesji + zbiorczy zapis do Delta Lake
        if "price_drops_snapshot" not in st.session_state:
            drops_snapshot = {}
            needs_sync = False

            for _, row in watched_df.iterrows():
                curr_p = round(float(row["current_price"]), 2)
                seen_p = round(float(row["last_seen_price"]), 2) if pd.notna(row["last_seen_price"]) else None

                if seen_p is None or curr_p != seen_p:
                    needs_sync = True
                if seen_p is not None and curr_p < seen_p:
                    drops_snapshot[int(row["app_id"])] = seen_p

            st.session_state.price_drops_snapshot = drops_snapshot
            if needs_sync:
                sync_all_last_seen_prices()

        # 1. METRYKI KPI I WERDYKT BUDŻETOWY
        total_cost = float(watched_df["current_price"].sum())
        total_savings = float(watched_df["savings_pln"].sum())
        remaining_budget = budget - total_cost

        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Twój budżet", f"{budget:.2f} PLN")
        col2.metric("Koszt obserwowanych gier", f"{total_cost:.2f} PLN")
        col3.metric("Bilans (Pozostało)", f"{remaining_budget:.2f} PLN", delta=f"{remaining_budget:.2f} PLN")
        col4.metric("Oszczędzasz na promocjach", f"{total_savings:.2f} PLN")

        # Reset banera budżetowego, jeśli użytkownik zmienił budżet lub listę gier
        budget_state = (budget, round(total_cost, 2))
        if st.session_state.get("last_budget_state") != budget_state:
            st.session_state.last_budget_state = budget_state
            st.session_state.hide_budget_banner = False

        if not st.session_state.hide_budget_banner:
            b_col, x_col = st.columns([18, 1], vertical_alignment="center")
            with b_col:
                if remaining_budget >= 0:
                    st.success(f"✅ **Stać Cię na wszystkie obserwowane gry!** Zostanie Ci jeszcze **{remaining_budget:.2f} PLN**.")
                else:
                    st.error(f"❌ **Przekroczono budżet o {abs(remaining_budget):.2f} PLN!**")
            with x_col:
                if st.button("✕", key="close_budget_banner", help="Ukryj powiadomienie", use_container_width=True):
                    st.session_state.hide_budget_banner = True
                    st.rerun()

        if remaining_budget < 0:
            affordable = []
            running_sum = 0.0
            for _, row in watched_df.sort_values("current_price").iterrows():
                if running_sum + row["current_price"] <= budget:
                    affordable.append(f"{row['name']} ({row['current_price']:.2f} PLN)")
                    running_sum += row["current_price"]

            if affordable:
                st.info(
                    f"💡 **W ramach budżetu ({budget:.2f} PLN) możesz kupić teraz:** "
                    + ", ".join(affordable)
                    + f" *(łącznie {running_sum:.2f} PLN)*."
                )

        # Baner 1 (trwały – wraca po odświeżeniu, można zamknąć na czas sesji)
        on_sale = watched_df[watched_df["current_price"].round(2) < watched_df["regular_price"].round(2)]
        if not on_sale.empty and not st.session_state.hide_sale_banner:
            sale_names = ", ".join(on_sale["name"].tolist())
            b_col, x_col = st.columns([18, 1], vertical_alignment="center")
            b_col.success(f"🏷️ **Aktywne promocje na liście obserwowanych:** **{sale_names}**")
            if x_col.button("✕", key="close_sale_banner", help="Ukryj powiadomienie", use_container_width=True):
                st.session_state.hide_sale_banner = True
                st.rerun()

        # Baner 2 (sesyjny – automatycznie zsynchronizowany przez last_seen_price): NOWE spadki od ostatniej wizyty
        drops_snapshot = st.session_state.price_drops_snapshot
        active_drops = watched_df[watched_df["app_id"].isin(drops_snapshot.keys())]
        if not active_drops.empty and not st.session_state.hide_drop_banner:
            drop_names = ", ".join(active_drops["name"].tolist())
            b_col, x_col = st.columns([18, 1], vertical_alignment="center")
            b_col.warning(f"🔥 **Nowa obniżka od ostatniej wizyty!** Staniały: **{drop_names}**")
            if x_col.button("✕", key="close_drop_banner", help="Ukryj powiadomienie", use_container_width=True):
                st.session_state.hide_drop_banner = True
                st.rerun()

        st.divider()

        # 2. SIATKA KAFELKÓW (3 kafelki w wierszu)
        st.subheader("⭐ Obserwowane gry")

        cols_per_row = 3
        for i in range(0, len(watched_df), cols_per_row):
            cols = st.columns(cols_per_row)
            batch = watched_df.iloc[i : i + cols_per_row]

            for col, (_, row) in zip(cols, batch.iterrows()):
                app_id = int(row["app_id"])
                curr_p = float(row["current_price"])
                reg_p = float(row["regular_price"])
                disc = int(row["discount_percent"])
                is_on_sale = round(curr_p, 2) < round(reg_p, 2)

                seen_p = drops_snapshot.get(app_id)
                is_new_drop = seen_p is not None and round(curr_p, 2) < seen_p

                with col:
                    with st.container(border=True):
                        if row["header_image"]:
                            st.image(row["header_image"], use_container_width=True)

                        st.markdown(f"**{row['name']}**")

                        if is_new_drop:
                            diff = seen_p - curr_p
                            st.warning(f"🔥 NOWA OBNIŻKA! (poprzednio {seen_p:.2f} PLN, -{diff:.2f} PLN)")

                        if is_on_sale:
                            promo_diff = reg_p - curr_p
                            st.success(f"🏷️ PRZECENA -{disc}%! Taniej o **{promo_diff:.2f} PLN**")

                        if disc > 0:
                            st.markdown(f"Cena: **{curr_p:.2f} PLN** ~~{reg_p:.2f} PLN~~")
                        else:
                            st.markdown(f"Cena: **{curr_p:.2f} PLN**")

                        st.caption(f"Status: {row['deal_status']}  \nOstatni odczyt: {str(row['updated_at'])[:16]}")

                        b1, b2 = st.columns(2)
                        if b1.button("📈 Wykres", key=f"w_chart_{app_id}", use_container_width=True):
                            st.session_state.chart_game = {"app_id": app_id, "name": row["name"]}
                            st.rerun()
                        if b2.button("🗑️ Usuń", key=f"w_del_{app_id}", use_container_width=True):
                            remove_from_watchlist(app_id)
                            st.rerun()
    else:
        st.info("Wyszukaj i dodaj gry do obserwowanych w panelu bocznym, aby zasilić Lakehouse, monitorować ceny i sprawdzić swój budżet.")