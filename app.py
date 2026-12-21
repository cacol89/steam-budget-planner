from decimal import Decimal, InvalidOperation
from typing import Optional
import altair as alt
import pandas as pd
import streamlit as st
import streamlit.components.v1 as components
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


def to_decimal(value) -> Optional[Decimal]:
    """Bezpiecznie konwertuje wartość z DataFrame (Decimal/float/None/NaN) na dokładny Decimal."""
    if value is None or pd.isna(value):
        return None
    try:
        return Decimal(str(value)).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError):
        return None


def show_db_error(user_message: str, exc: Exception) -> None:
    """Wyświetla czytelny komunikat o błędzie bazy bez surowego śladu stosu."""
    st.error(f"⚠️ {user_message}")
    with st.expander("Szczegóły techniczne błędu"):
        st.code(f"{type(exc).__name__}: {exc}", language="text")


@st.cache_data(ttl=60, show_spinner=False)
def load_watched_games() -> pd.DataFrame:
    return get_watched_games_with_alerts()


@st.cache_data(ttl=60, show_spinner=False)
def load_price_history(app_id: int, days: int = 30) -> pd.DataFrame:
    return get_game_price_history(app_id, days=days)


# 1. Statyczne style CSS osadzone bezpośrednio w dokumencie aplikacji
st.markdown(
    """
    <style>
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
    </style>
    """,
    unsafe_allow_html=True,
)

# 2. Minimalny skrypt JS z zabezpieczeniem CSP i przycinaniem pozycji dymka do okna przeglądarki
components.html(
    """
    <script>
    try {
        const parentWin = window.parent;
        const doc = parentWin.document;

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

        if (parentWin._steamBtnObserver) {
            parentWin._steamBtnObserver.disconnect();
        }
        parentWin._steamBtnObserver = new MutationObserver(tagButtons);
        parentWin._steamBtnObserver.observe(doc.body, { childList: true, subtree: true });

        if (!parentWin._steamTooltipInit) {
            parentWin._steamTooltipInit = true;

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
                whiteSpace: 'nowrap',
                maxWidth: '420px',
                overflow: 'hidden',
                textOverflow: 'ellipsis'
            });
            doc.body.appendChild(tooltip);

            doc.addEventListener('mousemove', (e) => {
                const option = e.target.closest('li[role="option"]');
                if (option) {
                    option.querySelectorAll('[title]').forEach(el => el.removeAttribute('title'));
                    tooltip.textContent = option.innerText.trim();
                    tooltip.style.display = 'block';

                    const rect = tooltip.getBoundingClientRect();
                    const margin = 12;
                    const left = Math.min(
                        e.clientX + 16,
                        Math.max(margin, parentWin.innerWidth - rect.width - margin)
                    );
                    const top = Math.min(
                        Math.max(margin, e.clientY - 12),
                        Math.max(margin, parentWin.innerHeight - rect.height - margin)
                    );
                    tooltip.style.left = left + 'px';
                    tooltip.style.top = top + 'px';
                } else {
                    tooltip.style.display = 'none';
                }
            });
        }
    } catch (err) {
        // Bezpieczny fallback, jeśli polityka sandbox/CSP blokuje dostęp do window.parent.document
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
    budget_input = st.number_input("Podaj swój budżet (PLN):", min_value=0.0, value=200.0, step=10.0)
    budget = Decimal(f"{budget_input:.2f}")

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
            key="search_query_input",
        )

    with col_search:
        search_clicked = st.button(
            "🔍",
            help="Szukaj w Steam API",
            width="stretch",
        )

    if not search_query.strip():
        st.session_state.search_results = []

    if search_clicked and search_query.strip():
        with st.spinner("Przeszukiwanie sklepu Steam..."):
            results = search_steam_games(search_query.strip())
            st.session_state.search_results = results
            if not results:
                st.warning("Nie znaleziono gier lub Steam API jest chwilowo niedostępne.")

    st.button("Wyczyść", on_click=clear_search, width="stretch")

    if st.session_state.get("search_results"):
        options = {
            f"{item['name']} (ID: {item['id']})": item["id"]
            for item in st.session_state.search_results
        }
        selected_label = st.selectbox("Wybierz grę z wyników:", list(options.keys()))

        if st.button("⭐ Dodaj do obserwowanych", type="primary", width="stretch"):
            app_id = options[selected_label]
            try:
                with st.spinner("Pobieranie do Lakehouse i zapisywanie do obserwowanych..."):
                    result = ingest_game_to_lakehouse(app_id)
                    if result["status"] in ("ingested", "cached"):
                        add_to_watchlist(app_id)
                        load_watched_games.clear()
                        load_price_history.clear()
                        st.session_state.clear_search_flag = True
                        st.rerun()
                    else:
                        st.error(result["message"])
            except Exception as exc:
                show_db_error(
                    "Nie udało się zapisać gry w bazie Databricks. "
                    "SQL Warehouse może się uruchamiać lub chwilowo nie odpowiada.",
                    exc,
                )

# --- GŁÓWNY EKRAN: Analiza budżetu + Kafelki obserwowanych gier ---
if st.session_state.chart_game is None:
    st.title("🎮 Steam Budget Planner – Databricks Lakehouse")

    try:
        watched_df = load_watched_games()
    except Exception as exc:
        show_db_error(
            "Nie udało się połączyć z bazą Databricks Lakehouse lub pobrać listy obserwowanych gier. "
            "Jeśli SQL Warehouse był uśpiony, odczekaj chwilę i spróbuj ponownie.",
            exc,
        )
        if st.button("🔄 Spróbuj ponownie"):
            load_watched_games.clear()
            st.rerun()
        st.stop()

    if watched_df is not None and not watched_df.empty:
        # Jednorazowe wykrycie NOWYCH spadków cen na start sesji + zbiorczy zapis do Delta Lake
        if "price_drops_snapshot" not in st.session_state:
            drops_snapshot = {}
            needs_sync = False

            for _, row in watched_df.iterrows():
                curr_p = to_decimal(row["current_price"])
                seen_p = to_decimal(row["last_seen_price"])

                if curr_p is None:
                    continue
                if seen_p is None or curr_p != seen_p:
                    needs_sync = True
                if seen_p is not None and curr_p < seen_p:
                    drops_snapshot[int(row["app_id"])] = seen_p

            st.session_state.price_drops_snapshot = drops_snapshot
            if needs_sync:
                try:
                    sync_all_last_seen_prices()
                    load_watched_games.clear()
                except Exception as exc:
                    st.warning(
                        "⚠️ Nie udało się zsynchronizować ostatnich cen w bazie — "
                        "dane zostały wyświetlone bez zapisu stanu alertów."
                    )
                    with st.expander("Szczegóły techniczne błędu"):
                        st.code(f"{type(exc).__name__}: {exc}", language="text")

        # 1. METRYKI KPI I WERDYKT BUDŻETOWY (dokładna arytmetyka Decimal)
        priced_rows = []
        unpriced_names = []
        total_cost = Decimal("0.00")
        total_savings = Decimal("0.00")

        for _, row in watched_df.iterrows():
            curr_p = to_decimal(row["current_price"])
            sav_p = to_decimal(row["savings_pln"]) or Decimal("0.00")
            total_savings += sav_p
            if curr_p is not None:
                total_cost += curr_p
                priced_rows.append((row["name"], curr_p))
            else:
                unpriced_names.append(row["name"])

        remaining_budget = budget - total_cost

        if budget > Decimal("0.00"):
            if remaining_budget >= Decimal("0.00"):
                pct_left = (remaining_budget / budget) * Decimal("100")
                balance_delta = f"Zostaje {pct_left:.0f}% budżetu"
            else:
                pct_over = (abs(remaining_budget) / budget) * Decimal("100")
                balance_delta = f"-{pct_over:.0f}% ponad budżet"
        else:
            balance_delta = None

        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Twój budżet", f"{budget:.2f} PLN")
        col2.metric("Koszt obserwowanych gier", f"{total_cost:.2f} PLN")
        col3.metric("Bilans (Pozostało)", f"{remaining_budget:.2f} PLN", delta=balance_delta)
        col4.metric("Oszczędzasz na promocjach", f"{total_savings:.2f} PLN")

        if unpriced_names:
            st.caption(
                f"ℹ️ Tytuły bez dostępnej ceny w Steam (nieuwzględnione w sumie koszyka): "
                f"{', '.join(unpriced_names)}."
            )

        # Reset banera budżetowego, jeśli użytkownik zmienił budżet lub łączny koszt gier
        budget_state = (budget, total_cost)
        if st.session_state.get("last_budget_state") != budget_state:
            st.session_state.last_budget_state = budget_state
            st.session_state.hide_budget_banner = False

        if not st.session_state.hide_budget_banner:
            b_col, x_col = st.columns([18, 1], vertical_alignment="center")
            with b_col:
                if remaining_budget >= Decimal("0.00"):
                    st.success(
                        f"✅ **Stać Cię na wszystkie obserwowane gry!** "
                        f"Zostanie Ci jeszcze **{remaining_budget:.2f} PLN**."
                    )
                else:
                    st.error(f"❌ **Przekroczono budżet o {abs(remaining_budget):.2f} PLN!**")
            with x_col:
                if st.button("✕", key="close_budget_banner", help="Ukryj powiadomienie", width="stretch"):
                    st.session_state.hide_budget_banner = True
                    st.rerun()

        if remaining_budget < Decimal("0.00"):
            affordable = []
            running_sum = Decimal("0.00")
            paid_sorted = sorted(
                [(name, price) for name, price in priced_rows if price > Decimal("0.00")],
                key=lambda x: x[1],
            )
            for name, price in paid_sorted:
                if running_sum + price <= budget:
                    affordable.append(f"{name} ({price:.2f} PLN)")
                    running_sum += price

            if affordable:
                st.info(
                    f"💡 **W ramach budżetu ({budget:.2f} PLN) możesz kupić teraz:** "
                    + ", ".join(affordable)
                    + f" *(łącznie {running_sum:.2f} PLN)*."
                )

        # Baner 1 (trwały – wraca po odświeżeniu, można zamknąć na czas sesji)
        sale_names_list = [
            row["name"]
            for _, row in watched_df.iterrows()
            if (curr := to_decimal(row["current_price"])) is not None
            and (reg := to_decimal(row["regular_price"])) is not None
            and curr < reg
        ]
        if sale_names_list and not st.session_state.hide_sale_banner:
            b_col, x_col = st.columns([18, 1], vertical_alignment="center")
            b_col.success(
                f"🏷️ **Aktywne promocje na liście obserwowanych:** **{', '.join(sale_names_list)}**"
            )
            if x_col.button("✕", key="close_sale_banner", help="Ukryj powiadomienie", width="stretch"):
                st.session_state.hide_sale_banner = True
                st.rerun()

        # Baner 2 (sesyjny – zsynchronizowany przez last_seen_price): NOWE spadki od ostatniej wizyty
        drops_snapshot = st.session_state.price_drops_snapshot
        active_drops = watched_df[watched_df["app_id"].isin(drops_snapshot.keys())]
        if not active_drops.empty and not st.session_state.hide_drop_banner:
            drop_names = ", ".join(active_drops["name"].tolist())
            b_col, x_col = st.columns([18, 1], vertical_alignment="center")
            b_col.warning(f"🔥 **Nowa obniżka od ostatniej wizyty!** Staniały: **{drop_names}**")
            if x_col.button("✕", key="close_drop_banner", help="Ukryj powiadomienie", width="stretch"):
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
                curr_p = to_decimal(row["current_price"])
                reg_p = to_decimal(row["regular_price"])
                disc = int(row["discount_percent"]) if pd.notna(row["discount_percent"]) else 0
                is_on_sale = curr_p is not None and reg_p is not None and curr_p < reg_p

                seen_p = drops_snapshot.get(app_id)
                is_new_drop = curr_p is not None and seen_p is not None and curr_p < seen_p

                with col:
                    with st.container(border=True):
                        if row["header_image"]:
                            st.image(row["header_image"], width="stretch")

                        st.markdown(f"**{row['name']}**")

                        if is_new_drop:
                            diff = seen_p - curr_p
                            st.warning(
                                f"🔥 NOWA OBNIŻKA! (poprzednio {seen_p:.2f} PLN, -{diff:.2f} PLN)"
                            )

                        if is_on_sale:
                            promo_diff = reg_p - curr_p
                            st.success(f"🏷️ PRZECENA -{disc}%! Taniej o **{promo_diff:.2f} PLN**")

                        if curr_p is None:
                            st.markdown("Cena: **Brak ceny / Niedostępna**")
                        elif disc > 0 and reg_p is not None:
                            st.markdown(f"Cena: **{curr_p:.2f} PLN** ~~{reg_p:.2f} PLN~~")
                        else:
                            st.markdown(f"Cena: **{curr_p:.2f} PLN**")

                        st.caption(
                            f"Status: {row['deal_status']}  \n"
                            f"Ostatni odczyt: {str(row['updated_at'])[:16]}"
                        )

                        b1, b2 = st.columns(2)
                        if b1.button("📈 Wykres", key=f"w_chart_{app_id}", width="stretch"):
                            st.session_state.chart_game = {"app_id": app_id, "name": row["name"]}
                            st.rerun()
                        if b2.button("🗑️ Usuń", key=f"w_del_{app_id}", width="stretch"):
                            try:
                                remove_from_watchlist(app_id)
                                load_watched_games.clear()
                                st.rerun()
                            except Exception as exc:
                                show_db_error(
                                    f"Nie udało się usunąć gry „{row['name']}” z listy obserwowanych.",
                                    exc,
                                )
    else:
        st.info(
            "Wyszukaj i dodaj gry do obserwowanych w panelu bocznym, aby zasilić Lakehouse, "
            "monitorować ceny i sprawdzić swój budżet."
        )

# --- WIDOK WYKRESU CEN (ostatnie 30 dni z warstwy GOLD) ---
else:
    if st.button("← Powrót"):
        st.session_state.chart_game = None
        st.rerun()

    game_info = st.session_state.chart_game
    st.title(f"📈 Historia cen (30 dni): {game_info['name']}")

    try:
        with st.spinner("Pobieranie historii cen z warstwy Gold..."):
            history_df = load_price_history(game_info["app_id"], days=30)

        if not history_df.empty:
            c1, c2, c3 = st.columns(3)
            c1.metric("Najniższa cena (30 dni)", f"{history_df['price_pln'].min():.2f} PLN")
            c2.metric("Najwyższa cena (30 dni)", f"{history_df['price_pln'].max():.2f} PLN")
            c3.metric("Aktualna cena", f"{history_df['price_pln'].iloc[-1]:.2f} PLN")

            chart = (
                alt.Chart(history_df)
                .mark_line(interpolate="step-after", point=True)
                .encode(
                    x=alt.X("recorded_at_local:T", title="Data"),
                    y=alt.Y("price_pln:Q", title="Cena (PLN)", scale=alt.Scale(zero=False)),
                    tooltip=[
                        alt.Tooltip("recorded_at_local:T", title="Data", format="%Y-%m-%d %H:%M"),
                        alt.Tooltip("price_pln:Q", title="Cena (PLN)", format=".2f"),
                        alt.Tooltip("discount_percent:Q", title="Rabat (%)"),
                    ],
                )
                .interactive()
            )
            st.altair_chart(chart, width="stretch")

            with st.expander("Pokaż punkty zmian cen"):
                display_df = history_df.copy()
                display_df["recorded_at_local"] = display_df["recorded_at_local"].dt.strftime("%Y-%m-%d %H:%M")
                st.dataframe(display_df, width="stretch", hide_index=True)
        else:
            st.warning("Brak danych historycznych dla tej gry w warstwie Gold.")
    except Exception as exc:
        show_db_error(
            "Nie udało się pobrać historii cen z bazy Databricks. Spróbuj ponownie za chwilę.",
            exc,
        )
        if st.button("🔄 Spróbuj ponownie", key="retry_history"):
            load_price_history.clear()
            st.rerun()
