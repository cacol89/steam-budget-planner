import os
import time
from contextlib import contextmanager
from typing import Optional

import pandas as pd
import requests
from databricks import sql
from databricks.sdk.core import Config

from lakehouse_pipeline import (
    MAX_APP_ID,
    STEAM_COUNTRY_CODE,
    STEAM_HEADERS,
    STEAM_STORESEARCH_URL,
    STEAM_TIMEOUT_SECONDS,
    bronze_insert_sql,
    bronze_insert_values,
    build_catalog_merge_sql,
    build_history_merge_sql,
    extract_game_name,
    fetch_steam_appdetails,
    run_with_retry,
    validate_identifier_path,
)

CATALOG_SCHEMA = validate_identifier_path(
    os.getenv("LAKEHOUSE_CATALOG_SCHEMA", "workspace.steam_lakehouse"), expected_parts=2
)
CONNECTION_TTL_SECONDS = 300
SMART_CACHE_HOURS = 12


def _is_streamlit_runtime() -> bool:
    """Sprawdza, czy kod działa w aktywnym kontekście serwera Streamlit."""
    try:
        from streamlit.runtime.scriptrunner import get_script_run_ctx
        return get_script_run_ctx() is not None
    except Exception:
        return False


def _resolve_warehouse_id() -> str:
    """Zwraca ID SQL Warehouse z jawnej konfiguracji (zmienna DATABRICKS_WAREHOUSE_ID)."""
    warehouse_id = os.getenv("DATABRICKS_WAREHOUSE_ID", "").strip()
    if not warehouse_id:
        raise RuntimeError(
            "Brak zmiennej środowiskowej DATABRICKS_WAREHOUSE_ID. W Databricks Apps dodaj zasób "
            "SQL Warehouse o kluczu 'sql-warehouse' (app.yaml -> valueFrom), a w notebooku ustaw "
            "os.environ['DATABRICKS_WAREHOUSE_ID'] przed importem db_manager."
        )
    return warehouse_id


def _create_raw_connection():
    """Tworzy nowe połączenie z Databricks SQL Warehouse (Streamlit Cloud, Databricks Apps lub notebook)."""
    try:
        import streamlit as st
        if "DATABRICKS_TOKEN" in st.secrets:
            return sql.connect(
                server_hostname=st.secrets["DATABRICKS_HOST"],
                http_path=st.secrets["DATABRICKS_HTTP_PATH"],
                access_token=st.secrets["DATABRICKS_TOKEN"],
            )
    except Exception:
        pass

    cfg = Config()
    warehouse_id = _resolve_warehouse_id()

    return sql.connect(
        server_hostname=cfg.host,
        http_path=f"/sql/1.0/warehouses/{warehouse_id}",
        credentials_provider=lambda: cfg.authenticate,
    )


def _get_session_streamlit_connection():
    """
    Zwraca połączenie z SQL Warehouse dedykowane wyłącznie dla bieżącej sesji Streamlit.
    Unika współdzielenia jednego obiektu połączenia między wątkami/użytkownikami.
    """
    import streamlit as st

    now = time.monotonic()
    conn = st.session_state.get("_db_conn")
    created_at = st.session_state.get("_db_conn_created_at", 0.0)

    is_expired = (now - created_at) >= CONNECTION_TTL_SECONDS
    is_closed = conn is None or not getattr(conn, "open", True)

    if is_closed or is_expired:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        conn = _create_raw_connection()
        st.session_state["_db_conn"] = conn
        st.session_state["_db_conn_created_at"] = now

    return conn


@contextmanager
def get_cursor():
    """
    Kontekst kursora bazodanowego:
    - w Streamlit używa dedykowanego połączenia per sesja (z auto-czyszczeniem po błędzie),
    - poza Streamlit (np. notebook testowy) otwiera i bezpiecznie zamyka sesję po użyciu.
    """
    if _is_streamlit_runtime():
        import streamlit as st
        conn = _get_session_streamlit_connection()
        try:
            with conn.cursor() as cursor:
                yield cursor
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            st.session_state.pop("_db_conn", None)
            st.session_state.pop("_db_conn_created_at", None)
            raise
    else:
        with _create_raw_connection() as conn:
            with conn.cursor() as cursor:
                yield cursor


def _execute(cursor, query: str, params: Optional[tuple] = None, retry: bool = True) -> None:
    """
    Wykonuje zapytanie; dla operacji idempotentnych (MERGE/DELETE) ponawia je przy konfliktach
    współbieżnych zapisów Delta Lake (np. równoległy dzienny job i aplikacja).
    """
    def action():
        if params is None:
            cursor.execute(query)
        else:
            cursor.execute(query, params)

    if retry:
        run_with_retry(action)
    else:
        action()


def _fetch_dataframe(query: str, params: Optional[tuple] = None) -> pd.DataFrame:
    with get_cursor() as cursor:
        _execute(cursor, query, params, retry=False)
        rows = cursor.fetchall()
        columns = [desc[0] for desc in cursor.description]
        return pd.DataFrame(rows, columns=columns)


def search_steam_games(query: str) -> list:
    """Wyszukuje gry po nazwie używając publicznego endpointu storesearch."""
    params = {"term": query, "l": "polish", "cc": STEAM_COUNTRY_CODE.upper()}

    try:
        response = requests.get(
            STEAM_STORESEARCH_URL,
            params=params,
            headers=STEAM_HEADERS,
            timeout=STEAM_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        return response.json().get("items", [])
    except (requests.RequestException, ValueError):
        return []


def ingest_game_to_lakehouse(app_id: int, force_refresh: bool = False) -> dict:
    """
    Przepuszcza grę przez architekturę Lakehouse (samonaprawiający się przepływ Bronze -> Silver):
    1. Smart Cache (< 12h) w warstwie Silver.
    2. Zapis surowej odpowiedzi Steam API do Bronze – także odpowiedzi nieudanej (audyt).
    3. MERGE wszystkich brakujących migawek gry z Bronze do silver_price_history.
    4. MERGE najnowszego stanu gry z silver_price_history do silver_games_catalog.
    Kroki 3–4 korzystają z tej samej logiki co dzienny job (lakehouse_pipeline.py).
    """
    try:
        app_id = int(app_id)
    except (TypeError, ValueError):
        return {"status": "error", "message": f"Nieprawidłowy identyfikator AppID: {app_id}."}
    if not 0 < app_id <= MAX_APP_ID:
        return {"status": "error", "message": f"Nieprawidłowy identyfikator AppID: {app_id}."}

    with get_cursor() as cursor:
        if not force_refresh:
            _execute(
                cursor,
                f"""
                SELECT name, updated_at
                FROM {CATALOG_SCHEMA}.silver_games_catalog
                WHERE app_id = ?
                  AND updated_at >= current_timestamp() - INTERVAL {SMART_CACHE_HOURS} HOURS
                """,
                (app_id,),
                retry=False,
            )
            cached = cursor.fetchone()
            if cached:
                return {
                    "status": "cached",
                    "name": cached[0],
                    "message": f"Dane pobrane z warstwy Silver (aktualizowane < {SMART_CACHE_HOURS}h temu).",
                }

        record = fetch_steam_appdetails(app_id)

        # Krok 1: Zapis do Bronze (append-only). Bez ponawiania – zwykły INSERT nie jest idempotentny,
        # a dopisywanie nowych plików nie powoduje konfliktów współbieżności w Delta Lake.
        _execute(cursor, bronze_insert_sql(CATALOG_SCHEMA), bronze_insert_values(record), retry=False)

        if not record["success"]:
            return {
                "status": "error",
                "message": (
                    f"Nie udało się pobrać danych dla AppID {app_id}: {record['error_message']} "
                    "Odpowiedź została zarchiwizowana w warstwie Bronze."
                ),
            }

        # Krok 2: Samonaprawiająca się transformacja Bronze -> Silver History (zawężona do tej gry)
        _execute(cursor, build_history_merge_sql(CATALOG_SCHEMA, "app_id = ?"), (app_id,))

        # Krok 3: Aktualizacja bieżącego katalogu Silver wyłącznie dla nowszego odczytu
        _execute(cursor, build_catalog_merge_sql(CATALOG_SCHEMA, "app_id = ?"), (app_id,))

    return {
        "status": "ingested",
        "name": extract_game_name(record),
        "message": "Pobrano ze Steam API -> zapisano w Bronze -> przetworzono do Silver.",
    }


def get_gold_games_by_ids(app_ids: list) -> pd.DataFrame:
    """Pobiera wybrane gry z widoku biznesowego warstwy GOLD."""
    if not app_ids:
        return pd.DataFrame()

    clean_ids = [int(i) for i in app_ids]
    placeholders = ", ".join(["?"] * len(clean_ids))
    query = f"""
        SELECT
            app_id,
            name,
            current_price,
            regular_price,
            savings_pln,
            discount_percent,
            deal_status,
            header_image,
            convert_timezone('Europe/Warsaw', updated_at) AS updated_at
        FROM {CATALOG_SCHEMA}.gold_games_budget_view
        WHERE app_id IN ({placeholders})
    """
    return _fetch_dataframe(query, tuple(clean_ids))


def get_game_price_history(app_id: int, days: int = 30) -> pd.DataFrame:
    """Pobiera oczyszczoną historię cen gry z ostatnich N dni z widoku warstwy GOLD."""
    safe_days = max(1, int(days))
    query = f"""
        SELECT
            recorded_at_local,
            price_pln,
            regular_pln,
            discount_percent
        FROM {CATALOG_SCHEMA}.gold_price_history_view
        WHERE app_id = ?
          AND recorded_at_utc >= current_timestamp() - INTERVAL {safe_days} DAYS
        ORDER BY recorded_at_utc ASC
    """
    df = _fetch_dataframe(query, (int(app_id),))

    if not df.empty:
        df["recorded_at_local"] = pd.to_datetime(df["recorded_at_local"])
        df["price_pln"] = df["price_pln"].astype(float)
        df["regular_pln"] = df["regular_pln"].astype(float)
        df["discount_percent"] = df["discount_percent"].astype(int)

    return df


# --- Tabela operacyjna watched_games ---
# Świadome założenie: aplikacja jednoużytkownikowa – jedna wspólna lista obserwowanych gier.

def add_to_watchlist(app_id: int) -> None:
    """Dodaje grę do obserwowanych, zapisując jej aktualną cenę z warstwy GOLD jako last_seen_price."""
    query = f"""
        MERGE INTO {CATALOG_SCHEMA}.watched_games AS target
        USING (
            SELECT app_id, current_price
            FROM {CATALOG_SCHEMA}.gold_games_budget_view
            WHERE app_id = ?
        ) AS source
        ON target.app_id = source.app_id
        WHEN NOT MATCHED THEN
            INSERT (app_id, last_seen_price, added_at)
            VALUES (source.app_id, source.current_price, current_timestamp())
    """
    with get_cursor() as cursor:
        _execute(cursor, query, (int(app_id),))


def sync_all_last_seen_prices() -> None:
    """Zbiorczo wyrównuje last_seen_price do aktualnych cen z warstwy GOLD w jednej transakcji Delta."""
    query = f"""
        MERGE INTO {CATALOG_SCHEMA}.watched_games AS target
        USING {CATALOG_SCHEMA}.gold_games_budget_view AS source
        ON target.app_id = source.app_id
        WHEN MATCHED AND source.current_price IS NOT NULL AND (
            target.last_seen_price IS NULL
            OR target.last_seen_price <> source.current_price
        ) THEN
            UPDATE SET target.last_seen_price = source.current_price
    """
    with get_cursor() as cursor:
        _execute(cursor, query)


def remove_from_watchlist(app_id: int) -> None:
    """Usuwa grę z tabeli obserwowanych (historia cen w Bronze/Silver pozostaje nienaruszona)."""
    query = f"DELETE FROM {CATALOG_SCHEMA}.watched_games WHERE app_id = ?"
    with get_cursor() as cursor:
        _execute(cursor, query, (int(app_id),))


def get_watched_games_with_alerts() -> pd.DataFrame:
    """Pobiera obserwowane gry, łącząc tabelę operacyjną watched_games z widokiem warstwy GOLD."""
    query = f"""
        SELECT
            w.app_id,
            g.name,
            g.header_image,
            g.current_price,
            g.regular_price,
            g.discount_percent,
            g.savings_pln,
            g.deal_status,
            w.last_seen_price,
            convert_timezone('Europe/Warsaw', g.updated_at) AS updated_at
        FROM {CATALOG_SCHEMA}.watched_games w
        JOIN {CATALOG_SCHEMA}.gold_games_budget_view g
          ON w.app_id = g.app_id
        ORDER BY w.added_at DESC
    """
    return _fetch_dataframe(query)
