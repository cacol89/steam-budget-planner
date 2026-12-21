"""
Wspólna logika przepływu danych Steam API -> Bronze -> Silver.

Ten moduł jest JEDYNYM miejscem, w którym zdefiniowano:
  * pobieranie danych ze Steam Store API i budowę rekordu warstwy Bronze,
  * instrukcje MERGE Bronze -> Silver (historia) oraz Silver (historia) -> Silver (katalog),
  * politykę ponawiania operacji przy konfliktach współbieżnych zapisów Delta Lake.

Korzystają z niego zarówno aplikacja (db_manager.py – przez SQL Warehouse), jak i zadanie
wsadowe (03_daily_price_sync.py – przez Spark), więc zmiana logiki transformacji wymaga
edycji tylko tego pliku. Moduł celowo zależy wyłącznie od biblioteki standardowej i `requests`,
dzięki czemu można go importować zarówno w aplikacji, jak i w notebooku/jobie Databricks.
"""

import json
import logging
import os
import random
import re
import time
import uuid
from typing import Any, Callable, TypeVar

import requests

logger = logging.getLogger(__name__)

T = TypeVar("T")

STEAM_APPDETAILS_URL = "https://store.steampowered.com/api/appdetails"
STEAM_STORESEARCH_URL = "https://store.steampowered.com/api/storesearch/"
STEAM_HEADERS = {"User-Agent": "Mozilla/5.0"}
STEAM_TIMEOUT_SECONDS = 10
STEAM_COUNTRY_CODE = "pl"
STEAM_LANGUAGE = "polish"

# Zakres typu INT w tabelach Delta
MAX_APP_ID = 2_147_483_647

# Kolumny rekordu Bronze w kolejności zapisu (ingested_at nadaje silnik w momencie zapisu)
BRONZE_COLUMNS = (
    "ingestion_id",
    "app_id",
    "source_endpoint",
    "request_params",
    "http_status",
    "success",
    "raw_response",
    "error_message",
)

_IDENTIFIER_PATH = re.compile(r"^[A-Za-z0-9_]+(\.[A-Za-z0-9_]+)*$")


# ---------------------------------------------------------------------------
# Parametry i walidacja
# ---------------------------------------------------------------------------

def read_param(name: str, env_name: str, default: str = "", dbutils: Any = None) -> str:
    """
    Odczytuje parametr w kolejności: widget/parametr joba Databricks -> zmienna środowiskowa -> domyślna.
    `dbutils` przekazuje się z notebooka jako `globals().get("dbutils")` (poza Databricks: None).
    """
    if dbutils is not None:
        try:
            dbutils.widgets.text(name, "")
            value = dbutils.widgets.get(name)
            if value and value.strip():
                return value.strip()
        except Exception:
            pass
    env_value = os.getenv(env_name, "")
    return env_value.strip() if env_value.strip() else default


def validate_identifier_path(value: str, expected_parts: int) -> str:
    """Chroni przed wstrzyknięciem SQL w nazwach katalogu/schematu wstawianych do zapytań."""
    value = (value or "").strip()
    if not _IDENTIFIER_PATH.fullmatch(value) or len(value.split(".")) != expected_parts:
        raise ValueError(
            f"Nieprawidłowa nazwa obiektu: '{value}'. Oczekiwano {expected_parts} członów "
            "złożonych z liter, cyfr i podkreśleń, rozdzielonych kropką."
        )
    return value


# ---------------------------------------------------------------------------
# Źródło danych: Steam Store API -> rekord Bronze
# ---------------------------------------------------------------------------

def fetch_steam_appdetails(app_id: int) -> dict:
    """
    Pobiera szczegóły gry ze Steam Store API i ZAWSZE zwraca rekord gotowy do zapisu w Bronze –
    również dla odpowiedzi nieudanych (błąd sieci, HTTP != 200, success=false). Dzięki temu Bronze
    jest pełnym, audytowalnym zapisem wszystkiego, co zwróciło źródło. Filtrowanie odbywa się w Silver.
    """
    params = {"appids": int(app_id), "cc": STEAM_COUNTRY_CODE, "l": STEAM_LANGUAGE}
    record = {
        "ingestion_id": str(uuid.uuid4()),
        "app_id": int(app_id),
        "source_endpoint": STEAM_APPDETAILS_URL,
        "request_params": json.dumps(params, sort_keys=True),
        "http_status": None,
        "success": False,
        "raw_response": None,
        "error_message": None,
    }

    try:
        response = requests.get(
            STEAM_APPDETAILS_URL,
            params=params,
            headers=STEAM_HEADERS,
            timeout=STEAM_TIMEOUT_SECONDS,
        )
    except requests.RequestException as exc:
        record["error_message"] = f"Błąd sieci: {type(exc).__name__}: {exc}"
        return record

    record["http_status"] = int(response.status_code)
    # Surowa treść odpowiedzi zapisywana w niezmienionej postaci
    record["raw_response"] = response.text

    if response.status_code != 200:
        record["error_message"] = f"Steam API zwróciło HTTP {response.status_code}."
        return record

    try:
        payload = response.json()
    except ValueError:
        record["error_message"] = "Odpowiedź Steam API nie jest poprawnym dokumentem JSON."
        return record

    app_payload = payload.get(str(app_id)) if isinstance(payload, dict) else None
    if not isinstance(app_payload, dict) or app_payload.get("success") is not True:
        record["error_message"] = (
            "Steam API zwróciło success=false (gra nie istnieje lub jest niedostępna w regionie PL)."
        )
        return record

    if not isinstance(app_payload.get("data"), dict):
        record["error_message"] = "Brak sekcji 'data' w odpowiedzi Steam API."
        return record

    record["success"] = True
    return record


def extract_game_name(record: dict) -> str:
    """Wyciąga nazwę gry z surowej odpowiedzi zapisanej w rekordzie Bronze."""
    try:
        payload = json.loads(record["raw_response"])
        name = payload[str(record["app_id"])]["data"].get("name")
        return str(name).strip() or "Unknown"
    except (TypeError, ValueError, KeyError, AttributeError):
        return "Unknown"


def bronze_insert_sql(catalog_schema: str) -> str:
    """INSERT pojedynczego rekordu do Bronze (parametry pozycyjne `?`) – używany przez aplikację."""
    columns = ", ".join(BRONZE_COLUMNS)
    placeholders = ", ".join(["?"] * len(BRONZE_COLUMNS))
    return f"""
        INSERT INTO {catalog_schema}.bronze_steam_appdetails ({columns}, ingested_at)
        VALUES ({placeholders}, current_timestamp())
    """


def bronze_insert_values(record: dict) -> tuple:
    return tuple(record[column] for column in BRONZE_COLUMNS)


# ---------------------------------------------------------------------------
# Transformacje Bronze -> Silver (jedno źródło prawdy dla aplikacji i joba)
# ---------------------------------------------------------------------------

def build_history_merge_sql(catalog_schema: str, source_filter: str) -> str:
    """
    Bronze (przez silver_parsed_staging_view) -> silver_price_history.

    MERGE jest insert-only i idempotentny: dopisuje wyłącznie migawki, których jeszcze nie ma
    w historii, więc ponowne uruchomienie nadrabia zaległości po awarii (samonaprawa).
    `source_filter` (predykat na kolumnach widoku, np. `app_id = ?` albo okno czasowe na
    `recorded_at`) ogranicza skan Bronze, aby koszt nie rósł wraz z rozmiarem całej tabeli.
    Deterministyczny tie-breaker (`ingestion_id`) gwarantuje powtarzalny wybór rekordu
    przy ewentualnych duplikatach (app_id, recorded_at).
    """
    return f"""
        MERGE INTO {catalog_schema}.silver_price_history AS target
        USING (
            SELECT
                ingestion_id,
                app_id,
                name,
                is_free,
                currency,
                initial_price_pln,
                final_price_pln,
                discount_percent,
                header_image,
                recorded_at
            FROM (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY app_id, recorded_at
                        ORDER BY ingestion_id
                    ) AS rn
                FROM {catalog_schema}.silver_parsed_staging_view
                WHERE {source_filter}
            )
            WHERE rn = 1
        ) AS source
        ON target.app_id = source.app_id AND target.recorded_at = source.recorded_at
        WHEN NOT MATCHED THEN
            INSERT (
                ingestion_id, app_id, name, is_free, currency,
                initial_price_pln, final_price_pln, discount_percent,
                header_image, recorded_at
            )
            VALUES (
                source.ingestion_id, source.app_id, source.name, source.is_free, source.currency,
                source.initial_price_pln, source.final_price_pln, source.discount_percent,
                source.header_image, source.recorded_at
            )
    """


def build_catalog_merge_sql(catalog_schema: str, source_filter: str) -> str:
    """
    silver_price_history -> silver_games_catalog (SCD Type 1).

    Dla każdej gry wybierany jest najnowszy odczyt (tie-breaker: ingestion_id), a katalog jest
    aktualizowany wyłącznie wtedy, gdy odczyt jest nowszy od zapisanego – starsze dane nigdy
    nie nadpisują nowszych. `source_filter` działa na kolumnach silver_price_history.
    """
    return f"""
        MERGE INTO {catalog_schema}.silver_games_catalog AS target
        USING (
            SELECT
                app_id,
                name,
                is_free,
                currency,
                initial_price_pln,
                final_price_pln,
                discount_percent,
                header_image,
                recorded_at AS updated_at
            FROM (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY app_id
                        ORDER BY recorded_at DESC, ingestion_id DESC
                    ) AS rn
                FROM {catalog_schema}.silver_price_history
                WHERE {source_filter}
            )
            WHERE rn = 1
        ) AS source
        ON target.app_id = source.app_id
        WHEN MATCHED AND source.updated_at > target.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """


# ---------------------------------------------------------------------------
# Współbieżność: ponawianie przy konfliktach zapisów Delta Lake
# ---------------------------------------------------------------------------

def is_concurrent_write_conflict(exc: BaseException) -> bool:
    """
    Rozpoznaje konflikty optymistycznej kontroli współbieżności Delta Lake
    (np. DELTA_CONCURRENT_APPEND, ConcurrentAppendException, ConcurrentDeleteReadException).
    """
    return "CONCURRENT" in f"{type(exc).__name__}: {exc}".upper()


def run_with_retry(
    action: Callable[[], T],
    max_attempts: int = 4,
    base_delay_seconds: float = 1.0,
) -> T:
    """
    Wykonuje operację, ponawiając ją z wykładniczym opóźnieniem (exponential backoff + jitter)
    wyłącznie przy konfliktach współbieżnych zapisów. Należy używać tylko dla operacji
    idempotentnych (MERGE, DELETE) – nie dla zwykłych INSERT do Bronze.
    """
    for attempt in range(1, max_attempts + 1):
        try:
            return action()
        except Exception as exc:
            if attempt >= max_attempts or not is_concurrent_write_conflict(exc):
                raise
            delay = base_delay_seconds * (2 ** (attempt - 1)) + random.uniform(0, 0.5)
            logger.warning(
                "Konflikt współbieżnego zapisu Delta (próba %s/%s) – ponawiam za %.1f s.",
                attempt,
                max_attempts,
                delay,
            )
            time.sleep(delay)
    raise RuntimeError("Nieosiągalne: pętla ponawiania zakończyła się bez wyniku.")
