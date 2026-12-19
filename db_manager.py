import os
import json
import requests
import pandas as pd
from databricks import sql
from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config

CATALOG_SCHEMA = "workspace.steam_lakehouse"


def get_connection():
    """Tworzy połączenie z Databricks SQL Warehouse (Streamlit Cloud, Databricks Apps lub Serverless)."""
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
    warehouse_id = os.getenv("DATABRICKS_WAREHOUSE_ID")
    if not warehouse_id:
        warehouses = list(WorkspaceClient().warehouses.list())
        if not warehouses:
            raise RuntimeError("Nie znaleziono żadnego SQL Warehouse w workspace.")
        warehouse_id = warehouses[0].id

    return sql.connect(
        server_hostname=cfg.host,
        http_path=f"/sql/1.0/warehouses/{warehouse_id}",
        credentials_provider=lambda: cfg.authenticate,
    )

def search_steam_games(query: str) -> list:
    """Wyszukuje gry po nazwie używając publicznego endpointu storesearch."""
    url = "https://store.steampowered.com/api/storesearch/"
    params = {"term": query, "l": "polish", "cc": "PL"}

    response = requests.get(url, params=params, timeout=10)
    if response.status_code == 200:
        return response.json().get("items", [])
    return []


def ingest_game_to_lakehouse(app_id: int, force_refresh: bool = False) -> dict:
    """
    Przepuszcza grę przez architekturę Lakehouse:
    1. Smart Cache (< 12h) w warstwie Silver.
    2. Zapis surowego JSON-a do warstwy Bronze.
    3. Oczyszczenie i MERGE INTO do warstwy Silver.
    """
    app_id = int(app_id)

    with get_connection() as conn:
        with conn.cursor() as cursor:
            if not force_refresh:
                cursor.execute(f"""
                    SELECT name, updated_at 
                    FROM {CATALOG_SCHEMA}.silver_games_catalog 
                    WHERE app_id = ? 
                      AND updated_at >= current_timestamp() - INTERVAL 12 HOURS
                """, (app_id,))
                cached = cursor.fetchone()

                if cached:
                    return {
                        "status": "cached",
                        "name": cached[0],
                        "message": "Dane pobrane z warstwy Silver (aktualizowane < 12h temu)."
                    }

            url = "https://store.steampowered.com/api/appdetails"
            params = {"appids": app_id, "cc": "pl", "l": "polish"}
            response = requests.get(url, params=params, timeout=10)
            data = response.json()

            if not data or not data.get(str(app_id), {}).get("success"):
                return {"status": "error", "message": f"Nie udało się pobrać danych dla AppID {app_id}."}

            game_data = data[str(app_id)]["data"]
            raw_json_str = json.dumps(game_data, ensure_ascii=False)

            cursor.execute(f"""
                INSERT INTO {CATALOG_SCHEMA}.bronze_steam_appdetails (app_id, raw_json, ingested_at)
                VALUES (?, ?, current_timestamp())
            """, (app_id, raw_json_str))

            is_free = bool(game_data.get("is_free", False))
            price_info = game_data.get("price_overview", {})

            initial_price = 0.0 if is_free else float(price_info.get("initial", 0)) / 100.0
            final_price = 0.0 if is_free else float(price_info.get("final", 0)) / 100.0
            discount = 0 if is_free else int(price_info.get("discount_percent", 0))
            currency = "PLN" if is_free else str(price_info.get("currency", "PLN"))
            name = str(game_data.get("name", "Unknown"))
            header_image = str(game_data.get("header_image", ""))

            cursor.execute(f"""
                MERGE INTO {CATALOG_SCHEMA}.silver_games_catalog AS target
                USING (
                    SELECT 
                        ? AS app_id,
                        ? AS name,
                        ? AS is_free,
                        ? AS currency,
                        ? AS initial_price_pln,
                        ? AS final_price_pln,
                        ? AS discount_percent,
                        ? AS header_image,
                        current_timestamp() AS updated_at
                ) AS source
                ON target.app_id = source.app_id
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """, (app_id, name, is_free, currency, initial_price, final_price, discount, header_image))

    return {
        "status": "ingested",
        "name": name,
        "message": "Pobrano ze Steam API -> zapisano w Bronze -> zaktualizowano w Silver."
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
            from_utc_timestamp(updated_at, 'Europe/Warsaw') AS updated_at
        FROM {CATALOG_SCHEMA}.gold_games_budget_view
        WHERE app_id IN ({placeholders})
    """
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, tuple(clean_ids))
            rows = cursor.fetchall()
            columns = [desc[0] for desc in cursor.description]
            return pd.DataFrame(rows, columns=columns)


def get_game_price_history(app_id: int, days: int = 30) -> pd.DataFrame:
    """Pobiera historię cen gry z ostatnich N dni bezpośrednio z warstwy BRONZE."""
    query = f"""
        SELECT 
            from_utc_timestamp(ingested_at, 'Europe/Warsaw') AS timestamp,
            CASE 
                WHEN get_json_object(raw_json, '$.is_free') = 'true' THEN 0.0
                ELSE COALESCE(CAST(get_json_object(raw_json, '$.price_overview.final') AS DOUBLE) / 100.0, 0.0)
            END AS price_pln,
            CASE 
                WHEN get_json_object(raw_json, '$.is_free') = 'true' THEN 0.0
                ELSE COALESCE(CAST(get_json_object(raw_json, '$.price_overview.initial') AS DOUBLE) / 100.0, 0.0)
            END AS regular_pln,
            COALESCE(CAST(get_json_object(raw_json, '$.price_overview.discount_percent') AS INT), 0) AS discount_percent
        FROM {CATALOG_SCHEMA}.bronze_steam_appdetails
        WHERE app_id = ?
          AND ingested_at >= current_timestamp() - INTERVAL {int(days)} DAYS
        ORDER BY ingested_at ASC
    """
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (int(app_id),))
            rows = cursor.fetchall()
            columns = [desc[0] for desc in cursor.description]
            df = pd.DataFrame(rows, columns=columns)

    if not df.empty:
        df["timestamp"] = pd.to_datetime(df["timestamp"])
        df["price_pln"] = df["price_pln"].astype(float)
        df["regular_pln"] = df["regular_pln"].astype(float)
        df["discount_percent"] = df["discount_percent"].astype(int)

    return df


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
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (int(app_id),))


def sync_all_last_seen_prices() -> None:
    """Zbiorczo wyrównuje last_seen_price do aktualnych cen z warstwy GOLD w jednej transakcji Delta."""
    query = f"""
        MERGE INTO {CATALOG_SCHEMA}.watched_games AS target
        USING {CATALOG_SCHEMA}.gold_games_budget_view AS source
        ON target.app_id = source.app_id
        WHEN MATCHED AND (
            target.last_seen_price IS NULL
            OR ABS(target.last_seen_price - source.current_price) > 0.001
        ) THEN
            UPDATE SET target.last_seen_price = source.current_price
    """
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query)


def remove_from_watchlist(app_id: int) -> None:
    """Usuwa grę z tabeli obserwowanych."""
    query = f"DELETE FROM {CATALOG_SCHEMA}.watched_games WHERE app_id = ?"
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (int(app_id),))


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
            from_utc_timestamp(g.updated_at, 'Europe/Warsaw') AS updated_at
        FROM {CATALOG_SCHEMA}.watched_games w
        JOIN {CATALOG_SCHEMA}.gold_games_budget_view g
          ON w.app_id = g.app_id
        ORDER BY w.added_at DESC
    """
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query)
            rows = cursor.fetchall()
            columns = [desc[0] for desc in cursor.description]
            return pd.DataFrame(rows, columns=columns)