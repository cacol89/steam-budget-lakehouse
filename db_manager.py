import os
import json
import requests
import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

CATALOG_SCHEMA = "workspace.steam_lakehouse"

def get_connection():
    """Tworzy połączenie z Databricks SQL Warehouse (Streamlit Cloud lub Databricks Apps)."""
    if "DATABRICKS_TOKEN" in st.secrets:
        return sql.connect(
            server_hostname=st.secrets["DATABRICKS_HOST"],
            http_path=st.secrets["DATABRICKS_HTTP_PATH"],
            access_token=st.secrets["DATABRICKS_TOKEN"],
        )

    cfg = Config()
    warehouse_id = os.getenv("DATABRICKS_WAREHOUSE_ID")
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
    """Dodaje grę do obserwowanych, zapisując jej aktualną cenę jako last_seen_price."""
    query = f"""
        MERGE INTO {CATALOG_SCHEMA}.watched_games AS target
        USING (
            SELECT
                app_id,
                CASE 
                    WHEN get_json_object(raw_json, '$.is_free') = 'true' THEN 0.0
                    ELSE COALESCE(CAST(get_json_object(raw_json, '$.price_overview.final') AS DOUBLE) / 100.0, 0.0)
                END AS current_price
            FROM {CATALOG_SCHEMA}.bronze_steam_appdetails
            WHERE app_id = ?
            ORDER BY ingested_at DESC
            LIMIT 1
        ) AS source
        ON target.app_id = source.app_id
        WHEN NOT MATCHED THEN
            INSERT (app_id, last_seen_price, added_at)
            VALUES (source.app_id, source.current_price, current_timestamp())
    """
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (int(app_id),))


def update_last_seen_price(app_id: int, new_price: float) -> None:
    """Aktualizuje ostatnio widzianą cenę gry (np. po kliknięciu 'OK' na alercie)."""
    query = f"UPDATE {CATALOG_SCHEMA}.watched_games SET last_seen_price = ? WHERE app_id = ?"
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (float(new_price), int(app_id)))


def remove_from_watchlist(app_id: int) -> None:
    """Usuwa grę z tabeli obserwowanych."""
    query = f"DELETE FROM {CATALOG_SCHEMA}.watched_games WHERE app_id = ?"
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query, (int(app_id),))


def get_watched_games_with_alerts() -> pd.DataFrame:
    """Pobiera obserwowane gry z pełnymi danymi cenowymi, statusem okazji i last_seen_price."""
    query = f"""
        WITH latest_bronze AS (
            SELECT
                app_id,
                get_json_object(raw_json, '$.name') AS name,
                get_json_object(raw_json, '$.header_image') AS header_image,
                CASE 
                    WHEN get_json_object(raw_json, '$.is_free') = 'true' THEN 0.0
                    ELSE COALESCE(CAST(get_json_object(raw_json, '$.price_overview.final') AS DOUBLE) / 100.0, 0.0)
                END AS current_price,
                CASE 
                    WHEN get_json_object(raw_json, '$.is_free') = 'true' THEN 0.0
                    ELSE COALESCE(CAST(get_json_object(raw_json, '$.price_overview.initial') AS DOUBLE) / 100.0, 0.0)
                END AS regular_price,
                CASE
                    WHEN get_json_object(raw_json, '$.is_free') = 'true' THEN 0
                    ELSE COALESCE(CAST(get_json_object(raw_json, '$.price_overview.discount_percent') AS INT), 0)
                END AS discount_percent,
                (get_json_object(raw_json, '$.is_free') = 'true') AS is_free,
                ingested_at,
                ROW_NUMBER() OVER (PARTITION BY app_id ORDER BY ingested_at DESC) AS rn
            FROM {CATALOG_SCHEMA}.bronze_steam_appdetails
        )
        SELECT
            w.app_id,
            b.name,
            b.header_image,
            b.current_price,
            b.regular_price,
            b.discount_percent,
            ROUND(GREATEST(b.regular_price - b.current_price, 0.0), 2) AS savings_pln,
            CASE
                WHEN b.is_free THEN 'Darmowa (Free to Play)'
                WHEN b.discount_percent >= 50 THEN 'Super okazja (-50% lub więcej)'
                WHEN b.discount_percent > 0 THEN 'Promocja'
                ELSE 'Cena regularna'
            END AS deal_status,
            w.last_seen_price,
            from_utc_timestamp(b.ingested_at, 'Europe/Warsaw') AS updated_at
        FROM {CATALOG_SCHEMA}.watched_games w
        JOIN latest_bronze b ON w.app_id = b.app_id AND b.rn = 1
        ORDER BY w.added_at DESC
    """
    with get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(query)
            rows = cursor.fetchall()
            columns = [desc[0] for desc in cursor.description]
            return pd.DataFrame(rows, columns=columns)