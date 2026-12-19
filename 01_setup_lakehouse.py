CATALOG = "workspace"
SCHEMA = "steam_lakehouse"
APP_PRINCIPAL = "`f81ad46c-61f3-4ab0-a2fc-645ddb1b6821`"

ddl_statements = [
    # 0. Konfiguracja przestrzeni nazw w Unity Catalog
    f"USE CATALOG {CATALOG}",
    f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}",
    f"USE SCHEMA {SCHEMA}",

    # 1. WARSTWA BRONZE: Surowe dane JSON z API Steama (historia zapytań)
    """
    CREATE TABLE IF NOT EXISTS bronze_steam_appdetails (
        app_id INT,
        raw_json STRING,
        ingested_at TIMESTAMP
    ) USING DELTA
    """,

    # 2. WARSTWA SILVER: Oczyszczony katalog gier i aktualne ceny w PLN
    """
    CREATE TABLE IF NOT EXISTS silver_games_catalog (
        app_id INT,
        name STRING,
        is_free BOOLEAN,
        currency STRING,
        initial_price_pln DOUBLE,
        final_price_pln DOUBLE,
        discount_percent INT,
        header_image STRING,
        updated_at TIMESTAMP
    ) USING DELTA
    """,

    # 3. WARSTWA GOLD: Widok biznesowy pod aplikację budżetową
    """
    CREATE OR REPLACE VIEW gold_games_budget_view AS
    SELECT
        app_id,
        name,
        final_price_pln AS current_price,
        initial_price_pln AS regular_price,
        ROUND(GREATEST(initial_price_pln - final_price_pln, 0.0), 2) AS savings_pln,
        discount_percent,
        CASE
            WHEN is_free = true THEN 'Darmowa'
            WHEN discount_percent >= 50 THEN 'Super okazja (-50% lub więcej)'
            WHEN discount_percent > 0 THEN 'W promocji'
            ELSE 'Cena regularna'
        END AS deal_status,
        header_image,
        updated_at
    FROM silver_games_catalog
    """,

    # 4. TABELA OPERACYJNA: Stan obserwowanych gier i próg alertów cenowych
    """
    CREATE TABLE IF NOT EXISTS watched_games (
        app_id BIGINT,
        last_seen_price DOUBLE,
        added_at TIMESTAMP
    ) USING DELTA
    """,

    # 5. UPRAWNIENIA (RBAC w Unity Catalog dla aplikacji Databricks Apps)
    f"GRANT USE CATALOG ON CATALOG {CATALOG} TO {APP_PRINCIPAL}",
    f"GRANT USE SCHEMA ON SCHEMA {CATALOG}.{SCHEMA} TO {APP_PRINCIPAL}",
    f"GRANT SELECT, MODIFY ON SCHEMA {CATALOG}.{SCHEMA} TO {APP_PRINCIPAL}",
]

for stmt in ddl_statements:
    spark.sql(stmt)

print(f"Inicjalizacja Lakehouse ({CATALOG}.{SCHEMA}) zakończona pomyślnie.")
