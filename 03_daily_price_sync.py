import json
import time
import requests
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from delta.tables import DeltaTable

CATALOG_SCHEMA = "workspace.steam_lakehouse"

# 1. Odczyt listy obserwowanych gier
games_df = spark.sql(f"SELECT DISTINCT app_id FROM {CATALOG_SCHEMA}.watched_games")
app_ids = [row["app_id"] for row in games_df.collect()]

print(f"Znaleziono {len(app_ids)} obserwowanych gier do aktualizacji cen.")

new_records = []
headers = {"User-Agent": "Mozilla/5.0"}

# 2. Pobieranie danych ze Steam Store API
for app_id in app_ids:
    try:
        url = f"https://store.steampowered.com/api/appdetails?appids={app_id}&cc=pl&l=polish"
        resp = requests.get(url, headers=headers, timeout=10)
        resp.raise_for_status()
        payload = resp.json().get(str(app_id), {})

        if payload.get("success") and "data" in payload:
            raw_json_str = json.dumps(payload["data"], ensure_ascii=False)
            new_records.append((int(app_id), raw_json_str))
            print(f"[OK] Pobrano aktualną cenę dla app_id={app_id}")
        else:
            print(f"[POMINIĘTO] Brak danych ze Steama dla app_id={app_id}")
    except Exception as e:
        print(f"[BŁĄD] Nie udało się pobrać app_id={app_id}: {e}")

    time.sleep(1.5)

# 3. Dopisanie nowych zrzutów do warstwy Bronze (append-only)
if new_records:
    schema = StructType([
        StructField("app_id", IntegerType(), False),
        StructField("raw_json", StringType(), False),
    ])
    df_to_insert = (
        spark.createDataFrame(new_records, schema=schema)
        .withColumn("ingested_at", F.current_timestamp())
    )
    df_to_insert.write.mode("append").saveAsTable(f"{CATALOG_SCHEMA}.bronze_steam_appdetails")
    print(f"Zapisano {len(new_records)} nowych rekordów do {CATALOG_SCHEMA}.bronze_steam_appdetails.")

    # 4. Transformacja Bronze -> Silver (MERGE INTO)
        # 4. Transformacja Bronze -> Silver (MERGE INTO w PySpark)
    raw = F.col("raw_json")
    is_free_expr = F.coalesce(F.get_json_object(raw, "$.is_free") == "true", F.lit(False))

    silver_updates_df = df_to_insert.select(
        F.col("app_id"),
        F.coalesce(F.get_json_object(raw, "$.name"), F.lit("Unknown")).alias("name"),
        is_free_expr.alias("is_free"),
        F.when(is_free_expr, F.lit("PLN"))
         .otherwise(F.coalesce(F.get_json_object(raw, "$.price_overview.currency"), F.lit("PLN")))
         .alias("currency"),
        F.when(is_free_expr, F.lit(0.0))
         .otherwise(F.coalesce(F.get_json_object(raw, "$.price_overview.initial").cast("double") / 100.0, F.lit(0.0)))
         .alias("initial_price_pln"),
        F.when(is_free_expr, F.lit(0.0))
         .otherwise(F.coalesce(F.get_json_object(raw, "$.price_overview.final").cast("double") / 100.0, F.lit(0.0)))
         .alias("final_price_pln"),
        F.when(is_free_expr, F.lit(0))
         .otherwise(F.coalesce(F.get_json_object(raw, "$.price_overview.discount_percent").cast("int"), F.lit(0)))
         .alias("discount_percent"),
        F.coalesce(F.get_json_object(raw, "$.header_image"), F.lit("")).alias("header_image"),
        F.col("ingested_at").alias("updated_at"),
    )

    silver_table = DeltaTable.forName(spark, f"{CATALOG_SCHEMA}.silver_games_catalog")
    (
        silver_table.alias("target")
        .merge(silver_updates_df.alias("source"), "target.app_id = source.app_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"Zaktualizowano {len(new_records)} rekordów w {CATALOG_SCHEMA}.silver_games_catalog.")
else:
    print("Brak nowych rekordów do zapisania.")