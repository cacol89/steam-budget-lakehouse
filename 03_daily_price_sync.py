import json
import time
import requests
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType, StringType

CATALOG_SCHEMA = "workspace.steam_lakehouse"

# 1. Pobranie listy obserwowanych gier
games_df = spark.sql(f"SELECT DISTINCT app_id FROM {CATALOG_SCHEMA}.watched_games")
app_ids = [row["app_id"] for row in games_df.collect()]

print(f"Znaleziono {len(app_ids)} obserwowanych gier do aktualizacji cen.")

new_records = []
headers = {"User-Agent": "Mozilla/5.0"}

# 2. Pobranie aktualnych cen ze Steam API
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

# 3. Dopisanie nowych zrzutów do warstwy Bronze
if new_records:
    schema = StructType([
        StructField("app_id", LongType(), False),
        StructField("raw_json", StringType(), False),
    ])
    df_to_insert = (
        spark.createDataFrame(new_records, schema=schema)
        .withColumn("ingested_at", F.current_timestamp())
    )
    df_to_insert.write.mode("append").saveAsTable(f"{CATALOG_SCHEMA}.bronze_steam_appdetails")
    print(f"Zapisano {len(new_records)} nowych rekordów do {CATALOG_SCHEMA}.bronze_steam_appdetails.")
else:
    print("Brak nowych rekordów do zapisania.")