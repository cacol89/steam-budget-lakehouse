from db_manager import search_steam_games, ingest_game_to_lakehouse, get_gold_games_by_ids

# 1. Szukamy gry po nazwie (np. Wiedźmin 3)
results = search_steam_games("Witcher 3")
print("Wyniki wyszukiwania:", [(r['id'], r['name']) for r in results[:3]])

# 2. Pobieramy pierwszą znalezioną grę do naszego Lakehouse'u (Bronze -> Silver)
first_app_id = results[0]['id']
status = ingest_game_to_lakehouse(first_app_id)
print("Status ETL:", status)

# 3. Odczytujemy gotowy wynik z warstwy GOLD
df_gold = get_gold_games_by_ids([first_app_id])
display(df_gold)