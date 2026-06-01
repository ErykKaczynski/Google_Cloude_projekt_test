import requests

def get_coordinates(city):
    url = "https://geocoding-api.open-meteo.com/v1/search"
    params = {"name": city, "count": 1, "language": "en", "format": "json", "countryCode": "PL"}
    resp = requests.get(url, params=params, timeout=10)
    resp.raise_for_status()
    results = resp.json().get("results")
    if not results:
        return None
    top = results[0]
    return top["latitude"], top["longitude"]

import time

def get_weather(lat, lon, date, retries=3):
    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": lat,
        "longitude": lon,
        "start_date": date,
        "end_date": date,
        "hourly": "temperature_2m",
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,sunrise,sunset",
        "timezone": "auto",
    }
    for attempt in range(retries):
        try:
            resp = requests.get(url, params=params, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except requests.exceptions.ConnectionError:
            if attempt < retries - 1:
                time.sleep(2)        # poczekaj i spróbuj ponownie
                continue
            raise                    # po wyczerpaniu prób — przekaż dalej

import statistics

def parse_weather(city, date, data):
    daily = data["daily"]
    hourly = data["hourly"]

    # średnia liczona z godzinowych, bo archiwum nie zwraca temperature_2m_mean
    temps = [t for t in hourly["temperature_2m"] if t is not None]
    temp_mean = round(statistics.mean(temps), 1) if temps else None

    daily_row = {
        "city": city,
        "date": date,
        "latitude": data["latitude"],
        "longitude": data["longitude"],
        "temp_mean": temp_mean,
        "temp_max": daily["temperature_2m_max"][0],
        "temp_min": daily["temperature_2m_min"][0],
        "precip_sum": daily["precipitation_sum"][0],
        "sunrise": daily["sunrise"][0],
        "sunset": daily["sunset"][0],
    }

    hourly_rows = [
        {
            "city": city,
            "date": date,
            "datetime": t,
            "temperature": temp,
        }
        for t, temp in zip(hourly["time"], hourly["temperature_2m"])
    ]

    return daily_row, hourly_rows

from google.cloud import bigquery

client = bigquery.Client(project="wne-dev-1234")
query = "SELECT MIasto, Data FROM `wne-dev-1234.Projekt_de_ek.miasta`"
cities = [(row["MIasto"], str(row["Data"])) for row in client.query(query).result()]
print(cities)

daily_rows = []
hourly_rows = []

for city, date in cities:
    coords = get_coordinates(city)
    if coords is None:
        print(f"Pominięto (nieznane miasto): {city}")
        continue
    data = get_weather(coords[0], coords[1], date)
    d, h = parse_weather(city, date, data)
    daily_rows.append(d)
    hourly_rows.extend(h)

print("Wiersze dzienne:", len(daily_rows))
print("Wiersze godzinowe:", len(hourly_rows))
print(daily_rows[0])

ddl = """
CREATE TABLE IF NOT EXISTS `wne-dev-1234.Projekt_de_ek.weather_daily` (
  city STRING, date DATE, latitude FLOAT64, longitude FLOAT64,
  temp_mean FLOAT64, temp_max FLOAT64, temp_min FLOAT64,
  precip_sum FLOAT64, sunrise STRING, sunset STRING
);
CREATE TABLE IF NOT EXISTS `wne-dev-1234.Projekt_de_ek.weather_hourly` (
  city STRING, date DATE, datetime STRING, temperature FLOAT64
);
CREATE TABLE IF NOT EXISTS `wne-dev-1234.Projekt_de_ek.etl_logs` (
  log_time TIMESTAMP, city STRING, date STRING, status STRING, message STRING
);
"""

client.query(ddl).result()
print("Tabele utworzone (lub już istniały)")

from google.cloud import bigquery
from datetime import datetime, timezone

client = bigquery.Client(project="wne-dev-1234")

DAILY_TABLE = "wne-dev-1234.Projekt_de_ek.weather_daily"
HOURLY_TABLE = "wne-dev-1234.Projekt_de_ek.weather_hourly"
LOGS_TABLE = "wne-dev-1234.Projekt_de_ek.etl_logs"


def log(city, date, status, message):
    """Zapisuje jeden wiersz do tabeli logów."""
    row = {
        "log_time": datetime.now(timezone.utc).isoformat(),
        "city": city,
        "date": str(date),
        "status": status,
        "message": message,
    }
    client.insert_rows_json(LOGS_TABLE, [row])
    print(f"[{status}] {city} {date} – {message}")


# --- 1. Wczytanie miast z BQ ---
query = "SELECT MIasto, Data FROM `wne-dev-1234.Projekt_de_ek.miasta`"
cities = [(row["MIasto"], str(row["Data"])) for row in client.query(query).result()]

# --- 2. Deduplikacja: pobierz pary (city, date) już obecne w weather_daily ---
existing = set()
for row in client.query(f"SELECT city, date FROM `{DAILY_TABLE}`").result():
    existing.add((row["city"], str(row["date"])))

# --- 3. Pętla ETL ---
daily_rows = []
hourly_rows = []

for city, date in cities:
    if not city:
        log(city, date, "NO_DATA", "Pusty wiersz w danych wejściowych")
        continue

    if (city, date) in existing:
        print(f"Pominięto (już w bazie): {city} {date}")
        continue

    # współrzędne
    try:
        coords = get_coordinates(city)
    except Exception as e:
        log(city, date, "API_ERROR", f"Geocoding API: {e}")
        continue

    if coords is None:
        log(city, date, "CITY_NOT_FOUND", f"Nie znaleziono miasta '{city}'")
        continue

    # pogoda
    try:
        data = get_weather(coords[0], coords[1], date)
    except Exception as e:
        log(city, date, "API_ERROR", f"Weather API: {e}")
        continue

    # brak danych dla dnia
    if not data.get("daily", {}).get("temperature_2m_max"):
        log(city, date, "NO_DATA", f"Brak danych pogodowych dla {city} {date}")
        continue

    d, h = parse_weather(city, date, data)
    daily_rows.append(d)
    hourly_rows.extend(h)
    log(city, date, "OK", "Dane pobrane poprawnie")

# --- 4. Zapis do BQ ---
if daily_rows:
    errors = client.insert_rows_json(DAILY_TABLE, daily_rows)
    print("Błędy daily:", errors) if errors else print(f"Zapisano {len(daily_rows)} wierszy do weather_daily")

if hourly_rows:
    errors = client.insert_rows_json(HOURLY_TABLE, hourly_rows)
    print("Błędy hourly:", errors) if errors else print(f"Zapisano {len(hourly_rows)} wierszy do weather_hourly")
