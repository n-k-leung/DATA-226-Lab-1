from airflow import DAG
from airflow.models import Variable
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import timedelta, datetime
import requests

default_args = {
    'owner': 'natleung',
    'email': ['natalie.leung@sjsu.com'],
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
}

def return_snowflake_conn(con_id):
    hook = SnowflakeHook(snowflake_conn_id=con_id)
    conn = hook.get_conn()
    return conn.cursor()

# Extract task now handles multiple cities
@task
def extract(cities):
    all_city_data = []
    url = "https://api.open-meteo.com/v1/forecast"

    for city in cities:
        params = {
            "latitude": city["lat"],
            "longitude": city["lon"],
            "past_days": 60,
            "forecast_days": 0,
            "daily": ["temperature_2m_max", "temperature_2m_min", "temperature_2m_mean","weather_code"],
            "timezone": "America/Los_Angeles"
        }
        response = requests.get(url, params=params)
        if response.status_code != 200:
            raise RuntimeError(f"API request failed for {city['name']}: {response.status_code}")
        
        all_city_data.append({
            "city": city["name"],
            "latitude": city["lat"],
            "longitude": city["lon"],
            "daily": response.json().get("daily", {})
        })
    
    return all_city_data

# Transform task now takes the whole list from extract
@task
def transform(all_city_data):
    all_records = []
    for city_data in all_city_data:
        daily = city_data["daily"]
        city_name = city_data["city"]
        lat = city_data["latitude"]
        lon = city_data["longitude"]

        for i in range(len(daily.get("time", []))):
            all_records.append({
                "latitude": lat,
                "longitude": lon,
                "date": daily["time"][i],
                "temp_max": daily["temperature_2m_max"][i],
                "temp_min": daily["temperature_2m_min"][i],
                "temp_mean": daily["temperature_2m_mean"][i],
                "weather_code": daily["weather_code"][i],
                "city": city_name
            })
    return all_records

@task
def load(con, target_table, records):
    try:
        con.execute("BEGIN;")
        con.execute(f"""
            CREATE TABLE IF NOT EXISTS {target_table} (
                latitude FLOAT,
                longitude FLOAT,
                date DATE,
                temp_max FLOAT,
                temp_min FLOAT,
                temp_mean FLOAT,
                weather_code VARCHAR(3),
                city VARCHAR(100),
                PRIMARY KEY (latitude, longitude, date, city)
            );
        """)
        con.execute(f"DELETE FROM {target_table};")

        insert_sql = f"""
            INSERT INTO {target_table} (
                latitude, longitude, date,
                temp_max, temp_min, temp_mean, weather_code, city
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
        """
        data = [
            (r["latitude"], r["longitude"], r["date"],
             r["temp_max"], r["temp_min"], r["temp_mean"],r["weather_code"], r["city"])
            for r in records
        ]

        con.executemany(insert_sql, data)
        con.execute("COMMIT;")
        print(f"Loaded {len(data)} records into {target_table}")
    except Exception as e:
        con.execute("ROLLBACK;")
        print(e)
        raise

with DAG(
    dag_id='WeatherData_ETL',
    start_date=datetime(2026, 2, 27),
    catchup=False,
    tags=['ETL'],
    default_args=default_args,
    schedule='30 2 * * *'
) as dag:

    cities = [
        {"name": "Cupertino", "lat": Variable.get("LATITUDE_CUPERTINO"), "lon": Variable.get("LONGITUDE_CUPERTINO")},
        {"name": "San Jose", "lat": Variable.get("LATITUDE_SANJOSE"), "lon": Variable.get("LONGITUDE_SANJOSE")},
        {"name": "San Francisco", "lat": Variable.get("LATITUDE_SANFRANCISCO"), "lon": Variable.get("LONGITUDE_SANFRANCISCO")},
    ]

    target_table = "raw.weather_data_lab1"
    cur = return_snowflake_conn("snowflake_con")

    raw_data = extract(cities)
    transformed_data = transform(raw_data)
    load(cur, target_table, transformed_data)