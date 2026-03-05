from airflow import DAG
from airflow.models import Variable
from airflow.decorators import task
from airflow.providers. snowflake.hooks.snowflake import SnowflakeHook

from datetime import timedelta
from datetime import datetime

default_args = {
    'owner': 'natleung',
    'email': ['natalie.leung@sjsu.com'],
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
}

def return_snowflake_conn(con_id):

    # Initialize the SnowflakeHook
    hook = SnowflakeHook(snowflake_conn_id=con_id)

    # Execute the query and fetch results
    conn = hook.get_conn()
    return conn.cursor()

 

@task
def train(con, train_input_table, train_view, model_name):
    try:
        create_view_sql = f"""CREATE OR REPLACE VIEW {train_view} as
                                (SELECT date, temp_max, city FROM {train_input_table});"""
        
        create_model_sql = f"""CREATE OR REPLACE SNOWFLAKE.ML.FORECAST {model_name} (
            INPUT_DATA => SYSTEM$REFERENCE('VIEW', '{train_view}'),
            SERIES_COLNAME => 'city',
            TIMESTAMP_COLNAME => 'date',
            TARGET_COLNAME => 'temp_max' ,
            CONFIG_OBJECT => {{ 'ON_ERROR': 'SKIP' }}
        );"""

        con.execute(create_view_sql)
        con.execute(create_model_sql)
        print(f"Model {model_name} created successfully with view {train_view}")
    except Exception as e:
        con.execute("ROLLBACK;")
        print(e)
        raise

@task
def predict(con, model_name, forecast_table, train_table, union_table):
    try:
        make_prediction_sql = f"""BEGIN
            CALL {model_name}!FORECAST(
                FORECASTING_PERIODS => 7,
                CONFIG_OBJECT => {{'prediction_interval': 0.95}}
            );
            LET x := SQLID;
            CREATE OR REPLACE TABLE {forecast_table} AS SELECT * FROM TABLE(RESULT_SCAN(:x));
            END;"""
        
        union_sql = f"""
            CREATE OR REPLACE TABLE {union_table} AS
            SELECT city, date, temp_max as actual, NULL as forecast, NULL as lower_bound, NULL as upper_bound
            FROM {train_table}

            UNION ALL

            SELECT Series as city, ts as date, NULL AS actual, forecast, lower_bound, upper_bound
            FROM {forecast_table}
            ORDER BY city, date DESC;
            """

        con.execute(make_prediction_sql)
        con.execute(union_sql)
        print(f"Predictions generated and stored in {forecast_table} using model {model_name}")
    except Exception as e:
        con.execute("ROLLBACK;")
        print(e)
        raise


with DAG(
    dag_id = 'weather_forecast',
    start_date = datetime(2026,2,27),
    catchup=False,
    tags=['ML', 'ELT'],
    schedule = '30 3 * * *'
) as dag:
    train_input_table = "raw.weather_data_lab1"
    train_view = "adhoc.weather_data_view_lab1"
    model_name = "analytics.forecast_model_weather_data_lab1"
    forecast_table = "analytics.weather_data_forecast_lab1"
    union_table = "analytics.weather_data_union_lab1"
    cur = return_snowflake_conn("snowflake_con")

    train(cur, train_input_table, train_view, model_name) >> predict(cur, model_name, forecast_table, train_input_table, union_table)
