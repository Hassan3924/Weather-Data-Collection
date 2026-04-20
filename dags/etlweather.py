from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task, dag
from airflow.operators.email import EmailOperator
import pendulum
from datetime import datetime

LATITUDE = '51.5074'
LONGITUDE = '-0.1278'
POSTGRES_CONN_ID = 'postgres_default'
API_CONN_ID = 'open_meteo_api'

default_args = {
    'owner': 'hassan',
    'start_date' : pendulum.yesterday("UTC"),
    'email': ['<a href="/cdn-cgi/l/email-protection" class="__cf_email__" data-cfemail="c6a2a7b2a7ebb2a3a7ab86a5a9abb6a7a8bfe8a5a9ab">[email&nbsp;protected]</a>'],
    'email_on_failure': True,
    'email_on_retry': False
}

## DAG
with DAG(
        dag_id = 'weather_etl_hourly',
        default_args=default_args,
        schedule='@hourly',
        start_date = datetime(2026,1,1),
        catchup=False,
        tags = ["weather", "hourly", "data collection"]) as data_collection_dag:
    @task() # decorator
    def extract_weather_data():
        """Extract weather data frorm Open-Meteo API using Airflow connection"""
        # Use HTTP Hook to get the connection details from AirFlow connection

        http_hook = HttpHook(http_conn_id = API_CONN_ID, method = 'GET')

        # Build the API endpoint
        endpoint = f'v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true'

        ## Make the request via the HTTP Hook
        response = http_hook.run(endpoint)

        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(f"Failed to fetch weather data: {responses.status_code}")
                
    @task()
    def transform_weather_data(weather_data):
        """Transform the extracted weather data. """
        current_weather = weather_data['current_weather']
        transformed_data = {
                    'latitude': LATITUDE,
                    'longitude': LONGITUDE,
                    'temperature': current_weather['temperature'],
                    'windspeed': current_weather['windspeed'],
                    'winddirection': current_weather['winddirection'],
                    'weathercode': current_weather['weathercode']
                }
        return transformed_data

    @task()
    def load_weather_data(transformed_data):
        """Load transformeed data into PostgreSQL. """
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

    # Create table if it doesn't exist

        cursor.execute("""
               CREATE TABLE IF NOT EXISTS weather_data(
                    latitude FLOAT,
                    longitude FLOAT,
                    temperature FLOAT,
                    windspeed FLOAT,
                    winddirection INT,
                    weathercode INT,
                    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """)

        # Insert transformed data into the table
        cursor.execute("""
                INSERT INTO weather_data(latitude, longitude, temperature, windspeed, winddirection, weathercode)
                VALUES (%s, %s, %s, %s, %s, %s)        
                """, (
                    transformed_data['latitude'],
                    transformed_data['longitude'],
                    transformed_data['temperature'],
                    transformed_data['windspeed'],
                    transformed_data['winddirection'],
                    transformed_data['weathercode']
                ))

        conn.commit()
        cursor.close()
        conn.close()

        ## DAG Workflow - ETL Pipeline
    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data)

with DAG(
    dag_id = "sending_report_pipeline",
    schedule = "@daily",
    start_date=datetime(2026,1,1),
    catchup=False,
    tags = ['Report', 'Automation']
) as report_sending_dag:
    @task()
    def generate_daily_report():
        """ Generate a monthly report using SQL which will be sent to me via email."""
        pg_hook = PostgresHook(postgres_conn_id = POSTGRES_CONN_ID)
                  
        sql = """
                        SELECT
                            COUNT(*) AS total_records,
                            AVG(temperature) AS avg_temperature,
                            MIN(temperature) AS least_temperature,
                            MAX(temperature) AS max_temperature
                        FROM weather_data
                    """
        result = pg_hook.get_first(sql)
        report = f"""
                    <h3>📊 Monthly Weather Summary</h3>
                    <p><strong>Month:</strong> {result[0]} records loaded</p>
                    <p><strong>Average Temperature:</strong> {result[1]} °C</p>
                    <p><strong>Min Temperature:</strong> {result[2]} °C</p>
                    <p><strong>Max Temperature:</strong> {result[3]} °C</p>
                    <p><i>Generated on: {{ ds }}</i></p>
                    """
        return report 
        
    send_report = EmailOperator(
                    task_id = 'send_daily_report',
                    to = ['hassanwork3924@gmail.com'],
                    subject = "Daily Report On The Weather in London",
                    html_content = "{{task_instance.xcom_pull(task_ids = 'generate_daily_report')}}")
        
    generate_daily_report() >> send_report