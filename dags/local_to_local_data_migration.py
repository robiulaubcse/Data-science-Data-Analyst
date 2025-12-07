from airflow.decorators import dag, task
from airflow.utils.log.logging_mixin import LoggingMixin
from datetime import datetime, timedelta
import mysql.connector
import json
import os
from dotenv import load_dotenv

# Load .env file
load_dotenv()

logger = LoggingMixin().log

# Validate env variables
required_vars = [
    'LOCAL_MYSQL_HOST', 'LOCAL_MYSQL_PORT',
    'LOCAL_MYSQL_USER', 'LOCAL_MYSQL_PASSWORD',
    'LOCAL_MYSQL_DATABASE'
]

missing = [v for v in required_vars if not os.getenv(v)]
if missing:
    raise ValueError(f"Missing required environment variables: {', '.join(missing)}")


# Local MySQL config (same DB for source & target)
DB_CONFIG = {
    'host': os.getenv('LOCAL_MYSQL_HOST'),
    'port': int(os.getenv('LOCAL_MYSQL_PORT')),
    'user': os.getenv('LOCAL_MYSQL_USER'),
    'password': os.getenv('LOCAL_MYSQL_PASSWORD'),
    'database': os.getenv('LOCAL_MYSQL_DATABASE')
}


default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5)
}


@dag(
    dag_id='local_crm_leads_to_archive_v4',
    start_date=datetime(2025, 1, 1),
    schedule=timedelta(days=1),
    catchup=False,
    default_args=default_args,
    description='local to local'
)
def crm_migration():

    @task
    def extract_crm_leads():
        """Extract all rows from local"""
        conn = mysql.connector.connect(**DB_CONFIG)
        cursor = conn.cursor(dictionary=True)

        query = "SELECT * FROM employees"
        logger.info(f"Running query: {query}")
        cursor.execute(query)
        rows = cursor.fetchall()

        cursor.close()
        conn.close()

        logger.info(f"Extracted {len(rows)} rows.")
        return json.dumps(rows, default=str)

    @task
    def load_archive(json_data):
        """Insert into"""

        if not json_data:
            logger.warning("No data received.")
            return

        rows = json.loads(json_data)

        conn = mysql.connector.connect(**DB_CONFIG)
        cursor = conn.cursor()

        # Create archive table with same structure if not exists
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS employees_archive LIKE employees;
        """)
        conn.commit()

        # Prepare insert query
        cols = rows[0].keys()
        col_string = ", ".join(cols)
        placeholders = ", ".join(["%s"] * len(cols))
        update_clause = ", ".join([f"{c}=VALUES({c})" for c in cols if c != "id"])

        insert_sql = f"""
            INSERT INTO employees_archive ({col_string})
            VALUES ({placeholders})
            ON DUPLICATE KEY UPDATE {update_clause}
        """

        values = [tuple(r.values()) for r in rows]

        cursor.executemany(insert_sql, values)
        conn.commit()

        logger.info(f"Inserted/updated {cursor.rowcount} rows into archive table.")

        cursor.close()
        conn.close()

    data = extract_crm_leads()
    load_archive(data)


crm_migration()
