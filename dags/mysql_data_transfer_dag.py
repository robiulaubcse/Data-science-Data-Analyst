# from airflow.decorators import dag, task
# from airflow.utils.log.logging_mixin import LoggingMixin
# from datetime import datetime, timedelta
# import mysql.connector
# from mysql.connector import Error
# import time
# import json
# import os
# import socket
# from dotenv import load_dotenv

# # Load environment variables
# load_dotenv()

# # Logger
# logger = LoggingMixin().log

# # Verify environment variables
# required_env_vars = [
#     'REMOTE_MYSQL_HOST', 'REMOTE_MYSQL_PORT', 'REMOTE_MYSQL_USER', 'REMOTE_MYSQL_PASSWORD', 'REMOTE_MYSQL_DATABASE',
#     'LOCAL_MYSQL_HOST', 'LOCAL_MYSQL_PORT', 'LOCAL_MYSQL_USER', 'LOCAL_MYSQL_PASSWORD', 'LOCAL_MYSQL_DATABASE'
# ]

# missing_vars = [var for var in required_env_vars if not os.getenv(var)]
# if missing_vars:
#     raise ValueError(f"Missing required environment variables: {', '.join(missing_vars)}")

# logger.info("Environment variables loaded successfully")

# # Default DAG arguments
# default_args = {
#     'owner': 'airflow',
#     'depends_on_past': False,
#     'email_on_failure': False,
#     'email_on_retry': False,
#     'retries': 2,
#     'retry_delay': timedelta(minutes=5),
# }

# # Database configurations
# SOURCE_DB_CONFIG = {
#     'host': os.getenv('REMOTE_MYSQL_HOST'),
#     'port': int(os.getenv('REMOTE_MYSQL_PORT', 3306)),
#     'user': os.getenv('REMOTE_MYSQL_USER'),
#     'password': os.getenv('REMOTE_MYSQL_PASSWORD'),
#     'database': os.getenv('REMOTE_MYSQL_DATABASE')
# }

# DEST_DB_CONFIG = {
#     'host': 'host.docker.internal',  # Special Docker DNS name to access host machine
#     'port': int(os.getenv('LOCAL_MYSQL_PORT', 3306)),
#     'user': os.getenv('LOCAL_MYSQL_USER'),
#     'password': os.getenv('LOCAL_MYSQL_PASSWORD'),
#     'database': os.getenv('LOCAL_MYSQL_DATABASE')
# }


# @dag(
#     dag_id='ebs_app_initiate_data_migration',
#     default_args=default_args,
#     description='Migrate MySQL to local MySQL',
#     schedule=timedelta(days=1),
#     start_date=datetime(2025, 11, 22),
#     catchup=False,
#     tags=['mysql', 'migration', 'app_initiate']
# )
# def app_initiate_migration():
#     """
#     DAG to migrate app_nitiate local to local MySQL database
#     """
    
#     @task
#     def capture_app_initiate():
#         """
#         Task 1: Capture Data from Source DB
#         """
#         source_conn = None
#         try:
#             logger.info("Connecting to source database...")
#             # Print connection details (excluding password)
#             safe_config = dict(SOURCE_DB_CONFIG)
#             safe_config['password'] = '***'
#             logger.info(f"Using source config: {safe_config}")
            
#             # Test TCP connection first
#             logger.info(f"Testing TCP connection to {SOURCE_DB_CONFIG['host']}:{SOURCE_DB_CONFIG['port']}")
#             sock = socket.create_connection((SOURCE_DB_CONFIG['host'], SOURCE_DB_CONFIG['port']), timeout=10)
#             logger.info("TCP connection successful!")
#             sock.close()
            
#             retries = 3
#             while retries > 0:
#                 try:
#                     source_conn = mysql.connector.connect(**SOURCE_DB_CONFIG, connect_timeout=30)
#                     if source_conn and source_conn.is_connected():
#                         db_info = source_conn.get_server_info()
#                         logger.info(f"Successfully connected to MySQL server version {db_info}")
#                         break
#                 except Error as e:
#                     retries -= 1
#                     logger.warning(f"Source DB connection failed ({retries} retries left): {e}")
#                     if retries > 0:
#                         time.sleep(5)
#                     else:
#                         raise Exception(f"Failed to connect to source DB after all retries. Last error: {e}")

#             if not source_conn or not source_conn.is_connected():
#                 raise Exception("Failed to connect to source DB")

#             source_cursor = source_conn.cursor(dictionary=True)

#             query = "SELECT * FROM crm_leads LIMIT 100"
#             logger.info(f"Executing query: {query}")
#             source_cursor.execute(query)
#             rows = source_cursor.fetchall()

#             logger.info(f"Fetched {len(rows)} rows from source audit_log.")

#             if not rows:
#                 logger.warning("No data found to transfer.")
#                 return None

#             # Convert rows (dicts) to JSON serializable list
#             json_data = json.dumps(rows, default=str)
#             logger.info("Captured data serialized for transfer.")

#             return json_data

#         except Error as e:
#             logger.error(f"MySQL Error: {e}")
#             raise
#         finally:
#             if 'source_cursor' in locals() and source_cursor:
#                 source_cursor.close()
#             if 'source_conn' in locals() and source_conn:
#                 source_conn.close()

#     @task
#     def insert_app_initiate(json_data: str):
#         """
#         Task 2: Insert Data into Destination DB
#         """
#         dest_conn = None
#         try:
#             logger.info("Fetching captured data from upstream task...")

#             if not json_data:
#                 logger.warning("No data received from previous task.")
#                 return

#             rows = json.loads(json_data)
#             logger.info(f"Preparing to insert {len(rows)} rows into destination DB.")

#             # Print connection details (excluding password)
#             safe_config = dict(DEST_DB_CONFIG)
#             safe_config['password'] = '***'
#             logger.info(f"Using destination config: {safe_config}")
            
#             # Test TCP connection first
#             logger.info(f"Testing TCP connection to {DEST_DB_CONFIG['host']}:{DEST_DB_CONFIG['port']}")
#             sock = socket.create_connection((DEST_DB_CONFIG['host'], DEST_DB_CONFIG['port']), timeout=10)
#             logger.info("TCP connection successful!")
#             sock.close()

#             dest_conn = mysql.connector.connect(**DEST_DB_CONFIG, connect_timeout=30)
#             if not dest_conn.is_connected():
#                 raise Exception("Failed to connect to destination DB")
                
#             logger.info("Successfully connected to destination database")
#             dest_cursor = dest_conn.cursor()

#             # Create destination table if not exists
#             create_table_query = """
#                 CREATE TABLE IF NOT EXIST archive_crm_leads (
#                         `id` int NOT NULL AUTO_INCREMENT,
#                         `tracking_no` varchar(15) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `caption` varchar(160) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `account_id` int DEFAULT NULL,
#                         `contact_id` int DEFAULT NULL,
#                         `product_line` enum('Software','Service & Maintenance','Others','Goods (Hardware)','Queue Pro (QMS)','Kiosk/ Signage/ LED') CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `lead_source` varchar(50) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `referred_by` varchar(100) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `opp_amt` int DEFAULT NULL,
#                         `opp_currency` enum('BDT','USD','INR','EUR') CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `lead_status` enum('Assigned','Converted','Dead','In Process','New','Recycled','In Warranty') CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `close_dt` date DEFAULT NULL,
#                         `probability` varchar(255) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `competitor1_account_id` int DEFAULT NULL,
#                         `competitor_strengh` varchar(255) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `competitor_weekness` varchar(255) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `competitor_financial_proposal` varchar(255) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `competitor2_account_id` int DEFAULT NULL,
#                         `opp_status` enum('Close Lost','Close Win','Cancelled','Paused','Prospecting','Needs Analysis','Perception Analysis','Proposal/Price Quote','Negotiation/Review','Others') CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `lost_with_account_id` int DEFAULT NULL,
#                         `lost_cause` varchar(255) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `win_statement` varchar(255) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `procurement_type` enum('Informal','QCBS','OTM','QBS','Others') CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `why_customer_purchase` varchar(255) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `cost_minimization` tinyint DEFAULT '0',
#                         `increase_brand_image` tinyint DEFAULT '0',
#                         `description` varchar(255) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `td_id` int DEFAULT NULL,
#                         `assigned_to` int DEFAULT NULL,
#                         `assigned_person_role` enum('Account Manager','Bid Manager') CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         `deleted` tinyint DEFAULT '0',
#                         `created_at` datetime DEFAULT NULL,
#                         `created_by` int DEFAULT NULL,
#                         `updated_at` datetime DEFAULT NULL,
#                         `updated_by` int DEFAULT NULL,
#                         `close_lost_dt` date DEFAULT NULL,
#                         `close_win_lost_dt` date DEFAULT NULL,
#                         `channel_partner` int DEFAULT NULL,
#                         `project_id` int DEFAULT NULL,
#                         `warranty_end_dt` date DEFAULT NULL,
#                         `referred_id` int DEFAULT NULL,
#                         `warranty_start_dt` date DEFAULT NULL,
#                         `referred_type` varchar(50) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,
#                         PRIMARY KEY (`id`),
#                         KEY `account_id` (`account_id`),
#                         KEY `contact_id` (`contact_id`),
#                         KEY `assigned_to` (`assigned_to`),
#                         KEY `competitor_account_id` (`competitor1_account_id`),
#                         KEY `competitor2_account_id` (`competitor2_account_id`),
#                         KEY `lost_with_account_id` (`lost_with_account_id`),
#                         KEY `assign_to` (`assigned_to`),
#                         KEY `created_by` (`created_by`),
#                         KEY `td_id` (`td_id`)
#                         ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb3 COLLATE=utf8mb3_unicode_ci;            """
#             dest_cursor.execute(create_table_query)
#             dest_conn.commit()

#             # Insert data in batches
#             batch_size = 100
#             total_inserted = 0
            
#             columns = rows[0].keys()
#             placeholders = ', '.join(['%s'] * len(columns))
#             columns_string = ', '.join(columns)
#             update_clause = ', '.join([f"{col}=VALUES({col})" for col in columns if col != 'id'])

#             insert_query = (
#                 f"INSERT INTO archive_crm_leads ({columns_string}) VALUES ({placeholders}) "
#                 f"ON DUPLICATE KEY UPDATE {update_clause}"
#             )

#             # Convert all rows to tuples first
#             values = [tuple(row.values()) for row in rows]
            
#             # Insert in batches
#             for i in range(0, len(values), batch_size):
#                 batch = values[i:i + batch_size]
#                 try:
#                     dest_cursor.executemany(insert_query, batch)
#                     dest_conn.commit()
#                     total_inserted += len(batch)
#                     logger.info(f"Inserted batch of {len(batch)} rows. Total progress: {total_inserted}/{len(values)}")
#                 except Error as e:
#                     logger.error(f"Error inserting batch {i//batch_size + 1}: {e}")
#                     logger.error(f"First row in failing batch: {batch[0]}")
#                     dest_conn.rollback()
#                     raise

#             logger.info(f"✅ Successfully inserted all {total_inserted} rows into destination DB.")

#         except Error as e:
#             logger.error(f"MySQL Error: {e}")
#             raise
#         finally:
#             if 'dest_cursor' in locals() and dest_cursor:
#                 dest_cursor.close()
#             if 'dest_conn' in locals() and dest_conn:
#                 dest_conn.close()

#     # Define task dependencies
#     captured_data = capture_app_initiate()
#     insert_app_initiate(captured_data)


# # Instantiate the DAG
# app_initiate_migration()