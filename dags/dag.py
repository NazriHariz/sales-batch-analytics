from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

import pandas as pd
from datetime import datetime
from io import StringIO

from transformation import transformations

# -----------------------------------
# CONFIG
# -----------------------------------
POSTGRES_CONN_ID = "fdm-cutomer-analysis"

PURCHASE_FILE = "/opt/airflow/dags/data/customer_purchases.csv"
MASTER_FILE = "/opt/airflow/dags/data/customer_master.csv"
COMPANY_COST_FILE = "/opt/airflow/dags/data/company_cost.csv"

# -----------------------------------
# TASK 1: CREATE TABLES
# -----------------------------------

# def drop_table():
#     hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
#     conn = hook.get_conn()
#     cursor = conn.cursor()

#     cursor.execute("""
#     DROP TABLE customer_purchases;
#     DROP TABLE customer_master;
#     DROP TABLE company_cost;
                      
#     """)

#     conn.commit()
#     cursor.close()

def extract_data():

    try:
        CSV1 = pd.read_csv(MASTER_FILE)
        CSV2 = pd.read_csv(PURCHASE_FILE)
        CSV3 = pd.read_csv(COMPANY_COST_FILE)

    except FileExistsError as fe:
        print("error eccour during extraction", fe)
        raise
    except FileNotFoundError as ff:
        print("error eccour during extraction", ff)
        raise

    return CSV1, CSV2, CSV3

def transform():

    csv1, csv2, csv3 = extract_data()

    customer_df, purchase_df, company_df = transformations(csv1, csv2, csv3)

    return customer_df, purchase_df, company_df

def create_tables():
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS customer_purchases (
        PurchaseID TEXT PRIMARY KEY,
        CustomerRef TEXT,
        Product TEXT,
        Qty INT,
        PricePerUnit FLOAT,
        Revenue FLOAT,
        PurchaseDate DATE,
        Month INT,
        Year INT,      
        YearMonth DATE
    );
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS customer_master (
        CustCode TEXT PRIMARY KEY,
        FullName TEXT,
        Region TEXT,
        JoinDate DATE,
        Month INT,
        Year INT,
        Day INT,  
        CustomerTenureDay INT,
        CustomerTenureMonth INT
    );
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS company_cost (
        Year INT PRIMARY KEY,
        MarketingCost FLOAT,
        SalesCost FLOAT,
        OperationsCost FLOAT,
        ITCost FLOAT,
        OtherCost FLOAT,
        TotalCost FLOAT,
        TotalSales FLOAT
    );
    """)

    conn.commit()
    cursor.close()

# -----------------------------------
# FUNCTION: COPY
# -----------------------------------
def copy_from_df(cursor, df, table_name):
    buffer = StringIO()
    df.to_csv(buffer, index=False, header=False)
    buffer.seek(0)

    columns = ','.join(df.columns)

    sql = f"""
    COPY {table_name} ({columns})
    FROM STDIN WITH CSV
    """

    cursor.copy_expert(sql=sql, file=buffer)

# -----------------------------------
# TASK 2: LOAD DATA USING COPY
# -----------------------------------
def load_data():
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    cursor = conn.cursor()

    # --------------------------
    # Load CSV and Transformation
    # --------------------------
    try:
        customer_df, purchase_df, company_df= transform()
    except FileNotFoundError as f:
        raise Exception(f"File error: {f}")
    
    # Fix NaN
    purchase_df = purchase_df.fillna("UNKNOWN")
    customer_df = customer_df.fillna("UNKNOWN")
    company_df = company_df.fillna("UNKNOWN")

    # Convert dates
    purchase_df["PurchaseDate"] = pd.to_datetime(purchase_df["PurchaseDate"]).dt.date
    purchase_df["YearMonth"] = pd.to_datetime(purchase_df["YearMonth"]).dt.date

    # Debug
    # print(customer_df.info())
    # print(purchase_df.info())
    
    # --------------------------
    # clear tables for rerun purpose
    # --------------------------
    cursor.execute("TRUNCATE TABLE customer_purchases;")
    cursor.execute("TRUNCATE TABLE customer_master;")
    cursor.execute("TRUNCATE TABLE company_cost;")

    # --------------------------
    # COPY into PostgreSQL
    # --------------------------
    copy_from_df(cursor, purchase_df, "customer_purchases")
    copy_from_df(cursor, customer_df, "customer_master")
    copy_from_df(cursor, company_df, "company_cost")

    conn.commit()
    cursor.close()

# -----------------------------------
# DAG DEFINITION
# -----------------------------------
with DAG(
    dag_id="fdm_bench_exercise_customer_analysis",
    start_date=datetime(2026, 4, 9),
    schedule=None,
    catchup=False,
    tags=["etl", "postgres"]
) as dag:
    
    # drop_table_task = PythonOperator(
    #     task_id="drop_tables",
    #     python_callable=drop_table
    # )

    extract_data_task = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data
    )

    transform_data_task = PythonOperator(
        task_id="transform_data",
        python_callable=transform
    )

    create_table_task = PythonOperator(
        task_id="create_tables",
        python_callable=create_tables
    )

    load_data_task = PythonOperator(
        task_id="load_data",
        python_callable=load_data
    )

    # Task order
    extract_data_task >> transform_data_task >> create_table_task >> load_data_task