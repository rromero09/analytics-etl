"""
Bakehouse ETL DAG - Square POS to PostgreSQL

This DAG runs monthly to:
1. Fetch sales data from Square POS
2. Transform it into daily aggregates
3. Save it to our PostgreSQL database

The tasks run one after another (sequential), not in parallel.
"""

import sys
from pathlib import Path
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

# Add our app folder to Python path so we can import our services
sys.path.insert(0, str(Path(__file__).parent.parent))


# =============================================================================
# DAG SETTINGS
# =============================================================================

# These settings apply to all tasks
default_args = {
    'owner': 'bakehouse',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


# =============================================================================
# TASK 1: TEST CONNECTIONS
# =============================================================================

def task_test_connections(**context):
    """
    Make sure we can connect to the database and Square API.
    If this fails, the whole DAG stops (which is what we want).
    """
    from app.services import database_service
    from app.services import square_service

    print("=" * 50)
    print("STEP 1: Testing connections")
    print("=" * 50)

    # Test database
    print("\nTesting database...")
    if not database_service.test_connection():
        raise Exception("Cannot connect to database!")

    # Test Square API
    print("\nTesting Square API...")
    result = square_service.test_connection()
    if not result["success"]:
        raise Exception("Cannot connect to Square API!")

    # Save the location info for the next task
    # (Airflow calls this "XCom" - a way to pass data between tasks)
    location = result["locations"][0]  # Use first location
    context['ti'].xcom_push(key='location_id', value=location['id'])
    context['ti'].xcom_push(key='location_name', value=location['name'])

    print(f"\nUsing location: {location['name']}")
    print("All connections OK!")


# =============================================================================
# TASK 2: FETCH ORDERS FROM SQUARE
# =============================================================================

def task_fetch_orders(**context):
    """
    Get all orders from Square for the previous month.
    """
    from app.services import square_service

    print("=" * 50)
    print("STEP 2: Fetching orders from Square")
    print("=" * 50)

    # Get the location ID from the previous task
    ti = context['ti']
    location_id = ti.xcom_pull(key='location_id', task_ids='test_connections')

    # Get date range (previous month)
    start_date, end_date = square_service.get_previous_month_range()

    # Fetch the orders
    orders = square_service.fetch_orders(location_id, start_date, end_date)

    # Save for next task
    ti.xcom_push(key='orders', value=orders)
    ti.xcom_push(key='start_date', value=start_date)
    ti.xcom_push(key='end_date', value=end_date)

    print(f"\nFetched {len(orders)} orders")


# =============================================================================
# TASK 3: TRANSFORM ORDERS
# =============================================================================

def task_transform_orders(**context):
    """
    Convert Square orders into our database format.
    This groups items by day and sums up quantities.
    """
    from app.services import etl_service
    from app.services import database_service

    print("=" * 50)
    print("STEP 3: Transforming orders")
    print("=" * 50)

    ti = context['ti']

    # Get orders from previous task
    orders = ti.xcom_pull(key='orders', task_ids='fetch_orders')

    if not orders:
        print("No orders to transform")
        ti.xcom_push(key='sales_data', value=[])
        return

    # Get our database location ID (different from Square's location ID)
    square_location_id = ti.xcom_pull(key='location_id', task_ids='test_connections')
    location = database_service.get_location_by_square_id(square_location_id)

    if not location:
        raise Exception(f"Location {square_location_id} not found in database!")

    db_location_id = location['id']
    print(f"Database location ID: {db_location_id}")

    # Transform the orders
    sales_data = etl_service.transform_orders(orders, db_location_id)

    # Save for next task
    ti.xcom_push(key='sales_data', value=sales_data)

    print(f"\nCreated {len(sales_data)} aggregated records")


# =============================================================================
# TASK 4: SAVE TO DATABASE
# =============================================================================

def task_save_to_database(**context):
    """
    Insert the transformed data into PostgreSQL.
    """
    from app.services import database_service

    print("=" * 50)
    print("STEP 4: Saving to database")
    print("=" * 50)

    ti = context['ti']

    # Get transformed data from previous task
    sales_data = ti.xcom_pull(key='sales_data', task_ids='transform_orders')

    if not sales_data:
        print("No data to save")
        return

    # Insert into database
    count = database_service.insert_sales(sales_data)

    print(f"\nSaved {count} records to database")


# =============================================================================
# TASK 5: PRINT SUMMARY
# =============================================================================

def task_print_summary(**context):
    """
    Print a summary of what we did.
    """
    ti = context['ti']

    location_name = ti.xcom_pull(key='location_name', task_ids='test_connections')
    start_date = ti.xcom_pull(key='start_date', task_ids='fetch_orders')
    end_date = ti.xcom_pull(key='end_date', task_ids='fetch_orders')
    orders = ti.xcom_pull(key='orders', task_ids='fetch_orders') or []
    sales_data = ti.xcom_pull(key='sales_data', task_ids='transform_orders') or []

    print("=" * 50)
    print("ETL COMPLETE!")
    print("=" * 50)
    print(f"""
    Location:     {location_name}
    Date range:   {start_date} to {end_date}
    Orders:       {len(orders)}
    Records:      {len(sales_data)}
    """)


# =============================================================================
# CREATE THE DAG
# =============================================================================

with DAG(
    dag_id='bakehouse_etl',
    default_args=default_args,
    description='Monthly ETL from Square POS to PostgreSQL',
    # Run on the 1st of every month at 8 AM UTC (3 AM Chicago time)
    schedule_interval='0 8 1 * *',
    start_date=datetime(2025, 1, 1),
    catchup=False,  # Don't run for past months
    tags=['bakehouse', 'etl'],
) as dag:

    # Define the tasks
    t1 = PythonOperator(
        task_id='test_connections',
        python_callable=task_test_connections,
    )

    t2 = PythonOperator(
        task_id='fetch_orders',
        python_callable=task_fetch_orders,
    )

    t3 = PythonOperator(
        task_id='transform_orders',
        python_callable=task_transform_orders,
    )

    t4 = PythonOperator(
        task_id='save_to_database',
        python_callable=task_save_to_database,
    )

    t5 = PythonOperator(
        task_id='print_summary',
        python_callable=task_print_summary,
    )

    # Set the order: t1 -> t2 -> t3 -> t4 -> t5
    t1 >> t2 >> t3 >> t4 >> t5
