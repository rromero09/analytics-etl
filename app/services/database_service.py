"""
Database Service - SQLAlchemy ORM operations for PostgreSQL

Uses SQLAlchemy ORM models instead of raw SQL queries.
"""

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session
from app.utils.config import get_database_url
from app.models import Location, Sale


# =============================================================================
# CREATE DATABASE CONNECTION
# =============================================================================

# Create the database engine (connection pool)
# This is created once when the module loads
engine = create_engine(get_database_url())


# =============================================================================
# DATABASE FUNCTIONS
# =============================================================================

def test_connection():
    """
    Test if we can connect to the database.

    Returns True if connection works, False otherwise.
    """
    try:
        with Session(engine) as session:
            # Try to run a simple query
            result = session.execute(text("SELECT 1"))
            row = result.fetchone()

            if row[0] == 1:
                print("Database connection: OK")
                return True

    except Exception as e:
        print(f"Database connection failed: {e}")

    return False


def get_all_locations():
    """
    Get all store locations from the database.

    Returns a list of dictionaries like:
    [
        {'id': 1, 'name': 'Wrigleyville', 'square_id': 'ABC123'},
        {'id': 2, 'name': 'Southport', 'square_id': 'DEF456'},
    ]
    """
    with Session(engine) as session:
        locations = session.query(Location).order_by(Location.id).all()
        result = [loc.to_dict() for loc in locations]

    print(f"Found {len(result)} locations in database")
    return result


def get_location_by_square_id(square_id):
    """
    Find a location by its Square ID.

    Args:
        square_id: The Square location ID (e.g., 'L5WST6KFZBT10')

    Returns:
        Location dict or None if not found
    """
    with Session(engine) as session:
        location = session.query(Location).filter(
            Location.square_id == square_id
        ).first()

        if location:
            return location.to_dict()

    return None


def insert_sales(sales_data):
    """
    Insert sales records into the database using ORM.

    Args:
        sales_data: List of sales dictionaries, each containing:
            - item_name: Product name
            - sale_price: Total revenue (float)
            - qty: Quantity sold (int)
            - sale_date: Date of sale (date object)
            - month: Month string like '2025-01'
            - day_of_week: Day name like 'Monday'
            - item_category: Category/variation name
            - location_id: Store location ID

    Returns:
        Number of records inserted
    """
    if not sales_data:
        print("No sales data to insert")
        return 0

    with Session(engine) as session:
        for record in sales_data:
            sale = Sale(
                item_name=record['item_name'],
                item_category=record['item_category'],
                sale_price=record['sale_price'],
                qty=record['qty'],
                sale_date=record['sale_date'],
                month=record['month'],
                day_of_week=record['day_of_week'],
                location_id=record['location_id']
            )
            session.add(sale)

        session.commit()

    print(f"Inserted {len(sales_data)} sales records")
    return len(sales_data)


def delete_sales_by_date(location_id, sale_date):
    """
    Delete sales records for a specific date and location.

    Useful if you need to re-run the ETL for a day.

    Args:
        location_id: Store location ID
        sale_date: Date to delete records for

    Returns:
        Number of records deleted
    """
    with Session(engine) as session:
        # Delete matching records and get count
        deleted_count = session.query(Sale).filter(
            Sale.location_id == location_id,
            Sale.sale_date == sale_date
        ).delete()

        session.commit()

    if deleted_count == 0:
        print(f"No records found for location {location_id} on {sale_date}")
    else:
        print(f"Deleted {deleted_count} records for location {location_id} on {sale_date}")

    return deleted_count


def delete_sales_by_month(location_id, month):
    """
    Delete sales records for a specific month and location.

    Useful if you need to re-run the ETL for an entire month.

    Args:
        location_id: Store location ID
        month: Month string like '2025-01'

    Returns:
        Number of records deleted
    """
    with Session(engine) as session:
        deleted_count = session.query(Sale).filter(
            Sale.location_id == location_id,
            Sale.month == month
        ).delete()

        session.commit()

    if deleted_count == 0:
        print(f"No records found for location {location_id} in {month}")
    else:
        print(f"Deleted {deleted_count} records for location {location_id} in {month}")

    return deleted_count


# =============================================================================
# QUICK TEST
# =============================================================================

if __name__ == "__main__":
    print("Testing database service...")
    print()

    # Test connection
    if test_connection():
        # Get locations
        locations = get_all_locations()
        for loc in locations:
            print(f"  - {loc['name']} (ID: {loc['id']})")
