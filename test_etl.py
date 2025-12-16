#!/usr/bin/env python3
"""
TEST SCRIPT - Run ETL manually for debugging

This script lets you test the ETL pipeline without Airflow.
Useful for debugging and seeing what's happening step by step.

Usage:
    python test_etl.py                    # Test with fake data
    python test_etl.py --real             # Test with real Square data
    python test_etl.py --real --insert    # Fetch real data and insert to DB
"""

import sys
import argparse
from datetime import date

# Add app to path
sys.path.insert(0, '.')


def test_with_fake_data():
    """
    Test the ETL transformation with fake order data.
    No database or API calls needed.
    """
    from app.services.etl_service import transform_orders

    print("=" * 60)
    print("TEST: ETL Transformation with Fake Data")
    print("=" * 60)

    # Fake orders that look like Square data (including modifiers and size variations)
    fake_orders = [
        {
            "id": "order_001",
            "closed_at": "2025-01-15T14:30:00.000Z",
            "line_items": [
                {
                    "name": "Croissant Plain",
                    "variation_name": "Regular",
                    "quantity": "2",
                    "base_price_money": {"amount": 450},
                    "gross_sales_money": {"amount": 900}
                },
                {
                    "name": "Latte",
                    "variation_name": "16 oz.",  # Should normalize to "16 oz"
                    "quantity": "1",
                    "base_price_money": {"amount": 550},
                    "gross_sales_money": {"amount": 550},
                    "modifiers": [
                        {"name": "Oat Milk", "total_price_money": {"amount": 75}}
                    ]
                }
            ]
        },
        {
            "id": "order_002",
            "closed_at": "2025-01-15T16:00:00.000Z",
            "line_items": [
                {
                    "name": "Croissant Plain",
                    "variation_name": "Regular",
                    "quantity": "1",
                    "base_price_money": {"amount": 450},
                    "gross_sales_money": {"amount": 450}
                },
                {
                    "name": "Iced Latte",  # Should group under "Latte"
                    "variation_name": "16oz",  # Should normalize to "16 oz"
                    "quantity": "1",
                    "base_price_money": {"amount": 550},
                    "gross_sales_money": {"amount": 550},
                    "modifiers": [
                        {"name": "Almond Milk", "total_price_money": {"amount": 75}},
                        {"name": "Extra Shot", "total_price_money": {"amount": 100}}
                    ]
                },
                {
                    "name": "Vanilla Latte",  # Should group under "Latte"
                    "variation_name": "12 oz 510",  # Should normalize to "12 oz"
                    "quantity": "1",
                    "base_price_money": {"amount": 500},
                    "gross_sales_money": {"amount": 500}
                },
                {
                    "name": "Dine In",  # Should be filtered out
                    "variation_name": "N/A",
                    "quantity": "1",
                    "base_price_money": {"amount": 0},
                    "gross_sales_money": {"amount": 0}
                }
            ]
        },
        {
            "id": "order_003",
            "closed_at": "2025-01-16T10:00:00.000Z",  # Different day
            "line_items": [
                {
                    "name": "Croissant Plain",
                    "variation_name": "Regular",
                    "quantity": "1",
                    "base_price_money": {"amount": 450},
                    "gross_sales_money": {"amount": 450}
                },
                {
                    "name": "Oat Milk Latte",  # Should group under "Latte"
                    "variation_name": "8 oz.",  # Should normalize to "8 oz"
                    "quantity": "1",
                    "base_price_money": {"amount": 450},
                    "gross_sales_money": {"amount": 450}
                }
            ]
        }
    ]

    print(f"\nInput: {len(fake_orders)} orders")

    # Transform
    result = transform_orders(fake_orders, location_id=1)

    print(f"\nOutput: {len(result)} aggregated records")
    print("\nResults:")
    print("-" * 60)

    for row in result:
        print(f"  {row['sale_date']} ({row['day_of_week'][:3]}): "
              f"{row['item_name']} ({row['item_category']}) - qty={row['qty']}, ${row['sale_price']:.2f}")

    print("-" * 60)
    print("\nExpected:")
    print("  2025-01-15: Croissant Plain (Regular) - qty=3, $13.50")
    print("  2025-01-15: Latte (16 oz) - qty=2, $13.50 (Latte + Iced Latte grouped, sizes normalized)")
    print("  2025-01-15: Latte (12 oz) - qty=1, $5.00 (Vanilla Latte grouped under Latte)")
    print("  2025-01-16: Croissant Plain (Regular) - qty=1, $4.50")
    print("  2025-01-16: Latte (8 oz) - qty=1, $4.50 (Oat Milk Latte grouped under Latte)")
    print()
    print("  Transformations applied:")
    print("  - All *Latte* items grouped under 'Latte'")
    print("  - Sizes normalized: '16 oz.' -> '16 oz', '16oz' -> '16 oz', '12 oz 510' -> '12 oz'")
    print("  - Modifier prices included in totals")
    print("  - 'Dine In' filtered out")

    return True


def test_database_connection():
    """Test if we can connect to the database."""
    from app.services.database_service import test_connection, get_all_locations

    print("=" * 60)
    print("TEST: Database Connection")
    print("=" * 60)

    if not test_connection():
        print("\nFAILED: Cannot connect to database")
        print("Make sure PostgreSQL is running and .env is configured")
        return False

    print("\nLocations in database:")
    locations = get_all_locations()
    for loc in locations:
        print(f"  - {loc['name']} (ID: {loc['id']}, Square: {loc['square_id']})")

    if not locations:
        print("  (no locations found - add one to the locations table)")

    return True


def test_square_connection():
    """Test if we can connect to Square API."""
    from app.services.square_service import test_connection

    print("=" * 60)
    print("TEST: Square API Connection")
    print("=" * 60)

    result = test_connection()

    if not result["success"]:
        print("\nFAILED: Cannot connect to Square API")
        print("Make sure SQUARE_ACCESS_TOKEN is set in .env")
        return False

    print("\nSquare Locations:")
    for loc in result["locations"]:
        print(f"  - {loc['name']} (ID: {loc['id']})")

    return True


def test_full_etl(insert_to_db=False):
    """
    Run the full ETL with real Square data.

    Args:
        insert_to_db: If True, actually insert data into database
    """
    from app.services.square_service import test_connection, fetch_orders, get_previous_month_range
    from app.services.etl_service import transform_orders
    from app.services.database_service import get_location_by_square_id, insert_sales

    print("=" * 60)
    print("TEST: Full ETL Pipeline" + (" (with INSERT)" if insert_to_db else " (dry run)"))
    print("=" * 60)

    # Step 1: Get Square location
    print("\n[Step 1] Getting Square location...")
    result = test_connection()
    if not result["success"] or not result["locations"]:
        print("FAILED: No Square locations found")
        return False

    square_location = result["locations"][0]
    print(f"  Using: {square_location['name']} ({square_location['id']})")

    # Step 2: Get date range
    print("\n[Step 2] Getting date range...")
    start_date, end_date = get_previous_month_range()
    print(f"  Range: {start_date} to {end_date}")

    # Step 3: Fetch orders
    print("\n[Step 3] Fetching orders from Square...")
    orders = fetch_orders(square_location['id'], start_date, end_date)
    print(f"  Fetched: {len(orders)} orders")

    if not orders:
        print("  (no orders found for this date range)")
        return True

    # Step 4: Get database location ID
    print("\n[Step 4] Looking up database location...")
    db_location = get_location_by_square_id(square_location['id'])

    if not db_location:
        print(f"  FAILED: Square ID '{square_location['id']}' not found in database")
        print(f"  Add it with: INSERT INTO locations (name, square_id) VALUES ('{square_location['name']}', '{square_location['id']}');")
        return False

    print(f"  Database location_id: {db_location['id']}")

    # Step 5: Transform
    print("\n[Step 5] Transforming orders...")
    sales_data = transform_orders(orders, db_location['id'])
    print(f"  Created: {len(sales_data)} aggregated records")

    # Show sample
    print("\n  Sample records:")
    for row in sales_data[:5]:
        print(f"    {row['sale_date']}: {row['item_name']} - qty={row['qty']}, ${row['sale_price']:.2f}")
    if len(sales_data) > 5:
        print(f"    ... and {len(sales_data) - 5} more")

    # Step 6: Insert (optional)
    if insert_to_db:
        print("\n[Step 6] Inserting into database...")
        count = insert_sales(sales_data)
        print(f"  Inserted: {count} records")
    else:
        print("\n[Step 6] Skipping insert (dry run)")
        print("  Run with --insert to actually insert data")

    print("\n" + "=" * 60)
    print("ETL Complete!")
    print("=" * 60)

    return True


def main():
    parser = argparse.ArgumentParser(description='Test the ETL pipeline')
    parser.add_argument('--real', action='store_true',
                        help='Test with real Square data (requires API token)')
    parser.add_argument('--insert', action='store_true',
                        help='Actually insert data into database (use with --real)')
    parser.add_argument('--db', action='store_true',
                        help='Only test database connection')
    parser.add_argument('--square', action='store_true',
                        help='Only test Square API connection')

    args = parser.parse_args()

    print("\n" + "=" * 60)
    print("BAKEHOUSE ETL - TEST SCRIPT")
    print("=" * 60 + "\n")

    # Run specific tests
    if args.db:
        test_database_connection()
        return

    if args.square:
        test_square_connection()
        return

    if args.real:
        # Test with real data
        if not test_database_connection():
            return
        print()
        if not test_square_connection():
            return
        print()
        test_full_etl(insert_to_db=args.insert)
    else:
        # Test with fake data (no external dependencies)
        test_with_fake_data()


if __name__ == "__main__":
    main()
