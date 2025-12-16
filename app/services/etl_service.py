"""
ETL Service - Transform Square orders into database records using Pandas

This file does the "T" (Transform) part of ETL:
1. Takes raw orders from Square API
2. Extracts the items sold (including modifier prices)
3. Groups them by day using Pandas aggregation
4. Returns data ready to insert into database
"""

import datetime
import pandas as pd
from dateutil import tz


# Chicago timezone
CHICAGO_TZ = tz.gettz("America/Chicago")

# Items to ignore (they have $0 price and aren't real sales)
IGNORED_ITEMS = ['dine in', 'to go', 'free water']

# Size normalization mapping
SIZE_NORMALIZATION = {
    '16 oz.': '16 oz',
    '16oz': '16 oz',
    '8 oz.': '8 oz',
    '12 oz.': '12 oz',
    '12 oz 510': '12 oz',
}


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================

def normalize_size(size):
    """
    Normalize size variations to standard format.

    Examples:
        '16 oz.' -> '16 oz'
        '16oz' -> '16 oz'
        '12 oz 510' -> '12 oz'

    Args:
        size: The size string from Square (variation_name)

    Returns:
        Normalized size string
    """
    return SIZE_NORMALIZATION.get(size, size)


def get_item_category(item_name):
    """
    Determine the item category based on item name.

    Any item containing 'latte' (case-insensitive) is categorized as 'Latte'.

    Args:
        item_name: The item name from Square

    Returns:
        Category string ('Latte' or the original item name)
    """
    if 'latte' in item_name.lower():
        return 'Latte'
    return item_name


def convert_timestamp_to_date(utc_timestamp):
    """
    Convert a UTC timestamp string to a Chicago date.

    Square gives us timestamps like: "2025-11-07T13:27:45.163Z"
    We convert to just the date in Chicago timezone.

    Args:
        utc_timestamp: UTC timestamp string from Square

    Returns:
        date object (just the date, no time)
    """
    # Handle the 'Z' at the end (means UTC)
    if utc_timestamp.endswith('Z'):
        utc_timestamp = utc_timestamp[:-1] + '+00:00'

    # Parse the timestamp
    utc_dt = datetime.datetime.fromisoformat(utc_timestamp)

    # Convert to Chicago time
    chicago_dt = utc_dt.astimezone(CHICAGO_TZ)

    # Return just the date part
    return chicago_dt.date()


def should_include_item(line_item):
    """
    Check if this item should be included in sales data.

    We skip:
    - Items with $0 price
    - Items in our IGNORED_ITEMS list (like "Dine In", "To Go")

    Args:
        line_item: A line item dict from Square order

    Returns:
        True if we should include it, False to skip
    """
    # Get the price (in cents)
    price_cents = line_item.get('base_price_money', {}).get('amount', 0)

    # Skip $0 items
    if price_cents <= 0:
        return False

    # Skip ignored items (check if name contains any ignored phrase)
    item_name = line_item.get('name', '').lower()
    for ignored in IGNORED_ITEMS:
        if ignored in item_name:
            return False

    return True


def calculate_total_price(line_item):
    """
    Calculate total price including modifiers.

    Args:
        line_item: A line item dict from Square order

    Returns:
        Total price in cents (gross_sales + modifier_prices)
    """
    # Base gross sales
    gross_sales = line_item.get('gross_sales_money', {}).get('amount', 0)

    # Sum all modifier prices
    modifier_total = sum(
        mod.get('total_price_money', {}).get('amount', 0)
        for mod in line_item.get('modifiers', [])
    )

    return gross_sales + modifier_total


# =============================================================================
# MAIN TRANSFORM FUNCTIONS
# =============================================================================

def transform_orders(orders, location_id):
    """
    Transform Square orders into aggregated sales records using Pandas.

    This is the main function! It takes raw orders from Square
    and returns data ready for our database.

    Args:
        orders: List of order dicts from Square API
        location_id: Our database location ID (1, 2, or 3)

    Returns:
        List of aggregated sales records ready for database
    """
    print(f"Transforming {len(orders)} orders...")

    # Step 1: Extract all individual sales from orders into a list
    records = []

    for order in orders:
        # Skip orders without a closed_at timestamp
        if 'closed_at' not in order:
            continue

        # Skip orders with no items
        if 'line_items' not in order:
            continue

        # Get the sale date
        sale_date = convert_timestamp_to_date(order['closed_at'])

        # Process each item in the order
        for line_item in order['line_items']:
            # Skip items we don't want
            if not should_include_item(line_item):
                continue

            # Calculate total price including modifiers
            total_price_cents = calculate_total_price(line_item)
            total_price_dollars = total_price_cents / 100.0

            # Get item name and apply Latte grouping
            raw_item_name = line_item.get('name', 'Unknown')
            item_name = get_item_category(raw_item_name)

            # Get size/variation and normalize it
            raw_size = line_item.get('variation_name', 'N/A')
            item_category = normalize_size(raw_size)

            # Create a record
            records.append({
                'item_name': item_name,
                'item_category': item_category,
                'sale_date': sale_date,
                'location_id': location_id,
                'qty': int(line_item.get('quantity', 1)),
                'sale_price': total_price_dollars,
            })

    print(f"  Extracted {len(records)} individual sales")

    # Handle empty records case
    if not records:
        print("  No sales to aggregate")
        return []

    # Step 2: Convert to DataFrame and aggregate using Pandas
    df = pd.DataFrame(records)

    # Aggregate by item + category + date + location
    aggregated = df.groupby(
        ['item_name', 'item_category', 'sale_date', 'location_id'],
        as_index=False
    ).agg({
        'qty': 'sum',
        'sale_price': 'sum'
    })

    # Step 3: Add derived columns
    aggregated['month'] = aggregated['sale_date'].apply(
        lambda d: d.strftime('%Y-%m')
    )
    aggregated['day_of_week'] = aggregated['sale_date'].apply(
        lambda d: d.strftime('%A')
    )

    # Round sale_price to 2 decimal places
    aggregated['sale_price'] = aggregated['sale_price'].round(2)

    print(f"  Aggregated into {len(aggregated)} unique item-day records")

    # Convert to list of dicts for database insertion
    return aggregated.to_dict('records')


# =============================================================================
# QUICK TEST
# =============================================================================

if __name__ == "__main__":
    print("Testing ETL service with Pandas...")
    print()

    # Create some fake orders to test with (including modifiers)
    fake_orders = [
        {
            "id": "order_1",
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
                    "variation_name": "16 oz",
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
            "id": "order_2",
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
                    "name": "Latte",
                    "variation_name": "16 oz",
                    "quantity": "1",
                    "base_price_money": {"amount": 550},
                    "gross_sales_money": {"amount": 550},
                    "modifiers": [
                        {"name": "Almond Milk", "total_price_money": {"amount": 75}},
                        {"name": "Extra Shot", "total_price_money": {"amount": 100}}
                    ]
                },
                {
                    "name": "Dine In",  # This should be filtered out
                    "variation_name": "N/A",
                    "quantity": "1",
                    "base_price_money": {"amount": 0},
                    "gross_sales_money": {"amount": 0}
                }
            ]
        }
    ]

    # Transform the orders
    result = transform_orders(fake_orders, location_id=1)

    print("\nResult:")
    for row in result:
        print(f"  {row['item_name']} ({row['item_category']}): "
              f"qty={row['qty']}, revenue=${row['sale_price']:.2f}")

    # Expected:
    # Croissant Plain (Regular): qty=3, revenue=$13.50
    # Latte (16 oz): qty=2, revenue=$13.50 ($5.50+$0.75 + $5.50+$0.75+$1.00)
