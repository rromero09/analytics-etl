"""
Square Service - Fetch orders from Square POS API

Simple functions to get sales data from Square.
"""

import requests
import datetime
from dateutil import tz
from app.utils.config import SQUARE_ACCESS_TOKEN


# =============================================================================
# CONFIGURATION
# =============================================================================

# Square API base URL
BASE_URL = "https://connect.squareup.com"

# Headers for API requests
HEADERS = {
    "Authorization": f"Bearer {SQUARE_ACCESS_TOKEN}",
    "Content-Type": "application/json",
}

# Chicago timezone (where the bakery is located)
CHICAGO_TZ = tz.gettz("America/Chicago")


# =============================================================================
# SIMPLE API FUNCTIONS
# =============================================================================

def test_connection():
    """
    Test if we can connect to Square API.

    Returns a dict with success status and list of locations.
    """
    try:
        # Call the locations endpoint
        response = requests.get(f"{BASE_URL}/v2/locations", headers=HEADERS)
        response.raise_for_status()  # Raise error if request failed

        # Parse the response
        data = response.json()
        locations = data.get("locations", [])

        print(f"Square API connection: OK ({len(locations)} locations found)")

        # Return simplified location info
        return {
            "success": True,
            "locations": [
                {"id": loc["id"], "name": loc["name"]}
                for loc in locations
            ]
        }

    except Exception as e:
        print(f"Square API connection failed: {e}")
        return {"success": False, "locations": []}


def fetch_orders(location_id, start_date, end_date):
    """
    Fetch all completed orders from Square for a date range.

    Args:
        location_id: Square location ID (e.g., 'L5WST6KFZBT10')
        start_date: Start date as 'YYYY-MM-DD' string
        end_date: End date as 'YYYY-MM-DD' string

    Returns:
        List of order dictionaries from Square API
    """
    # Convert dates to the format Square expects (RFC3339 UTC)
    start_dt = datetime.datetime.strptime(start_date, "%Y-%m-%d")
    start_dt = start_dt.replace(hour=0, minute=0, second=0, tzinfo=CHICAGO_TZ)
    start_rfc = start_dt.astimezone(datetime.timezone.utc).isoformat().replace("+00:00", "Z")

    end_dt = datetime.datetime.strptime(end_date, "%Y-%m-%d")
    end_dt = end_dt.replace(hour=23, minute=59, second=59, tzinfo=CHICAGO_TZ)
    end_rfc = end_dt.astimezone(datetime.timezone.utc).isoformat().replace("+00:00", "Z")

    print(f"Fetching orders from {start_date} to {end_date}...")

    # Collect all orders (Square returns max 100 per page)
    all_orders = []
    cursor = None  # Used for pagination
    page = 0

    while True:
        page += 1

        # Build the request body
        body = {
            "location_ids": [location_id],
            "query": {
                "filter": {
                    "date_time_filter": {
                        "closed_at": {
                            "start_at": start_rfc,
                            "end_at": end_rfc
                        }
                    },
                    "state_filter": {
                        "states": ["COMPLETED"]  # Only completed orders
                    }
                },
                "sort": {
                    "sort_field": "CLOSED_AT",
                    "sort_order": "ASC"
                }
            },
            "limit": 100
        }

        # Add cursor for pagination (if not first page)
        if cursor:
            body["cursor"] = cursor

        # Make the API request
        response = requests.post(
            f"{BASE_URL}/v2/orders/search",
            headers=HEADERS,
            json=body
        )
        response.raise_for_status()

        # Get orders from response
        data = response.json()
        orders = data.get("orders", [])
        all_orders.extend(orders)

        print(f"  Page {page}: got {len(orders)} orders (total: {len(all_orders)})")

        # Check if there are more pages
        cursor = data.get("cursor")
        if not cursor:
            break  # No more pages

    print(f"Fetched {len(all_orders)} orders total")
    return all_orders


def get_previous_month_range():
    """
    Calculate the previous month's date range.

    Returns:
        Tuple of (start_date, end_date) as 'YYYY-MM-DD' strings
    """
    today = datetime.datetime.now(CHICAGO_TZ)

    # First day of current month
    first_of_month = today.replace(day=1)

    # Last day of previous month
    last_day = first_of_month - datetime.timedelta(days=1)

    # First day of previous month
    first_day = last_day.replace(day=1)

    start_date = first_day.strftime("%Y-%m-%d")
    end_date = last_day.strftime("%Y-%m-%d")

    print(f"Previous month: {start_date} to {end_date}")
    return start_date, end_date


# =============================================================================
# QUICK TEST
# =============================================================================

if __name__ == "__main__":
    print("Testing Square service...")
    print()

    # Test connection
    result = test_connection()

    if result["success"]:
        print("\nLocations:")
        for loc in result["locations"]:
            print(f"  - {loc['name']} ({loc['id']})")

        # Show previous month range
        print()
        get_previous_month_range()
