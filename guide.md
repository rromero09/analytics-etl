# Bakehouse ETL Pipeline Guide

A data pipeline that extracts sales data from Square POS, transforms it using Pandas, and loads it into PostgreSQL for analytics.

## Table of Contents

- [Overview](#overview)
- [Quick Start](#quick-start)
- [How It Works](#how-it-works)
- [Running the ETL](#running-the-etl)
- [Configuration](#configuration)
- [Data Transformations](#data-transformations)
- [File Structure](#file-structure)

---

## Overview

This ETL pipeline:

1. **Extracts** orders from Square POS API
2. **Transforms** data using Pandas (aggregation, normalization, filtering)
3. **Loads** into PostgreSQL using SQLAlchemy ORM

**Key Features:**
- Daily aggregation by item + size + location
- Modifier prices included in totals (oat milk, extra shots, etc.)
- All latte variants grouped under "Latte"
- Size normalization (16 oz., 16oz → 16 oz)
- Scheduled via Apache Airflow

---

## Quick Start

### 1. Setup Environment

```bash
# Create and activate virtual environment
python3 -m venv venv
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

### 2. Configure Environment Variables

Copy the example and fill in your credentials:

```bash
cp .env.example .env
```

Edit `.env` with your values:
```
ENVIRONMENT=development
LOCAL_DB_HOST=localhost
LOCAL_DB_PORT=5432
LOCAL_DB_NAME=bakehouse
LOCAL_DB_USER=postgres
LOCAL_DB_PASSWORD=your_password
SQUARE_ACCESS_TOKEN=your_square_token
```

### 3. Start the Database

```bash
docker-compose up -d bakehouse_db
```

### 4. Test the Pipeline

```bash
# Test with fake data (no external dependencies)
python test_etl.py

# Test connections only
python test_etl.py --db      # Database
python test_etl.py --square  # Square API

# Full test with real data (dry run)
python test_etl.py --real

# Full test with database insert
python test_etl.py --real --insert
```

---

## How It Works

### Data Flow

```
┌─────────────────────────────────────────────────────────────┐
│                      SQUARE POS                              │
│                   (3 store locations)                        │
└─────────────────────────┬───────────────────────────────────┘
                          │ Square Orders API
                          ▼
┌─────────────────────────────────────────────────────────────┐
│  EXTRACT: square_service.py                                  │
│  - Fetches completed orders for date range                   │
│  - Handles pagination (100 orders/page)                      │
│  - Returns raw order JSON with line items + modifiers        │
└─────────────────────────┬───────────────────────────────────┘
                          │ List[Order]
                          ▼
┌─────────────────────────────────────────────────────────────┐
│  TRANSFORM: etl_service.py (Pandas)                          │
│  1. Extract line items from orders                           │
│  2. Filter out non-revenue items (Dine In, To Go, $0)        │
│  3. Calculate total price (gross_sales + modifier_prices)    │
│  4. Apply transformations:                                   │
│     - Normalize sizes (16 oz., 16oz → 16 oz)                 │
│     - Group lattes (Iced Latte, Vanilla Latte → Latte)       │
│  5. Aggregate with Pandas groupby:                           │
│     - Group by: item_name + item_category + date + location  │
│     - Sum: qty, sale_price                                   │
│  6. Add derived columns (month, day_of_week)                 │
└─────────────────────────┬───────────────────────────────────┘
                          │ List[AggregatedSale]
                          ▼
┌─────────────────────────────────────────────────────────────┐
│  LOAD: database_service.py (SQLAlchemy ORM)                  │
│  - Insert Sale records via ORM                               │
│  - Commit transaction                                        │
└─────────────────────────┬───────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────┐
│                    POSTGRESQL                                │
│                    sales table                               │
│  ┌─────────────────────────────────────────────────────┐    │
│  │ id | item_name | item_category | qty | sale_price │ ...│ │
│  │  1 │ Latte     │ 16 oz         │  15 │ 112.50     │    │ │
│  │  2 │ Croissant │ Regular       │   8 │  36.00     │    │ │
│  └─────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────┘
```

### Aggregation Example

**Input: 3 Orders**
```
Order 1: Latte 16oz + Oat Milk ($5.50 + $0.75)
Order 2: Iced Latte 16oz + Almond Milk + Extra Shot ($5.50 + $0.75 + $1.00)
Order 3: Vanilla Latte 12oz ($5.00)
```

**Output: 2 Aggregated Records**
```
Latte | 16 oz | qty=2 | $13.50  (both 16oz lattes combined, modifiers included)
Latte | 12 oz | qty=1 | $5.00   (different size = separate row)
```

---

## Running the ETL

### Option 1: Manual Test Script

```bash
source venv/bin/activate

# Test with fake data
python test_etl.py

# Test with real Square data (dry run - no insert)
python test_etl.py --real

# Full run with database insert
python test_etl.py --real --insert
```

### Option 2: Airflow (Production)

Start Airflow:
```bash
docker-compose up -d
```

Access the UI at http://localhost:8080 (admin/admin)

The DAG `bakehouse_etl` runs monthly on the 1st at 8 AM UTC.

**DAG Tasks:**
1. `test_connections` - Verify DB and Square API
2. `fetch_orders` - Get previous month's orders
3. `transform_orders` - Apply Pandas transformations
4. `save_to_database` - Insert via SQLAlchemy
5. `print_summary` - Log results

### Option 3: Run Individual Services

```bash
source venv/bin/activate

# Test Square connection
python -m app.services.square_service

# Test database connection
python -m app.services.database_service

# Test ETL transformation
python -m app.services.etl_service
```

---

## Configuration

### Environment Variables

| Variable | Description | Example |
|----------|-------------|---------|
| `ENVIRONMENT` | development or production | `development` |
| `LOCAL_DB_HOST` | Database host (dev) | `localhost` |
| `LOCAL_DB_PORT` | Database port (dev) | `5432` |
| `LOCAL_DB_NAME` | Database name (dev) | `bakehouse` |
| `LOCAL_DB_USER` | Database user (dev) | `postgres` |
| `LOCAL_DB_PASSWORD` | Database password (dev) | `secret` |
| `PROD_DB_*` | Production DB settings | - |
| `SQUARE_ACCESS_TOKEN` | Square API token | `EAAAl...` |

### Ignored Items

Items filtered out during transformation (defined in `etl_service.py`):

```python
IGNORED_ITEMS = ['dine in', 'to go', 'free water']
```

Also filters any item with $0 price.

---

## Data Transformations

### 1. Size Normalization

Standardizes size variations from Square:

| Input | Output |
|-------|--------|
| `16 oz.` | `16 oz` |
| `16oz` | `16 oz` |
| `8 oz.` | `8 oz` |
| `12 oz.` | `12 oz` |
| `12 oz 510` | `12 oz` |
| `20 oz` | `20 oz` (unchanged) |

### 2. Latte Grouping

All items containing "latte" (case-insensitive) are grouped under "Latte":

| Input | Output |
|-------|--------|
| `Latte` | `Latte` |
| `Iced Latte` | `Latte` |
| `Vanilla Latte` | `Latte` |
| `Oat Milk Latte` | `Latte` |

### 3. Modifier Price Inclusion

Total sale price = gross_sales + sum(modifier_prices)

```
Latte $5.50 + Oat Milk $0.75 + Extra Shot $1.00 = $7.25 total
```

### 4. Daily Aggregation

Groups by: `item_name + item_category + sale_date + location_id`

Aggregates:
- `qty`: SUM
- `sale_price`: SUM

---

## File Structure

```
analytics-etl/
├── app/
│   ├── models/
│   │   └── __init__.py      # SQLAlchemy ORM models (Location, Sale)
│   ├── services/
│   │   ├── database_service.py   # PostgreSQL operations (ORM)
│   │   ├── etl_service.py        # Pandas transformation logic
│   │   └── square_service.py     # Square API client
│   └── utils/
│       └── config.py             # Environment configuration
├── dags/
│   └── bakehouse_etl_dag.py      # Airflow DAG definition
├── docker/
│   └── init.sql                  # Database schema
├── .env.example                  # Environment template
├── docker-compose.yml            # Local development setup
├── requirements.txt              # Python dependencies
├── test_etl.py                   # Manual testing script
└── guide.md                      # This file
```

### Key Files

**`app/models/__init__.py`** - SQLAlchemy models
```python
class Location(Base):
    id, name, square_id

class Sale(Base):
    id, item_name, item_category, sale_price, qty,
    sale_date, month, day_of_week, location_id
```

**`app/services/etl_service.py`** - Core transformation
```python
def transform_orders(orders, location_id):
    # 1. Extract line items
    # 2. Filter ignored items
    # 3. Calculate total price (with modifiers)
    # 4. Apply transformations (normalize_size, get_item_category)
    # 5. Aggregate with Pandas groupby
    return aggregated.to_dict('records')
```

**`app/services/database_service.py`** - Database operations
```python
def insert_sales(sales_data):     # Insert via ORM
def get_all_locations():          # Query locations
def delete_sales_by_date(...)     # Delete for re-runs
```

---

## Database Schema

```sql
-- Store locations
CREATE TABLE locations (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    square_id TEXT NOT NULL UNIQUE
);

-- Aggregated daily sales
CREATE TABLE sales (
    id SERIAL PRIMARY KEY,
    item_name TEXT NOT NULL,       -- e.g., 'Latte', 'Croissant Plain'
    item_category TEXT,            -- e.g., '16 oz', 'Regular'
    sale_price NUMERIC(10,2),      -- Total including modifiers
    qty INTEGER,                   -- Quantity sold
    sale_date DATE,                -- Date of sale
    month TEXT,                    -- e.g., '2025-01'
    day_of_week TEXT,              -- e.g., 'Monday'
    location_id INTEGER REFERENCES locations(id)
);
```

---

## Troubleshooting

### "No module named 'pandas'"
```bash
source venv/bin/activate
pip install pandas
```

### "Database connection failed"
1. Check `.env` credentials
2. Ensure PostgreSQL is running: `docker-compose up -d bakehouse_db`
3. Test connection: `python test_etl.py --db`

### "Square API connection failed"
1. Verify `SQUARE_ACCESS_TOKEN` in `.env`
2. Check token hasn't expired
3. Test connection: `python test_etl.py --square`

### Re-running ETL for a specific date
```python
from app.services.database_service import delete_sales_by_date
from datetime import date

# Delete existing data first
delete_sales_by_date(location_id=1, sale_date=date(2025, 1, 15))

# Then re-run the ETL
```

---

*This documentation was created with assistance from Claude.*
