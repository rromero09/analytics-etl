-- =============================================================================
-- DATABASE INITIALIZATION SCRIPT
-- =============================================================================
-- This runs automatically when PostgreSQL container starts for the first time.
-- Creates tables and adds a test location.
-- =============================================================================

-- Create the locations table
CREATE TABLE IF NOT EXISTS locations (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    square_id TEXT NOT NULL UNIQUE
);

-- Create the sales table
CREATE TABLE IF NOT EXISTS sales (
    id SERIAL PRIMARY KEY,
    item_name TEXT NOT NULL,
    item_category TEXT,
    sale_price NUMERIC(10,2),
    qty INTEGER,
    sale_date DATE,
    month TEXT,
    day_of_week TEXT,
    location_id INTEGER REFERENCES locations(id)
);

-- Create indexes for faster queries
CREATE INDEX IF NOT EXISTS idx_sales_date ON sales(sale_date);
CREATE INDEX IF NOT EXISTS idx_sales_location ON sales(location_id);
CREATE INDEX IF NOT EXISTS idx_sales_item ON sales(item_name);

-- Add a test location (replace with your real Square location ID later)
INSERT INTO locations (name, square_id)
VALUES ('Test Location', 'TEST_LOCATION_ID')
ON CONFLICT (square_id) DO NOTHING;

-- =============================================================================
-- TO USE WITH REAL DATA:
-- Update the location with your actual Square location ID:
--
--   UPDATE locations SET square_id = 'YOUR_REAL_ID' WHERE id = 1;
--
-- Or add your real location:
--
--   INSERT INTO locations (name, square_id) VALUES ('My Bakery', 'L5WST6KFZBT10');
-- =============================================================================
