"""
Configuration - Loads settings from environment variables

Simple config loader that reads database and API credentials.
"""

import os
from dotenv import load_dotenv

# Load .env file if it exists
load_dotenv()


# =============================================================================
# DATABASE SETTINGS
# =============================================================================

# Check if we're in production or development
ENVIRONMENT = os.getenv('ENVIRONMENT', 'development')

if ENVIRONMENT == 'production':
    # Production database (AWS RDS)
    DB_HOST = os.getenv('PROD_DB_HOST') or os.getenv('DB_HOST')
    DB_PORT = os.getenv('PROD_DB_PORT') or os.getenv('DB_PORT', '5432')
    DB_NAME = os.getenv('PROD_DB_NAME') or os.getenv('DB_NAME')
    DB_USER = os.getenv('PROD_DB_USER') or os.getenv('DB_USER')
    DB_PASSWORD = os.getenv('PROD_DB_PASSWORD') or os.getenv('DB_PASSWORD')
else:
    # Local development database
    DB_HOST = os.getenv('LOCAL_DB_HOST', 'localhost')
    DB_PORT = os.getenv('LOCAL_DB_PORT', '5432')
    DB_NAME = os.getenv('LOCAL_DB_NAME', 'bakehouse')
    DB_USER = os.getenv('LOCAL_DB_USER', 'postgres')
    DB_PASSWORD = os.getenv('LOCAL_DB_PASSWORD', 'password')


# =============================================================================
# SQUARE API SETTINGS
# =============================================================================

SQUARE_ACCESS_TOKEN = os.getenv('SQUARE_ACCESS_TOKEN')


# =============================================================================
# HELPER FUNCTION
# =============================================================================

def get_database_url():
    """
    Build the database connection URL for SQLAlchemy.

    Returns something like:
    postgresql://user:password@host:port/database
    """
    # Handle special characters in password
    from urllib.parse import quote_plus
    safe_password = quote_plus(DB_PASSWORD)

    url = f"postgresql://{DB_USER}:{safe_password}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

    # Add SSL for production
    if ENVIRONMENT == 'production':
        url += "?sslmode=require"

    return url


# =============================================================================
# QUICK TEST
# =============================================================================

if __name__ == "__main__":
    print("Configuration loaded:")
    print(f"  Environment: {ENVIRONMENT}")
    print(f"  Database: {DB_HOST}:{DB_PORT}/{DB_NAME}")
    print(f"  User: {DB_USER}")
    print(f"  Square Token: {'SET' if SQUARE_ACCESS_TOKEN else 'NOT SET'}")
