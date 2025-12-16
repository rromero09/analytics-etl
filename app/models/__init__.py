"""
SQLAlchemy ORM Models for Bakehouse ETL

Defines the database schema using SQLAlchemy declarative models.
"""

from sqlalchemy import Column, Integer, String, Numeric, Date, ForeignKey
from sqlalchemy.orm import declarative_base, relationship

Base = declarative_base()


class Location(Base):
    """Store location (maps to Square location ID)."""
    __tablename__ = 'locations'

    id = Column(Integer, primary_key=True)
    name = Column(String, nullable=False)
    square_id = Column(String, nullable=False, unique=True)

    sales = relationship("Sale", back_populates="location")

    def to_dict(self):
        return {
            'id': self.id,
            'name': self.name,
            'square_id': self.square_id
        }


class Sale(Base):
    """Daily aggregated sales record."""
    __tablename__ = 'sales'

    id = Column(Integer, primary_key=True)
    item_name = Column(String, nullable=False)
    item_category = Column(String)
    sale_price = Column(Numeric(10, 2))  # Total including modifiers
    qty = Column(Integer)
    sale_date = Column(Date)
    month = Column(String)  # e.g., '2025-01'
    day_of_week = Column(String)  # e.g., 'Monday'
    location_id = Column(Integer, ForeignKey('locations.id'))

    location = relationship("Location", back_populates="sales")

    def to_dict(self):
        return {
            'id': self.id,
            'item_name': self.item_name,
            'item_category': self.item_category,
            'sale_price': float(self.sale_price) if self.sale_price else 0.0,
            'qty': self.qty,
            'sale_date': self.sale_date,
            'month': self.month,
            'day_of_week': self.day_of_week,
            'location_id': self.location_id
        }
