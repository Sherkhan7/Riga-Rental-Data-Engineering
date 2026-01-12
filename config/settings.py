"""
Configuration Settings for Riga Rental Data Engineering System

This file centralizes all configuration parameters for the MongoDB data pipeline.

WHY MONGODB?
============
MongoDB is employed in this project for the following justified reasons:

1. SCHEMA FLEXIBILITY FOR RAW DATA INGESTION
   - Real estate listings from different sources have varying attributes
   - Some listings have "house_seria", others don't
   - MongoDB's document model handles this heterogeneity naturally
   - No need for ALTER TABLE when new fields appear

2. NATIVE GEOSPATIAL SUPPORT
   - MongoDB has built-in 2dsphere indexing for geo queries
   - Efficient $near, $geoWithin queries for location-based analysis
   - Critical for rental price analysis where location is key

3. AGGREGATION PIPELINE FOR ANALYTICS
   - Powerful aggregation framework for data transformation
   - Supports complex grouping, filtering, and statistical operations
   - Perfect for computing district averages, price distributions

4. DOCUMENT-BASED STORAGE FOR SEMI-STRUCTURED DATA
   - Property descriptions, amenities lists vary per listing
   - Nested documents store related data together
   - Better read performance for complete listing retrieval

5. ACADEMIC/COURSE REQUIREMENT
   - Course focuses on specialized database technologies
   - MongoDB demonstrates NoSQL capabilities vs traditional RDBMS
"""

import os
from dataclasses import dataclass, field
from typing import Optional
from pathlib import Path


@dataclass
class MongoDBConfig:
    """
    MongoDB Configuration
    
    Default: Local MongoDB instance on standard port
    Production: Configure via environment variables
    """
    host: str = field(default_factory=lambda: os.getenv("MONGO_HOST", "localhost"))
    port: int = field(default_factory=lambda: int(os.getenv("MONGO_PORT", "27017")))
    database: str = field(default_factory=lambda: os.getenv("MONGO_DATABASE", "riga_rental_db"))
    username: Optional[str] = field(default_factory=lambda: os.getenv("MONGO_USERNAME"))
    password: Optional[str] = field(default_factory=lambda: os.getenv("MONGO_PASSWORD"))
    
    # Collection names with clear purposes
    RAW_COLLECTION = "raw_listings"           # Original data as-is from source
    CLEAN_COLLECTION = "apartments_clean"      # Cleaned and validated data
    ENRICHED_COLLECTION = "apartments_enriched"  # Data with derived features
    ERROR_COLLECTION = "transformation_errors"    # Failed transformations for debugging
    
    @property
    def connection_string(self) -> str:
        """Build MongoDB connection string"""
        if self.username and self.password:
            return f"mongodb://{self.username}:{self.password}@{self.host}:{self.port}/"
        return f"mongodb://{self.host}:{self.port}/"
    
    def get_connection_info(self) -> dict:
        """Return connection info for logging (without password)"""
        return {
            "host": self.host,
            "port": self.port,
            "database": self.database,
            "has_auth": bool(self.username and self.password)
        }


@dataclass
class DataConfig:
    """Data paths and source configuration"""
    base_path: Path = field(default_factory=lambda: Path(__file__).parent.parent)
    
    @property
    def raw_data_path(self) -> Path:
        return self.base_path / "data" / "riga_re.csv"
    
    @property
    def output_path(self) -> Path:
        return self.base_path / "data" / "output"
    
    # Data source information (Kaggle dataset)
    SOURCE_NAME = "Kaggle Riga Real Estate Dataset"
    SOURCE_URL = "https://www.kaggle.com/datasets/trolukovich/riga-real-estate-dataset"
    SOURCE_AUTHOR = "Dmitry Yemelyanov (data cleaning)"
    
    # Riga city center coordinates (for distance calculations)
    RIGA_CENTER_LAT = 56.9496
    RIGA_CENTER_LON = 24.1052


@dataclass  
class CleaningConfig:
    """
    Data cleaning parameters
    
    These thresholds are based on analysis of the Riga rental market
    and common sense constraints for valid apartment listings.
    """
    # Price constraints (EUR/month for rentals)
    MIN_RENTAL_PRICE = 50       # Below 50 EUR is likely error or parking
    MAX_RENTAL_PRICE = 5000     # Above 5000 EUR is luxury/commercial
    
    # Area constraints (square meters)
    MIN_AREA = 10               # Below 10 sqm is not a livable apartment
    MAX_AREA = 500              # Above 500 sqm is likely commercial
    
    # Room constraints
    MIN_ROOMS = 1
    MAX_ROOMS = 10
    
    # Floor constraints
    MIN_FLOOR = 1
    MAX_FLOOR = 30
    
    # Geographic bounds for Riga
    RIGA_LAT_MIN = 56.85
    RIGA_LAT_MAX = 57.10
    RIGA_LON_MIN = 23.90
    RIGA_LON_MAX = 24.35


@dataclass
class FeatureConfig:
    """Feature engineering configuration"""
    # Distance bands from city center (meters)
    DISTANCE_BANDS = [1000, 2000, 3000, 5000, 10000]


@dataclass
class TemporalConfig:
    """
    Temporal database configuration
    
    Implements temporal database concepts from the course:
    - Valid Time: When the data is true in the real world
    - Transaction Time: When the data was stored in the database
    - Bitemporal: Both valid time and transaction time
    """
    # Enable temporal tracking
    ENABLE_TEMPORAL = True
    
    # Temporal validity periods
    DEFAULT_VALIDITY_DAYS = 365  # Listings valid for 1 year by default
    
    # Time-series aggregation periods
    AGGREGATION_PERIODS = ["daily", "weekly", "monthly", "quarterly", "yearly"]
    
    # Temporal query window (for performance)
    MAX_HISTORY_DAYS = 730  # 2 years of history


@dataclass
class AppConfig:
    """Main application configuration aggregating all configs"""
    mongo: MongoDBConfig = field(default_factory=MongoDBConfig)
    data: DataConfig = field(default_factory=DataConfig)
    cleaning: CleaningConfig = field(default_factory=CleaningConfig)
    features: FeatureConfig = field(default_factory=FeatureConfig)
    temporal: TemporalConfig = field(default_factory=TemporalConfig)
    
    # Logging
    LOG_LEVEL: str = field(default_factory=lambda: os.getenv("LOG_LEVEL", "INFO"))
    LOG_FORMAT: str = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"


# Global configuration instance
config = AppConfig()


def get_config() -> AppConfig:
    """Get the global configuration instance"""
    return config


def print_config_summary():
    """Print configuration summary for debugging"""
    print("=" * 60)
    print("RIGA RENTAL DATA ENGINEERING - CONFIGURATION SUMMARY")
    print("=" * 60)
    print(f"\nMongoDB Connection:")
    print(f"  Host: {config.mongo.host}")
    print(f"  Port: {config.mongo.port}")
    print(f"  Database: {config.mongo.database}")
    print(f"  Collections:")
    print(f"    - Raw: {config.mongo.RAW_COLLECTION}")
    print(f"    - Clean: {config.mongo.CLEAN_COLLECTION}")
    print(f"    - Enriched: {config.mongo.ENRICHED_COLLECTION}")
    print(f"\nData Source:")
    print(f"  {config.data.SOURCE_NAME}")
    print(f"  {config.data.SOURCE_URL}")
    print(f"\nCleaning Constraints:")
    print(f"  Price: {config.cleaning.MIN_RENTAL_PRICE} - {config.cleaning.MAX_RENTAL_PRICE} EUR")
    print(f"  Area: {config.cleaning.MIN_AREA} - {config.cleaning.MAX_AREA} sqm")
    print("=" * 60)


if __name__ == "__main__":
    print_config_summary()
