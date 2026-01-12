"""
MongoDB Database Connection Module

This module handles MongoDB connection management with clear justification
for why MongoDB is the appropriate choice for this project.

MONGODB JUSTIFICATION FOR RENTAL DATA ENGINEERING
=================================================

1. DOCUMENT FLEXIBILITY
   Real estate data is inherently semi-structured. Different sources provide
   different fields, and even within the same source, listings may have
   varying attributes (some have "house_seria", some don't). MongoDB's
   document model handles this naturally without schema migrations.

2. NATIVE GEOSPATIAL INDEXING
   MongoDB's 2dsphere index enables efficient spatial queries:
   - Find apartments within X km of city center
   - Cluster apartments by neighborhood
   - Calculate distance-based features for analysis
   
3. AGGREGATION PIPELINE
   MongoDB's aggregation framework is powerful for data analytics:
   - Group by district to compute average prices
   - Filter and transform in a single pipeline
   - Support for statistical operators ($avg, $stdDev, etc.)

4. PERFORMANCE FOR READ-HEAVY WORKLOADS
   Rental price analysis is read-heavy (many queries, few writes).
   MongoDB excels at this pattern with its document model reducing joins.

5. SCALABILITY PATH
   While this is an academic project, MongoDB provides a clear path to
   scale horizontally if the dataset grows significantly.

Reference: Bartoszewski et al. (2019) - Comparison of PostGIS and MongoDB
for spatial data processing shows MongoDB handles geospatial queries efficiently.
"""

from pymongo import MongoClient, GEOSPHERE
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError
from typing import Optional
import logging
import sys
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))
from config import config

logger = logging.getLogger(__name__)


class DatabaseConnection:
    """
    MongoDB Connection Manager
    
    Implements singleton pattern to ensure single connection across the application.
    Provides methods for database operations with proper error handling.
    """
    
    _instance: Optional['DatabaseConnection'] = None
    _client: Optional[MongoClient] = None
    
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance
    
    def connect(self) -> MongoClient:
        """
        Establish MongoDB connection
        
        Returns:
            MongoClient: Connected MongoDB client
            
        Raises:
            ConnectionFailure: If connection cannot be established
        """
        if self._client is not None:
            return self._client
            
        try:
            logger.info(f"Connecting to MongoDB at {config.mongo.host}:{config.mongo.port}")
            
            self._client = MongoClient(
                config.mongo.connection_string,
                serverSelectionTimeoutMS=5000  # 5 second timeout
            )
            
            # Verify connection
            self._client.admin.command('ping')
            logger.info("MongoDB connection established successfully")
            
            return self._client
            
        except ServerSelectionTimeoutError as e:
            logger.error(f"MongoDB server not available: {e}")
            raise ConnectionFailure(
                "Cannot connect to MongoDB. Please ensure MongoDB is running.\n"
                "Start MongoDB with: docker-compose up -d"
            )
        except Exception as e:
            logger.error(f"MongoDB connection error: {e}")
            raise
    
    def get_database(self):
        """Get the application database"""
        client = self.connect()
        return client[config.mongo.database]
    
    def get_collection(self, collection_name: str):
        """
        Get a specific collection
        
        Args:
            collection_name: Name of the collection
            
        Returns:
            Collection object
        """
        db = self.get_database()
        return db[collection_name]
    
    def ensure_indexes(self):
        """
        Create necessary indexes for optimal query performance
        
        This demonstrates one of MongoDB's key advantages:
        Native geospatial indexing (2dsphere) for location-based queries.
        """
        db = self.get_database()
        
        # Index on clean apartments for geospatial queries
        clean_collection = db[config.mongo.CLEAN_COLLECTION]
        
        # 2dsphere index for geospatial queries (WHY MONGODB)
        clean_collection.create_index([("location", GEOSPHERE)])
        logger.info("Created 2dsphere geospatial index on 'location' field")
        
        # Compound index for common queries
        clean_collection.create_index([
            ("district", 1),
            ("price", 1)
        ])
        logger.info("Created compound index on 'district' and 'price'")
        
        # Index for price range queries
        clean_collection.create_index([("price_per_sqm", 1)])
        logger.info("Created index on 'price_per_sqm'")
        
        # Index on enriched collection
        enriched_collection = db[config.mongo.ENRICHED_COLLECTION]
        enriched_collection.create_index([("location", GEOSPHERE)])
        enriched_collection.create_index([("district", 1)])
        enriched_collection.create_index([("distance_to_center", 1)])
        
        # TEMPORAL INDEXES (TEMPORAL DATABASE FEATURE)
        # These indexes enable efficient temporal queries
        clean_collection.create_index([("created_at", 1)])
        clean_collection.create_index([("valid_from", 1)])
        clean_collection.create_index([("valid_to", 1)])
        clean_collection.create_index([("valid_from", 1), ("valid_to", 1)])  # Compound for range queries
        
        enriched_collection.create_index([("created_at", 1)])
        enriched_collection.create_index([("valid_from", 1)])
        enriched_collection.create_index([("valid_to", 1)])
        enriched_collection.create_index([("valid_from", 1), ("valid_to", 1)])
        
        logger.info("Created temporal indexes on created_at, valid_from, valid_to")
        logger.info("Created indexes on enriched collection")
    
    def get_stats(self) -> dict:
        """
        Get database statistics
        
        Returns:
            Dictionary with collection statistics
        """
        db = self.get_database()
        stats = {}
        
        for coll_name in [config.mongo.RAW_COLLECTION, 
                          config.mongo.CLEAN_COLLECTION,
                          config.mongo.ENRICHED_COLLECTION]:
            try:
                collection = db[coll_name]
                stats[coll_name] = {
                    "count": collection.count_documents({}),
                    "indexes": list(collection.index_information().keys())
                }
            except Exception as e:
                stats[coll_name] = {"error": str(e)}
        
        return stats
    
    def close(self):
        """Close the database connection"""
        if self._client is not None:
            self._client.close()
            self._client = None
            logger.info("MongoDB connection closed")
    
    def drop_database(self, confirm: bool = False):
        """
        Drop the entire database (use with caution!)
        
        Args:
            confirm: Must be True to actually drop
        """
        if not confirm:
            logger.warning("Database drop requested but not confirmed")
            return
            
        client = self.connect()
        client.drop_database(config.mongo.database)
        logger.warning(f"Database '{config.mongo.database}' dropped")


# Convenience functions for common operations
def get_db():
    """Get database connection (convenience function)"""
    return DatabaseConnection().get_database()


def get_collection(name: str):
    """Get collection by name (convenience function)"""
    return DatabaseConnection().get_collection(name)


def init_database():
    """Initialize database with indexes"""
    conn = DatabaseConnection()
    conn.connect()
    conn.ensure_indexes()
    return conn


if __name__ == "__main__":
    # Test connection
    logging.basicConfig(level=logging.INFO)
    
    print("\n" + "=" * 60)
    print("TESTING MONGODB CONNECTION")
    print("=" * 60)
    
    try:
        conn = init_database()
        stats = conn.get_stats()
        
        print("\nDatabase Statistics:")
        for coll, info in stats.items():
            print(f"\n  {coll}:")
            for key, value in info.items():
                print(f"    {key}: {value}")
                
        print("\n✓ MongoDB connection successful!")
        
    except ConnectionFailure as e:
        print(f"\n✗ Connection failed: {e}")
        print("\nTo start MongoDB, run:")
        print("  docker-compose up -d")
