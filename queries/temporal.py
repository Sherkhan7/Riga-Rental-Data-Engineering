"""
Temporal Database Queries Module

This module demonstrates TEMPORAL DATABASE concepts from the course:

1. VALID TIME (Application Time)
   - When the data is true in the real world
   - Example: Apartment is available from Jan 1 to Dec 31

2. TRANSACTION TIME (System Time)  
   - When the data was recorded in the database
   - Example: Listing was created on Jan 15 at 10:30 AM

3. BITEMPORAL DATA
   - Combines both valid time and transaction time
   - Allows queries like "What did we know on date X about date Y?"

4. TEMPORAL QUERIES
   - Point-in-time queries (snapshot at specific date)
   - Period queries (data valid during a time range)
   - Historical queries (how data changed over time)

MONGODB TEMPORAL IMPLEMENTATION
================================
MongoDB natively supports temporal features through:
- ISODate fields for timestamps
- Indexes on date fields for performance
- Aggregation pipeline for temporal analytics
- $match, $bucket, $group for time-based queries

References:
- Snodgrass, R. T. (2000). Developing Time-Oriented Database Applications in SQL
- MongoDB Time Series Collections (introduced in MongoDB 5.0+)
"""

from datetime import datetime, timedelta
from typing import Dict, List, Optional
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from config import config
from etl.database import get_db, get_collection

logger = logging.getLogger(__name__)


class TemporalQueries:
    """
    Implements temporal database query patterns
    
    TEMPORAL CONCEPTS DEMONSTRATED:
    1. Valid Time Queries - When is the data valid?
    2. Transaction Time Queries - When was it recorded?
    3. Bitemporal Queries - Combines both time dimensions
    4. Time Series Analytics - Aggregations over time
    """
    
    def __init__(self):
        self.db = get_db()
        self.collection = get_collection(config.mongo.ENRICHED_COLLECTION)
    
    def query_valid_at_time(self, target_date: datetime) -> List[Dict]:
        """
        VALID TIME QUERY: Find listings valid at a specific point in time
        
        This demonstrates the VALID TIME concept from temporal databases.
        Returns all listings where:
        - valid_from <= target_date
        - valid_to >= target_date (or is null/current)
        
        Args:
            target_date: The point in time to query
            
        Returns:
            List of documents valid at that time
        """
        query = {
            "valid_from": {"$lte": target_date},
            "$or": [
                {"valid_to": {"$gte": target_date}},
                {"valid_to": None}
            ]
        }
        
        results = list(self.collection.find(query).limit(10))
        logger.info(f"Found {len(results)} listings valid at {target_date}")
        return results
    
    def query_created_in_period(self, start_date: datetime, end_date: datetime) -> List[Dict]:
        """
        TRANSACTION TIME QUERY: Find listings created during a time period
        
        This demonstrates the TRANSACTION TIME concept.
        Returns listings where the creation timestamp falls within the period.
        
        Args:
            start_date: Start of period
            end_date: End of period
            
        Returns:
            List of documents created in that period
        """
        query = {
            "created_at": {
                "$gte": start_date,
                "$lte": end_date
            }
        }
        
        results = list(self.collection.find(query).limit(10))
        logger.info(f"Found {len(results)} listings created between {start_date} and {end_date}")
        return results
    
    def query_price_history(self, listing_id: str) -> List[Dict]:
        """
        TEMPORAL HISTORY QUERY: Track price changes over time
        
        Shows how a listing's price has changed historically.
        Demonstrates temporal tracking of attribute changes.
        
        Args:
            listing_id: The listing to track
            
        Returns:
            List of price history entries
        """
        pipeline = [
            {"$match": {"listing_id": listing_id}},
            {"$sort": {"transaction_time": 1}},
            {"$project": {
                "price": 1,
                "transaction_time": 1,
                "valid_from": 1,
                "valid_to": 1
            }}
        ]
        
        results = list(self.collection.aggregate(pipeline))
        logger.info(f"Found {len(results)} price history entries for listing {listing_id}")
        return results
    
    def analyze_price_trends_over_time(self, period: str = "monthly") -> List[Dict]:
        """
        TEMPORAL AGGREGATION: Analyze price trends over time periods
        
        Demonstrates time-series aggregation using MongoDB's date operators.
        Groups data by time periods and calculates statistics.
        
        Args:
            period: Aggregation period (daily, weekly, monthly, quarterly, yearly)
            
        Returns:
            Time-series statistics
        """
        # Define date grouping based on period
        date_group = {
            "daily": {"$dayOfYear": "$created_at"},
            "weekly": {"$week": "$created_at"},
            "monthly": {"$month": "$created_at"},
            "quarterly": {
                "$switch": {
                    "branches": [
                        {"case": {"$lte": [{"$month": "$created_at"}, 3]}, "then": 1},
                        {"case": {"$lte": [{"$month": "$created_at"}, 6]}, "then": 2},
                        {"case": {"$lte": [{"$month": "$created_at"}, 9]}, "then": 3},
                    ],
                    "default": 4
                }
            },
            "yearly": {"$year": "$created_at"}
        }
        
        pipeline = [
            {"$match": {"price": {"$exists": True, "$ne": None}}},
            {"$group": {
                "_id": {
                    "year": {"$year": "$created_at"},
                    "period": date_group.get(period, date_group["monthly"])
                },
                "avg_price": {"$avg": "$price"},
                "min_price": {"$min": "$price"},
                "max_price": {"$max": "$price"},
                "count": {"$sum": 1}
            }},
            {"$sort": {"_id.year": 1, "_id.period": 1}},
            {"$limit": 20}
        ]
        
        results = list(self.collection.aggregate(pipeline))
        logger.info(f"Generated {len(results)} time periods for {period} analysis")
        return results
    
    def bitemporal_query(self, as_of_date: datetime, for_date: datetime) -> List[Dict]:
        """
        BITEMPORAL QUERY: What did we know on date X about date Y?
        
        This is the most advanced temporal query type.
        Answers questions like: "What did we know on Jan 15 about apartments 
        that were supposed to be available on Feb 1?"
        
        Args:
            as_of_date: Transaction time (when we query the database state)
            for_date: Valid time (when the data should be valid)
            
        Returns:
            Documents that existed in database at as_of_date and were valid at for_date
        """
        query = {
            # Transaction time: Data must have been created before as_of_date
            "created_at": {"$lte": as_of_date},
            
            # Valid time: Data must be valid at for_date
            "valid_from": {"$lte": for_date},
            "$or": [
                {"valid_to": {"$gte": for_date}},
                {"valid_to": None}
            ]
        }
        
        results = list(self.collection.find(query).limit(10))
        logger.info(f"Bitemporal query: Found {len(results)} listings")
        logger.info(f"  As of: {as_of_date} (transaction time)")
        logger.info(f"  Valid for: {for_date} (valid time)")
        return results
    
    def temporal_join_with_spatial(self, target_date: datetime, 
                                   center_lat: float, center_lon: float,
                                   radius_meters: int) -> List[Dict]:
        """
        COMBINED TEMPORAL + SPATIAL QUERY
        
        Demonstrates integration of BOTH course concepts:
        - Temporal: Queries data valid at a specific time
        - Spatial: Filters by geographic proximity
        
        This is a powerful real-world query pattern.
        
        Args:
            target_date: When the listing should be valid
            center_lat: Center latitude
            center_lon: Center longitude  
            radius_meters: Search radius
            
        Returns:
            Listings that are both temporally valid and spatially near
        """
        pipeline = [
            # Temporal filter
            {"$match": {
                "valid_from": {"$lte": target_date},
                "$or": [
                    {"valid_to": {"$gte": target_date}},
                    {"valid_to": None}
                ]
            }},
            
            # Spatial filter using $geoNear
            {"$geoNear": {
                "near": {
                    "type": "Point",
                    "coordinates": [center_lon, center_lat]
                },
                "distanceField": "distance_meters",
                "maxDistance": radius_meters,
                "spherical": True
            }},
            
            {"$limit": 10},
            
            {"$project": {
                "price": 1,
                "district": 1,
                "distance_meters": 1,
                "valid_from": 1,
                "valid_to": 1,
                "created_at": 1
            }}
        ]
        
        results = list(self.collection.aggregate(pipeline))
        logger.info(f"Combined temporal-spatial query found {len(results)} listings")
        return results
    
    def seasonal_price_analysis(self) -> List[Dict]:
        """
        TEMPORAL PATTERN ANALYSIS: Identify seasonal pricing patterns
        
        Analyzes if rental prices vary by season/month.
        Uses temporal aggregation to group by calendar periods.
        
        Returns:
            Monthly statistics showing seasonal trends
        """
        pipeline = [
            {"$match": {"price": {"$exists": True, "$ne": None}}},
            {"$group": {
                "_id": {"$month": "$created_at"},
                "month_name": {
                    "$switch": {
                        "branches": [
                            {"case": {"$eq": [{"$month": "$created_at"}, 1]}, "then": "January"},
                            {"case": {"$eq": [{"$month": "$created_at"}, 2]}, "then": "February"},
                            {"case": {"$eq": [{"$month": "$created_at"}, 3]}, "then": "March"},
                            {"case": {"$eq": [{"$month": "$created_at"}, 4]}, "then": "April"},
                            {"case": {"$eq": [{"$month": "$created_at"}, 5]}, "then": "May"},
                            {"case": {"$eq": [{"$month": "$created_at"}, 6]}, "then": "June"},
                            {"case": {"$eq": [{"$month": "$created_at"}, 7]}, "then": "July"},
                            {"case": {"$eq": [{"$month": "$created_at"}, 8]}, "then": "August"},
                            {"case": {"$eq": [{"$month": "$created_at"}, 9]}, "then": "September"},
                            {"case": {"$eq": [{"$month": "$created_at"}, 10]}, "then": "October"},
                            {"case": {"$eq": [{"$month": "$created_at"}, 11]}, "then": "November"},
                            {"case": {"$eq": [{"$month": "$created_at"}, 12]}, "then": "December"},
                        ],
                        "default": "Unknown"
                    }
                },
                "avg_price": {"$avg": "$price"},
                "listing_count": {"$sum": 1}
            }},
            {"$sort": {"_id": 1}}
        ]
        
        results = list(self.collection.aggregate(pipeline))
        logger.info(f"Seasonal analysis completed for {len(results)} months")
        return results


def run_temporal_demo():
    """
    Demonstrate temporal database queries
    
    Shows all major temporal query patterns:
    1. Valid time queries
    2. Transaction time queries
    3. Bitemporal queries
    4. Temporal aggregations
    5. Combined temporal + spatial queries
    """
    print("\n" + "=" * 70)
    print("TEMPORAL DATABASE QUERIES DEMONSTRATION")
    print("=" * 70)
    print("\nDemonstrating temporal database concepts from the course:")
    print("- Valid Time (when data is true in real world)")
    print("- Transaction Time (when data was recorded)")
    print("- Bitemporal Queries (combining both time dimensions)")
    print("- Temporal Analytics (time-series aggregations)")
    
    tq = TemporalQueries()
    
    # 1. Valid Time Query
    print("\n" + "-" * 70)
    print("[1] VALID TIME QUERY")
    print("-" * 70)
    print("Query: Find all listings valid on a specific date")
    target_date = datetime(2024, 6, 15)
    print(f"Target date: {target_date.strftime('%Y-%m-%d')}")
    
    results = tq.query_valid_at_time(target_date)
    if results:
        print(f"\nFound {len(results)} listings valid at that time")
        sample = results[0]
        print(f"Sample listing:")
        print(f"  Price: €{sample.get('price', 'N/A')}")
        print(f"  Valid from: {sample.get('valid_from', 'N/A')}")
        print(f"  Valid to: {sample.get('valid_to', 'Current')}")
    
    # 2. Transaction Time Query
    print("\n" + "-" * 70)
    print("[2] TRANSACTION TIME QUERY")
    print("-" * 70)
    print("Query: Find all listings created in a specific time period")
    start = datetime(2024, 1, 1)
    end = datetime(2024, 3, 31)
    print(f"Period: {start.strftime('%Y-%m-%d')} to {end.strftime('%Y-%m-%d')}")
    
    results = tq.query_created_in_period(start, end)
    print(f"\nFound {len(results)} listings created in that period")
    
    # 3. Temporal Aggregation
    print("\n" + "-" * 70)
    print("[3] TEMPORAL AGGREGATION - Price Trends Over Time")
    print("-" * 70)
    print("Query: Analyze monthly price trends")
    
    trends = tq.analyze_price_trends_over_time("monthly")
    if trends:
        print(f"\nMonthly Price Trends:")
        print(f"{'Period':<15} {'Avg Price':>12} {'Count':>8}")
        print("-" * 40)
        for trend in trends[:6]:  # Show first 6 months
            period = f"{trend['_id']['year']}-{trend['_id']['period']:02d}"
            avg_price = trend['avg_price']
            count = trend['count']
            print(f"{period:<15} €{avg_price:>10.2f} {count:>8}")
    
    # 4. Seasonal Analysis
    print("\n" + "-" * 70)
    print("[4] SEASONAL PATTERN ANALYSIS")
    print("-" * 70)
    print("Query: Identify seasonal rental price patterns")
    
    seasonal = tq.seasonal_price_analysis()
    if seasonal:
        print(f"\nSeasonal Price Analysis:")
        print(f"{'Month':<12} {'Avg Price':>12} {'Listings':>10}")
        print("-" * 40)
        for month in seasonal[:12]:
            month_name = month['month_name']
            avg_price = month['avg_price']
            count = month['listing_count']
            print(f"{month_name:<12} €{avg_price:>10.2f} {count:>10}")
    
    # 5. Bitemporal Query
    print("\n" + "-" * 70)
    print("[5] BITEMPORAL QUERY")
    print("-" * 70)
    print("Query: What did we know on date X about date Y?")
    as_of = datetime(2024, 2, 1)
    for_date = datetime(2024, 3, 15)
    print(f"As of (transaction time): {as_of.strftime('%Y-%m-%d')}")
    print(f"Valid for (valid time): {for_date.strftime('%Y-%m-%d')}")
    
    results = tq.bitemporal_query(as_of, for_date)
    print(f"\nFound {len(results)} listings")
    print("(Listings that existed in DB on Feb 1 and were valid on Mar 15)")
    
    # 6. Combined Temporal + Spatial
    print("\n" + "-" * 70)
    print("[6] COMBINED TEMPORAL + SPATIAL QUERY")
    print("-" * 70)
    print("Query: Listings valid at a time AND near a location")
    print("Demonstrates integration of BOTH course concepts!")
    
    target_date = datetime(2024, 6, 1)
    results = tq.temporal_join_with_spatial(
        target_date=target_date,
        center_lat=config.data.RIGA_CENTER_LAT,
        center_lon=config.data.RIGA_CENTER_LON,
        radius_meters=2000
    )
    
    if results:
        print(f"\nFound {len(results)} listings:")
        print(f"- Temporally valid on: {target_date.strftime('%Y-%m-%d')}")
        print(f"- Spatially within: 2km of city center")
        print(f"\nSample result:")
        sample = results[0]
        print(f"  Price: €{sample.get('price', 'N/A')}")
        print(f"  Distance: {sample.get('distance_meters', 0):.0f}m")
        print(f"  Valid from: {sample.get('valid_from', 'N/A')}")
    
    # Summary
    print("\n" + "=" * 70)
    print("TEMPORAL DATABASE CONCEPTS DEMONSTRATED")
    print("=" * 70)
    print("✓ Valid Time - When data is true in the real world")
    print("✓ Transaction Time - When data was recorded in database")
    print("✓ Bitemporal - Combining both time dimensions")
    print("✓ Temporal Aggregations - Time-series analytics")
    print("✓ Temporal + Spatial Integration - Combined queries")
    print("\nAll queries use MongoDB native features:")
    print("- ISODate fields for timestamps")
    print("- Indexes on date fields")
    print("- Aggregation pipeline for analytics")
    print("=" * 70)


if __name__ == "__main__":
    run_temporal_demo()
