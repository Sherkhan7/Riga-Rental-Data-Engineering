"""
Spatial Queries Module

This module demonstrates MongoDB's geospatial query capabilities,
which is a KEY JUSTIFICATION for using MongoDB in this project.

MONGODB GEOSPATIAL FEATURES
===========================
MongoDB provides native support for geospatial queries:

1. $near - Find documents near a point (sorted by distance)
2. $geoWithin - Find documents within a shape
3. $geoIntersects - Find documents that intersect with a geometry
4. $geoNear - Aggregation stage for distance calculations

These queries are powered by 2dsphere indexes for accurate
Earth-surface calculations (accounting for curvature).

WHY NOT POSTGRESQL/POSTGIS?
===========================
While PostGIS is more powerful for complex spatial analysis,
MongoDB's geospatial features are:
- Simpler to set up (no extension required)
- Integrated with document model
- Sufficient for basic proximity queries
- Better for semi-structured data alongside spatial

For this rental price prediction project, we need:
- Find apartments within X km of city center
- Calculate distance to center as a feature
- Group by geographic zones

MongoDB handles all these efficiently with 2dsphere indexing.
"""

from typing import Dict, List, Optional
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from config import config
from etl.database import get_collection

logger = logging.getLogger(__name__)


class SpatialQueries:
    """
    MongoDB geospatial query operations for rental data
    
    Demonstrates key MongoDB features that justify its use
    over traditional relational databases for this project.
    """
    
    def __init__(self, collection_name: str = None):
        """
        Initialize with specified collection
        
        Args:
            collection_name: MongoDB collection to query
                           Defaults to enriched collection
        """
        if collection_name is None:
            collection_name = config.mongo.ENRICHED_COLLECTION
        
        self.collection = get_collection(collection_name)
        
        # Riga city center
        self.riga_center = {
            "type": "Point",
            "coordinates": [config.data.RIGA_CENTER_LON, config.data.RIGA_CENTER_LAT]
        }
    
    def find_near_center(self, max_distance_km: float = 3.0, 
                         limit: int = 100) -> List[Dict]:
        """
        Find apartments within specified distance of city center
        
        MONGODB FEATURE: $near query with 2dsphere index
        
        This is efficient because MongoDB uses spatial index to
        quickly filter candidates before calculating exact distances.
        
        Args:
            max_distance_km: Maximum distance in kilometers
            limit: Maximum number of results
            
        Returns:
            List of apartments sorted by distance
        """
        max_distance_m = max_distance_km * 1000
        
        cursor = self.collection.find({
            "location": {
                "$near": {
                    "$geometry": self.riga_center,
                    "$maxDistance": max_distance_m
                }
            }
        }).limit(limit)
        
        results = []
        for doc in cursor:
            doc.pop("_id", None)
            doc.pop("_metadata", None)
            results.append(doc)
        
        return results
    
    def find_in_district(self, district: str) -> List[Dict]:
        """
        Find all apartments in a specific district
        
        Args:
            district: District name (e.g., "centrs", "Purvciems")
            
        Returns:
            List of apartments in the district
        """
        cursor = self.collection.find({"district": district})
        
        results = []
        for doc in cursor:
            doc.pop("_id", None)
            doc.pop("_metadata", None)
            results.append(doc)
        
        return results
    
    def get_distance_statistics(self) -> List[Dict]:
        """
        Compute rental statistics by distance from city center
        
        MONGODB FEATURE: Aggregation pipeline with $bucket
        
        Groups apartments into distance bands and computes
        aggregate statistics for each band.
        
        Returns:
            List of statistics per distance band
        """
        pipeline = [
            {
                "$bucket": {
                    "groupBy": "$distance_to_center",
                    "boundaries": [0, 1000, 2000, 3000, 5000, 10000, 50000],
                    "default": "far",
                    "output": {
                        "count": {"$sum": 1},
                        "avg_price": {"$avg": "$price"},
                        "min_price": {"$min": "$price"},
                        "max_price": {"$max": "$price"},
                        "avg_price_per_sqm": {"$avg": "$price_per_sqm"},
                        "avg_area": {"$avg": "$area_sqm"}
                    }
                }
            }
        ]
        
        results = list(self.collection.aggregate(pipeline))
        
        # Format distance bands for readability
        for r in results:
            if isinstance(r["_id"], (int, float)):
                r["distance_band"] = f"{r['_id']/1000:.0f}km - {r['_id']/1000 + 1:.0f}km"
            else:
                r["distance_band"] = str(r["_id"])
        
        return results
    
    def find_with_geonear(self, max_distance_km: float = 5.0) -> List[Dict]:
        """
        Find apartments with calculated distance using $geoNear
        
        MONGODB FEATURE: $geoNear aggregation stage
        
        Unlike $near, this adds the calculated distance to each document,
        which is useful for analysis and feature engineering.
        
        Args:
            max_distance_km: Maximum distance in kilometers
            
        Returns:
            List of apartments with 'distance_meters' field
        """
        pipeline = [
            {
                "$geoNear": {
                    "near": self.riga_center,
                    "distanceField": "distance_meters",
                    "maxDistance": max_distance_km * 1000,
                    "spherical": True
                }
            },
            {
                "$project": {
                    "_id": 0,
                    "district": 1,
                    "street": 1,
                    "price": 1,
                    "area_sqm": 1,
                    "rooms": 1,
                    "distance_meters": {"$round": ["$distance_meters", 0]}
                }
            },
            {"$limit": 50}
        ]
        
        return list(self.collection.aggregate(pipeline))
    
    def find_in_polygon(self, polygon_coords: List[List[float]]) -> List[Dict]:
        """
        Find apartments within a polygon area
        
        MONGODB FEATURE: $geoWithin with $polygon
        
        Useful for finding apartments in custom-defined areas.
        
        Args:
            polygon_coords: List of [lon, lat] coordinate pairs
                           defining the polygon (first and last should match)
            
        Returns:
            List of apartments within the polygon
        """
        cursor = self.collection.find({
            "location": {
                "$geoWithin": {
                    "$geometry": {
                        "type": "Polygon",
                        "coordinates": [polygon_coords]
                    }
                }
            }
        })
        
        results = []
        for doc in cursor:
            doc.pop("_id", None)
            doc.pop("_metadata", None)
            results.append(doc)
        
        return results
    
    def get_district_centers(self) -> List[Dict]:
        """
        Calculate approximate center of each district
        
        MONGODB FEATURE: Aggregation with coordinate averaging
        
        Returns:
            List of districts with center coordinates
        """
        pipeline = [
            {
                "$group": {
                    "_id": "$district",
                    "count": {"$sum": 1},
                    "avg_lon": {"$avg": {"$arrayElemAt": ["$location.coordinates", 0]}},
                    "avg_lat": {"$avg": {"$arrayElemAt": ["$location.coordinates", 1]}},
                    "avg_price": {"$avg": "$price"}
                }
            },
            {"$sort": {"count": -1}}
        ]
        
        results = list(self.collection.aggregate(pipeline))
        
        for r in results:
            r["district"] = r.pop("_id")
            r["center"] = {
                "type": "Point",
                "coordinates": [r["avg_lon"], r["avg_lat"]]
            }
        
        return results
    
    def price_by_location_zone(self) -> List[Dict]:
        """
        Get price statistics by pre-computed location zone
        
        Returns:
            Price statistics per location zone
        """
        pipeline = [
            {
                "$group": {
                    "_id": "$location_zone",
                    "count": {"$sum": 1},
                    "avg_price": {"$avg": "$price"},
                    "std_price": {"$stdDevPop": "$price"},
                    "avg_price_per_sqm": {"$avg": "$price_per_sqm"}
                }
            },
            {"$sort": {"avg_price": -1}}
        ]
        
        return list(self.collection.aggregate(pipeline))


def run_spatial_demo():
    """Demonstrate spatial query capabilities"""
    logging.basicConfig(level=logging.INFO, format=config.LOG_FORMAT)
    
    print("\n" + "=" * 60)
    print("MONGODB GEOSPATIAL QUERIES DEMONSTRATION")
    print("=" * 60)
    print("\nThis demonstrates why MongoDB is appropriate for this project:")
    print("- Native geospatial indexing (2dsphere)")
    print("- Efficient proximity queries ($near, $geoNear)")
    print("- Spatial aggregations for analytics")
    print("-" * 60)
    
    queries = SpatialQueries()
    
    # 1. Find apartments near city center
    print("\n1. APARTMENTS WITHIN 2KM OF RIGA CENTER")
    print("-" * 40)
    nearby = queries.find_near_center(max_distance_km=2.0, limit=5)
    print(f"Found {len(nearby)} apartments")
    for apt in nearby[:3]:
        print(f"  {apt['district']}: EUR {apt['price']}/month, "
              f"{apt['area_sqm']}sqm, {apt['rooms']} rooms")
    
    # 2. Distance statistics
    print("\n2. PRICE BY DISTANCE FROM CENTER")
    print("-" * 40)
    dist_stats = queries.get_distance_statistics()
    for band in dist_stats:
        print(f"  {band.get('distance_band', band['_id'])}: "
              f"EUR {band['avg_price']:.0f} avg (n={band['count']})")
    
    # 3. GeoNear with distance
    print("\n3. GEONEAR AGGREGATION (with calculated distance)")
    print("-" * 40)
    geonear_results = queries.find_with_geonear(max_distance_km=3.0)
    for apt in geonear_results[:5]:
        print(f"  {apt['district']}: {apt['distance_meters']}m from center, EUR {apt['price']}")
    
    # 4. District centers
    print("\n4. DISTRICT ANALYSIS")
    print("-" * 40)
    districts = queries.get_district_centers()
    for d in districts[:5]:
        print(f"  {d['district']}: EUR {d['avg_price']:.0f} avg (n={d['count']})")
    
    # 5. Location zone statistics
    print("\n5. PRICE BY LOCATION ZONE")
    print("-" * 40)
    zones = queries.price_by_location_zone()
    for z in zones:
        if z["_id"]:
            print(f"  {z['_id']}: EUR {z['avg_price']:.0f} avg, "
                  f"EUR {z['avg_price_per_sqm']:.1f}/sqm (n={z['count']})")
    
    print("\n" + "=" * 60)
    print("MONGODB GEOSPATIAL FEATURES DEMONSTRATED:")
    print("✓ 2dsphere indexing for efficient spatial queries")
    print("✓ $near for proximity search")
    print("✓ $geoNear for distance calculations")
    print("✓ $bucket aggregation for distance bands")
    print("✓ Spatial data integrated with document model")
    print("=" * 60)


if __name__ == "__main__":
    run_spatial_demo()
