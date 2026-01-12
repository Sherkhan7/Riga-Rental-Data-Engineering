"""
Feature Enrichment Module

This module adds derived features for analytical purposes.
All features are justified based on real estate domain knowledge.

FEATURE ENGINEERING JUSTIFICATION
=================================
Each feature is added because research shows it affects rental prices:

1. DISTANCE TO CENTER: Apartments closer to city center are more expensive
2. PRICE PER SQM: Normalized price allows comparison across different sizes
3. FLOOR RATIO: Higher floors (with elevator) often command premium
4. ROOM DENSITY: Area per room indicates spaciousness
5. HOUSE TYPE ENCODING: Building type affects quality and price
6. DISTRICT AVERAGE: Neighborhood effect on pricing

References:
- Mikkola (2023) - Predicting apartment rental prices in Finland
- Karanko (2022) - Rental price prediction on Greater Helsinki apartments
"""

import math
from datetime import datetime
from typing import Dict, List, Optional
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from config import config
from etl.database import get_db, get_collection

logger = logging.getLogger(__name__)


class FeatureEnrichment:
    """
    Enriches cleaned data with additional features for analysis
    
    MONGODB AGGREGATION FEATURES
    ============================
    Uses MongoDB aggregation pipeline for:
    1. Computing district-level statistics
    2. Adding computed fields
    3. Batch transformations
    
    This demonstrates MongoDB's capability as an analytical engine,
    not just a storage system.
    """
    
    def __init__(self):
        self.clean_collection = get_collection(config.mongo.CLEAN_COLLECTION)
        self.enriched_collection = get_collection(config.mongo.ENRICHED_COLLECTION)
        self.district_stats = {}
        
        self.stats = {
            "processed": 0,
            "enriched": 0,
            "errors": 0
        }
    
    def _compute_district_statistics(self) -> Dict:
        """
        Compute aggregate statistics per district
        
        JUSTIFICATION: District average prices create a "neighborhood effect"
        feature that captures location-based pricing patterns.
        
        Uses MongoDB aggregation pipeline (WHY MONGODB)
        """
        pipeline = [
            {
                "$group": {
                    "_id": "$district",
                    "avg_price": {"$avg": "$price"},
                    "avg_price_per_sqm": {"$avg": "$price_per_sqm"},
                    "avg_area": {"$avg": "$area_sqm"},
                    "count": {"$sum": 1},
                    "std_price": {"$stdDevPop": "$price"},
                    "min_price": {"$min": "$price"},
                    "max_price": {"$max": "$price"}
                }
            }
        ]
        
        results = list(self.clean_collection.aggregate(pipeline))
        
        self.district_stats = {
            r["_id"]: {
                "avg_price": r["avg_price"],
                "avg_price_per_sqm": r["avg_price_per_sqm"],
                "avg_area": r["avg_area"],
                "count": r["count"],
                "std_price": r["std_price"] or 0,
                "price_range": r["max_price"] - r["min_price"]
            }
            for r in results if r["_id"] is not None
        }
        
        logger.info(f"Computed statistics for {len(self.district_stats)} districts")
        return self.district_stats
    
    def _encode_house_type(self, house_type: str) -> Dict:
        """
        Encode house type as features
        
        JUSTIFICATION: Building construction type affects:
        - Insulation and heating costs
        - Perceived quality
        - Price expectations
        
        Soviet-era panel buildings (Hrušč., 602.) are typically cheaper
        than modern masonry or brick buildings.
        """
        type_mapping = {
            "Panel": {"is_panel": 1, "is_brick": 0, "is_masonry": 0, "is_wood": 0, "is_modern": 0},
            "Brick": {"is_panel": 0, "is_brick": 1, "is_masonry": 0, "is_wood": 0, "is_modern": 0},
            "Masonry": {"is_panel": 0, "is_brick": 0, "is_masonry": 1, "is_wood": 0, "is_modern": 0},
            "Wood": {"is_panel": 0, "is_brick": 0, "is_masonry": 0, "is_wood": 1, "is_modern": 0},
            "Brick-Panel": {"is_panel": 1, "is_brick": 1, "is_masonry": 0, "is_wood": 0, "is_modern": 0},
        }
        
        return type_mapping.get(house_type, 
                               {"is_panel": 0, "is_brick": 0, "is_masonry": 0, "is_wood": 0, "is_modern": 0})
    
    def _encode_condition(self, condition: str) -> Dict:
        """
        Encode apartment condition as features
        
        JUSTIFICATION: Renovation status directly affects price.
        "All amenities" indicates full renovation, higher prices.
        """
        if condition == "All amenities":
            return {"is_renovated": 1, "has_partial_amenities": 0, "needs_renovation": 0}
        elif condition == "Partial amenities":
            return {"is_renovated": 0, "has_partial_amenities": 1, "needs_renovation": 0}
        else:
            return {"is_renovated": 0, "has_partial_amenities": 0, "needs_renovation": 1}
    
    def _encode_house_seria(self, seria: str) -> Dict:
        """
        Encode Soviet-era building series
        
        JUSTIFICATION: Soviet building series indicates construction era and quality:
        - Hrušč. (Khrushchevka): 1950s-60s, lower ceilings, smaller rooms
        - 602., 119.: Soviet panel series
        - LT proj.: Lithuanian project series
        - Jaun. (New): Modern construction
        - P. kara: Pre-war buildings
        """
        is_soviet_era = seria in ["Hrušč.", "602.", "119.", "LT proj.", "Specpr.", "M. ģim."]
        is_prewar = seria == "P. kara"
        is_modern = seria == "Jaun."
        is_renovated_series = seria == "Renov."
        
        return {
            "is_soviet_era": 1 if is_soviet_era else 0,
            "is_prewar": 1 if is_prewar else 0,
            "is_modern_build": 1 if is_modern else 0,
            "is_renovated_building": 1 if is_renovated_series else 0
        }
    
    def _calculate_floor_features(self, floor, total_floors) -> Dict:
        """
        Calculate floor-related features
        
        JUSTIFICATION:
        - Ground floor (1st): Often less desirable (noise, security)
        - Top floor: May have roof issues, but also views
        - Middle floors: Generally preferred
        - Floor ratio: Relative position in building
        """
        features = {
            "is_ground_floor": 0,
            "is_top_floor": 0,
            "floor_ratio": 0.5
        }
        
        if floor is None or total_floors is None:
            return features
            
        try:
            floor = int(floor)
            total_floors = int(total_floors)
            
            if total_floors > 0:
                features["floor_ratio"] = floor / total_floors
                
            features["is_ground_floor"] = 1 if floor == 1 else 0
            features["is_top_floor"] = 1 if floor == total_floors else 0
            
        except (ValueError, TypeError):
            pass
            
        return features
    
    def _enrich_document(self, doc: Dict) -> Dict:
        """
        Add all enriched features to a document
        """
        enriched = doc.copy()
        enriched.pop("_id", None)  # Remove original ID
        
        # District-level features (NEIGHBORHOOD EFFECT)
        district = doc.get("district")
        if district and district in self.district_stats:
            district_info = self.district_stats[district]
            enriched["district_avg_price"] = round(district_info["avg_price"], 2)
            enriched["district_avg_price_per_sqm"] = round(district_info["avg_price_per_sqm"], 2)
            enriched["district_listing_count"] = district_info["count"]
            
            # Price relative to district average
            if district_info["avg_price"] > 0:
                enriched["price_vs_district_avg"] = round(
                    doc["price"] / district_info["avg_price"], 4
                )
        
        # Room density (SPACIOUSNESS FEATURE)
        area = doc.get("area_sqm", 0)
        rooms = doc.get("rooms", 1)
        if rooms > 0:
            enriched["area_per_room"] = round(area / rooms, 2)
        
        # Floor features
        floor_features = self._calculate_floor_features(
            doc.get("floor"), 
            doc.get("total_floors")
        )
        enriched.update(floor_features)
        
        # House type encoding
        house_type_features = self._encode_house_type(doc.get("house_type"))
        enriched.update(house_type_features)
        
        # Condition encoding
        condition_features = self._encode_condition(doc.get("condition"))
        enriched.update(condition_features)
        
        # Building series encoding
        seria_features = self._encode_house_seria(doc.get("house_seria"))
        enriched.update(seria_features)
        
        # Distance bands (CATEGORICAL)
        distance = doc.get("distance_to_center", 0)
        if distance <= 1000:
            enriched["location_zone"] = "city_center"
        elif distance <= 3000:
            enriched["location_zone"] = "inner_city"
        elif distance <= 5000:
            enriched["location_zone"] = "mid_city"
        else:
            enriched["location_zone"] = "suburbs"
        
        # TEMPORAL FIELDS (preserve from previous stage)
        enriched["created_at"] = doc.get("created_at", datetime.utcnow())
        enriched["updated_at"] = datetime.utcnow()  # Update time during enrichment
        enriched["valid_from"] = doc.get("valid_from", datetime.utcnow())
        enriched["valid_to"] = doc.get("valid_to")  # None = currently valid
        
        # Metadata
        enriched["_metadata"] = {
            "enriched_at": datetime.utcnow(),
            "enrichment_version": "1.0"
        }
        
        return enriched
    
    def enrich(self, clear_existing: bool = True) -> Dict:
        """
        Enrich all cleaned documents with additional features
        
        Args:
            clear_existing: Clear existing enriched documents
            
        Returns:
            Enrichment statistics
        """
        if clear_existing:
            count = self.enriched_collection.count_documents({})
            if count > 0:
                logger.info(f"Clearing {count} existing enriched documents")
                self.enriched_collection.delete_many({})
        
        # Compute district statistics first
        self._compute_district_statistics()
        
        logger.info("Starting feature enrichment...")
        
        enriched_docs = []
        
        for doc in self.clean_collection.find():
            self.stats["processed"] += 1
            
            try:
                enriched_doc = self._enrich_document(doc)
                enriched_docs.append(enriched_doc)
                self.stats["enriched"] += 1
                
            except Exception as e:
                logger.error(f"Error enriching document: {e}")
                self.stats["errors"] += 1
        
        # Bulk insert
        if enriched_docs:
            result = self.enriched_collection.insert_many(enriched_docs)
            logger.info(f"Inserted {len(result.inserted_ids)} enriched documents")
        
        # Create indexes
        self.enriched_collection.create_index([("location", "2dsphere")])
        self.enriched_collection.create_index([("district", 1)])
        self.enriched_collection.create_index([("location_zone", 1)])
        self.enriched_collection.create_index([("price", 1)])
        
        self.stats["final_count"] = self.enriched_collection.count_documents({})
        
        return self.stats
    
    def get_feature_summary(self) -> Dict:
        """Get summary of enriched features"""
        pipeline = [
            {
                "$group": {
                    "_id": None,
                    "count": {"$sum": 1},
                    "location_zones": {"$addToSet": "$location_zone"},
                    "avg_area_per_room": {"$avg": "$area_per_room"},
                    "avg_district_avg_price": {"$avg": "$district_avg_price"},
                    "ground_floor_count": {
                        "$sum": {"$cond": [{"$eq": ["$is_ground_floor", 1]}, 1, 0]}
                    },
                    "top_floor_count": {
                        "$sum": {"$cond": [{"$eq": ["$is_top_floor", 1]}, 1, 0]}
                    },
                    "soviet_era_count": {
                        "$sum": {"$cond": [{"$eq": ["$is_soviet_era", 1]}, 1, 0]}
                    },
                    "renovated_count": {
                        "$sum": {"$cond": [{"$eq": ["$is_renovated", 1]}, 1, 0]}
                    }
                }
            }
        ]
        
        result = list(self.enriched_collection.aggregate(pipeline))
        return result[0] if result else {}
    
    def get_location_zone_stats(self) -> List[Dict]:
        """Get statistics by location zone"""
        pipeline = [
            {
                "$group": {
                    "_id": "$location_zone",
                    "count": {"$sum": 1},
                    "avg_price": {"$avg": "$price"},
                    "avg_price_per_sqm": {"$avg": "$price_per_sqm"},
                    "avg_area": {"$avg": "$area_sqm"}
                }
            },
            {"$sort": {"avg_price": -1}}
        ]
        
        return list(self.enriched_collection.aggregate(pipeline))


def run_enrichment(clear_existing: bool = True) -> Dict:
    """Run feature enrichment pipeline"""
    logging.basicConfig(
        level=logging.INFO,
        format=config.LOG_FORMAT
    )
    
    print("\n" + "=" * 60)
    print("RIGA RENTAL FEATURE ENRICHMENT")
    print("=" * 60)
    
    enrichment = FeatureEnrichment()
    stats = enrichment.enrich(clear_existing=clear_existing)
    
    print("\nEnrichment Statistics:")
    print(f"  Processed: {stats['processed']}")
    print(f"  Enriched: {stats['enriched']}")
    print(f"  Errors: {stats['errors']}")
    print(f"  Final count: {stats['final_count']}")
    
    # Feature summary
    summary = enrichment.get_feature_summary()
    print("\nFeature Summary:")
    print(f"  Location zones: {summary.get('location_zones', [])}")
    print(f"  Average area per room: {summary.get('avg_area_per_room', 0):.1f} sqm")
    print(f"  Ground floor apartments: {summary.get('ground_floor_count', 0)}")
    print(f"  Top floor apartments: {summary.get('top_floor_count', 0)}")
    print(f"  Soviet-era buildings: {summary.get('soviet_era_count', 0)}")
    print(f"  Renovated apartments: {summary.get('renovated_count', 0)}")
    
    # Location zone statistics
    print("\nPrice by Location Zone:")
    zone_stats = enrichment.get_location_zone_stats()
    for z in zone_stats:
        if z["_id"]:
            print(f"  {z['_id']}: €{z['avg_price']:.0f}/month (n={z['count']})")
    
    print("\n" + "=" * 60)
    
    return stats


if __name__ == "__main__":
    run_enrichment()
