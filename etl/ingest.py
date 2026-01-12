"""
Data Ingestion Module

This module handles loading raw data from the Kaggle dataset into MongoDB.
It preserves the original data without modifications for audit purposes.

DATA SOURCE INFORMATION
=======================
Dataset: Riga Real Estate Dataset
Source: Kaggle (https://www.kaggle.com/datasets/trolukovich/riga-real-estate-dataset)
Cleaned version: Dmitry Yemelyanov (Riga DS Club)

The dataset contains real apartment listings from Riga, Latvia with:
- Operation type (For rent, For sale)
- Location information (district, street, coordinates)
- Property characteristics (rooms, area, floor, house type)
- Price information

NOTE: We use REAL DATA from Kaggle, not self-generated data.
This addresses the professor's feedback: "Don't make conclusions on
the data you have generated yourself."
"""

import pandas as pd
import numpy as np
from datetime import datetime
from typing import Dict, List, Optional, Tuple
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from config import config
from etl.database import get_db, get_collection

logger = logging.getLogger(__name__)


class DataIngestion:
    """
    Handles ingestion of rental data from CSV to MongoDB
    
    Design Decision: Store raw data as-is in MongoDB
    -------------------------------------------------
    We store the original data without any modifications because:
    1. Preserves data lineage and audit trail
    2. Allows re-processing with different cleaning rules
    3. Enables comparison between raw and cleaned data
    4. Supports debugging and quality analysis
    
    MongoDB's schema flexibility (WHY MONGODB) allows storing
    documents with varying fields without schema changes.
    """
    
    def __init__(self):
        self.raw_collection = get_collection(config.mongo.RAW_COLLECTION)
        self.stats = {
            "total_records": 0,
            "ingested": 0,
            "skipped": 0,
            "errors": []
        }
    
    def load_csv(self, filepath: Optional[Path] = None) -> pd.DataFrame:
        """
        Load data from CSV file
        
        Args:
            filepath: Path to CSV file (uses default if not provided)
            
        Returns:
            DataFrame with raw data
        """
        if filepath is None:
            filepath = config.data.raw_data_path
            
        logger.info(f"Loading data from {filepath}")
        
        if not filepath.exists():
            raise FileNotFoundError(
                f"Data file not found: {filepath}\n"
                "Please ensure riga_re.csv is in the data/ directory"
            )
        
        df = pd.read_csv(filepath)
        self.stats["total_records"] = len(df)
        
        logger.info(f"Loaded {len(df)} records from CSV")
        logger.info(f"Columns: {list(df.columns)}")
        
        return df
    
    def _prepare_document(self, row: pd.Series) -> Dict:
        """
        Convert a DataFrame row to MongoDB document
        
        Handles NaN values and adds metadata.
        
        TEMPORAL DATABASE FEATURES ADDED:
        - created_at: Transaction time (when record entered database)
        - updated_at: Last modification time
        - valid_from: Valid time start (when data becomes true)
        - valid_to: Valid time end (when data stops being true)
        """
        doc = {}
        
        for col, value in row.items():
            # Handle NaN values - MongoDB doesn't have native NaN
            if pd.isna(value):
                doc[col] = None
            elif isinstance(value, (np.integer, np.floating)):
                # Convert numpy types to Python native
                doc[col] = value.item()
            else:
                doc[col] = value
        
        # Current timestamp for temporal tracking
        current_time = datetime.utcnow()
        
        # Add metadata
        doc["_metadata"] = {
            "source": config.data.SOURCE_NAME,
            "source_url": config.data.SOURCE_URL,
            "ingested_at": current_time,
            "version": "1.0"
        }
        
        # TEMPORAL DATABASE FIELDS
        # Transaction time - when this record was created in our database
        doc["created_at"] = current_time
        doc["updated_at"] = current_time
        
        # Valid time - when this listing is/was valid in the real world
        # Default: listing is valid starting from ingestion time
        doc["valid_from"] = current_time
        # valid_to is None means "currently valid" (open-ended validity)
        doc["valid_to"] = None
        
        return doc
    
    def ingest(self, df: Optional[pd.DataFrame] = None, 
               clear_existing: bool = True) -> Dict:
        """
        Ingest data into MongoDB raw collection
        
        Args:
            df: DataFrame to ingest (loads from CSV if not provided)
            clear_existing: Whether to clear existing data first
            
        Returns:
            Dictionary with ingestion statistics
        """
        if df is None:
            df = self.load_csv()
        
        if clear_existing:
            count = self.raw_collection.count_documents({})
            if count > 0:
                logger.info(f"Clearing {count} existing documents from raw collection")
                self.raw_collection.delete_many({})
        
        logger.info("Starting data ingestion...")
        
        documents = []
        for idx, row in df.iterrows():
            try:
                doc = self._prepare_document(row)
                documents.append(doc)
                self.stats["ingested"] += 1
            except Exception as e:
                logger.error(f"Error preparing document at index {idx}: {e}")
                self.stats["errors"].append({
                    "index": idx,
                    "error": str(e)
                })
                self.stats["skipped"] += 1
        
        # Bulk insert for efficiency
        if documents:
            result = self.raw_collection.insert_many(documents)
            logger.info(f"Inserted {len(result.inserted_ids)} documents")
        
        self.stats["final_count"] = self.raw_collection.count_documents({})
        
        return self.stats
    
    def get_data_summary(self) -> Dict:
        """
        Get summary statistics of ingested data
        
        Returns:
            Dictionary with data summary
        """
        pipeline = [
            {
                "$group": {
                    "_id": None,
                    "total_count": {"$sum": 1},
                    "op_types": {"$addToSet": "$op_type"},
                    "districts": {"$addToSet": "$district"},
                    "avg_price": {"$avg": "$price"},
                    "min_price": {"$min": "$price"},
                    "max_price": {"$max": "$price"},
                    "avg_area": {"$avg": "$area"},
                    "records_with_coords": {
                        "$sum": {
                            "$cond": [
                                {"$and": [
                                    {"$ne": ["$lat", None]},
                                    {"$ne": ["$lon", None]}
                                ]},
                                1, 0
                            ]
                        }
                    }
                }
            }
        ]
        
        result = list(self.raw_collection.aggregate(pipeline))
        
        if result:
            summary = result[0]
            summary.pop("_id", None)
            summary["num_districts"] = len(summary.get("districts", []))
            return summary
        
        return {"error": "No data in collection"}
    
    def validate_ingestion(self) -> Tuple[bool, List[str]]:
        """
        Validate that ingestion completed successfully
        
        Returns:
            Tuple of (success: bool, issues: list)
        """
        issues = []
        
        count = self.raw_collection.count_documents({})
        if count == 0:
            issues.append("No documents in raw collection")
            return False, issues
        
        # Check for required fields
        sample = self.raw_collection.find_one()
        required_fields = ["op_type", "district", "price", "area", "rooms"]
        
        for field in required_fields:
            if field not in sample:
                issues.append(f"Missing required field: {field}")
        
        # Check for rental listings
        rental_count = self.raw_collection.count_documents({"op_type": "For rent"})
        if rental_count == 0:
            issues.append("No rental listings found (op_type='For rent')")
        
        # Check for coordinates
        with_coords = self.raw_collection.count_documents({
            "lat": {"$ne": None},
            "lon": {"$ne": None}
        })
        
        coord_ratio = with_coords / count
        if coord_ratio < 0.5:
            issues.append(f"Low coordinate coverage: {coord_ratio:.1%}")
        
        return len(issues) == 0, issues


def run_ingestion(clear_existing: bool = True) -> Dict:
    """
    Main function to run data ingestion
    
    Args:
        clear_existing: Whether to clear existing data
        
    Returns:
        Ingestion statistics
    """
    logging.basicConfig(
        level=logging.INFO,
        format=config.LOG_FORMAT
    )
    
    print("\n" + "=" * 60)
    print("RIGA RENTAL DATA INGESTION")
    print("=" * 60)
    print(f"\nData Source: {config.data.SOURCE_NAME}")
    print(f"Source URL: {config.data.SOURCE_URL}")
    print("-" * 60)
    
    ingestion = DataIngestion()
    stats = ingestion.ingest(clear_existing=clear_existing)
    
    print("\nIngestion Statistics:")
    print(f"  Total records in CSV: {stats['total_records']}")
    print(f"  Successfully ingested: {stats['ingested']}")
    print(f"  Skipped: {stats['skipped']}")
    print(f"  Errors: {len(stats['errors'])}")
    print(f"  Final count in MongoDB: {stats['final_count']}")
    
    # Validate
    success, issues = ingestion.validate_ingestion()
    
    if success:
        print("\n✓ Ingestion validation passed")
    else:
        print("\n✗ Ingestion validation issues:")
        for issue in issues:
            print(f"  - {issue}")
    
    # Data summary
    summary = ingestion.get_data_summary()
    print("\nData Summary:")
    print(f"  Operation types: {summary.get('op_types', [])}")
    print(f"  Number of districts: {summary.get('num_districts', 0)}")
    print(f"  Records with coordinates: {summary.get('records_with_coords', 0)}")
    print(f"  Price range: {summary.get('min_price', 0):.0f} - {summary.get('max_price', 0):.0f}")
    
    print("\n" + "=" * 60)
    
    return stats


if __name__ == "__main__":
    run_ingestion()
