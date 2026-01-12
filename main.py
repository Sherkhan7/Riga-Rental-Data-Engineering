"""
Riga Rental Data Engineering Pipeline

This script runs the complete data engineering pipeline:
1. Data Ingestion (CSV → MongoDB raw collection)
2. Data Transformation (raw → cleaned with validation)
3. Feature Enrichment (cleaned → enriched with derived features)
4. Spatial Query Demo (demonstrate MongoDB geospatial features)

Usage:
    python main.py              # Run full pipeline
    python main.py --step ingest    # Run only ingestion
    python main.py --step transform # Run only transformation
    python main.py --step enrich    # Run only enrichment
    python main.py --step spatial   # Run spatial query demo
"""

import argparse
import logging
import sys
from pathlib import Path
from datetime import datetime

sys.path.insert(0, str(Path(__file__).parent))

from config import config, print_config_summary
from etl.database import DatabaseConnection, init_database
from etl.ingest import run_ingestion
from etl.transform import run_transformation
from etl.enrich import run_enrichment
from queries.spatial import run_spatial_demo
from queries.temporal import run_temporal_demo

logging.basicConfig(
    level=logging.INFO,
    format=config.LOG_FORMAT
)
logger = logging.getLogger(__name__)


def print_banner():
    """Print application banner"""
    print("""
╔═══════════════════════════════════════════════════════════════╗
║                                                               ║
║     RIGA RENTAL DATA ENGINEERING PIPELINE                     ║
║     ────────────────────────────────────────                  ║
║     Specialized Database Technologies Project                 ║
║     RTU - Riga Technical University                           ║
║                                                               ║
║     Data Source: Kaggle Riga Real Estate Dataset              ║
║     Database: MongoDB (with geospatial support)               ║
║     Focus: ETL Pipeline & Data Quality                        ║
║                                                               ║
╚═══════════════════════════════════════════════════════════════╝
    """)


def check_mongodb_connection() -> bool:
    """Check if MongoDB is accessible"""
    try:
        conn = DatabaseConnection()
        conn.connect()
        logger.info("MongoDB connection successful")
        return True
    except Exception as e:
        logger.error(f"MongoDB connection failed: {e}")
        print("\n" + "=" * 60)
        print("ERROR: MongoDB is not running!")
        print("=" * 60)
        print("\nTo start MongoDB:")
        print("  - Windows: net start MongoDB")
        print("  - macOS: brew services start mongodb-community")
        print("  - Linux: sudo systemctl start mongod")
        print("\nOr check if MongoDB is installed:")
        print("  mongosh --version")
        print("=" * 60)
        return False


def run_full_pipeline():
    """Run the complete pipeline"""
    print_banner()
    print_config_summary()
    
    if not check_mongodb_connection():
        return False
    
    start_time = datetime.now()
    
    print("\n" + "=" * 60)
    print("STARTING FULL PIPELINE")
    print("=" * 60)
    
    # Step 1: Ingestion
    print("\n[STEP 1/4] DATA INGESTION")
    print("-" * 60)
    try:
        ingest_stats = run_ingestion()
    except Exception as e:
        logger.error(f"Ingestion failed: {e}")
        return False
    
    # Step 2: Transformation
    print("\n[STEP 2/4] DATA TRANSFORMATION")
    print("-" * 60)
    try:
        transform_stats = run_transformation()
    except Exception as e:
        logger.error(f"Transformation failed: {e}")
        return False
    
    # Step 3: Enrichment
    print("\n[STEP 3/4] FEATURE ENRICHMENT")
    print("-" * 60)
    try:
        enrich_stats = run_enrichment()
    except Exception as e:
        logger.error(f"Enrichment failed: {e}")
        return False
    
    # Step 4: Spatial Demo
    print("\n[STEP 4/5] SPATIAL QUERIES DEMONSTRATION")
    print("-" * 60)
    try:
        run_spatial_demo()
    except Exception as e:
        logger.error(f"Spatial demo failed: {e}")
        return False
    
    # Step 5: Temporal Demo
    print("\n[STEP 5/5] TEMPORAL QUERIES DEMONSTRATION")
    print("-" * 60)
    try:
        run_temporal_demo()
    except Exception as e:
        logger.error(f"Temporal demo failed: {e}")
        return False
    
    # Summary
    end_time = datetime.now()
    duration = (end_time - start_time).total_seconds()
    
    print("\n" + "=" * 60)
    print("PIPELINE COMPLETED SUCCESSFULLY")
    print("=" * 60)
    print(f"\nTotal Duration: {duration:.1f} seconds")
    print(f"\nPipeline Statistics:")
    print(f"  Raw records ingested: {ingest_stats.get('ingested', 0)}")
    print(f"  Cleaned records: {transform_stats.get('cleaned', 0)}")
    print(f"  Enriched records: {enrich_stats.get('enriched', 0)}")
    print(f"  Data quality rate: {(transform_stats.get('cleaned', 0) / ingest_stats.get('ingested', 1) * 100):.1f}%")
    print("=" * 60)
    
    return True


def main():
    """Main entry point"""
    parser = argparse.ArgumentParser(
        description="Riga Rental Data Engineering Pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python main.py              Run full pipeline
  python main.py --step ingest    Run only ingestion
  python main.py --step spatial   Run spatial queries demo
  python main.py --config         Show configuration
        """
    )
    
    parser.add_argument(
        '--step',
        choices=['ingest', 'transform', 'enrich', 'spatial', 'temporal', 'all'],
        default='all',
        help='Pipeline step to run (default: all)'
    )
    
    parser.add_argument(
        '--config',
        action='store_true',
        help='Show configuration and exit'
    )
    
    args = parser.parse_args()
    
    if args.config:
        print_config_summary()
        return 0
    
    print_banner()
    
    if not check_mongodb_connection():
        return 1
    
    if args.step == 'all':
        success = run_full_pipeline()
    elif args.step == 'ingest':
        run_ingestion()
        success = True
    elif args.step == 'transform':
        run_transformation()
        success = True
    elif args.step == 'enrich':
        run_enrichment()
        success = True
    elif args.step == 'spatial':
        run_spatial_demo()
        success = True
    elif args.step == 'temporal':
        run_temporal_demo()
        success = True
    
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
