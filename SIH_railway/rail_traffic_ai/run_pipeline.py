#!/usr/bin/env python3
"""
Rail Traffic AI - Main Pipeline Runner
======================================

Orchestrates the complete data pipeline from data ingestion to dashboard.
"""

import sys
import argparse
from pathlib import Path
from datetime import datetime, timedelta
import logging

# Add src to path
sys.path.append(str(Path(__file__).parent / "src"))

from src.utils.logger import setup_logging, get_logger
from src.utils.config import Config
from src.data_pipeline import NTESDataFetcher, DataPreprocessor, ExternalDataMerger, SyntheticDataGenerator


def main():
    """Main pipeline execution function."""
    parser = argparse.ArgumentParser(description="Rail Traffic AI Pipeline")
    parser.add_argument("--config", type=str, default="config.yaml", 
                       help="Configuration file path")
    parser.add_argument("--mode", type=str, choices=["fetch", "process", "merge", "all"],
                       default="all", help="Pipeline mode to run")
    parser.add_argument("--train-numbers", nargs="+", 
                       help="Specific train numbers to process")
    parser.add_argument("--date-range", nargs=2, metavar=("START", "END"),
                       help="Date range in YYYY-MM-DD format")
    parser.add_argument("--output-dir", type=str, default="data/processed",
                       help="Output directory for processed data")
    parser.add_argument("--log-level", type=str, default="INFO",
                       choices=["DEBUG", "INFO", "WARNING", "ERROR"],
                       help="Logging level")
    
    args = parser.parse_args()
    
    # Setup logging
    setup_logging(log_level=args.log_level)
    logger = get_logger(__name__)
    
    logger.info("Starting Rail Traffic AI Pipeline")
    logger.info(f"Mode: {args.mode}")
    logger.info(f"Config: {args.config}")
    
    try:
        # Load configuration
        config = Config(args.config)
        
        # Validate configuration
        errors = config.validate()
        if errors:
            logger.error("Configuration validation failed:")
            for error in errors:
                logger.error(f"  - {error}")
            return 1
        
        # Initialize components
        fetcher = NTESDataFetcher(config)
        preprocessor = DataPreprocessor(config)
        merger = ExternalDataMerger(config)
        synthetic_generator = SyntheticDataGenerator(config)
        
        # Determine train numbers and date range
        train_numbers = args.train_numbers or ["12345", "12346", "12347"]  # Sample trains
        if args.date_range:
            start_date, end_date = args.date_range
        else:
            start_date = datetime.now().strftime('%Y-%m-%d')
            end_date = (datetime.now() + timedelta(days=7)).strftime('%Y-%m-%d')
        
        logger.info(f"Processing trains: {train_numbers}")
        logger.info(f"Date range: {start_date} to {end_date}")
        
        # Run pipeline based on mode
        if args.mode in ["fetch", "all"]:
            logger.info("=== FETCHING DATA ===")
            try:
                raw_data = fetcher.fetch_bulk_data(train_numbers, (start_date, end_date))
                logger.info(f"Fetched real data for {len(raw_data)} trains")
            except Exception as e:
                logger.warning(f"Real data fetch failed: {e}")
                logger.info("Generating synthetic data instead...")
                synthetic_data = synthetic_generator.generate_all_data(num_trains=len(train_numbers), days=7)
                raw_data = synthetic_data['schedules']
                logger.info(f"Generated synthetic data for {len(raw_data)} trains")
        
        if args.mode in ["process", "all"]:
            logger.info("=== PROCESSING DATA ===")
            
            # Process train schedules
            if 'schedule' in raw_data.columns:
                schedule_df = preprocessor.clean_train_schedule_data(
                    raw_data['schedule'].tolist()
                )
                schedule_df = preprocessor.engineer_features(schedule_df, "schedule")
                preprocessor.save_processed_data(schedule_df, "train_schedules")
                logger.info(f"Processed {len(schedule_df)} schedule records")
            
            # Process live status
            if 'live_status' in raw_data.columns:
                status_df = preprocessor.clean_live_status_data(
                    raw_data['live_status'].tolist()
                )
                status_df = preprocessor.engineer_features(status_df, "live_status")
                preprocessor.save_processed_data(status_df, "live_status")
                logger.info(f"Processed {len(status_df)} status records")
        
        if args.mode in ["merge", "all"]:
            logger.info("=== MERGING EXTERNAL DATA ===")
            
            # Merge weather data
            if 'schedule_df' in locals():
                schedule_with_weather = merger.merge_weather_data(schedule_df)
                merger.save_external_data(
                    schedule_with_weather.to_dict('records'), 
                    "schedule_with_weather"
                )
                logger.info("Merged weather data with schedules")
            
            # Merge holiday data
            if 'status_df' in locals():
                status_with_holidays = merger.merge_holiday_data(status_df)
                merger.save_external_data(
                    status_with_holidays.to_dict('records'),
                    "status_with_holidays"
                )
                logger.info("Merged holiday data with status")
        
        logger.info("Pipeline completed successfully!")
        return 0
        
    except Exception as e:
        logger.error(f"Pipeline failed: {e}", exc_info=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
