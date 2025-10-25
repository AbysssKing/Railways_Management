#!/usr/bin/env python3
"""
Rail Traffic AI - Example Usage
===============================

Demonstrates how to use the data pipeline components.
"""

import sys
from pathlib import Path
import pandas as pd
from datetime import datetime, timedelta

# Add src to path
sys.path.append(str(Path(__file__).parent / "src"))

from src.utils.logger import setup_logging, get_logger
from src.utils.config import Config
from src.data_pipeline import NTESDataFetcher, DataPreprocessor, ExternalDataMerger


def example_data_pipeline():
    """Example of using the data pipeline components."""
    
    # Setup logging
    setup_logging(log_level="INFO")
    logger = get_logger(__name__)
    
    logger.info("Starting Rail Traffic AI Data Pipeline Example")
    
    try:
        # Load configuration
        config = Config("config.yaml")
        
        # Initialize components
        fetcher = NTESDataFetcher(config)
        preprocessor = DataPreprocessor(config)
        merger = ExternalDataMerger(config)
        
        # Example 1: Fetch train data
        logger.info("=== Example 1: Fetching Train Data ===")
        
        # Sample train numbers (replace with real ones)
        train_numbers = ["12345", "12346", "12347"]
        
        # Fetch data for today
        today = datetime.now().strftime('%Y-%m-%d')
        raw_data = fetcher.fetch_bulk_data(train_numbers, (today, today))
        
        logger.info(f"Fetched data for {len(raw_data)} trains")
        
        # Example 2: Process the data
        logger.info("=== Example 2: Processing Data ===")
        
        # Create sample processed data
        sample_schedule_data = [
            {
                'train_number': '12345',
                'train_name': 'Sample Express',
                'source_station': 'NDLS',
                'destination_station': 'MUMBAI',
                'departure_time': '08:00:00',
                'arrival_time': '20:30:00',
                'distance': 1384,
                'days_of_operation': 'MON,TUE,WED,THU,FRI,SAT,SUN'
            },
            {
                'train_number': '12346',
                'train_name': 'Sample Passenger',
                'source_station': 'CHENNAI',
                'destination_station': 'BANGALORE',
                'departure_time': '06:30:00',
                'arrival_time': '12:45:00',
                'distance': 362,
                'days_of_operation': 'MON,TUE,WED,THU,FRI,SAT,SUN'
            }
        ]
        
        # Clean and process schedule data
        schedule_df = preprocessor.clean_train_schedule_data(sample_schedule_data)
        schedule_df = preprocessor.engineer_features(schedule_df, "schedule")
        
        logger.info(f"Processed {len(schedule_df)} schedule records")
        logger.info(f"Features created: {list(schedule_df.columns)}")
        
        # Example 3: Merge external data
        logger.info("=== Example 3: Merging External Data ===")
        
        # Merge weather data
        schedule_with_weather = merger.merge_weather_data(schedule_df)
        
        logger.info(f"Added weather features: {[col for col in schedule_with_weather.columns if 'weather' in col]}")
        
        # Example 4: Save processed data
        logger.info("=== Example 4: Saving Data ===")
        
        # Save processed data
        preprocessor.save_processed_data(schedule_with_weather, "example_schedule_data")
        
        # Save external data
        merger.save_external_data(
            schedule_with_weather.to_dict('records'),
            "example_external_data"
        )
        
        logger.info("Data saved successfully!")
        
        # Example 5: Display sample results
        logger.info("=== Example 5: Sample Results ===")
        
        print("\nSample Processed Data:")
        print(schedule_with_weather[['train_number', 'train_name', 'train_type', 
                                   'journey_duration', 'is_express']].head())
        
        print("\nWeather Features:")
        weather_cols = [col for col in schedule_with_weather.columns if 'weather' in col]
        if weather_cols:
            print(schedule_with_weather[weather_cols].head())
        
        logger.info("Example completed successfully!")
        
    except Exception as e:
        logger.error(f"Example failed: {e}", exc_info=True)
        return False
    
    return True


def example_configuration():
    """Example of using the configuration system."""
    
    logger = get_logger(__name__)
    logger.info("=== Configuration Example ===")
    
    # Load configuration
    config = Config("config.yaml")
    
    # Access configuration values
    db_host = config.get('database.host', 'localhost')
    api_key = config.get('ntes.api_key', '')
    
    logger.info(f"Database host: {db_host}")
    logger.info(f"API key configured: {'Yes' if api_key else 'No'}")
    
    # Set configuration values
    config.set('example.new_setting', 'example_value')
    
    # Get entire sections
    db_config = config.get_section('database')
    logger.info(f"Database configuration: {db_config}")
    
    # Validate configuration
    errors = config.validate()
    if errors:
        logger.warning(f"Configuration validation errors: {errors}")
    else:
        logger.info("Configuration is valid")


def example_visualization():
    """Example of using visualization utilities."""
    
    logger = get_logger(__name__)
    logger.info("=== Visualization Example ===")
    
    from src.utils.visualization import RailwayVisualizer
    
    # Create sample data
    sample_data = pd.DataFrame({
        'train_number': ['12345', '12346', '12347', '12348', '12349'],
        'delay_minutes': [5, 15, 0, 30, 8],
        'departure_time': pd.date_range('2024-01-01 08:00', periods=5, freq='2H'),
        'arrival_time': pd.date_range('2024-01-01 20:00', periods=5, freq='2H'),
        'current_station': ['NDLS', 'MUMBAI', 'CHENNAI', 'BANGALORE', 'HYDERABAD']
    })
    
    # Initialize visualizer
    visualizer = RailwayVisualizer()
    
    # Create delay analysis plot
    fig = visualizer.plot_delay_analysis(sample_data, group_by='train_number')
    
    # Create dashboard data
    dashboard_data = visualizer.create_dashboard_data(sample_data)
    
    logger.info(f"Dashboard summary: {dashboard_data['summary_stats']}")
    
    # Save plot
    visualizer.save_plot(fig, "example_delay_analysis.png")
    
    logger.info("Visualization example completed")


if __name__ == "__main__":
    print("Rail Traffic AI - Example Usage")
    print("=" * 40)
    
    # Run examples
    success = example_data_pipeline()
    
    if success:
        example_configuration()
        example_visualization()
        print("\n✅ All examples completed successfully!")
    else:
        print("\n❌ Examples failed. Check logs for details.")
        sys.exit(1)
