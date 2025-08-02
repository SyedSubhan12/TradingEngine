#!/usr/bin/env python3
"""
Example Usage of Trading Bot Data Management System
Demonstrates how to use the historical and live data fetching capabilities.
"""

import os
import sys
import time
from datetime import datetime
from pathlib import Path

# Add current directory to path for imports
sys.path.append(str(Path(__file__).parent))

from data_management.data_orchestrator import DataOrchestrator
from data_management.historical_data_fetcher import HistoricalDataFetcher
from data_management.live_data_fetcher import LiveDataFetcher


def example_historical_only():
    """Example: Fetch historical data only."""
    print("=" * 60)
    print("EXAMPLE 1: Historical Data Fetching Only")
    print("=" * 60)
    
    # Configuration for historical data
    config = {
        'storage_type': 'sqlite',  # Using SQLite for simplicity
        'data_dir': 'data',
        'sqlite_path': 'data/trading_data.db',
        'symbols': ['BTCUSDT'],  # Start with just one symbol
        'timeframes': ['1d', '1h'],  # Start with larger timeframes
        'years_back': 1,  # Start with 1 year for testing
        'rate_limit_delay': 0.2,  # Be conservative with API calls
    }
    
    print(f"Configuration:")
    print(f"  Storage: {config['storage_type']}")
    print(f"  Symbols: {', '.join(config['symbols'])}")
    print(f"  Timeframes: {', '.join(config['timeframes'])}")
    print(f"  Years back: {config['years_back']}")
    print()
    
    # Create historical data fetcher
    fetcher = HistoricalDataFetcher(config)
    
    # Fetch and store data
    print("Fetching historical data...")
    results = fetcher.fetch_and_store_all_symbols()
    
    # Print results
    print("\nResults:")
    for symbol, timeframes in results.items():
        print(f"{symbol}:")
        for timeframe, success in timeframes.items():
            status = "✓" if success else "✗"
            print(f"  {status} {timeframe}")
    
    # Get data summary
    summary = fetcher.get_data_summary()
    print(f"\nData Summary:")
    print(f"Total Records: {summary['total_records']:,}")
    
    for symbol, timeframes in summary['symbols'].items():
        print(f"\n{symbol}:")
        for tf, info in timeframes.items():
            print(f"  {tf}: {info['records']:,} records ({info['start_date']} to {info['end_date']})")
    
    return fetcher


def example_live_only():
    """Example: Live data streaming only."""
    print("\n" + "=" * 60)
    print("EXAMPLE 2: Live Data Streaming Only")
    print("=" * 60)
    
    # Configuration for live data
    config = {
        'storage_type': 'sqlite',
        'data_dir': 'data',
        'sqlite_path': 'data/trading_data.db',
        'symbols': ['BTCUSDT'],
        'streams': ['kline_1m', 'kline_5m'],
        'buffer_size': 10,  # Small buffer for testing
        'flush_interval': 30,  # Flush every 30 seconds
    }
    
    print(f"Configuration:")
    print(f"  Storage: {config['storage_type']}")
    print(f"  Symbols: {', '.join(config['symbols'])}")
    print(f"  Streams: {', '.join(config['streams'])}")
    print()
    
    # Callback function to process live data
    def data_callback(data_point):
        print(f"[{data_point['received_at'].strftime('%H:%M:%S')}] "
              f"{data_point['symbol']} {data_point['timeframe']} "
              f"Close: {data_point['close']:.8f} "
              f"Volume: {data_point['volume']:.2f}")
    
    # Create live data fetcher
    fetcher = LiveDataFetcher(config, data_callback)
    
    try:
        print("Starting live data stream...")
        if fetcher.start_live_data_stream():
            print("Live data streaming started successfully!")
            print("Monitoring for 2 minutes... Press Ctrl+C to stop early")
            
            # Monitor for 2 minutes
            for i in range(12):  # 12 * 10 seconds = 2 minutes
                time.sleep(10)
                
                stats = fetcher.get_statistics()
                health = fetcher.health_check()
                
                print(f"\n[Status] Messages: {stats['messages_received']:,}, "
                      f"Stored: {stats['records_stored']:,}, "
                      f"Health: {health['status']}")
                
                if health['issues']:
                    print(f"Issues: {', '.join(health['issues'])}")
            
            print("\nStopping live data stream...")
            fetcher.stop_live_data_stream()
            
            # Final statistics
            final_stats = fetcher.get_statistics()
            print(f"\nFinal Statistics:")
            print(f"  Messages received: {final_stats['messages_received']:,}")
            print(f"  Records stored: {final_stats['records_stored']:,}")
            print(f"  Errors: {final_stats['errors']}")
            
        else:
            print("Failed to start live data streaming!")
            
    except KeyboardInterrupt:
        print("\nStopping live data stream...")
        fetcher.stop_live_data_stream()
    
    return fetcher


def example_complete_pipeline():
    """Example: Complete data pipeline (historical + live)."""
    print("\n" + "=" * 60)
    print("EXAMPLE 3: Complete Data Pipeline")
    print("=" * 60)
    
    # Configuration for complete pipeline
    config = {
        'storage_type': 'sqlite',
        'data_dir': 'data',
        'sqlite_path': 'data/trading_data.db',
        'symbols': ['BTCUSDT'],
        'timeframes': ['1d', '1h'],  # Historical timeframes
        'years_back': 1,  # 1 year for testing
        'streams': ['kline_1m', 'kline_5m'],  # Live streams
        'buffer_size': 20,
        'flush_interval': 30,
        'enable_monitoring': True,
        'rate_limit_delay': 0.2,
    }
    
    print(f"Configuration:")
    print(f"  Storage: {config['storage_type']}")
    print(f"  Symbols: {', '.join(config['symbols'])}")
    print(f"  Historical timeframes: {', '.join(config['timeframes'])}")
    print(f"  Live streams: {', '.join(config['streams'])}")
    print(f"  Years back: {config['years_back']}")
    print()
    
    # Create orchestrator
    orchestrator = DataOrchestrator(config)
    
    try:
        print("Starting complete data pipeline...")
        if orchestrator.start_complete_pipeline():
            print("Complete data pipeline started successfully!")
            print("Monitoring for 3 minutes... Press Ctrl+C to stop early")
            
            # Monitor for 3 minutes
            for i in range(18):  # 18 * 10 seconds = 3 minutes
                time.sleep(10)
                
                status = orchestrator.get_pipeline_status()
                health = orchestrator.get_health_status()
                
                print(f"\n[{datetime.now().strftime('%H:%M:%S')}] "
                      f"Status: {status['pipeline_status']}, "
                      f"Uptime: {status['uptime']}, "
                      f"Health: {health['overall_status']}")
                
                if health['issues']:
                    print(f"Issues: {', '.join(health['issues'])}")
                
                # Show data summary every minute
                if i % 6 == 0:  # Every 6th iteration (1 minute)
                    summary = orchestrator.get_data_summary()
                    if 'live' in summary and 'statistics' in summary['live']:
                        live_stats = summary['live']['statistics']
                        print(f"Live Data: {live_stats['messages_received']:,} messages, "
                              f"{live_stats['records_stored']:,} stored")
            
            print("\nStopping data pipeline...")
            orchestrator.stop_pipeline()
            
            # Export final report
            report_path = orchestrator.export_data_report()
            if report_path:
                print(f"Final report saved to: {report_path}")
            
        else:
            print("Failed to start complete data pipeline!")
            
    except KeyboardInterrupt:
        print("\nStopping data pipeline...")
        orchestrator.stop_pipeline()
    
    return orchestrator


def main():
    """Main function to run examples."""
    print("Trading Bot Data Management System Examples")
    print("==========================================")
    
    # Check if API credentials are available
    from dotenv import load_dotenv
    load_dotenv()
    
    api_key = os.getenv('BINANCE_API_KEY')
    api_secret = os.getenv('BINANCE_API_SECRET')
    
    if not api_key or not api_secret:
        print("WARNING: Binance API credentials not found in .env file")
        print("Some features may not work properly.")
        print("For full functionality, please set BINANCE_API_KEY and BINANCE_API_SECRET")
        print()
    
    try:
        # Example 1: Historical data only
        print("Running Example 1: Historical Data Fetching...")
        historical_fetcher = example_historical_only()
        
        # Example 2: Live data only (if API credentials available)
        if api_key and api_secret:
            print("\nRunning Example 2: Live Data Streaming...")
            live_fetcher = example_live_only()
            
            # Example 3: Complete pipeline
            print("\nRunning Example 3: Complete Data Pipeline...")
            orchestrator = example_complete_pipeline()
        else:
            print("\nSkipping live data examples (API credentials not available)")
        
        print("\n" + "=" * 60)
        print("ALL EXAMPLES COMPLETED")
        print("=" * 60)
        print("Check the 'data' directory for stored data files.")
        print("Use the CLI tool for more advanced operations:")
        print("  python data_management/data_cli.py --help")
        
    except Exception as e:
        print(f"\nError running examples: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    main()
