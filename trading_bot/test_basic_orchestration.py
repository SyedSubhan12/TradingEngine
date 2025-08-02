#!/usr/bin/env python3
"""
Simple test script for basic orchestration functionality.
This script tests the core orchestration without complex indicators.
"""

import sys
import os
import time
from datetime import datetime

# Add project root to path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

def test_basic_data_fetch():
    """Test the basic data fetching functionality."""
    print("Testing Basic Data Fetch...")
    print("=" * 50)
    
    try:
        from execution.broker_api import initialize_spot_client
        from execution.fetch_ohlcv_data import fetch_ohlcv_data
        
        spot_client = initialize_spot_client()
        symbol = 'BTCUSDT'
        timeframe = '1m'
        limit = 10  # Small limit for testing
        
        print(f"Fetching {limit} rows of {symbol} {timeframe} data...")
        ohlcv_data = fetch_ohlcv_data(spot_client, symbol, timeframe, limit)
        
        print(f"✓ Successfully fetched {len(ohlcv_data)} rows")
        print("\nLatest data:")
        print(ohlcv_data.tail(3))
        
        return True
        
    except Exception as e:
        print(f"✗ Error in basic data fetch: {e}")
        return False

def test_data_orchestrator():
    """Test the data orchestrator without indicators."""
    print("\nTesting Data Orchestrator...")
    print("=" * 50)
    
    try:
        from orchestration.data_orchestrator import DataOrchestrator
        
        # Simple configuration
        config = {
            'symbols': ['BTCUSDT'],
            'timeframes': ['1m'],
            'fetch_interval_seconds': 30,
            'max_queue_size': 100
        }
        
        orchestrator = DataOrchestrator(config)
        
        # Add callback to see data
        data_received = []
        def data_callback(symbol, timeframe, data):
            data_received.append((symbol, timeframe, len(data)))
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Received: {symbol} {timeframe} - {len(data)} rows")
        
        orchestrator.add_data_callback(data_callback)
        
        print("Starting orchestrator...")
        orchestrator.start()
        
        # Wait for some data
        print("Waiting for data (30 seconds)...")
        time.sleep(30)
        
        status = orchestrator.get_status()
        print(f"Status: {status}")
        
        orchestrator.stop()
        
        if data_received:
            print(f"✓ Successfully received {len(data_received)} data updates")
            return True
        else:
            print("✗ No data received")
            return False
            
    except Exception as e:
        print(f"✗ Error in data orchestrator test: {e}")
        return False

def test_api_credentials():
    """Test API credentials loading."""
    print("Testing API Credentials...")
    print("=" * 50)
    
    try:
        from config.settings import load_api_credentials
        api_key, api_secret = load_api_credentials()
        
        if api_key and api_secret:
            print(f"✓ API credentials loaded successfully")
            print(f"  API Key: {api_key[:10]}...")
            return True
        else:
            print("✗ API credentials not found or empty")
            return False
            
    except Exception as e:
        print(f"✗ Error loading API credentials: {e}")
        return False

def main():
    """Run all basic tests."""
    print("TRADING BOT - BASIC ORCHESTRATION TEST")
    print("=" * 60)
    print(f"Test started at: {datetime.now()}")
    print("=" * 60)
    
    tests = [
        ("API Credentials", test_api_credentials),
        ("Basic Data Fetch", test_basic_data_fetch),
        ("Data Orchestrator", test_data_orchestrator)
    ]
    
    results = {}
    
    for test_name, test_func in tests:
        print(f"\n{'='*60}")
        print(f"RUNNING: {test_name}")
        print(f"{'='*60}")
        
        try:
            result = test_func()
            results[test_name] = result
        except KeyboardInterrupt:
            print(f"\n✗ Test '{test_name}' interrupted by user")
            results[test_name] = False
            break
        except Exception as e:
            print(f"✗ Test '{test_name}' failed with exception: {e}")
            results[test_name] = False
    
    # Summary
    print(f"\n{'='*60}")
    print("TEST SUMMARY")
    print(f"{'='*60}")
    
    passed = sum(1 for result in results.values() if result)
    total = len(results)
    
    for test_name, result in results.items():
        status = "✓ PASS" if result else "✗ FAIL"
        print(f"{test_name:<20}: {status}")
    
    print(f"\nOverall: {passed}/{total} tests passed")
    
    if passed == total:
        print("🎉 All tests passed! Orchestration system is working.")
    else:
        print("⚠️  Some tests failed. Check the errors above.")
    
    print(f"\nTest completed at: {datetime.now()}")

if __name__ == "__main__":
    main()
