"""
Test script for the live data fetching orchestration system.
This script demonstrates how to use the orchestration components.
"""

import time
import sys
import os
from datetime import datetime

# Add the project root to Python path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from orchestration.data_orchestrator import DataOrchestrator, LiveDataManager
from orchestration.live_data_service import LiveDataService
from orchestration.orchestration_controller import TradingBotOrchestrator


def test_data_orchestrator():
    """Test the basic data orchestrator functionality."""
    print("=" * 60)
    print("Testing Data Orchestrator")
    print("=" * 60)
    
    # Configuration for testing
    config = {
        'symbols': ['BTCUSDT'],
        'timeframes': ['1m'],
        'fetch_interval_seconds': 30,  # Fetch every 30 seconds for testing
        'max_queue_size': 100
    }
    
    # Create orchestrator
    orchestrator = DataOrchestrator(config)
    
    # Add a simple callback to see data updates
    def data_callback(symbol, timeframe, data):
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Received data for {symbol} {timeframe}: {len(data)} rows")
        if len(data) > 0:
            latest = data.iloc[-1]
            print(f"  Latest close price: {latest['close']}")
    
    orchestrator.add_data_callback(data_callback)
    
    try:
        # Start orchestrator
        orchestrator.start()
        print("Data orchestrator started. Waiting for data...")
        
        # Run for 2 minutes
        for i in range(4):  # 4 * 30 seconds = 2 minutes
            time.sleep(30)
            status = orchestrator.get_status()
            print(f"Status check {i+1}: {status}")
        
    except KeyboardInterrupt:
        print("\nTest interrupted by user")
    finally:
        orchestrator.stop()
        print("Data orchestrator test completed")


def test_live_data_service():
    """Test the live data service with WebSocket streams."""
    print("=" * 60)
    print("Testing Live Data Service")
    print("=" * 60)
    
    # Configuration for testing
    config = {
        'symbols': ['BTCUSDT'],
        'timeframes': ['1m'],
        'enable_tick_data': True,
        'enable_kline_streams': True
    }
    
    # Create service
    service = LiveDataService(config)
    
    # Add callbacks
    def kline_callback(symbol, interval, kline_data):
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Kline update for {symbol} {interval}")
        print(f"  OHLC: {kline_data['open']:.2f} | {kline_data['high']:.2f} | {kline_data['low']:.2f} | {kline_data['close']:.2f}")
    
    def ticker_callback(symbol, ticker_data):
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Ticker update for {symbol}: ${ticker_data['price']:.2f} ({ticker_data['price_change_percent']:.2f}%)")
    
    service.subscribe_to_klines('BTCUSDT', '1m', kline_callback)
    service.subscribe_to_ticker('BTCUSDT', ticker_callback)
    
    try:
        # Start service
        service.start()
        print("Live data service started. Waiting for WebSocket data...")
        
        # Run for 2 minutes
        for i in range(8):  # 8 * 15 seconds = 2 minutes
            time.sleep(15)
            status = service.get_status()
            print(f"Status check {i+1}: WebSocket connected: {status.get('websocket_connected', False)}")
        
    except KeyboardInterrupt:
        print("\nTest interrupted by user")
    finally:
        service.stop()
        print("Live data service test completed")


def test_full_orchestration():
    """Test the full trading bot orchestration system."""
    print("=" * 60)
    print("Testing Full Trading Bot Orchestration")
    print("=" * 60)
    
    # Configuration for testing
    config = {
        'symbols': ['BTCUSDT'],
        'timeframes': ['1m', '5m'],
        'primary_timeframe': '5m',
        'enable_live_trading': False,  # Keep disabled for testing
        'update_interval': 30,  # Update every 30 seconds
        'log_level': 'INFO'
    }
    
    # Create orchestrator
    orchestrator = TradingBotOrchestrator(config)
    
    try:
        print("Starting full orchestration system...")
        
        # Start in a separate thread to allow monitoring
        import threading
        orchestrator_thread = threading.Thread(target=orchestrator.start, daemon=True)
        orchestrator_thread.start()
        
        # Monitor for 2 minutes
        for i in range(4):  # 4 * 30 seconds = 2 minutes
            time.sleep(30)
            
            # Get current data
            signals = orchestrator.get_current_signals()
            market_data = orchestrator.get_market_data()
            
            print(f"\n--- Status Check {i+1} ---")
            print(f"Active signals: {len([s for s in signals.values() if s.get('action') != 'HOLD'])}")
            print(f"Market data symbols: {len(market_data)}")
            
            # Show any active signals
            for key, signal in signals.items():
                if signal.get('action') != 'HOLD':
                    print(f"Signal for {key}: {signal['action']} (confidence: {signal['confidence']:.2f})")
                    print(f"  Reasons: {', '.join(signal['reasons'])}")
        
    except KeyboardInterrupt:
        print("\nTest interrupted by user")
    finally:
        orchestrator.stop()
        print("Full orchestration test completed")


def main():
    """Main test function."""
    print("Trading Bot Orchestration Test Suite")
    print("====================================")
    
    # Check if API credentials are available
    try:
        from config.settings import load_api_credentials
        api_key, api_secret = load_api_credentials()
        if not api_key or not api_secret:
            print("ERROR: API credentials not found. Please check your .env file.")
            return
        print("✓ API credentials loaded successfully")
    except Exception as e:
        print(f"ERROR: Could not load API credentials: {e}")
        return
    
    # Run tests
    tests = [
        ("Basic Data Orchestrator", test_data_orchestrator),
        ("Live Data Service", test_live_data_service),
        ("Full Orchestration", test_full_orchestration)
    ]
    
    print("\nAvailable tests:")
    for i, (name, _) in enumerate(tests, 1):
        print(f"{i}. {name}")
    print("0. Run all tests")
    
    try:
        choice = input("\nSelect test to run (0-3): ").strip()
        
        if choice == "0":
            # Run all tests
            for name, test_func in tests:
                print(f"\n{'='*60}")
                print(f"Running: {name}")
                print(f"{'='*60}")
                test_func()
                print(f"\nCompleted: {name}")
                time.sleep(2)  # Brief pause between tests
        elif choice in ["1", "2", "3"]:
            test_index = int(choice) - 1
            name, test_func = tests[test_index]
            print(f"\nRunning: {name}")
            test_func()
        else:
            print("Invalid choice. Exiting.")
    
    except KeyboardInterrupt:
        print("\nTest suite interrupted by user")
    except Exception as e:
        print(f"Error running tests: {e}")
    
    print("\nTest suite completed.")


if __name__ == "__main__":
    main()
