#!/usr/bin/env python3
"""
Trading Bot Main Entry Point
Live data fetching with orchestration system.
"""

import sys
import os
import argparse
from datetime import datetime

# Add project root to path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from orchestration.orchestration_controller import TradingBotOrchestrator
from orchestration.data_orchestrator import DataOrchestrator
from orchestration.live_data_service import LiveDataService


def run_basic_data_fetch():
    """Run basic data fetching (legacy mode)."""
    print("Running basic data fetch...")
    
    try:
        from execution.broker_api import initialize_spot_client
        from execution.fetch_ohlcv_data import fetch_ohlcv_data
        
        spot_client = initialize_spot_client()
        symbol = 'BTCUSDT'
        timeframe = '1m'
        limit = 100
        
        ohlcv_data = fetch_ohlcv_data(spot_client, symbol, timeframe, limit)
        print(f"Fetched {len(ohlcv_data)} rows of data for {symbol}")
        print(ohlcv_data.tail())
        
    except Exception as e:
        print(f"Error in basic data fetch: {e}")


def run_orchestrated_bot(config=None):
    """Run the full orchestrated trading bot."""
    print("Starting Orchestrated Trading Bot...")
    print(f"Start time: {datetime.now()}")
    
    # Default configuration
    default_config = {
        'symbols': ['BTCUSDT', 'ETHUSDT'],
        'timeframes': ['1m', '5m'],
        'primary_timeframe': '5m',
        'enable_live_trading': False,  # Set to True for live trading
        'update_interval': 60,
        'log_level': 'INFO'
    }
    
    if config:
        default_config.update(config)
    
    # Create and start orchestrator
    orchestrator = TradingBotOrchestrator(default_config)
    
    try:
        orchestrator.start()
    except KeyboardInterrupt:
        print("\nShutdown requested by user")
    except Exception as e:
        print(f"Error running orchestrated bot: {e}")
    finally:
        orchestrator.stop()
        print("Trading bot stopped")


def run_data_orchestrator_only():
    """Run only the data orchestration component."""
    print("Starting Data Orchestrator...")
    
    config = {
        'symbols': ['BTCUSDT', 'ETHUSDT'],
        'timeframes': ['1m', '5m'],
        'fetch_interval_seconds': 60
    }
    
    orchestrator = DataOrchestrator(config)
    
    # Add callback to display data updates
    def data_callback(symbol, timeframe, data):
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Data update: {symbol} {timeframe} - {len(data)} rows")
        if len(data) > 0:
            latest = data.iloc[-1]
            print(f"  Latest: Open={latest['open']:.2f}, Close={latest['close']:.2f}, Volume={latest['volume']:.0f}")
    
    orchestrator.add_data_callback(data_callback)
    
    try:
        orchestrator.start()
        print("Data orchestrator started. Press Ctrl+C to stop.")
        
        # Keep running until interrupted
        import time
        while True:
            time.sleep(60)
            status = orchestrator.get_status()
            print(f"Status: {status}")
            
    except KeyboardInterrupt:
        print("\nStopping data orchestrator...")
    finally:
        orchestrator.stop()
        print("Data orchestrator stopped")


def run_live_data_service():
    """Run only the live data service with WebSocket streams."""
    print("Starting Live Data Service...")
    
    config = {
        'symbols': ['BTCUSDT'],
        'timeframes': ['1m'],
        'enable_tick_data': True,
        'enable_kline_streams': True
    }
    
    service = LiveDataService(config)
    
    # Add callbacks
    def kline_callback(symbol, interval, kline_data):
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Kline: {symbol} {interval} - Close: {kline_data['close']:.2f}")
    
    def ticker_callback(symbol, ticker_data):
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Ticker: {symbol} - ${ticker_data['price']:.2f} ({ticker_data['price_change_percent']:.2f}%)")
    
    service.subscribe_to_klines('BTCUSDT', '1m', kline_callback)
    service.subscribe_to_ticker('BTCUSDT', ticker_callback)
    
    try:
        service.start()
        print("Live data service started. Press Ctrl+C to stop.")
        
        # Keep running until interrupted
        import time
        while True:
            time.sleep(30)
            status = service.get_status()
            print(f"Status: WebSocket connected: {status.get('websocket_connected', False)}")
            
    except KeyboardInterrupt:
        print("\nStopping live data service...")
    finally:
        service.stop()
        print("Live data service stopped")


def main():
    """Main entry point with command line options."""
    parser = argparse.ArgumentParser(description='Trading Bot with Live Data Orchestration')
    parser.add_argument('--mode', choices=['basic', 'orchestrated', 'data-only', 'live-only'], 
                       default='orchestrated', help='Run mode')
    parser.add_argument('--symbols', nargs='+', default=['BTCUSDT', 'ETHUSDT'], 
                       help='Trading symbols')
    parser.add_argument('--timeframes', nargs='+', default=['1m', '5m'], 
                       help='Timeframes')
    parser.add_argument('--live-trading', action='store_true', 
                       help='Enable live trading (default: paper trading)')
    
    args = parser.parse_args()
    
    print("="*60)
    print("TRADING BOT - LIVE DATA ORCHESTRATION")
    print("="*60)
    print(f"Mode: {args.mode}")
    print(f"Symbols: {args.symbols}")
    print(f"Timeframes: {args.timeframes}")
    print(f"Live Trading: {args.live_trading}")
    print("="*60)
    
    # Check API credentials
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
    
    # Run based on mode
    if args.mode == 'basic':
        run_basic_data_fetch()
    elif args.mode == 'orchestrated':
        config = {
            'symbols': args.symbols,
            'timeframes': args.timeframes,
            'enable_live_trading': args.live_trading
        }
        run_orchestrated_bot(config)
    elif args.mode == 'data-only':
        run_data_orchestrator_only()
    elif args.mode == 'live-only':
        run_live_data_service()
    
    print("\nTrading bot session completed.")


if __name__ == '__main__':
    main()
