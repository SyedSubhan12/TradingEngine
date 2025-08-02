"""
Backfill historical data functionality for the trading bot.
"""

import pandas as pd
import os
from datetime import datetime, timedelta
from execution.fetch_ohlcv_data import fetch_ohlcv_data
from config.settings import load_api_credentials
import binance.spot

def backfill_historical_data(symbol, timeframe, days_back=30):
    """
    Backfill historical data for a symbol/timeframe combination.
    
    Args:
        symbol: Trading symbol (e.g., 'BTCUSDT')
        timeframe: Timeframe (e.g., '1m', '5m', '1h')
        days_back: Number of days to backfill (default: 30)
    
    Returns:
        DataFrame with historical data
    """
    print(f"Backfilling {days_back} days of {symbol} {timeframe} data...")
    
    # Initialize client
    api_key, api_secret = load_api_credentials()
    client = binance.spot.Spot(api_key, api_secret)
    
    # Calculate limit based on timeframe and days
    timeframe_minutes = {
        '1m': 1,
        '5m': 5,
        '15m': 15,
        '30m': 30,
        '1h': 60,
        '4h': 240,
        '1d': 1440
    }
    
    minutes_per_candle = timeframe_minutes.get(timeframe, 1)
    total_minutes = days_back * 24 * 60
    limit = min(1000, total_minutes // minutes_per_candle)  # Binance limit is 1000
    
    try:
        # Fetch historical data
        data = fetch_ohlcv_data(client, symbol, timeframe, limit)
        print(f"✓ Backfilled {len(data)} rows of historical data")
        return data
    except Exception as e:
        print(f"✗ Error backfilling data: {e}")
        return None

def ensure_data_continuity(symbol, timeframe, min_days=7):
    """
    Ensure data continuity by backfilling if necessary.
    
    Args:
        symbol: Trading symbol
        timeframe: Timeframe
        min_days: Minimum days of data to maintain
    
    Returns:
        bool: True if data is continuous, False otherwise
    """
    csv_filename = f"{symbol}_{timeframe}.csv"
    
    if not os.path.exists(csv_filename):
        print(f"No existing data file for {symbol} {timeframe}. Backfilling...")
        backfill_historical_data(symbol, timeframe, min_days)
        return True
    
    # Check existing data
    try:
        df = pd.read_csv(csv_filename)
        if len(df) == 0:
            print(f"Empty data file for {symbol} {timeframe}. Backfilling...")
            backfill_historical_data(symbol, timeframe, min_days)
            return True
        
        # Check if data is recent enough
        df['time'] = pd.to_datetime(df['time'])
        latest_time = df['time'].max()
        time_diff = datetime.now() - latest_time
        
        if time_diff.days > 1:
            print(f"Data for {symbol} {timeframe} is {time_diff.days} days old. Backfilling...")
            backfill_historical_data(symbol, timeframe, min_days)
            return True
        
        print(f"✓ Data for {symbol} {timeframe} is up to date")
        return True
        
    except Exception as e:
        print(f"Error checking data continuity: {e}")
        backfill_historical_data(symbol, timeframe, min_days)
        return False
