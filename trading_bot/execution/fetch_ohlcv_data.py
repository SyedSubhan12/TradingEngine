#fetch ohlcv_data
import ccxt
from config.settings import load_api_credentials
import pandas as pd
import os
from datetime import datetime, timedelta
api_key, api_secret = load_api_credentials()

def fetch_ohlcv_data(client, symbol, timeframe, limit):
    # Use the correct Binance Spot API method
    klines_data = client.klines(symbol=symbol, interval=timeframe, limit=limit)
    
    # convert kline to structured format 
    ohlcv_data = []
    for kline in klines_data:
        ohlcv_data.append({
            'timestamp': int(kline[0]),
            'open': float(kline[1]),
            'high': float(kline[2]),
            'low': float(kline[3]),
            'close': float(kline[4]),
            'volume': float(kline[5])
        })
    # Convert to DataFrame and add time column
    df = pd.DataFrame(ohlcv_data)
    df['time'] = pd.to_datetime(df['timestamp'], unit='ms')
    
    # Handle CSV file - append new data, avoid duplicates
    csv_filename = f"{symbol}_{timeframe}.csv"
    
    if os.path.exists(csv_filename):
        # Read existing data
        existing_df = pd.read_csv(csv_filename)
        existing_df['time'] = pd.to_datetime(existing_df['time'])
        
        # Merge and remove duplicates based on timestamp
        combined_df = pd.concat([existing_df, df], ignore_index=True)
        combined_df = combined_df.drop_duplicates(subset=['timestamp'], keep='last')
        combined_df = combined_df.sort_values('timestamp').reset_index(drop=True)
        
        # Save combined data
        combined_df.to_csv(csv_filename, index=False)
        return combined_df
    else:
        # First time - save new data
        df.to_csv(csv_filename, index=False)
        return df

