import binance.spot
import os
import dotenv
import logging

# configure logging
def setup_logging():
    logging.basicConfig(level=logging.INFO)
    logging.info("Logging configured")
    return logging.getLogger(__name__)
def load_api_credentials():
    dotenv.load_dotenv()
    api_key = os.getenv('BINANCE_API_KEY')
    api_secret = os.getenv('BINANCE_API_SECRET')
    if not api_key or not api_secret:
        raise RuntimeError("API credentials not found")
    return api_key, api_secret

def initialize_spot_client(api_key, api_secret):
    spot_client = binance.spot.Spot(api_key, api_secret)
    #test connection by fetching server time
    try:
        server_time = spot_client.time()
        # Successful response contains 'serverTime' key
        if 'serverTime' in server_time:
            logging.info("Successfully connected to Binance API Spot")
        else:
            raise Exception(f"Unexpected response format: {server_time}")
    except Exception as e:
        raise Exception(f"Failed to connect to Binance API Spot: {e}")
    return spot_client

def test_fetch_ohlcv_data(client, symbol, timeframe, limit=True):
    logger = setup_logging()
    
    try:
        klines = client.klines(symbol, timeframe, limit=limit)
        logger.info("Successfully fetched klines")
        ohlcv_data = []
        for kline in klines:
            ohlcv_data.append({
                'timestamp': kline[0],
                'open': kline[1],
                'high': kline[2],
                'low': kline[3],
                'close': kline[4],
                'volume': kline[5]
            })
        return ohlcv_data
    except Exception as e:
        logger.error(f"Failed to fetch klines: {e}")
        raise
    
def main():
    logger = setup_logging()
    symbol = 'BTCUSDT'
    timeframe = '1m'
    limit = 100
    try:
        api_key, api_secret = load_api_credentials()
        client = initialize_spot_client(api_key, api_secret)
        ohlcv_data = test_fetch_ohlcv_data(client, symbol, timeframe, limit)
        logger.info("Successfully fetched ohlcv data")
        print(ohlcv_data)
    except Exception as e:
        logger.error(f"Failed to fetch ohlcv data: {e}")
        raise
    
if __name__ == '__main__':
    main()
    
    
