# broker_api.py
import binance.spot
from config.settings import load_api_credentials

api_key, api_secret = load_api_credentials()

def initialize_spot_client():
    spot_client = binance.spot.Spot(api_key, api_secret)
    #test connection by fetching server time
    try:
        server_time = spot_client.time()
        # Successful response contains 'serverTime' key
        if 'serverTime' in server_time:
            print("Successfully connected to Binance API Spot")
        else:
            raise Exception(f"Unexpected response format: {server_time}")
    except Exception as e:
        raise Exception(f"Failed to connect to Binance API Spot: {e}")
    return spot_client

spot_client = initialize_spot_client()

print("Spot client initialized successfully")
