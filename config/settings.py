# settings.py
import os
import dotenv

def load_api_credentials():
    dotenv.load_dotenv()
    api_key = os.getenv('BINANCE_API_KEY')
    api_secret = os.getenv('BINANCE_API_SECRET')
    if not api_key or not api_secret:
        raise RuntimeError("API credentials not found")
    return api_key, api_secret

if __name__ == "__main__":
    api_key, api_secret = load_api_credentials()
    print("API key:", api_key)
    print("API secret:", api_secret)    