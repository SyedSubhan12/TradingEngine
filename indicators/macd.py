# macd.py
import pandas_ta

def macd(data, fast_period, slow_period, signal_period):
    try:
        macd = pandas_ta.macd(data['close'], fast=fast_period, slow=slow_period, signal=signal_period)
    except Exception as e:
        raise Exception("MACD calculation failed")
    return macd
        