# vwap.py
import pandas_ta

def vwap(data):
    try:
        vwap = pandas_ta.vwap(data['high'], data['low'], data['close'], data['volume'])
    except Exception as e:
        raise Exception("VWAP calculation failed")
    return vwap
    