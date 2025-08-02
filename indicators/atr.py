# atr.py
import pandas_ta

def atr(data, period):
    try:
        atr = pandas_ta.atr(data['high'], data['low'], data['close'], length=period)
    except Exception as e:
        raise Exception("ATR calculation failed")
    return atr