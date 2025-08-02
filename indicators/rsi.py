# rsi.py
import pandas_ta

def rsi(data, period):
    try:
        rsi = pandas_ta.rsi(data['close'], length=period)
    except Exception as e:
        raise Exception("RSI calculation failed")
    return rsi
    