# sma.py
import pandas_ta

def sma(data, period):
    try:
        sma = pandas_ta.sma(data['close'], length=period)
    except Exception as e:
        raise Exception("SMA calculation failed")
    return sma
