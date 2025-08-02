# ema.py
import pandas_ta
def ema(data, period):
    try:
        ema = pandas_ta.ema(data['close'], length=period)
    except Exception as e:
        raise Exception("EMA calculation failed")
    return ema