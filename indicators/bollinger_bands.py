# bollinger_bands.py
import pandas_ta

def bollinger_bands(data, period, std_dev):
    try:
        bollinger_bands = pandas_ta.bbands(data['close'], length=period, std=std_dev)
    except Exception as e:
        raise Exception("Bollinger Bands calculation failed")
    return bollinger_bands
    