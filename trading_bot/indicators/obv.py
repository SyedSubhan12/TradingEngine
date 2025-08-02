# obv.py
import pandas_ta

def obv(data):
    try:
        obv = pandas_ta.obv(data['close'], data['volume'])
    except Exception as e:
        raise Exception("OBV calculation failed")
    return obv
    