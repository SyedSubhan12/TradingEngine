# mean_reversion.py
"""
Mean Reversion Trading Strategy
Simple implementation for the trading bot orchestration system.
"""

import pandas as pd
from typing import Dict, Optional


class MeanReversionStrategy:
    """
    Simple mean reversion trading strategy.
    Uses RSI, Bollinger Bands, and MACD for signal generation.
    """
    
    def __init__(self, config: Dict = None):
        """
        Initialize the mean reversion strategy.
        
        Args:
            config: Strategy configuration parameters
        """
        self.config = config or self._default_config()
        
    def _default_config(self) -> Dict:
        """Default strategy configuration."""
        return {
            'rsi_oversold': 30,
            'rsi_overbought': 70,
            'min_conditions': 2,
            'confidence_threshold': 0.5
        }
    
    def generate_signal(self, data: pd.DataFrame, indicators: Dict) -> Dict:
        """
        Generate trading signal based on mean reversion logic.
        
        Args:
            data: OHLCV data
            indicators: Calculated technical indicators
            
        Returns:
            Dictionary containing signal information
        """
        signal = {
            'action': 'HOLD',
            'confidence': 0.0,
            'reasons': [],
            'strategy': 'mean_reversion'
        }
        
        try:
            if not indicators.get('latest'):
                return signal
            
            latest = indicators['latest']
            long_conditions = []
            short_conditions = []
            
            # RSI conditions
            if latest.get('rsi') is not None:
                if latest['rsi'] < self.config['rsi_oversold']:
                    long_conditions.append("RSI oversold")
                elif latest['rsi'] > self.config['rsi_overbought']:
                    short_conditions.append("RSI overbought")
            
            # Bollinger Bands conditions
            if all(x is not None for x in [latest.get('bb_lower'), latest.get('bb_upper'), latest.get('price')]):
                if latest['price'] <= latest['bb_lower']:
                    long_conditions.append("Price at lower BB")
                elif latest['price'] >= latest['bb_upper']:
                    short_conditions.append("Price at upper BB")
            
            # MACD conditions
            if all(x is not None for x in [latest.get('macd_line'), latest.get('macd_signal')]):
                if latest['macd_line'] > latest['macd_signal']:
                    long_conditions.append("MACD bullish crossover")
                else:
                    short_conditions.append("MACD bearish crossover")
            
            # Generate signals based on conditions
            if len(long_conditions) >= self.config['min_conditions']:
                signal['action'] = 'BUY'
                signal['confidence'] = min(len(long_conditions) * 0.3, 1.0)
                signal['reasons'] = long_conditions
            elif len(short_conditions) >= self.config['min_conditions']:
                signal['action'] = 'SELL'
                signal['confidence'] = min(len(short_conditions) * 0.3, 1.0)
                signal['reasons'] = short_conditions
            
        except Exception as e:
            print(f"Error in strategy signal generation: {e}")
        
        return signal
