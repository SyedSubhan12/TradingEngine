"""
Live Data Service
Provides real-time data streaming and management for the trading bot.
"""

import asyncio
import websocket
import json
import threading
import time
from datetime import datetime
from typing import Dict, List, Callable, Optional
import pandas as pd
from binance import ThreadedWebsocketManager
import logging

from orchestration.data_orchestrator import LiveDataManager


class LiveDataService:
    """
    Service for managing live data streams from multiple sources.
    Integrates with the DataOrchestrator for comprehensive data management.
    """
    
    def __init__(self, config: Dict = None):
        """
        Initialize the Live Data Service.
        
        Args:
            config: Configuration dictionary
        """
        self.config = config or self._default_config()
        self.logger = self._setup_logger()
        
        # Data manager
        self.data_manager = LiveDataManager(self.config)
        
        # WebSocket connections
        self.ws_manager = None
        self.active_streams = {}
        self.stream_callbacks = {}
        
        # Real-time data storage
        self.tick_data = {}
        self.kline_data = {}
        
        # Control flags
        self.is_streaming = False
        
    def _default_config(self) -> Dict:
        """Default configuration for live data service."""
        return {
            'symbols': ['BTCUSDT', 'ETHUSDT', 'ADAUSDT'],
            'timeframes': ['1m', '5m', '15m'],
            'enable_tick_data': True,
            'enable_kline_streams': True,
            'enable_depth_streams': False,
            'max_tick_buffer': 1000,
            'websocket_timeout': 30,
            'reconnect_attempts': 5
        }
    
    def _setup_logger(self) -> logging.Logger:
        """Setup logging for the service."""
        logger = logging.getLogger('LiveDataService')
        logger.setLevel(logging.INFO)
        
        if not logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            handler.setFormatter(formatter)
            logger.addHandler(handler)
        
        return logger
    
    def start(self):
        """Start the live data service."""
        self.logger.info("Starting Live Data Service...")
        
        # Start the data manager
        self.data_manager.start()
        
        # Start WebSocket streams if enabled
        if self.config.get('enable_kline_streams', True):
            self._start_websocket_streams()
        
        self.is_streaming = True
        self.logger.info("Live Data Service started successfully")
    
    def stop(self):
        """Stop the live data service."""
        self.logger.info("Stopping Live Data Service...")
        
        self.is_streaming = False
        
        # Stop WebSocket streams
        if self.ws_manager:
            self.ws_manager.stop()
        
        # Stop data manager
        self.data_manager.stop()
        
        self.logger.info("Live Data Service stopped")
    
    def _start_websocket_streams(self):
        """Start WebSocket streams for real-time data."""
        try:
            from config.settings import load_api_credentials
            api_key, api_secret = load_api_credentials()
            
            self.ws_manager = ThreadedWebsocketManager(
                api_key=api_key, 
                api_secret=api_secret
            )
            self.ws_manager.start()
            
            # Start kline streams for each symbol/timeframe
            for symbol in self.config['symbols']:
                for timeframe in self.config['timeframes']:
                    stream_name = f"{symbol.lower()}@kline_{timeframe}"
                    
                    self.ws_manager.start_kline_socket(
                        callback=self._handle_kline_message,
                        symbol=symbol,
                        interval=timeframe
                    )
                    
                    self.active_streams[stream_name] = {
                        'symbol': symbol,
                        'timeframe': timeframe,
                        'type': 'kline'
                    }
                    
                    self.logger.info(f"Started WebSocket stream: {stream_name}")
            
            # Start ticker streams if enabled
            if self.config.get('enable_tick_data', True):
                for symbol in self.config['symbols']:
                    self.ws_manager.start_symbol_ticker_socket(
                        callback=self._handle_ticker_message,
                        symbol=symbol
                    )
                    
                    stream_name = f"{symbol.lower()}@ticker"
                    self.active_streams[stream_name] = {
                        'symbol': symbol,
                        'type': 'ticker'
                    }
                    
                    self.logger.info(f"Started ticker stream: {stream_name}")
            
        except Exception as e:
            self.logger.error(f"Error starting WebSocket streams: {e}")
    
    def _handle_kline_message(self, msg):
        """
        Handle incoming kline (candlestick) WebSocket messages.
        
        Args:
            msg: WebSocket message containing kline data
        """
        try:
            if msg['e'] == 'kline':
                kline = msg['k']
                symbol = kline['s']
                interval = kline['i']
                is_closed = kline['x']  # True if this kline is closed
                
                # Only process closed klines for consistency
                if is_closed:
                    kline_data = {
                        'timestamp': int(kline['t']),
                        'open': float(kline['o']),
                        'high': float(kline['h']),
                        'low': float(kline['l']),
                        'close': float(kline['c']),
                        'volume': float(kline['v']),
                        'time': pd.to_datetime(int(kline['t']), unit='ms')
                    }
                    
                    # Store in buffer
                    key = f"{symbol}_{interval}"
                    if key not in self.kline_data:
                        self.kline_data[key] = []
                    
                    self.kline_data[key].append(kline_data)
                    
                    # Keep only recent data
                    max_buffer = self.config.get('max_tick_buffer', 1000)
                    if len(self.kline_data[key]) > max_buffer:
                        self.kline_data[key] = self.kline_data[key][-max_buffer:]
                    
                    # Trigger callbacks
                    self._trigger_kline_callbacks(symbol, interval, kline_data)
                    
                    self.logger.debug(f"Processed kline for {symbol} {interval}")
                
        except Exception as e:
            self.logger.error(f"Error handling kline message: {e}")
    
    def _handle_ticker_message(self, msg):
        """
        Handle incoming ticker WebSocket messages.
        
        Args:
            msg: WebSocket message containing ticker data
        """
        try:
            if msg['e'] == '24hrTicker':
                symbol = msg['s']
                
                ticker_data = {
                    'symbol': symbol,
                    'price': float(msg['c']),
                    'price_change': float(msg['p']),
                    'price_change_percent': float(msg['P']),
                    'volume': float(msg['v']),
                    'high': float(msg['h']),
                    'low': float(msg['l']),
                    'timestamp': datetime.now()
                }
                
                # Store latest ticker
                self.tick_data[symbol] = ticker_data
                
                # Trigger callbacks
                self._trigger_ticker_callbacks(symbol, ticker_data)
                
                self.logger.debug(f"Processed ticker for {symbol}")
                
        except Exception as e:
            self.logger.error(f"Error handling ticker message: {e}")
    
    def _trigger_kline_callbacks(self, symbol: str, interval: str, kline_data: Dict):
        """Trigger registered callbacks for kline data."""
        key = f"kline_{symbol}_{interval}"
        if key in self.stream_callbacks:
            for callback in self.stream_callbacks[key]:
                try:
                    callback(symbol, interval, kline_data)
                except Exception as e:
                    self.logger.error(f"Error in kline callback: {e}")
    
    def _trigger_ticker_callbacks(self, symbol: str, ticker_data: Dict):
        """Trigger registered callbacks for ticker data."""
        key = f"ticker_{symbol}"
        if key in self.stream_callbacks:
            for callback in self.stream_callbacks[key]:
                try:
                    callback(symbol, ticker_data)
                except Exception as e:
                    self.logger.error(f"Error in ticker callback: {e}")
    
    def subscribe_to_klines(self, symbol: str, interval: str, callback: Callable):
        """
        Subscribe to kline updates for a symbol/interval.
        
        Args:
            symbol: Trading symbol
            interval: Timeframe interval
            callback: Function to call with (symbol, interval, kline_data)
        """
        key = f"kline_{symbol}_{interval}"
        if key not in self.stream_callbacks:
            self.stream_callbacks[key] = []
        
        self.stream_callbacks[key].append(callback)
        self.logger.info(f"Subscribed to klines: {symbol} {interval}")
    
    def subscribe_to_ticker(self, symbol: str, callback: Callable):
        """
        Subscribe to ticker updates for a symbol.
        
        Args:
            symbol: Trading symbol
            callback: Function to call with (symbol, ticker_data)
        """
        key = f"ticker_{symbol}"
        if key not in self.stream_callbacks:
            self.stream_callbacks[key] = []
        
        self.stream_callbacks[key].append(callback)
        self.logger.info(f"Subscribed to ticker: {symbol}")
    
    def get_latest_kline_data(self, symbol: str, interval: str) -> Optional[List[Dict]]:
        """
        Get latest kline data for symbol/interval.
        
        Args:
            symbol: Trading symbol
            interval: Timeframe interval
            
        Returns:
            List of kline data dictionaries or None
        """
        key = f"{symbol}_{interval}"
        return self.kline_data.get(key)
    
    def get_latest_ticker(self, symbol: str) -> Optional[Dict]:
        """
        Get latest ticker data for symbol.
        
        Args:
            symbol: Trading symbol
            
        Returns:
            Ticker data dictionary or None
        """
        return self.tick_data.get(symbol)
    
    def get_historical_data(self, symbol: str, timeframe: str) -> Optional[pd.DataFrame]:
        """
        Get historical data from the data manager.
        
        Args:
            symbol: Trading symbol
            timeframe: Timeframe
            
        Returns:
            DataFrame with historical data or None
        """
        return self.data_manager.get_latest_data(symbol, timeframe)
    
    def get_status(self) -> Dict:
        """Get comprehensive status of the live data service."""
        status = {
            'is_streaming': self.is_streaming,
            'active_streams': len(self.active_streams),
            'stream_callbacks': len(self.stream_callbacks),
            'kline_buffers': len(self.kline_data),
            'ticker_data': len(self.tick_data),
            'websocket_connected': self.ws_manager is not None and self.ws_manager.is_alive() if self.ws_manager else False
        }
        
        # Add data manager status
        if self.data_manager:
            status.update(self.data_manager.get_status())
        
        return status


# Example usage and testing functions
def example_kline_callback(symbol: str, interval: str, kline_data: Dict):
    """Example callback for kline data."""
    print(f"New kline for {symbol} {interval}: Close={kline_data['close']}")

def example_ticker_callback(symbol: str, ticker_data: Dict):
    """Example callback for ticker data."""
    print(f"Ticker update for {symbol}: Price={ticker_data['price']}")

def run_live_data_example():
    """Example of how to use the Live Data Service."""
    # Configuration
    config = {
        'symbols': ['BTCUSDT', 'ETHUSDT'],
        'timeframes': ['1m', '5m'],
        'enable_tick_data': True,
        'enable_kline_streams': True
    }
    
    # Create and start service
    service = LiveDataService(config)
    
    # Subscribe to data
    service.subscribe_to_klines('BTCUSDT', '1m', example_kline_callback)
    service.subscribe_to_ticker('BTCUSDT', example_ticker_callback)
    
    # Start service
    service.start()
    
    try:
        # Run for a while
        time.sleep(60)  # Run for 1 minute
        
        # Print status
        print("Service Status:", service.get_status())
        
    except KeyboardInterrupt:
        print("Stopping service...")
    finally:
        service.stop()


if __name__ == "__main__":
    run_live_data_example()
