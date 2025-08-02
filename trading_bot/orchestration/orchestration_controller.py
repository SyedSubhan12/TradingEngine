"""
Orchestration Controller
Main controller for coordinating all trading bot components with live data.
"""

import logging
import signal
import sys
import time
from datetime import datetime
from typing import Dict, List, Optional
import pandas as pd

from orchestration.live_data_service import LiveDataService
from orchestration.data_orchestrator import LiveDataManager
from indicators.rsi import rsi
from indicators.macd import macd
from indicators.ema import ema
from indicators.bollinger_bands import bollinger_bands
from strategies.mean_reversion import MeanReversionStrategy
from data_management.backup_scheduler import DataMaintenanceService


class TradingBotOrchestrator:
    """
    Main orchestrator for the trading bot.
    Coordinates data fetching, indicator calculation, strategy execution, and risk management.
    """
    
    def __init__(self, config: Dict = None):
        """
        Initialize the Trading Bot Orchestrator.
        
        Args:
            config: Configuration dictionary for the orchestrator
        """
        self.config = config or self._default_config()
        self.logger = self._setup_logger()
        
        # Core components
        self.live_data_service = LiveDataService(self.config)
        self.strategy = MeanReversionStrategy()
        
        # Data management service
        data_mgmt_config = {
            'data_manager': self.config,
            'backup_scheduler': {
                'enable_full_backups': True,
                'enable_incremental_backups': True,
                'full_backup_interval_hours': 24,
                'incremental_backup_interval_hours': 6
            }
        }
        self.data_maintenance = DataMaintenanceService(data_mgmt_config)
        
        # Data storage
        self.market_data = {}
        self.indicators = {}
        self.signals = {}
        
        # Control flags
        self.is_running = False
        self.shutdown_requested = False
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
    def _default_config(self) -> Dict:
        """Default configuration for the orchestrator."""
        return {
            'symbols': ['BTCUSDT', 'ETHUSDT', 'ADAUSDT'],
            'timeframes': ['1m', '5m', '15m'],
            'primary_timeframe': '5m',
            'enable_live_trading': False,  # Set to True for live trading
            'enable_backtesting': True,
            'risk_per_trade': 0.01,  # 1% risk per trade
            'max_positions': 3,
            'update_interval': 60,  # Update every 60 seconds
            'log_level': 'INFO',
            # Data orchestrator specific config
            'fetch_interval_seconds': 60,
            'max_queue_size': 1000,
            'data_retention_hours': 24,
            'enable_real_time': True,
            'enable_historical_backfill': True,
            'batch_size': 100,
            # Live data service specific config
            'enable_tick_data': True,
            'enable_kline_streams': True,
            'enable_depth_streams': False,
            'max_tick_buffer': 1000,
            'websocket_timeout': 30,
            'reconnect_attempts': 5
        }
    
    def _setup_logger(self) -> logging.Logger:
        """Setup logging for the orchestrator."""
        logger = logging.getLogger('TradingBotOrchestrator')
        log_level = getattr(logging, self.config.get('log_level', 'INFO'))
        logger.setLevel(log_level)
        
        if not logger.handlers:
            # Console handler
            console_handler = logging.StreamHandler()
            console_formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            console_handler.setFormatter(console_formatter)
            logger.addHandler(console_handler)
            
            # File handler
            file_handler = logging.FileHandler('trading_bot.log')
            file_formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            file_handler.setFormatter(file_formatter)
            logger.addHandler(file_handler)
        
        return logger
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully."""
        self.logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        self.shutdown_requested = True
    
    def start(self):
        """Start the trading bot orchestrator."""
        self.logger.info("Starting Trading Bot Orchestrator...")
        self.is_running = True
        
        try:
            # Start data maintenance service
            self.data_maintenance.start()
            
            # Start live data service
            self.live_data_service.start()
            
            # Subscribe to data updates
            self._setup_data_subscriptions()
            
            # Main orchestration loop
            self._run_orchestration_loop()
            
        except Exception as e:
            self.logger.error(f"Error in orchestrator startup: {e}")
            self.stop()
    
    def stop(self):
        """Stop the trading bot orchestrator."""
        self.logger.info("Stopping Trading Bot Orchestrator...")
        self.is_running = False
        
        # Stop live data service
        if self.live_data_service:
            self.live_data_service.stop()
        
        # Stop data maintenance service
        if self.data_maintenance:
            self.data_maintenance.stop()
        
        self.logger.info("Trading Bot Orchestrator stopped")
    
    def _setup_data_subscriptions(self):
        """Setup subscriptions to live data updates."""
        for symbol in self.config['symbols']:
            # Subscribe to kline data for primary timeframe
            self.live_data_service.subscribe_to_klines(
                symbol, 
                self.config['primary_timeframe'], 
                self._handle_kline_update
            )
            
            # Subscribe to ticker updates
            self.live_data_service.subscribe_to_ticker(
                symbol, 
                self._handle_ticker_update
            )
        
        self.logger.info("Data subscriptions setup complete")
    
    def _handle_kline_update(self, symbol: str, interval: str, kline_data: Dict):
        """
        Handle new kline data updates.
        
        Args:
            symbol: Trading symbol
            interval: Timeframe interval
            kline_data: New kline data
        """
        try:
            self.logger.debug(f"Processing kline update for {symbol} {interval}")
            
            # Get historical data
            historical_data = self.live_data_service.get_historical_data(symbol, interval)
            
            if historical_data is not None and len(historical_data) > 0:
                # Save live data using enhanced data management
                try:
                    saved_path = self.data_maintenance.save_live_data(
                        symbol, interval, historical_data,
                        save_to_db=True, save_to_csv=True
                    )
                    self.logger.debug(f"Saved live data to: {saved_path}")
                except Exception as e:
                    self.logger.error(f"Error saving live data: {e}")
                
                # Calculate indicators
                indicators = self._calculate_indicators(historical_data)
                
                # Store indicators
                key = f"{symbol}_{interval}"
                self.indicators[key] = indicators
                
                # Generate trading signals
                signals = self._generate_signals(symbol, interval, historical_data, indicators)
                self.signals[key] = signals
                
                # Log signal information
                if signals.get('action') != 'HOLD':
                    self.logger.info(f"Signal for {symbol}: {signals}")
                
        except Exception as e:
            self.logger.error(f"Error handling kline update for {symbol} {interval}: {e}")
    
    def _handle_ticker_update(self, symbol: str, ticker_data: Dict):
        """
        Handle ticker data updates.
        
        Args:
            symbol: Trading symbol
            ticker_data: Ticker data
        """
        try:
            # Store latest price information
            self.market_data[symbol] = {
                'price': ticker_data['price'],
                'volume': ticker_data['volume'],
                'change_percent': ticker_data['price_change_percent'],
                'timestamp': ticker_data['timestamp']
            }
            
        except Exception as e:
            self.logger.error(f"Error handling ticker update for {symbol}: {e}")
    
    def _calculate_indicators(self, data: pd.DataFrame) -> Dict:
        """
        Calculate technical indicators for the given data.
        
        Args:
            data: OHLCV DataFrame
            
        Returns:
            Dictionary containing calculated indicators
        """
        indicators = {}
        
        try:
            # Ensure we have enough data
            if len(data) < 50:
                return indicators
            
            # Calculate indicators
            indicators['rsi'] = rsi(data, 14)
            indicators['macd'] = macd(data, 12, 26, 9)
            indicators['ema_12'] = ema(data, 12)
            indicators['ema_26'] = ema(data, 26)
            indicators['ema_200'] = ema(data, 200)
            indicators['bb'] = bollinger_bands(data, 20, 2)
            
            # Add latest values for easy access
            indicators['latest'] = {
                'rsi': indicators['rsi'].iloc[-1] if indicators['rsi'] is not None and len(indicators['rsi']) > 0 else None,
                'macd_line': indicators['macd']['MACD_12_26_9'].iloc[-1] if indicators['macd'] is not None and 'MACD_12_26_9' in indicators['macd'].columns else None,
                'macd_signal': indicators['macd']['MACDs_12_26_9'].iloc[-1] if indicators['macd'] is not None and 'MACDs_12_26_9' in indicators['macd'].columns else None,
                'ema_12': indicators['ema_12'].iloc[-1] if indicators['ema_12'] is not None and len(indicators['ema_12']) > 0 else None,
                'ema_26': indicators['ema_26'].iloc[-1] if indicators['ema_26'] is not None and len(indicators['ema_26']) > 0 else None,
                'ema_200': indicators['ema_200'].iloc[-1] if indicators['ema_200'] is not None and len(indicators['ema_200']) > 0 else None,
                'bb_upper': indicators['bb']['BBU_20_2.0'].iloc[-1] if indicators['bb'] is not None and 'BBU_20_2.0' in indicators['bb'].columns else None,
                'bb_lower': indicators['bb']['BBL_20_2.0'].iloc[-1] if indicators['bb'] is not None and 'BBL_20_2.0' in indicators['bb'].columns else None,
                'bb_middle': indicators['bb']['BBM_20_2.0'].iloc[-1] if indicators['bb'] is not None and 'BBM_20_2.0' in indicators['bb'].columns else None,
                'price': data['close'].iloc[-1]
            }
            
        except Exception as e:
            self.logger.error(f"Error calculating indicators: {e}")
        
        return indicators
    
    def _generate_signals(self, symbol: str, interval: str, data: pd.DataFrame, indicators: Dict) -> Dict:
        """
        Generate trading signals based on indicators.
        
        Args:
            symbol: Trading symbol
            interval: Timeframe interval
            data: OHLCV data
            indicators: Calculated indicators
            
        Returns:
            Dictionary containing signal information
        """
        signals = {
            'symbol': symbol,
            'interval': interval,
            'timestamp': datetime.now(),
            'action': 'HOLD',
            'confidence': 0.0,
            'reasons': []
        }
        
        try:
            if not indicators.get('latest'):
                return signals
            
            latest = indicators['latest']
            
            # Mean reversion strategy logic
            long_conditions = []
            short_conditions = []
            
            # RSI conditions
            if latest['rsi'] is not None:
                if latest['rsi'] < 30:
                    long_conditions.append("RSI oversold")
                elif latest['rsi'] > 70:
                    short_conditions.append("RSI overbought")
            
            # Bollinger Bands conditions
            if all(x is not None for x in [latest['bb_lower'], latest['bb_upper'], latest['price']]):
                if latest['price'] <= latest['bb_lower']:
                    long_conditions.append("Price at lower BB")
                elif latest['price'] >= latest['bb_upper']:
                    short_conditions.append("Price at upper BB")
            
            # MACD conditions
            if all(x is not None for x in [latest['macd_line'], latest['macd_signal']]):
                if latest['macd_line'] > latest['macd_signal']:
                    long_conditions.append("MACD bullish crossover")
                else:
                    short_conditions.append("MACD bearish crossover")
            
            # Trend filter (EMA 200)
            if all(x is not None for x in [latest['price'], latest['ema_200']]):
                if latest['price'] > latest['ema_200']:
                    # Only allow long signals in uptrend
                    if len(long_conditions) >= 2:
                        signals['action'] = 'BUY'
                        signals['confidence'] = min(len(long_conditions) * 0.3, 1.0)
                        signals['reasons'] = long_conditions
                else:
                    # Only allow short signals in downtrend
                    if len(short_conditions) >= 2:
                        signals['action'] = 'SELL'
                        signals['confidence'] = min(len(short_conditions) * 0.3, 1.0)
                        signals['reasons'] = short_conditions
            
        except Exception as e:
            self.logger.error(f"Error generating signals: {e}")
        
        return signals
    
    def _run_orchestration_loop(self):
        """Main orchestration loop."""
        self.logger.info("Starting orchestration loop...")
        
        while self.is_running and not self.shutdown_requested:
            try:
                # Update status
                self._log_status()
                
                # Sleep for update interval
                time.sleep(self.config['update_interval'])
                
            except KeyboardInterrupt:
                self.logger.info("Keyboard interrupt received, shutting down...")
                break
            except Exception as e:
                self.logger.error(f"Error in orchestration loop: {e}")
                time.sleep(5)  # Brief pause before continuing
        
        self.logger.info("Orchestration loop ended")
    
    def _log_status(self):
        """Log current system status."""
        try:
            status = self.live_data_service.get_status()
            active_signals = sum(1 for s in self.signals.values() if s.get('action') != 'HOLD')
            
            self.logger.info(f"Status - Streaming: {status['is_streaming']}, "
                           f"Active Signals: {active_signals}, "
                           f"Data Buffers: {status.get('kline_buffers', 0)}")
            
        except Exception as e:
            self.logger.error(f"Error logging status: {e}")
    
    def get_current_signals(self) -> Dict:
        """Get current trading signals."""
        return self.signals.copy()
    
    def get_market_data(self) -> Dict:
        """Get current market data."""
        return self.market_data.copy()
    
    def get_indicators(self) -> Dict:
        """Get current indicators."""
        return self.indicators.copy()


def main():
    """Main entry point for the trading bot orchestrator."""
    # Configuration
    config = {
        'symbols': ['BTCUSDT', 'ETHUSDT'],
        'timeframes': ['1m', '5m'],
        'primary_timeframe': '5m',
        'enable_live_trading': False,
        'update_interval': 30,
        'log_level': 'INFO'
    }
    
    # Create and start orchestrator
    orchestrator = TradingBotOrchestrator(config)
    
    try:
        orchestrator.start()
    except KeyboardInterrupt:
        print("\nShutdown requested by user")
    finally:
        orchestrator.stop()


if __name__ == "__main__":
    main()
