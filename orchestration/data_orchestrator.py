"""
Data Orchestrator for Live Trading Bot
Handles scheduled data fetching, processing, and coordination between components.
"""

import logging
import time
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Callable
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.triggers.cron import CronTrigger
import pandas as pd
import threading
from queue import Queue, Empty

from execution.fetch_ohlcv_data import fetch_ohlcv_data
from execution.backfill_data import ensure_data_continuity
from config.settings import load_api_credentials
import binance.spot


class DataOrchestrator:
    """
    Orchestrates live data fetching and processing for the trading bot.
    Manages scheduling, data flow, and coordination between components.
    """
    
    def __init__(self, config: Dict = None):
        """
        Initialize the Data Orchestrator.
        
        Args:
            config: Configuration dictionary with orchestration settings
        """
        self.config = config or self._default_config()
        self.scheduler = BackgroundScheduler()
        self.data_queue = Queue()
        self.is_running = False
        self.logger = self._setup_logger()
        
        # Initialize Binance client
        api_key, api_secret = load_api_credentials()
        self.binance_client = binance.spot.Spot(api_key, api_secret)
        
        # Data storage
        self.latest_data = {}
        self.data_callbacks = []
        
        # Threading
        self.data_processor_thread = None
        self.stop_event = threading.Event()
        
    def _default_config(self) -> Dict:
        """Default configuration for the orchestrator."""
        return {
            'symbols': ['BTCUSDT', 'ETHUSDT', 'ADAUSDT'],
            'timeframes': ['1m', '5m', '15m'],
            'fetch_interval_seconds': 60,  # Fetch every minute
            'max_queue_size': 1000,
            'data_retention_hours': 24,
            'enable_real_time': True,
            'enable_historical_backfill': True,
            'batch_size': 100
        }
    
    def _setup_logger(self) -> logging.Logger:
        """Setup logging for the orchestrator."""
        logger = logging.getLogger('DataOrchestrator')
        logger.setLevel(logging.INFO)
        
        if not logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            handler.setFormatter(formatter)
            logger.addHandler(handler)
        
        return logger
    
    def add_data_callback(self, callback: Callable):
        """
        Add a callback function to be called when new data is available.
        
        Args:
            callback: Function that takes (symbol, timeframe, data) as arguments
        """
        self.data_callbacks.append(callback)
    
    def start(self):
        """Start the data orchestration system."""
        if self.is_running:
            self.logger.warning("Data orchestrator is already running")
            return
        
        self.logger.info("Starting Data Orchestrator...")
        self.is_running = True
        
        # Ensure data continuity by backfilling if necessary
        for symbol in self.config['symbols']:
            for timeframe in self.config['timeframes']:
                ensure_data_continuity(symbol, timeframe, min_days=7)
        
        # Start data processor thread
        self.data_processor_thread = threading.Thread(target=self._process_data_queue, daemon=True)
        self.data_processor_thread.start()
        self.logger.info("Data processor thread started")
        
        # Schedule data fetching jobs
        self._schedule_data_jobs()
        
        # Start the scheduler
        self.scheduler.start()
        
        # Perform immediate data fetch for all symbols/timeframes
        for symbol in self.config['symbols']:
            for timeframe in self.config['timeframes']:
                self._fetch_and_queue_data(symbol, timeframe)
        
        self.logger.info("Data Orchestrator started successfully")
    
    def stop(self):
        """Stop the data orchestration system."""
        if not self.is_running:
            return
        
        self.logger.info("Stopping Data Orchestrator...")
        self.is_running = False
        self.stop_event.set()
        
        # Stop scheduler
        if self.scheduler.running:
            self.scheduler.shutdown(wait=True)
        
        # Wait for data processor thread to finish
        if self.data_processor_thread and self.data_processor_thread.is_alive():
            self.data_processor_thread.join(timeout=5)
        
        self.logger.info("Data Orchestrator stopped")
    
    def _schedule_data_jobs(self):
        """Schedule all data fetching jobs."""
        for symbol in self.config['symbols']:
            for timeframe in self.config['timeframes']:
                # Schedule regular data fetching
                job_id = f"fetch_{symbol}_{timeframe}"
                
                # Get fetch interval with fallback (shorter for testing)
                fetch_interval = self.config.get('fetch_interval_seconds', 30)
                
                self.scheduler.add_job(
                    func=self._fetch_and_queue_data,
                    trigger=IntervalTrigger(
                        seconds=fetch_interval
                    ),
                    args=[symbol, timeframe],
                    id=job_id,
                    name=f"Fetch {symbol} {timeframe} data",
                    replace_existing=True
                )
                
                self.logger.info(f"Scheduled job: {job_id}")
        
        # Schedule cleanup job
        self.scheduler.add_job(
            func=self._cleanup_old_data,
            trigger=CronTrigger(minute=0),  # Run every hour
            id="cleanup_old_data",
            name="Cleanup old data",
            replace_existing=True
        )
    
    def _fetch_and_queue_data(self, symbol: str, timeframe: str):
        """
        Fetch data for a symbol/timeframe and add to processing queue.
        
        Args:
            symbol: Trading symbol (e.g., 'BTCUSDT')
            timeframe: Timeframe (e.g., '1m', '5m')
        """
        try:
            # Determine limit based on timeframe
            limit_map = {'1m': 100, '5m': 100, '15m': 100, '1h': 50, '4h': 25, '1d': 10}
            limit = limit_map.get(timeframe, 100)
            
            # Fetch data using existing function
            data = fetch_ohlcv_data(self.binance_client, symbol, timeframe, limit)
            
            # Add to processing queue
            queue_item = {
                'symbol': symbol,
                'timeframe': timeframe,
                'data': data,
                'timestamp': datetime.now(),
                'type': 'live_data'
            }
            
            if self.data_queue.qsize() < self.config['max_queue_size']:
                self.data_queue.put(queue_item)
                self.logger.debug(f"Queued data for {symbol} {timeframe}")
            else:
                self.logger.warning(f"Queue full, dropping data for {symbol} {timeframe}")
                
        except Exception as e:
            self.logger.error(f"Error fetching data for {symbol} {timeframe}: {e}")
    
    def _process_data_queue(self):
        """Process data from the queue in a separate thread."""
        self.logger.info("Data processor thread started")
        
        while not self.stop_event.is_set():
            try:
                # Get data from queue with timeout
                queue_item = self.data_queue.get(timeout=1)
                
                # Process the data
                self._process_data_item(queue_item)
                
                # Mark task as done
                self.data_queue.task_done()
                
            except Empty:
                continue
            except Exception as e:
                self.logger.error(f"Error processing data queue item: {e}")
        
        self.logger.info("Data processor thread stopped")
    
    def _process_data_item(self, item: Dict):
        """
        Process a single data item from the queue.
        
        Args:
            item: Dictionary containing data and metadata
        """
        symbol = item['symbol']
        timeframe = item['timeframe']
        data = item['data']
        
        # Store latest data
        key = f"{symbol}_{timeframe}"
        self.latest_data[key] = {
            'data': data,
            'timestamp': item['timestamp']
        }
        
        # Call registered callbacks
        for callback in self.data_callbacks:
            try:
                callback(symbol, timeframe, data)
            except Exception as e:
                self.logger.error(f"Error in data callback: {e}")
        
        self.logger.debug(f"Processed data for {symbol} {timeframe}")
    
    def _cleanup_old_data(self):
        """Clean up old data to prevent memory leaks."""
        cutoff_time = datetime.now() - timedelta(hours=self.config['data_retention_hours'])
        
        keys_to_remove = []
        for key, value in self.latest_data.items():
            if value['timestamp'] < cutoff_time:
                keys_to_remove.append(key)
        
        for key in keys_to_remove:
            del self.latest_data[key]
        
        if keys_to_remove:
            self.logger.info(f"Cleaned up {len(keys_to_remove)} old data entries")
    
    def get_latest_data(self, symbol: str, timeframe: str) -> Optional[pd.DataFrame]:
        """
        Get the latest data for a symbol/timeframe.
        
        Args:
            symbol: Trading symbol
            timeframe: Timeframe
            
        Returns:
            Latest DataFrame or None if not available
        """
        key = f"{symbol}_{timeframe}"
        if key in self.latest_data:
            return self.latest_data[key]['data']
        return None
    
    def get_status(self) -> Dict:
        """Get the current status of the orchestrator."""
        return {
            'is_running': self.is_running,
            'scheduler_running': self.scheduler.running if self.scheduler else False,
            'queue_size': self.data_queue.qsize(),
            'active_jobs': len(self.scheduler.get_jobs()) if self.scheduler else 0,
            'latest_data_count': len(self.latest_data),
            'callbacks_registered': len(self.data_callbacks)
        }
    
    def force_fetch_all(self):
        """Force fetch data for all configured symbols and timeframes."""
        self.logger.info("Force fetching all data...")
        
        for symbol in self.config['symbols']:
            for timeframe in self.config['timeframes']:
                self._fetch_and_queue_data(symbol, timeframe)
        
        self.logger.info("Force fetch completed")


class LiveDataManager:
    """
    High-level manager for live data operations.
    Provides a simple interface for the trading bot components.
    """
    
    def __init__(self, config: Dict = None):
        """Initialize the Live Data Manager."""
        # Ensure we have a valid config with all required keys
        self.config = config if config is not None else {}
        self.orchestrator = DataOrchestrator(self.config)
        self.data_subscribers = {}
        
    def start(self):
        """Start live data management."""
        self.orchestrator.start()
    
    def stop(self):
        """Stop live data management."""
        self.orchestrator.stop()
    
    def subscribe_to_data(self, symbol: str, timeframe: str, callback: Callable):
        """
        Subscribe to data updates for a specific symbol/timeframe.
        
        Args:
            symbol: Trading symbol
            timeframe: Timeframe
            callback: Function to call when new data arrives
        """
        key = f"{symbol}_{timeframe}"
        if key not in self.data_subscribers:
            self.data_subscribers[key] = []
        
        self.data_subscribers[key].append(callback)
        
        # Register with orchestrator if first subscriber
        if len(self.data_subscribers[key]) == 1:
            self.orchestrator.add_data_callback(self._data_callback)
    
    def _data_callback(self, symbol: str, timeframe: str, data: pd.DataFrame):
        """Internal callback to route data to subscribers."""
        key = f"{symbol}_{timeframe}"
        if key in self.data_subscribers:
            for callback in self.data_subscribers[key]:
                try:
                    callback(symbol, timeframe, data)
                except Exception as e:
                    print(f"Error in subscriber callback: {e}")
    
    def get_latest_data(self, symbol: str, timeframe: str) -> Optional[pd.DataFrame]:
        """Get latest data for symbol/timeframe."""
        return self.orchestrator.get_latest_data(symbol, timeframe)
    
    def get_status(self) -> Dict:
        """Get system status."""
        status = self.orchestrator.get_status()
        status['subscribers'] = len(self.data_subscribers)
        return status
