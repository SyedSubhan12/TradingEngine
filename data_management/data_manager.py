"""
Enhanced Data Manager for Trading Bot
Handles persistent storage, data rotation, and backup strategies for live data.
"""

import os
import shutil
import gzip
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Union
import pandas as pd
from pathlib import Path
import sqlite3
import threading
from queue import Queue, Empty


class DataManager:
    """
    Comprehensive data management system for the trading bot.
    Handles persistent storage, rotation, compression, and backups.
    """
    
    def __init__(self, config: Dict = None):
        """
        Initialize the Data Manager.
        
        Args:
            config: Configuration dictionary for data management
        """
        self.config = config or self._default_config()
        self.logger = self._setup_logger()
        
        # Setup directory structure
        self._setup_directories()
        
        # Initialize database connection
        self.db_path = os.path.join(self.config.get('data_dir', 'data'), 'trading_data.db')
        self._setup_database()
        
        # Data rotation and backup settings
        self.rotation_lock = threading.Lock()
        self.backup_lock = threading.Lock()
        
        # In-memory cache for recent data
        self.data_cache = {}
        self.cache_max_size = self.config.get('cache_max_size', 10000)
        
    def _default_config(self) -> Dict:
        """Default configuration for data management."""
        return {
            'data_dir': 'data',
            'live_data_dir': 'data/live_data',
            'historical_data_dir': 'data/historical_data',
            'backup_dir': 'data/backups',
            'archive_dir': 'data/archives',
            'max_file_size_mb': 50,  # Max CSV file size before rotation
            'max_files_per_symbol': 10,  # Max files to keep per symbol
            'backup_interval_hours': 6,  # Backup every 6 hours
            'compression_enabled': True,
            'database_enabled': True,
            'retention_days': 30,  # Keep data for 30 days
            'cache_max_size': 10000
        }
    
    def _setup_logger(self) -> logging.Logger:
        """Setup logging for the data manager."""
        logger = logging.getLogger('DataManager')
        logger.setLevel(logging.INFO)
        
        if not logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            handler.setFormatter(formatter)
            logger.addHandler(handler)
        
        return logger
    
    def _setup_directories(self):
        """Create necessary directory structure."""
        directories = [
            self.config.get('data_dir', 'data'),
            self.config.get('live_data_dir', 'data/live_data'),
            self.config.get('historical_data_dir', 'data/historical_data'),
            self.config.get('backup_dir', 'data/backups'),
            self.config.get('archive_dir', 'data/archives')
        ]
        
        for directory in directories:
            Path(directory).mkdir(parents=True, exist_ok=True)
            self.logger.debug(f"Created directory: {directory}")
    
    def _setup_database(self):
        """Setup SQLite database for metadata and fast queries."""
        if not self.config.get('database_enabled', True):
            return
        
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            # Create tables
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS ohlcv_data (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    symbol TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    timestamp INTEGER NOT NULL,
                    open REAL NOT NULL,
                    high REAL NOT NULL,
                    low REAL NOT NULL,
                    close REAL NOT NULL,
                    volume REAL NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(symbol, timeframe, timestamp)
                )
            ''')
            
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS data_files (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    symbol TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    file_path TEXT NOT NULL,
                    file_size INTEGER,
                    record_count INTEGER,
                    start_time TIMESTAMP,
                    end_time TIMESTAMP,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    is_archived BOOLEAN DEFAULT FALSE
                )
            ''')
            
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS backups (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    backup_path TEXT NOT NULL,
                    backup_type TEXT NOT NULL,
                    file_count INTEGER,
                    total_size INTEGER,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
            
            # Create indexes
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_ohlcv_symbol_time ON ohlcv_data(symbol, timeframe, timestamp)')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_files_symbol ON data_files(symbol, timeframe)')
            
            conn.commit()
            conn.close()
            
            self.logger.info("Database setup completed")
            
        except Exception as e:
            self.logger.error(f"Error setting up database: {e}")
    
    def save_live_data(self, symbol: str, timeframe: str, data: pd.DataFrame, 
                      save_to_db: bool = True, save_to_csv: bool = True) -> str:
        """
        Save live data with automatic rotation and management.
        
        Args:
            symbol: Trading symbol
            timeframe: Timeframe
            data: OHLCV DataFrame
            save_to_db: Whether to save to database
            save_to_csv: Whether to save to CSV
            
        Returns:
            Path to saved file
        """
        try:
            # Generate filename with timestamp
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"{symbol}_{timeframe}_{timestamp}.csv"
            filepath = os.path.join(self.config.get('live_data_dir', 'data/live_data'), filename)
            
            # Save to CSV if requested
            if save_to_csv:
                # Check if rotation is needed
                self._check_and_rotate_files(symbol, timeframe)
                
                # Add metadata columns
                data_with_meta = data.copy()
                data_with_meta['saved_at'] = datetime.now()
                data_with_meta['symbol'] = symbol
                data_with_meta['timeframe'] = timeframe
                
                # Save to CSV
                data_with_meta.to_csv(filepath, index=False)
                self.logger.info(f"Saved {len(data)} records to {filepath}")
                
                # Update file metadata in database
                self._update_file_metadata(symbol, timeframe, filepath, data)
            
            # Save to database if requested
            if save_to_db and self.config.get('database_enabled', True):
                self._save_to_database(symbol, timeframe, data)
            
            # Update cache
            cache_key = f"{symbol}_{timeframe}"
            self.data_cache[cache_key] = {
                'data': data.tail(1000),  # Keep last 1000 records in cache
                'timestamp': datetime.now()
            }
            
            return filepath
            
        except Exception as e:
            self.logger.error(f"Error saving live data: {e}")
            raise
    
    def _save_to_database(self, symbol: str, timeframe: str, data: pd.DataFrame):
        """Save data to SQLite database."""
        try:
            conn = sqlite3.connect(self.db_path)
            
            # Prepare data for database insertion
            db_data = []
            for _, row in data.iterrows():
                db_data.append((
                    symbol, timeframe, int(row['timestamp']),
                    float(row['open']), float(row['high']), 
                    float(row['low']), float(row['close']), 
                    float(row['volume'])
                ))
            
            # Insert data (ignore duplicates)
            cursor = conn.cursor()
            cursor.executemany('''
                INSERT OR IGNORE INTO ohlcv_data 
                (symbol, timeframe, timestamp, open, high, low, close, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ''', db_data)
            
            conn.commit()
            conn.close()
            
            self.logger.debug(f"Saved {len(db_data)} records to database")
            
        except Exception as e:
            self.logger.error(f"Error saving to database: {e}")
    
    def _check_and_rotate_files(self, symbol: str, timeframe: str):
        """Check if file rotation is needed and perform rotation."""
        with self.rotation_lock:
            try:
                pattern = f"{symbol}_{timeframe}_*.csv"
                live_data_path = Path(self.config.get('live_data_dir', 'data/live_data'))
                files = list(live_data_path.glob(pattern))
                
                # Sort files by creation time
                files.sort(key=lambda x: x.stat().st_mtime)
                
                # Check file sizes and count
                max_size_bytes = self.config.get('max_file_size_mb', 50) * 1024 * 1024
                max_files = self.config.get('max_files_per_symbol', 10)
                
                files_to_archive = []
                
                # Check for oversized files
                for file_path in files:
                    if file_path.stat().st_size > max_size_bytes:
                        files_to_archive.append(file_path)
                
                # Check for too many files
                if len(files) >= max_files:
                    files_to_archive.extend(files[:-max_files+1])
                
                # Archive old files
                for file_path in files_to_archive:
                    self._archive_file(file_path)
                
            except Exception as e:
                self.logger.error(f"Error in file rotation: {e}")
    
    def _archive_file(self, file_path: Path):
        """Archive a file by compressing and moving to archive directory."""
        try:
            archive_path = Path(self.config['archive_dir'])
            
            if self.config.get('compression_enabled', True):
                # Compress file
                archive_filename = f"{file_path.stem}.csv.gz"
                archive_filepath = archive_path / archive_filename
                
                with open(file_path, 'rb') as f_in:
                    with gzip.open(archive_filepath, 'wb') as f_out:
                        shutil.copyfileobj(f_in, f_out)
                
                # Remove original file
                file_path.unlink()
                
                self.logger.info(f"Archived and compressed: {file_path} -> {archive_filepath}")
            else:
                # Just move file
                archive_filepath = archive_path / file_path.name
                shutil.move(str(file_path), str(archive_filepath))
                
                self.logger.info(f"Archived: {file_path} -> {archive_filepath}")
            
            # Update database
            self._update_archive_status(str(file_path), str(archive_filepath))
            
        except Exception as e:
            self.logger.error(f"Error archiving file {file_path}: {e}")
    
    def _update_file_metadata(self, symbol: str, timeframe: str, filepath: str, data: pd.DataFrame):
        """Update file metadata in database."""
        if not self.config.get('database_enabled', True):
            return
        
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            file_size = os.path.getsize(filepath)
            record_count = len(data)
            start_time = data['time'].min() if 'time' in data.columns else None
            end_time = data['time'].max() if 'time' in data.columns else None
            
            cursor.execute('''
                INSERT INTO data_files 
                (symbol, timeframe, file_path, file_size, record_count, start_time, end_time)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            ''', (symbol, timeframe, filepath, file_size, record_count, start_time, end_time))
            
            conn.commit()
            conn.close()
            
        except Exception as e:
            self.logger.error(f"Error updating file metadata: {e}")
    
    def _update_archive_status(self, original_path: str, archive_path: str):
        """Update archive status in database."""
        if not self.config.get('database_enabled', True):
            return
        
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            cursor.execute('''
                UPDATE data_files 
                SET is_archived = TRUE, file_path = ?
                WHERE file_path = ?
            ''', (archive_path, original_path))
            
            conn.commit()
            conn.close()
            
        except Exception as e:
            self.logger.error(f"Error updating archive status: {e}")
    
    def create_backup(self, backup_type: str = 'full') -> str:
        """
        Create a backup of all data.
        
        Args:
            backup_type: Type of backup ('full', 'incremental', 'database_only')
            
        Returns:
            Path to backup file
        """
        with self.backup_lock:
            try:
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                backup_filename = f"backup_{backup_type}_{timestamp}.tar.gz"
                backup_path = os.path.join(self.config['backup_dir'], backup_filename)
                
                if backup_type == 'full':
                    # Backup all data directories
                    self._create_full_backup(backup_path)
                elif backup_type == 'incremental':
                    # Backup only recent changes
                    self._create_incremental_backup(backup_path)
                elif backup_type == 'database_only':
                    # Backup only database
                    self._create_database_backup(backup_path)
                
                # Record backup in database
                self._record_backup(backup_path, backup_type)
                
                self.logger.info(f"Created {backup_type} backup: {backup_path}")
                return backup_path
                
            except Exception as e:
                self.logger.error(f"Error creating backup: {e}")
                raise
    
    def _create_full_backup(self, backup_path: str):
        """Create a full backup of all data."""
        import tarfile
        
        with tarfile.open(backup_path, 'w:gz') as tar:
            # Add all data directories
            for dir_name in ['live_data', 'historical_data', 'archives']:
                dir_path = self.config.get(f'{dir_name}_dir')
                if dir_path and os.path.exists(dir_path):
                    tar.add(dir_path, arcname=dir_name)
            
            # Add database
            if os.path.exists(self.db_path):
                tar.add(self.db_path, arcname='trading_data.db')
    
    def _create_incremental_backup(self, backup_path: str):
        """Create an incremental backup of recent changes."""
        import tarfile
        
        # Get files modified in the last 24 hours
        cutoff_time = datetime.now() - timedelta(hours=24)
        
        with tarfile.open(backup_path, 'w:gz') as tar:
            for root, dirs, files in os.walk(self.config['data_dir']):
                for file in files:
                    file_path = os.path.join(root, file)
                    if os.path.getmtime(file_path) > cutoff_time.timestamp():
                        arcname = os.path.relpath(file_path, self.config['data_dir'])
                        tar.add(file_path, arcname=arcname)
    
    def _create_database_backup(self, backup_path: str):
        """Create a backup of only the database."""
        if os.path.exists(self.db_path):
            shutil.copy2(self.db_path, backup_path.replace('.tar.gz', '.db'))
    
    def _record_backup(self, backup_path: str, backup_type: str):
        """Record backup information in database."""
        if not self.config.get('database_enabled', True):
            return
        
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            file_size = os.path.getsize(backup_path)
            
            cursor.execute('''
                INSERT INTO backups (backup_path, backup_type, total_size)
                VALUES (?, ?, ?)
            ''', (backup_path, backup_type, file_size))
            
            conn.commit()
            conn.close()
            
        except Exception as e:
            self.logger.error(f"Error recording backup: {e}")
    
    def cleanup_old_data(self):
        """Clean up old data based on retention policy."""
        try:
            cutoff_date = datetime.now() - timedelta(days=self.config['retention_days'])
            
            # Clean up old CSV files
            self._cleanup_old_files(cutoff_date)
            
            # Clean up old database records
            self._cleanup_old_database_records(cutoff_date)
            
            # Clean up old backups (keep last 10)
            self._cleanup_old_backups()
            
            self.logger.info(f"Cleaned up data older than {cutoff_date}")
            
        except Exception as e:
            self.logger.error(f"Error in cleanup: {e}")
    
    def _cleanup_old_files(self, cutoff_date: datetime):
        """Remove old files from archive directory."""
        archive_path = Path(self.config['archive_dir'])
        
        for file_path in archive_path.iterdir():
            if file_path.is_file():
                file_time = datetime.fromtimestamp(file_path.stat().st_mtime)
                if file_time < cutoff_date:
                    file_path.unlink()
                    self.logger.debug(f"Deleted old file: {file_path}")
    
    def _cleanup_old_database_records(self, cutoff_date: datetime):
        """Remove old records from database."""
        if not self.config.get('database_enabled', True):
            return
        
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            cutoff_timestamp = int(cutoff_date.timestamp() * 1000)  # Convert to milliseconds
            
            cursor.execute('''
                DELETE FROM ohlcv_data 
                WHERE timestamp < ?
            ''', (cutoff_timestamp,))
            
            deleted_count = cursor.rowcount
            conn.commit()
            conn.close()
            
            if deleted_count > 0:
                self.logger.info(f"Deleted {deleted_count} old database records")
            
        except Exception as e:
            self.logger.error(f"Error cleaning up database: {e}")
    
    def _cleanup_old_backups(self):
        """Keep only the most recent backups."""
        try:
            backup_path = Path(self.config['backup_dir'])
            backup_files = list(backup_path.glob('backup_*.tar.gz'))
            
            # Sort by modification time, newest first
            backup_files.sort(key=lambda x: x.stat().st_mtime, reverse=True)
            
            # Keep only the 10 most recent backups
            for old_backup in backup_files[10:]:
                old_backup.unlink()
                self.logger.debug(f"Deleted old backup: {old_backup}")
            
        except Exception as e:
            self.logger.error(f"Error cleaning up backups: {e}")
    
    def get_data_summary(self) -> Dict:
        """Get a summary of stored data."""
        summary = {
            'live_data_files': 0,
            'archived_files': 0,
            'database_records': 0,
            'total_size_mb': 0,
            'backup_count': 0,
            'symbols': set(),
            'timeframes': set()
        }
        
        try:
            # Count files
            live_path = Path(self.config['live_data_dir'])
            archive_path = Path(self.config['archive_dir'])
            
            summary['live_data_files'] = len(list(live_path.glob('*.csv')))
            summary['archived_files'] = len(list(archive_path.glob('*.csv*')))
            
            # Calculate total size
            total_size = 0
            for path in [live_path, archive_path]:
                for file_path in path.rglob('*'):
                    if file_path.is_file():
                        total_size += file_path.stat().st_size
            
            summary['total_size_mb'] = round(total_size / (1024 * 1024), 2)
            
            # Database statistics
            if self.config.get('database_enabled', True) and os.path.exists(self.db_path):
                conn = sqlite3.connect(self.db_path)
                cursor = conn.cursor()
                
                cursor.execute('SELECT COUNT(*) FROM ohlcv_data')
                summary['database_records'] = cursor.fetchone()[0]
                
                cursor.execute('SELECT DISTINCT symbol FROM ohlcv_data')
                summary['symbols'] = {row[0] for row in cursor.fetchall()}
                
                cursor.execute('SELECT DISTINCT timeframe FROM ohlcv_data')
                summary['timeframes'] = {row[0] for row in cursor.fetchall()}
                
                cursor.execute('SELECT COUNT(*) FROM backups')
                summary['backup_count'] = cursor.fetchone()[0]
                
                conn.close()
            
        except Exception as e:
            self.logger.error(f"Error getting data summary: {e}")
        
        return summary
    
    def query_data(self, symbol: str, timeframe: str, 
                  start_time: Optional[datetime] = None,
                  end_time: Optional[datetime] = None,
                  limit: Optional[int] = None) -> pd.DataFrame:
        """
        Query historical data from database or files.
        
        Args:
            symbol: Trading symbol
            timeframe: Timeframe
            start_time: Start time for query
            end_time: End time for query
            limit: Maximum number of records
            
        Returns:
            DataFrame with queried data
        """
        try:
            # Try cache first
            cache_key = f"{symbol}_{timeframe}"
            if cache_key in self.data_cache:
                cached_data = self.data_cache[cache_key]['data']
                if start_time is None and end_time is None:
                    return cached_data.tail(limit) if limit else cached_data
            
            # Query from database
            if self.config.get('database_enabled', True) and os.path.exists(self.db_path):
                return self._query_from_database(symbol, timeframe, start_time, end_time, limit)
            else:
                return self._query_from_files(symbol, timeframe, start_time, end_time, limit)
                
        except Exception as e:
            self.logger.error(f"Error querying data: {e}")
            return pd.DataFrame()
    
    def _query_from_database(self, symbol: str, timeframe: str,
                           start_time: Optional[datetime] = None,
                           end_time: Optional[datetime] = None,
                           limit: Optional[int] = None) -> pd.DataFrame:
        """Query data from SQLite database."""
        conn = sqlite3.connect(self.db_path)
        
        query = '''
            SELECT timestamp, open, high, low, close, volume
            FROM ohlcv_data
            WHERE symbol = ? AND timeframe = ?
        '''
        params = [symbol, timeframe]
        
        if start_time:
            query += ' AND timestamp >= ?'
            params.append(int(start_time.timestamp() * 1000))
        
        if end_time:
            query += ' AND timestamp <= ?'
            params.append(int(end_time.timestamp() * 1000))
        
        query += ' ORDER BY timestamp DESC'
        
        if limit:
            query += ' LIMIT ?'
            params.append(limit)
        
        df = pd.read_sql_query(query, conn, params=params)
        conn.close()
        
        if not df.empty:
            df['time'] = pd.to_datetime(df['timestamp'], unit='ms')
        
        return df
    
    def _query_from_files(self, symbol: str, timeframe: str,
                         start_time: Optional[datetime] = None,
                         end_time: Optional[datetime] = None,
                         limit: Optional[int] = None) -> pd.DataFrame:
        """Query data from CSV files."""
        # This is a simplified implementation
        # In a real scenario, you'd need to search through multiple files
        pattern = f"{symbol}_{timeframe}_*.csv"
        live_path = Path(self.config['live_data_dir'])
        files = list(live_path.glob(pattern))
        
        if not files:
            return pd.DataFrame()
        
        # Read the most recent file
        latest_file = max(files, key=lambda x: x.stat().st_mtime)
        df = pd.read_csv(latest_file)
        
        if 'time' in df.columns:
            df['time'] = pd.to_datetime(df['time'])
            
            if start_time:
                df = df[df['time'] >= start_time]
            if end_time:
                df = df[df['time'] <= end_time]
        
        if limit:
            df = df.tail(limit)
        
        return df
