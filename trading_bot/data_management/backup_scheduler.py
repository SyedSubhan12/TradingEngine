"""
Automated Backup Scheduler for Trading Bot Data
Handles scheduled backups, data rotation, and maintenance tasks.
"""

import logging
import threading
import time
from datetime import datetime, timedelta
from typing import Dict, Optional
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.triggers.cron import CronTrigger

from data_management.data_manager import DataManager


class BackupScheduler:
    """
    Automated scheduler for data backups and maintenance tasks.
    """
    
    def __init__(self, data_manager: DataManager, config: Dict = None):
        """
        Initialize the backup scheduler.
        
        Args:
            data_manager: DataManager instance
            config: Scheduler configuration
        """
        self.data_manager = data_manager
        self.config = config or self._default_config()
        self.logger = self._setup_logger()
        
        self.scheduler = BackgroundScheduler()
        self.is_running = False
        
    def _default_config(self) -> Dict:
        """Default configuration for backup scheduler."""
        return {
            'full_backup_interval_hours': 24,  # Full backup every 24 hours
            'incremental_backup_interval_hours': 6,  # Incremental backup every 6 hours
            'cleanup_interval_hours': 12,  # Cleanup every 12 hours
            'database_backup_interval_hours': 4,  # Database backup every 4 hours
            'enable_full_backups': True,
            'enable_incremental_backups': True,
            'enable_database_backups': True,
            'enable_auto_cleanup': True,
            'backup_start_hour': 2,  # Start daily backups at 2 AM
            'max_concurrent_backups': 1
        }
    
    def _setup_logger(self) -> logging.Logger:
        """Setup logging for the backup scheduler."""
        logger = logging.getLogger('BackupScheduler')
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
        """Start the backup scheduler."""
        if self.is_running:
            self.logger.warning("Backup scheduler is already running")
            return
        
        self.logger.info("Starting backup scheduler...")
        
        # Schedule full backups
        if self.config.get('enable_full_backups', True):
            self.scheduler.add_job(
                func=self._create_full_backup,
                trigger=CronTrigger(hour=self.config.get('backup_start_hour', 2)),
                id='full_backup',
                name='Daily Full Backup',
                replace_existing=True
            )
            self.logger.info("Scheduled daily full backups")
        
        # Schedule incremental backups
        if self.config.get('enable_incremental_backups', True):
            self.scheduler.add_job(
                func=self._create_incremental_backup,
                trigger=IntervalTrigger(hours=self.config.get('incremental_backup_interval_hours', 6)),
                id='incremental_backup',
                name='Incremental Backup',
                replace_existing=True
            )
            self.logger.info("Scheduled incremental backups")
        
        # Schedule database backups
        if self.config.get('enable_database_backups', True):
            self.scheduler.add_job(
                func=self._create_database_backup,
                trigger=IntervalTrigger(hours=self.config.get('database_backup_interval_hours', 4)),
                id='database_backup',
                name='Database Backup',
                replace_existing=True
            )
            self.logger.info("Scheduled database backups")
        
        # Schedule cleanup
        if self.config.get('enable_auto_cleanup', True):
            self.scheduler.add_job(
                func=self._run_cleanup,
                trigger=IntervalTrigger(hours=self.config.get('cleanup_interval_hours', 12)),
                id='data_cleanup',
                name='Data Cleanup',
                replace_existing=True
            )
            self.logger.info("Scheduled data cleanup")
        
        # Schedule data summary reporting
        self.scheduler.add_job(
            func=self._log_data_summary,
            trigger=CronTrigger(hour=0, minute=0),  # Daily at midnight
            id='data_summary',
            name='Daily Data Summary',
            replace_existing=True
        )
        
        self.scheduler.start()
        self.is_running = True
        self.logger.info("Backup scheduler started successfully")
    
    def stop(self):
        """Stop the backup scheduler."""
        if not self.is_running:
            return
        
        self.logger.info("Stopping backup scheduler...")
        
        if self.scheduler.running:
            self.scheduler.shutdown(wait=True)
        
        self.is_running = False
        self.logger.info("Backup scheduler stopped")
    
    def _create_full_backup(self):
        """Create a full backup."""
        try:
            self.logger.info("Starting full backup...")
            backup_path = self.data_manager.create_backup('full')
            self.logger.info(f"Full backup completed: {backup_path}")
        except Exception as e:
            self.logger.error(f"Error creating full backup: {e}")
    
    def _create_incremental_backup(self):
        """Create an incremental backup."""
        try:
            self.logger.info("Starting incremental backup...")
            backup_path = self.data_manager.create_backup('incremental')
            self.logger.info(f"Incremental backup completed: {backup_path}")
        except Exception as e:
            self.logger.error(f"Error creating incremental backup: {e}")
    
    def _create_database_backup(self):
        """Create a database backup."""
        try:
            self.logger.info("Starting database backup...")
            backup_path = self.data_manager.create_backup('database_only')
            self.logger.info(f"Database backup completed: {backup_path}")
        except Exception as e:
            self.logger.error(f"Error creating database backup: {e}")
    
    def _run_cleanup(self):
        """Run data cleanup."""
        try:
            self.logger.info("Starting data cleanup...")
            self.data_manager.cleanup_old_data()
            self.logger.info("Data cleanup completed")
        except Exception as e:
            self.logger.error(f"Error during data cleanup: {e}")
    
    def _log_data_summary(self):
        """Log daily data summary."""
        try:
            summary = self.data_manager.get_data_summary()
            self.logger.info(f"Daily Data Summary: {summary}")
        except Exception as e:
            self.logger.error(f"Error getting data summary: {e}")
    
    def force_backup(self, backup_type: str = 'full') -> str:
        """
        Force an immediate backup.
        
        Args:
            backup_type: Type of backup to create
            
        Returns:
            Path to created backup
        """
        try:
            self.logger.info(f"Creating forced {backup_type} backup...")
            backup_path = self.data_manager.create_backup(backup_type)
            self.logger.info(f"Forced backup completed: {backup_path}")
            return backup_path
        except Exception as e:
            self.logger.error(f"Error creating forced backup: {e}")
            raise
    
    def get_backup_status(self) -> Dict:
        """Get current backup scheduler status."""
        jobs = self.scheduler.get_jobs() if self.scheduler else []
        
        status = {
            'is_running': self.is_running,
            'scheduler_running': self.scheduler.running if self.scheduler else False,
            'active_jobs': len(jobs),
            'next_full_backup': None,
            'next_incremental_backup': None,
            'next_cleanup': None
        }
        
        # Get next run times
        for job in jobs:
            if job.id == 'full_backup':
                status['next_full_backup'] = job.next_run_time
            elif job.id == 'incremental_backup':
                status['next_incremental_backup'] = job.next_run_time
            elif job.id == 'data_cleanup':
                status['next_cleanup'] = job.next_run_time
        
        return status


class DataMaintenanceService:
    """
    High-level service for data maintenance operations.
    Combines DataManager and BackupScheduler for comprehensive data management.
    """
    
    def __init__(self, config: Dict = None):
        """
        Initialize the data maintenance service.
        
        Args:
            config: Service configuration
        """
        self.config = config or {}
        self.logger = self._setup_logger()
        
        # Initialize components
        self.data_manager = DataManager(self.config.get('data_manager', {}))
        self.backup_scheduler = BackupScheduler(
            self.data_manager, 
            self.config.get('backup_scheduler', {})
        )
        
        self.is_running = False
    
    def _setup_logger(self) -> logging.Logger:
        """Setup logging for the maintenance service."""
        logger = logging.getLogger('DataMaintenanceService')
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
        """Start the data maintenance service."""
        if self.is_running:
            self.logger.warning("Data maintenance service is already running")
            return
        
        self.logger.info("Starting data maintenance service...")
        
        # Start backup scheduler
        self.backup_scheduler.start()
        
        self.is_running = True
        self.logger.info("Data maintenance service started successfully")
    
    def stop(self):
        """Stop the data maintenance service."""
        if not self.is_running:
            return
        
        self.logger.info("Stopping data maintenance service...")
        
        # Stop backup scheduler
        self.backup_scheduler.stop()
        
        self.is_running = False
        self.logger.info("Data maintenance service stopped")
    
    def save_live_data(self, symbol: str, timeframe: str, data, **kwargs) -> str:
        """
        Save live data using the data manager.
        
        Args:
            symbol: Trading symbol
            timeframe: Timeframe
            data: OHLCV data
            **kwargs: Additional arguments for data manager
            
        Returns:
            Path to saved file
        """
        return self.data_manager.save_live_data(symbol, timeframe, data, **kwargs)
    
    def query_data(self, symbol: str, timeframe: str, **kwargs):
        """Query data using the data manager."""
        return self.data_manager.query_data(symbol, timeframe, **kwargs)
    
    def get_comprehensive_status(self) -> Dict:
        """Get comprehensive status of all data management components."""
        return {
            'data_manager': self.data_manager.get_data_summary(),
            'backup_scheduler': self.backup_scheduler.get_backup_status(),
            'service_running': self.is_running
        }
    
    def create_manual_backup(self, backup_type: str = 'full') -> str:
        """Create a manual backup."""
        return self.backup_scheduler.force_backup(backup_type)
    
    def run_manual_cleanup(self):
        """Run manual data cleanup."""
        self.data_manager.cleanup_old_data()
        self.logger.info("Manual cleanup completed")
