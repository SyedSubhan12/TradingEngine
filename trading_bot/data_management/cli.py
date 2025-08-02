#!/usr/bin/env python3
"""
Data Management CLI Tool
Command-line interface for managing trading bot data, backups, and maintenance.
"""

import argparse
import sys
import os
from datetime import datetime, timedelta
from pathlib import Path

# Add project root to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from data_management.data_manager import DataManager
from data_management.backup_scheduler import DataMaintenanceService


def setup_data_manager():
    """Setup and return a DataManager instance."""
    config = {
        'data_dir': 'data',
        'live_data_dir': 'data/live_data',
        'historical_data_dir': 'data/historical_data',
        'backup_dir': 'data/backups',
        'archive_dir': 'data/archives',
        'max_file_size_mb': 50,
        'max_files_per_symbol': 10,
        'backup_interval_hours': 6,
        'compression_enabled': True,
        'database_enabled': True,
        'retention_days': 30
    }
    return DataManager(config)


def cmd_status(args):
    """Show data management status."""
    print("=" * 60)
    print("TRADING BOT DATA MANAGEMENT STATUS")
    print("=" * 60)
    
    dm = setup_data_manager()
    summary = dm.get_data_summary()
    
    print(f"Live Data Files: {summary['live_data_files']}")
    print(f"Archived Files: {summary['archived_files']}")
    print(f"Database Records: {summary['database_records']}")
    print(f"Total Size: {summary['total_size_mb']} MB")
    print(f"Backup Count: {summary['backup_count']}")
    print(f"Symbols: {', '.join(summary['symbols']) if summary['symbols'] else 'None'}")
    print(f"Timeframes: {', '.join(summary['timeframes']) if summary['timeframes'] else 'None'}")
    
    # Check directory sizes
    data_dirs = ['data/live_data', 'data/historical_data', 'data/backups', 'data/archives']
    print("\nDirectory Details:")
    for dir_path in data_dirs:
        if os.path.exists(dir_path):
            files = list(Path(dir_path).glob('*'))
            total_size = sum(f.stat().st_size for f in files if f.is_file())
            print(f"  {dir_path}: {len(files)} files, {total_size / (1024*1024):.2f} MB")
        else:
            print(f"  {dir_path}: Directory not found")


def cmd_backup(args):
    """Create a backup."""
    print(f"Creating {args.type} backup...")
    
    dm = setup_data_manager()
    
    try:
        backup_path = dm.create_backup(args.type)
        print(f"✓ Backup created successfully: {backup_path}")
        
        # Show backup size
        if os.path.exists(backup_path):
            size_mb = os.path.getsize(backup_path) / (1024 * 1024)
            print(f"  Backup size: {size_mb:.2f} MB")
            
    except Exception as e:
        print(f"✗ Error creating backup: {e}")
        return 1
    
    return 0


def cmd_cleanup(args):
    """Run data cleanup."""
    print("Running data cleanup...")
    
    dm = setup_data_manager()
    
    try:
        # Show what will be cleaned up
        if not args.force:
            cutoff_date = datetime.now() - timedelta(days=dm.config['retention_days'])
            print(f"This will remove data older than: {cutoff_date}")
            
            response = input("Continue? (y/N): ")
            if response.lower() != 'y':
                print("Cleanup cancelled")
                return 0
        
        dm.cleanup_old_data()
        print("✓ Cleanup completed successfully")
        
    except Exception as e:
        print(f"✗ Error during cleanup: {e}")
        return 1
    
    return 0


def cmd_query(args):
    """Query data from storage."""
    print(f"Querying data for {args.symbol} {args.timeframe}...")
    
    dm = setup_data_manager()
    
    try:
        # Parse date arguments
        start_time = None
        end_time = None
        
        if args.start:
            start_time = datetime.fromisoformat(args.start)
        if args.end:
            end_time = datetime.fromisoformat(args.end)
        
        # Query data
        data = dm.query_data(
            args.symbol, args.timeframe,
            start_time=start_time, end_time=end_time,
            limit=args.limit
        )
        
        if data.empty:
            print("No data found")
            return 0
        
        print(f"Found {len(data)} records")
        
        if args.output:
            # Save to file
            data.to_csv(args.output, index=False)
            print(f"✓ Data saved to: {args.output}")
        else:
            # Display summary
            print("\nData Summary:")
            print(f"  Time range: {data['time'].min()} to {data['time'].max()}")
            print(f"  Price range: ${data['close'].min():.2f} - ${data['close'].max():.2f}")
            print(f"  Average volume: {data['volume'].mean():.2f}")
            
            # Show first and last few records
            print("\nFirst 3 records:")
            print(data.head(3).to_string(index=False))
            
            if len(data) > 6:
                print("\nLast 3 records:")
                print(data.tail(3).to_string(index=False))
        
    except Exception as e:
        print(f"✗ Error querying data: {e}")
        return 1
    
    return 0


def cmd_maintenance(args):
    """Start maintenance service."""
    print("Starting data maintenance service...")
    
    try:
        service = DataMaintenanceService()
        service.start()
        
        print("✓ Data maintenance service started")
        print("  - Automated backups enabled")
        print("  - Data rotation enabled")
        print("  - Cleanup scheduling enabled")
        
        if args.duration:
            import time
            print(f"Running for {args.duration} seconds...")
            time.sleep(args.duration)
            service.stop()
            print("✓ Maintenance service stopped")
        else:
            print("Service running... Press Ctrl+C to stop")
            try:
                while True:
                    import time
                    time.sleep(60)
                    status = service.get_comprehensive_status()
                    print(f"Status: {status['service_running']}")
            except KeyboardInterrupt:
                print("\nStopping maintenance service...")
                service.stop()
                print("✓ Maintenance service stopped")
        
    except Exception as e:
        print(f"✗ Error running maintenance service: {e}")
        return 1
    
    return 0


def cmd_migrate(args):
    """Migrate existing CSV data to new structure."""
    print("Migrating existing data to new structure...")
    
    dm = setup_data_manager()
    
    try:
        # Find existing CSV files in root directory
        root_path = Path('.')
        csv_files = list(root_path.glob('*_*.csv'))
        
        migrated_count = 0
        
        for csv_file in csv_files:
            # Parse filename to extract symbol and timeframe
            filename = csv_file.stem
            parts = filename.split('_')
            
            if len(parts) >= 2:
                symbol = parts[0]
                timeframe = parts[1]
                
                print(f"Migrating {csv_file} -> {symbol} {timeframe}")
                
                try:
                    # Read existing data
                    import pandas as pd
                    data = pd.read_csv(csv_file)
                    
                    # Save using new data manager
                    saved_path = dm.save_live_data(symbol, timeframe, data)
                    print(f"  ✓ Saved to: {saved_path}")
                    
                    # Optionally remove original file
                    if args.remove_original:
                        csv_file.unlink()
                        print(f"  ✓ Removed original: {csv_file}")
                    
                    migrated_count += 1
                    
                except Exception as e:
                    print(f"  ✗ Error migrating {csv_file}: {e}")
        
        print(f"\n✓ Migration completed: {migrated_count} files processed")
        
    except Exception as e:
        print(f"✗ Error during migration: {e}")
        return 1
    
    return 0


def main():
    """Main CLI entry point."""
    parser = argparse.ArgumentParser(description='Trading Bot Data Management CLI')
    subparsers = parser.add_subparsers(dest='command', help='Available commands')
    
    # Status command
    status_parser = subparsers.add_parser('status', help='Show data management status')
    
    # Backup command
    backup_parser = subparsers.add_parser('backup', help='Create a backup')
    backup_parser.add_argument('--type', choices=['full', 'incremental', 'database_only'], 
                              default='full', help='Backup type')
    
    # Cleanup command
    cleanup_parser = subparsers.add_parser('cleanup', help='Clean up old data')
    cleanup_parser.add_argument('--force', action='store_true', 
                               help='Skip confirmation prompt')
    
    # Query command
    query_parser = subparsers.add_parser('query', help='Query stored data')
    query_parser.add_argument('symbol', help='Trading symbol (e.g., BTCUSDT)')
    query_parser.add_argument('timeframe', help='Timeframe (e.g., 1m, 5m)')
    query_parser.add_argument('--start', help='Start time (ISO format)')
    query_parser.add_argument('--end', help='End time (ISO format)')
    query_parser.add_argument('--limit', type=int, help='Maximum records to return')
    query_parser.add_argument('--output', help='Output file path')
    
    # Maintenance command
    maintenance_parser = subparsers.add_parser('maintenance', help='Start maintenance service')
    maintenance_parser.add_argument('--duration', type=int, 
                                   help='Run for specified seconds (default: indefinite)')
    
    # Migration command
    migrate_parser = subparsers.add_parser('migrate', help='Migrate existing CSV data')
    migrate_parser.add_argument('--remove-original', action='store_true',
                               help='Remove original CSV files after migration')
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        return 1
    
    # Execute command
    command_map = {
        'status': cmd_status,
        'backup': cmd_backup,
        'cleanup': cmd_cleanup,
        'query': cmd_query,
        'maintenance': cmd_maintenance,
        'migrate': cmd_migrate
    }
    
    try:
        return command_map[args.command](args)
    except KeyboardInterrupt:
        print("\nOperation cancelled by user")
        return 1
    except Exception as e:
        print(f"Unexpected error: {e}")
        return 1


if __name__ == '__main__':
    sys.exit(main())
