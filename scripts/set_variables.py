#!/usr/bin/env python3
"""
Script to set Airflow variables for the pipeline.
Can be run standalone or imported.

Usage:
    python set_variables.py --start-date 2019-04-01 --end-date 2019-04-07
    
Or programmatically:
    from set_variables import set_pipeline_dates
    set_pipeline_dates('2019-04-01', '2019-04-07')
"""

import argparse
import sys
from datetime import datetime


def validate_date(date_str: str) -> bool:
    """Validate date format YYYY-MM-DD."""
    try:
        datetime.strptime(date_str, '%Y-%m-%d')
        return True
    except ValueError:
        return False


def set_pipeline_dates(start_date: str, end_date: str = None):
    """
    Set pipeline date variables in Airflow.
    
    Args:
        start_date: Start date in YYYY-MM-DD format
        end_date: End date in YYYY-MM-DD format (optional)
    """
    try:
        from airflow.models import Variable
        
        # Validate dates
        if not validate_date(start_date):
            raise ValueError(f"Invalid start_date format: {start_date}. Use YYYY-MM-DD")
        
        if end_date and not validate_date(end_date):
            raise ValueError(f"Invalid end_date format: {end_date}. Use YYYY-MM-DD")
        
        # Set variables
        Variable.set("pipeline_start_date", start_date)
        print(f"✓ Set pipeline_start_date = {start_date}")
        
        if end_date:
            Variable.set("pipeline_end_date", end_date)
            print(f"✓ Set pipeline_end_date = {end_date}")
        
        print("\nVariables set successfully!")
        
        # Display current values
        print("\nCurrent values:")
        print(f"  pipeline_start_date: {Variable.get('pipeline_start_date')}")
        if end_date:
            print(f"  pipeline_end_date: {Variable.get('pipeline_end_date')}")
        
    except ImportError:
        print("Error: Airflow not found. Make sure you're running this in the Airflow environment.")
        print("\nAlternatively, use the CLI:")
        print(f'  airflow variables set pipeline_start_date "{start_date}"')
        if end_date:
            print(f'  airflow variables set pipeline_end_date "{end_date}"')
        sys.exit(1)
    except Exception as e:
        print(f"Error: {e}")
        sys.exit(1)


def get_current_dates():
    """Get current pipeline date values."""
    try:
        from airflow.models import Variable
        
        start_date = Variable.get('pipeline_start_date', default_var='Not set')
        end_date = Variable.get('pipeline_end_date', default_var='Not set')
        
        print("Current pipeline dates:")
        print(f"  pipeline_start_date: {start_date}")
        print(f"  pipeline_end_date: {end_date}")
        
    except ImportError:
        print("Error: Airflow not found.")
        sys.exit(1)


def main():
    """Main function for CLI usage."""
    parser = argparse.ArgumentParser(
        description='Set Airflow pipeline date variables',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Set both start and end dates
  python set_variables.py --start-date 2019-04-01 --end-date 2019-04-07
  
  # Set only start date
  python set_variables.py --start-date 2019-04-01
  
  # Show current values
  python set_variables.py --show
  
  # Using Docker
  docker compose exec airflow-worker python /opt/airflow/scripts/set_variables.py --start-date 2019-04-01
        """
    )
    
    parser.add_argument(
        '--start-date',
        type=str,
        help='Pipeline start date (YYYY-MM-DD)'
    )
    
    parser.add_argument(
        '--end-date',
        type=str,
        help='Pipeline end date (YYYY-MM-DD)'
    )
    
    parser.add_argument(
        '--show',
        action='store_true',
        help='Show current variable values'
    )
    
    args = parser.parse_args()
    
    if args.show:
        get_current_dates()
    elif args.start_date:
        set_pipeline_dates(args.start_date, args.end_date)
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == '__main__':
    main()

