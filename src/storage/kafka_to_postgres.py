"""
Alias for backward compatibility
This file imports from kafka_to_sqlserver.py which now uses PostgreSQL
"""
from .kafka_to_sqlserver import *

# Export main class with new name
PostgresSink = PostgresSink

if __name__ == "__main__":
    from .kafka_to_sqlserver import main
    main()
