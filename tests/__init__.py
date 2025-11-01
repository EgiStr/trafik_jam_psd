"""
Initialize test package
"""

import os
import sys

# Add src directories to Python path for testing
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(project_root, 'src', 'ingestion'))
sys.path.insert(0, os.path.join(project_root, 'src', 'processing'))
sys.path.insert(0, os.path.join(project_root, 'src', 'storage'))
