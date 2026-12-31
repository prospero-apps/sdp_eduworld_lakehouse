"""
Shared pytest fixtures for unit tests — ingestion_pipeline.

sys.path setup: makes logic/logic.py importable directly by name.
"""

import os
import sys

_LOGIC_DIR = os.path.join(os.path.dirname(__file__), "..", "logic")
sys.path.insert(0, os.path.abspath(_LOGIC_DIR))
