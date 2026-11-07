"""Make the runtime test helpers (_load.py, test_launch_bridge.py) importable."""
import sys
from pathlib import Path

HERE = str(Path(__file__).resolve().parent)
if HERE not in sys.path:
    sys.path.insert(0, HERE)
