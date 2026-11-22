import os
import sys

# Make `app` (controller/app) importable for unit tests of its pure modules.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "controller"))
