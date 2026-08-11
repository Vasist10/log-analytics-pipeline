"""
conftest.py — pytest session configuration.

When multiple Python versions are installed, PySpark workers must use the
same interpreter that the driver (pytest) is running under. Without this,
Spark spawns workers using the system default Python (which may be an
incompatible version), causing "Python worker exited unexpectedly" errors.
"""
import os
import sys

# Pin Spark workers to the same Python executable as the pytest driver.
# This is essential when multiple Python versions are installed.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
