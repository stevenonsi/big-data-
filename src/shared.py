"""
Shared code for the whole team (Q1-Q5).

    from src.shared import get_spark_context, load_records

Each record is a tuple: (project, title, hits, size)
"""

import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATASET = PROJECT_ROOT / "data" / "pagecounts-20160101-000000_parsed.out"


def parse_line(line):
    """
    Parse one line: "<project> <title> <hits> <size>".

    Returns (project, title, hits, size) or None if the line is malformed
    (empty, not exactly 4 fields, or hits/size not a whole number).
    """
    # Split on spaces and drop empty parts. We split on " " (not split())
    # because some titles contain Unicode spaces that belong to the title.
    fields = [f for f in line.strip().split(" ") if f]
    if len(fields) != 4:
        return None

    project, title, hits, size = fields
    if not (hits.isascii() and hits.isdigit() and size.isascii() and size.isdigit()):
        return None
    return (project, title, int(hits), int(size))


def get_spark_context(app_name="Wikimedia-BigData"):
    """Create (or reuse) one SparkContext for the whole project."""
    import pyspark
    from pyspark.sql import SparkSession

    # Spark's Windows scripts fail on paths with spaces -> use short paths.
    python = _short_path(sys.executable)
    os.environ.setdefault("PYSPARK_PYTHON", python)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", python)
    os.environ.setdefault("SPARK_HOME", _short_path(Path(pyspark.__file__).parent))

    spark = (SparkSession.builder.appName(app_name).master("local[*]")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark.sparkContext


def load_records(sc):
    """RDD of parsed records, malformed lines removed."""
    return sc.textFile(DATASET.as_posix()).map(parse_line).filter(lambda r: r is not None)


def _short_path(path):
    """Windows only: 8.3 short path without spaces."""
    path = str(path)
    if os.name != "nt" or " " not in path:
        return path
    import ctypes
    buf = ctypes.create_unicode_buffer(1024)
    return buf.value if ctypes.windll.kernel32.GetShortPathNameW(path, buf, 1024) else path
