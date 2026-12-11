"""投降表决与计票.

Records are one row of the 投降表决与计票 service over a single batch.  A probe asks
how many records share one family value and which identifiers come back first.
"""

from . import cache, index, ingest, pipeline, query, report
from .pipeline import Pipeline, run

__all__ = ["Pipeline", "run", "cache", "index", "ingest", "pipeline", "query", "report"]
