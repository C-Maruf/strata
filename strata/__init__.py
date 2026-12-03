"""Strata: a log-structured merge-tree (LSM) key-value store."""

from .db import DB, DBClosedError, Options

__all__ = ["DB", "DBClosedError", "Options"]
__version__ = "0.1.0"
