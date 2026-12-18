"""Synthetic file and SQLite tests; no MCSVR, provider, key, or cloud workflow needed."""
import gzip
import hashlib
import io
import json
from pathlib import Path
import sqlite3
import tarfile
import tempfile
import unittest
from ops.local_archive import (
    DB,DAY if False else DB,
)
