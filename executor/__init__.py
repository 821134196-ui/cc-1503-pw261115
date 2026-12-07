"""Small distributed batch executor.

Slow partitions get run by ephemeral "shadow" replicas (副本).  A task
produces one data file per attempt plus a single externally visible
manifest per task.  Attempts are numbered; publishing happens exactly once
through a compare-and-publish commit protocol; downstream reads are gated
on the final decision, never on "the data file exists".

The design is documented in ../DESIGN.md.  The package is pure stdlib so it
runs anywhere Python 3.8+ is available.
"""

__version__ = "0.1.0"
