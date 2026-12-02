"""A minimal distributed query engine built on DataFusion (prototype, single machine).

Each worker is a separate OS process with its own DataFusion ``SessionContext``. The
coordinator splits a table's Iceberg data files across workers, runs a two-stage plan
(partial aggregate -> hash shuffle -> final aggregate) and gathers the result.
"""
