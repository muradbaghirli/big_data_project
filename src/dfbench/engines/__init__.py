"""Engine adapters: DataFusion, Spark and Spark + Comet behind one interface."""

from __future__ import annotations

from dfbench.config import Settings
from dfbench.engines.base import Engine

ENGINE_NAMES = ("datafusion", "spark", "comet")


def make_engine(name: str, settings: Settings) -> Engine:
    """Instantiate an engine by name.

    Args:
        name: One of ``datafusion``, ``spark`` or ``comet`` (Spark + Comet plugin).
        settings: Benchmark settings.

    Returns:
        A started engine.

    Raises:
        ValueError: If the name is unknown.
    """
    if name == "datafusion":
        from dfbench.engines.datafusion_engine import DataFusionEngine

        return DataFusionEngine(settings)
    if name in ("spark", "comet"):
        from dfbench.engines.spark_engine import SparkEngine

        return SparkEngine(settings, comet=(name == "comet"))
    raise ValueError(f"unknown engine {name!r}; expected one of {ENGINE_NAMES}")
