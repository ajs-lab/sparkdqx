"""
sparkdqx.engine.streaming
~~~~~~~~~~~~~~~~~~~~~~~~~~
``StreamingDQEngine`` — wraps Structured Streaming writeStream via foreachBatch.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""

from __future__ import annotations

from pathlib import Path
from typing import Dict, List, Optional, Union

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

from sparkdqx.core.models import BaseCheck
from sparkdqx.engine.predicate_engine import PredicateEngine


class StreamingDQEngine:
    """Data quality engine for Structured Streaming DataFrames.

    Uses ``foreachBatch`` to apply the batch ``PredicateEngine`` per micro-batch.

    Parameters
    ----------
    checks:
        List of row-level ``BaseCheck`` instances.  Mutually exclusive with
        ``rules``.
    rules:
        Alternative to ``checks``.  Accepts the same values as ``RuleLoader``:

        * ``str`` / ``Path`` ending in ``.yaml`` or ``.yml`` — loaded via
          ``RuleLoader.from_yaml``.
        * ``str`` / ``Path`` ending in ``.json`` — loaded via
          ``RuleLoader.from_json``.
        * ``dict`` or ``list`` — loaded via ``RuleLoader.from_dict``.
        * ``List[BaseCheck]`` — used directly (same as ``checks``).

    pass_sink:
        Path or table name for passing records.
    quarantine_sink:
        Path or table name for quarantined records.
    sink_format:
        Spark write format for sinks (default ``"delta"``).
    sink_mode:
        Write mode (default ``"append"``).
    trigger_interval:
        Trigger interval string e.g. ``"30 seconds"`` or ``"1 minute"``.
    warnings:
        Whether to compute warning columns per micro-batch (default ``False``).
    suite_name:
        Suite name for logging and summaries.
    """

    def __init__(
        self,
        checks: Optional[List[BaseCheck]] = None,
        *,
        rules: Optional[Union[str, Path, Dict, List]] = None,
        pass_sink: str,
        quarantine_sink: str,
        sink_format: str = "delta",
        sink_mode: str = "append",
        trigger_interval: str = "10 seconds",
        warnings: bool = False,
        suite_name: str = "streaming_default",
    ) -> None:
        if checks is not None and rules is not None:
            raise ValueError("Provide either 'checks' or 'rules', not both.")
        if rules is not None:
            checks = self._load_rules(rules)
        if checks is None:
            raise ValueError("Either 'checks' or 'rules' must be provided.")
        self.checks = checks
        self.pass_sink = pass_sink
        self.quarantine_sink = quarantine_sink
        self.sink_format = sink_format
        self.sink_mode = sink_mode
        self.trigger_interval = trigger_interval
        self.warnings = warnings
        self.suite_name = suite_name

    @staticmethod
    def _load_rules(rules: Union[str, Path, Dict, List]) -> List[BaseCheck]:
        """Resolve ``rules`` to a list of ``BaseCheck`` instances."""
        from sparkdqx.rules.rule_loader import RuleLoader

        if isinstance(rules, list) and all(isinstance(r, BaseCheck) for r in rules):
            return rules
        if isinstance(rules, (str, Path)):
            p = str(rules)
            if p.endswith((".yaml", ".yml")):
                return RuleLoader.from_yaml(p)
            if p.endswith(".json"):
                return RuleLoader.from_json(p)
            raise ValueError(
                f"Cannot infer format from path '{p}'. "
                "Use a .yaml, .yml, or .json extension."
            )
        if isinstance(rules, (dict, list)):
            return RuleLoader.from_dict(rules)
        raise TypeError(
            f"'rules' must be a path string, dict, list, or List[BaseCheck], "
            f"got {type(rules).__name__}."
        )

    def start(self, streaming_df: DataFrame) -> StreamingQuery:
        """Attach the DQ foreachBatch handler and start the streaming query.

        Parameters
        ----------
        streaming_df:
            An active Structured Streaming DataFrame.

        Returns
        -------
        StreamingQuery
        """
        checks = self.checks
        pass_sink = self.pass_sink
        quarantine_sink = self.quarantine_sink
        fmt = self.sink_format
        mode = self.sink_mode
        warnings = self.warnings
        suite_name = self.suite_name

        def _process_batch(batch_df: DataFrame, batch_id: int) -> None:
            engine = PredicateEngine(checks, suite_name=suite_name)
            result = engine.build(batch_df, warnings=warnings)

            import pyspark.sql.functions as F
            result.pass_df.write.format(fmt).mode(mode).save(pass_sink)
            result.quarantine_df \
                .withColumn("_dqx_batch_id", F.lit(batch_id)) \
                .write.format(fmt).mode(mode).save(quarantine_sink)

        return (
            streaming_df.writeStream
            .foreachBatch(_process_batch)
            .trigger(processingTime=self.trigger_interval)
            .option("checkpointLocation", f"{pass_sink}/_checkpoint")
            .start()
        )
