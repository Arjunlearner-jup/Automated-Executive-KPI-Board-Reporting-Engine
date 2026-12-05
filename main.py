"""Orchestrate the retail KPI reporting pipeline.

Upstream ingestion, validation and database modules were not present when this
file was authored. Their actual callable names and data formats must therefore
be supplied as explicit adapters in ``config.PIPELINE_ADAPTERS``. The verified
analytics, commentary and report interfaces are called directly below.
"""
from __future__ import annotations

from collections.abc import Mapping, Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from time import perf_counter
from typing import Any
import importlib
import logging
import logging.config
import sys


logger = logging.getLogger(__name__)


class PipelineConfigurationError(RuntimeError):
    """Raised when required project configuration or stage adapters are absent."""


class PipelineExecutionError(RuntimeError):
    """Raised when a critical pipeline stage fails; summary remains available."""

    def __init__(self, message: str, summary: Mapping[str, Any]):
        super().__init__(message)
        self.summary = dict(summary)


@dataclass
class StageResult:
    """Standard envelope returned by project adapters.

    ``data`` carries the cleaned/validated dataset between stage wrappers.
    ``details`` can contain module-specific status information without forcing
    ``main.py`` to interpret business or validation rules.
    """
    data: Any = None
    success: bool = True
    record_count: int | None = None
    quarantined_record_count: int | None = None
    output_paths: list[str | Path] = field(default_factory=list)
    details: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class PipelineAdapters:
    """Stage callables composed from the project's actual module functions.

    Adapter signatures:
    - ``ingest() -> StageResult``
    - ``validate(ingestion: StageResult) -> StageResult``
    - ``load_database(validation: StageResult) -> StageResult``

    The three KPI/report callables default to the implementations verified in
    this workspace. They can be overridden for project package layouts.
    """
    ingest: Callable[[], StageResult]
    validate: Callable[[StageResult], StageResult]
    load_database: Callable[[StageResult], StageResult]
    calculate_kpis: Callable[..., Mapping[str, Any]] | None = None
    generate_commentary: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None
    generate_report: Callable[..., str | Path] | None = None


def _configure_logging(config: Any) -> None:
    """Apply project logging configuration, or configure a concise default."""
    existing = getattr(config, "LOGGING_CONFIG", None)
    root = logging.getLogger()
    if isinstance(existing, Mapping):
        logging.config.dictConfig(existing)
    elif not root.handlers:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def _create_configured_directories(config: Any) -> list[Path]:
    """Create configured project directories, with no hard-coded absolute paths."""
    names = ("DATA_DIR", "PROCESSED_DATA_DIR", "QUARANTINE_DIR", "REPORTS_DIR", "LOGS_DIR")
    created = []
    for name in names:
        value = getattr(config, name, None)
        if value:
            path = Path(value)
            path.mkdir(parents=True, exist_ok=True)
            created.append(path)
    return created


def _resolve_callable(dotted_path: str, stage: str) -> Callable[..., Any]:
    """Import a callable by explicit dotted path from project configuration."""
    if not isinstance(dotted_path, str) or "." not in dotted_path:
        raise PipelineConfigurationError(f"Adapter for {stage!r} must be a dotted callable path, for example 'src.ingest.<actual_function>'.")
    module_name, attribute = dotted_path.rsplit(".", 1)
    try: module = importlib.import_module(module_name)
    except ImportError as exc:
        raise PipelineConfigurationError(f"Cannot import configured {stage} adapter module {module_name!r}: {exc}") from exc
    function = getattr(module, attribute, None)
    if not callable(function):
        raise PipelineConfigurationError(f"Configured {stage} adapter {dotted_path!r} does not resolve to a callable.")
    return function


def _load_configured_adapters(config: Any) -> PipelineAdapters:
    """Build adapters from explicit config paths without guessing function names."""
    configured = getattr(config, "PIPELINE_ADAPTERS", None)
    required = ("ingest", "validate", "load_database")
    if not isinstance(configured, Mapping):
        raise PipelineConfigurationError(
            "config.py must define PIPELINE_ADAPTERS with dotted callable paths for "
            "ingest, validate, and load_database. The upstream module interfaces "
            "were not available to inspect, so their function names cannot be inferred."
        )
    missing = [key for key in required if key not in configured]
    if missing:
        raise PipelineConfigurationError(f"config.PIPELINE_ADAPTERS is missing entries: {', '.join(missing)}")
    return PipelineAdapters(
        ingest=_resolve_callable(configured["ingest"], "ingest"),
        validate=_resolve_callable(configured["validate"], "validate"),
        load_database=_resolve_callable(configured["load_database"], "load_database"),
    )


def _format_path_list(values: list[str | Path]) -> list[str]:
    """Render output locations for summary logs."""
    return [str(Path(value)) for value in values]


def _require_stage_result(value: Any, stage: str) -> StageResult:
    """Enforce adapter return contract and reject false-success results."""
    if not isinstance(value, StageResult):
        raise TypeError(f"{stage} adapter must return main.StageResult; received {type(value).__name__}.")
    if not value.success:
        raise RuntimeError(f"{stage} adapter reported failure: {dict(value.details)}")
    return value


def _require_mapping(value: Any, stage: str) -> Mapping[str, Any]:
    """Validate module output while the corresponding stage is still active."""
    if not isinstance(value, Mapping): raise TypeError(f"{stage} must return a mapping; received {type(value).__name__}.")
    return value


def _run_stage(name: str, function: Callable[[], Any], summary: dict[str, Any]) -> Any:
    """Run and time one stage, recording success or the originating exception."""
    logger.info("Starting stage: %s", name)
    started = perf_counter()
    try:
        result = function()
    except Exception as exc:
        elapsed = perf_counter() - started
        summary["stages"][name] = {"status": "failed", "duration_seconds": round(elapsed, 3), "error": str(exc)}
        logger.exception("Stage %s failed after %.3f seconds", name, elapsed)
        raise
    elapsed = perf_counter() - started
    summary["stages"][name] = {"status": "succeeded", "duration_seconds": round(elapsed, 3)}
    logger.info("Completed stage: %s (%.3f seconds)", name, elapsed)
    return result


def _make_summary(started_at: datetime, started_clock: float) -> dict[str, Any]:
    """Create a fresh run summary."""
    return {"pipeline_start_time": started_at.isoformat(timespec="seconds"),
            "pipeline_end_time": None, "total_duration_seconds": None,
            "stages": {}, "ingestion_record_count": None,
            "quarantined_record_count": None, "loaded_record_count": None,
            "output_locations": [], "status": "running",
            "_started_clock": started_clock}


def _finish_summary(summary: dict[str, Any], status: str) -> dict[str, Any]:
    """Finalize timing and status fields, removing private timing state."""
    summary["pipeline_end_time"] = datetime.now().astimezone().isoformat(timespec="seconds")
    summary["total_duration_seconds"] = round(perf_counter() - summary.pop("_started_clock"), 3)
    summary["status"] = status
    return summary


def _log_summary(summary: Mapping[str, Any]) -> None:
    """Log the complete execution summary once, regardless of final outcome."""
    logger.info("Pipeline execution summary:")
    for key, value in summary.items():
        if key == "stages":
            for name, result in value.items(): logger.info("  %s: %s", name, result)
        else: logger.info("  %s: %s", key, value)


def run_pipeline(adapters: PipelineAdapters, *, config: Any | None = None) -> dict[str, Any]:
    """Run ingestion, validation, loading, KPI, commentary, and report stages.

    The first three adapters must wrap the actual upstream functions and return
    ``StageResult`` objects. The validated ``StageResult.data`` is passed to the
    verified ``calculate_all_kpis(df=...)`` interface.
    """
    if not isinstance(adapters, PipelineAdapters): raise TypeError("adapters must be a PipelineAdapters instance")
    if config is None:
        try: config = importlib.import_module("config")
        except ImportError as exc: raise PipelineConfigurationError("Could not import project config.py.") from exc
    _configure_logging(config)
    directories = _create_configured_directories(config)
    started_at = datetime.now().astimezone()
    summary = _make_summary(started_at, perf_counter())
    logger.info("Starting Automated Executive KPI & Board Reporting Engine pipeline")
    logger.info("Created/confirmed directories: %s", directories)
    try:
        ingestion = _run_stage("ingestion", lambda: _require_stage_result(adapters.ingest(), "ingestion"), summary)
        summary["ingestion_record_count"] = ingestion.record_count
        summary["quarantined_record_count"] = ingestion.quarantined_record_count
        summary["output_locations"].extend(_format_path_list(ingestion.output_paths))

        validation = _run_stage("validation", lambda: _require_stage_result(adapters.validate(ingestion), "validation"), summary)
        summary["output_locations"].extend(_format_path_list(validation.output_paths))

        loading = _run_stage("database_loading", lambda: _require_stage_result(adapters.load_database(validation), "database_loading"), summary)
        summary["loaded_record_count"] = loading.record_count
        summary["output_locations"].extend(_format_path_list(loading.output_paths))

        from kpi_analytics import calculate_all_kpis
        from kpi_commentary import generate_executive_commentary
        from report import generate_report
        calculate = adapters.calculate_kpis or calculate_all_kpis
        comment = adapters.generate_commentary or generate_executive_commentary
        report = adapters.generate_report or generate_report

        kpi_results = _run_stage("kpi_analytics", lambda: _require_mapping(calculate(df=validation.data), "KPI analytics"), summary)
        commentary = _run_stage("executive_commentary", lambda: _require_mapping(comment(kpi_results), "Commentary generator"), summary)

        configured_report_path = getattr(config, "REPORT_OUTPUT_PATH", None)
        report_path = _run_stage("report_generation", lambda: report(kpi_results, commentary, output_path=configured_report_path, config=config), summary)
        summary["output_locations"].append(str(report_path))
        _finish_summary(summary, "succeeded")
        return summary
    except Exception as exc:
        failed_name = next((name for name, state in summary["stages"].items() if state["status"] == "failed"), "pipeline")
        summary["failure_stage"] = failed_name
        _finish_summary(summary, "failed")
        raise PipelineExecutionError(f"Pipeline stopped during {failed_name}: {exc}", summary) from exc
    finally:
        # If an unexpected exception occurred outside _run_stage, record it as
        # a pipeline failure and still emit a complete summary.
        if summary.get("_started_clock") is not None:
            _finish_summary(summary, "failed")
        _log_summary(summary)


def main() -> int:
    """Load project config/adapters and run the complete pipeline."""
    try:
        config = importlib.import_module("config")
        adapters = _load_configured_adapters(config)
        summary = run_pipeline(adapters, config=config)
    except PipelineExecutionError as exc:
        logger.error("Pipeline failed: %s", exc)
        return 1
    except (PipelineConfigurationError, ImportError) as exc:
        print(f"Pipeline cannot start: {exc}", file=sys.stderr)
        return 2
    logger.info("Pipeline completed successfully in %.3f seconds", summary["total_duration_seconds"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
