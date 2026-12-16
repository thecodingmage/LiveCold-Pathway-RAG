"""
LiveCold health and configuration validation utility.

Validates that a LiveCold checkout is ready to run:

* Python interpreter version (3.11 or newer).
* Required runtime files are present in the project layout.
* Configuration files exist (missing ones are reported as warnings).
* Environment configuration is sane (MQTT broker address and port,
  presence of at least one Gemini/Google LLM API key).
* The MQTT broker accepts TCP connections (optional probe).
* The SOP document exists and parses into product temperature ranges.

Usage:
    python main.py health              # full check, including MQTT probe
    python main.py health --skip-mqtt  # configuration validation only
    python main.py health --root PATH  # validate a different checkout

The command exits with status 0 when no check fails and 1 otherwise.
Warnings (for example, a missing LLM API key) do not fail the run.
"""

import argparse
import os
import socket
import sys
from dataclasses import dataclass
from typing import Mapping, Optional, Sequence

# Project root: core/health_check.py -> repository root.
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

MIN_PYTHON_VERSION = (3, 11)

STATUS_PASS = "pass"
STATUS_WARN = "warn"
STATUS_FAIL = "fail"

_STATUS_LABELS = {
    STATUS_PASS: "✓ PASS",
    STATUS_WARN: "⚠ WARN",
    STATUS_FAIL: "✗ FAIL",
}

# Files any working checkout must contain. Paths are relative to the root.
REQUIRED_FILES = (
    "main.py",
    "requirements-slim.txt",
    "watched_docs/cold_chain_SOP.txt",
    "core/anomaly_detector.py",
    "core/alert_notifier.py",
    "decision_engine/evaluator.py",
    "pipeline/livecold_pipeline.py",
    "pipeline/pathway_rag_pipeline_v2.py",
    "sim/config.py",
    "dashboard/app.py",
    "dashboard/templates/index_1.html",
)

# Files that are only needed for local (non-Docker) operation. A missing
# file here produces a warning rather than a failure.
OPTIONAL_CONFIG_FILES = (
    "mosquitto.conf",
)

# Environment variables that select the MQTT broker. MQTT_HOST defaults to
# "localhost" and MQTT_PORT to 1883 when unset, matching the rest of the
# codebase.
MQTT_HOST_ENV = "MQTT_HOST"
MQTT_PORT_ENV = "MQTT_PORT"
DEFAULT_MQTT_HOST = "localhost"
DEFAULT_MQTT_PORT = 1883

# Any one of these variables satisfies the LLM credential requirement.
# The RAG pipeline and dashboard rotate through whichever keys are set.
LLM_API_KEY_ENV_VARS = (
    "GOOGLE_API_KEY",
    "GOOGLE_API_KEY_2",
    "GEMINI_API_KEY",
)


@dataclass(frozen=True)
class CheckResult:
    """Outcome of a single health check."""

    name: str
    status: str  # one of STATUS_PASS / STATUS_WARN / STATUS_FAIL
    detail: str

    @property
    def failed(self) -> bool:
        return self.status == STATUS_FAIL


def check_python_version(version_info: Optional[Sequence[int]] = None) -> CheckResult:
    """Verify the interpreter meets the minimum supported version."""
    current = tuple(version_info if version_info is not None else sys.version_info[:3])
    required = MIN_PYTHON_VERSION
    if current[:2] >= required:
        return CheckResult(
            "python version",
            STATUS_PASS,
            "{} (requires >= {})".format(
                ".".join(str(p) for p in current), ".".join(str(p) for p in required)
            ),
        )
    return CheckResult(
        "python version",
        STATUS_FAIL,
        "{} is too old (requires >= {})".format(
            ".".join(str(p) for p in current), ".".join(str(p) for p in required)
        ),
    )


def check_project_layout(root: str) -> CheckResult:
    """Verify that every required runtime file exists under `root`."""
    missing = [
        rel for rel in REQUIRED_FILES if not os.path.isfile(os.path.join(root, rel))
    ]
    if missing:
        return CheckResult(
            "project layout",
            STATUS_FAIL,
            "missing required files: {}".format(", ".join(missing)),
        )
    return CheckResult(
        "project layout",
        STATUS_PASS,
        "all {} required files present".format(len(REQUIRED_FILES)),
    )


def check_config_files(root: str) -> CheckResult:
    """Verify optional configuration files (warning-level)."""
    missing = [
        rel
        for rel in OPTIONAL_CONFIG_FILES
        if not os.path.isfile(os.path.join(root, rel))
    ]
    if missing:
        return CheckResult(
            "config files",
            STATUS_WARN,
            "missing: {} (needed only for running a local MQTT broker)".format(
                ", ".join(missing)
            ),
        )
    return CheckResult(
        "config files",
        STATUS_PASS,
        "{} present".format(", ".join(OPTIONAL_CONFIG_FILES)),
    )


def check_environment(env: Optional[Mapping[str, str]] = None) -> list:
    """Validate MQTT and LLM-related environment configuration."""
    env = os.environ if env is None else env
    results = []

    # MQTT broker address and port must resolve to something usable.
    host = env.get(MQTT_HOST_ENV, "").strip() or DEFAULT_MQTT_HOST
    port_raw = env.get(MQTT_PORT_ENV, "").strip() or str(DEFAULT_MQTT_PORT)
    try:
        port = int(port_raw)
        if not (0 < port < 65536):
            raise ValueError(port)
    except ValueError:
        results.append(
            CheckResult(
                "mqtt configuration",
                STATUS_FAIL,
                "{}={} is not a valid TCP port".format(MQTT_PORT_ENV, port_raw),
            )
        )
    else:
        source = env.get(MQTT_HOST_ENV) or "{} (default)".format(MQTT_HOST_ENV)
        results.append(
            CheckResult(
                "mqtt configuration",
                STATUS_PASS,
                "broker {}:{} (from {})".format(host, port, source),
            )
        )

    # At least one LLM API key is needed for RAG answers; warn otherwise so
    # configuration-only runs still succeed.
    present = [k for k in LLM_API_KEY_ENV_VARS if env.get(k, "").strip()]
    if present:
        results.append(
            CheckResult(
                "llm api keys",
                STATUS_PASS,
                "{} key(s) configured: {}".format(len(present), ", ".join(present)),
            )
        )
    else:
        results.append(
            CheckResult(
                "llm api keys",
                STATUS_WARN,
                "none of {} are set — RAG answers will be unavailable".format(
                    ", ".join(LLM_API_KEY_ENV_VARS)
                ),
            )
        )

    return results


def check_mqtt_broker(
    host: str, port: int, timeout: float = 1.0
) -> CheckResult:
    """Probe the MQTT broker with a TCP connection."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            pass
    except OSError as exc:
        return CheckResult(
            "mqtt broker",
            STATUS_FAIL,
            "cannot reach {}:{} ({})".format(host, port, exc.strerror or exc),
        )
    return CheckResult(
        "mqtt broker",
        STATUS_PASS,
        "{}:{} accepts connections".format(host, port),
    )


def check_sop_document(root: str) -> CheckResult:
    """Verify the SOP document exists and parses into temperature ranges."""
    try:
        from . import sop_parser
    except ImportError:
        # Direct execution (python core/health_check.py): put the project
        # root on sys.path so the core package resolves.
        sys.path.insert(
            0, os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        )
        from core import sop_parser  # imported lazily to keep module import light

    sop_path = os.path.join(root, "watched_docs", "cold_chain_SOP.txt")
    if not os.path.isfile(sop_path):
        return CheckResult(
            "sop document",
            STATUS_FAIL,
            "file not found: {}".format(sop_path),
        )

    try:
        ranges = sop_parser._parse_sop_file(sop_path)
    except Exception as exc:  # malformed content should not crash the check
        return CheckResult(
            "sop document",
            STATUS_FAIL,
            "failed to parse {}: {}".format(sop_path, exc),
        )

    if not ranges:
        return CheckResult(
            "sop document",
            STATUS_FAIL,
            "no PRODUCT_TEMP_RANGES block with valid entries in {}".format(sop_path),
        )
    return CheckResult(
        "sop document",
        STATUS_PASS,
        "{} product temperature ranges parsed".format(len(ranges)),
    )


def run_health_checks(
    root: Optional[str] = None,
    probe_mqtt: bool = True,
    env: Optional[Mapping[str, str]] = None,
    mqtt_timeout: float = 1.0,
    mqtt_host: Optional[str] = None,
    mqtt_port: Optional[int] = None,
) -> list:
    """
    Run every health check and return the list of CheckResult objects.

    Args:
        root: project root to validate (defaults to this checkout).
        probe_mqtt: when True, attempt a TCP connection to the broker.
        env: environment mapping to read configuration from
             (defaults to os.environ).
        mqtt_timeout: seconds to wait for the broker probe.
        mqtt_host: probe target override (defaults to MQTT_HOST or localhost).
        mqtt_port: probe target override (defaults to MQTT_PORT or 1883).
    """
    root = root or PROJECT_ROOT
    env = os.environ if env is None else env

    results = [
        check_python_version(),
        check_project_layout(root),
        check_config_files(root),
    ]
    results.extend(check_environment(env))
    results.append(check_sop_document(root))

    if probe_mqtt:
        host = mqtt_host or env.get(MQTT_HOST_ENV, "").strip() or DEFAULT_MQTT_HOST
        if mqtt_port is not None:
            port = mqtt_port
        else:
            try:
                port = int(env.get(MQTT_PORT_ENV, "").strip() or DEFAULT_MQTT_PORT)
            except ValueError:
                port = DEFAULT_MQTT_PORT  # already reported by check_environment
        results.append(check_mqtt_broker(host, port, timeout=mqtt_timeout))

    return results


def summarize(results: Sequence[CheckResult]) -> dict:
    """Count check results by status."""
    return {
        STATUS_PASS: sum(1 for r in results if r.status == STATUS_PASS),
        STATUS_WARN: sum(1 for r in results if r.status == STATUS_WARN),
        STATUS_FAIL: sum(1 for r in results if r.status == STATUS_FAIL),
    }


def format_report(results: Sequence[CheckResult]) -> str:
    """Render check results as a human-readable report."""
    lines = ["LiveCold Health Report", "=" * 46]
    for result in results:
        label = _STATUS_LABELS.get(result.status, result.status.upper())
        lines.append("{:<8} {:<20} {}".format(label, result.name, result.detail))
    counts = summarize(results)
    lines.append("-" * 46)
    lines.append(
        "Summary: {} passed, {} warning(s), {} failed".format(
            counts[STATUS_PASS], counts[STATUS_WARN], counts[STATUS_FAIL]
        )
    )
    return "\n".join(lines)


def main(argv: Optional[Sequence[str]] = None) -> int:
    """CLI entry point. Returns a process exit code (0 = healthy)."""
    parser = argparse.ArgumentParser(
        prog="livecold-health",
        description="Validate LiveCold configuration and runtime readiness.",
    )
    parser.add_argument(
        "--root",
        default=PROJECT_ROOT,
        help="project root to validate (default: this checkout)",
    )
    parser.add_argument(
        "--skip-mqtt",
        action="store_true",
        help="skip the MQTT broker TCP probe",
    )
    parser.add_argument(
        "--mqtt-host",
        default=None,
        help="override the MQTT broker host for the probe",
    )
    parser.add_argument(
        "--mqtt-port",
        type=int,
        default=None,
        help="override the MQTT broker port for the probe",
    )
    parser.add_argument(
        "--mqtt-timeout",
        type=float,
        default=1.0,
        help="seconds to wait for the MQTT probe (default: 1.0)",
    )
    args = parser.parse_args(argv)

    results = run_health_checks(
        root=args.root,
        probe_mqtt=not args.skip_mqtt,
        env=os.environ,
        mqtt_timeout=args.mqtt_timeout,
        mqtt_host=args.mqtt_host,
        mqtt_port=args.mqtt_port,
    )

    print(format_report(results))
    return 1 if any(r.failed for r in results) else 0


if __name__ == "__main__":
    sys.exit(main())
