"""
Unit tests for the LiveCold health and configuration validation utility
(core/health_check.py).

Run from the project root with:

    python -m unittest discover -s tests -v
"""

import contextlib
import io
import os
import socket
import tempfile
import unittest
from unittest import mock

from core import health_check as hc


def _make_listener():
    """Return (socket, port) for a TCP socket listening on 127.0.0.1."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(1)
    return sock, sock.getsockname()[1]


class TestPythonVersion(unittest.TestCase):
    def test_current_python_passes(self):
        result = hc.check_python_version()
        self.assertEqual(result.status, hc.STATUS_PASS)

    def test_old_python_fails(self):
        result = hc.check_python_version(version_info=(3, 10, 0))
        self.assertEqual(result.status, hc.STATUS_FAIL)
        self.assertIn("3.10.0", result.detail)

    def test_boundary_version(self):
        # Exactly the minimum version must pass.
        result = hc.check_python_version(version_info=(3, 11, 0))
        self.assertEqual(result.status, hc.STATUS_PASS)


class TestProjectLayout(unittest.TestCase):
    def test_real_checkout_passes(self):
        result = hc.check_project_layout(hc.PROJECT_ROOT)
        self.assertEqual(result.status, hc.STATUS_PASS)

    def test_missing_files_fail(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = hc.check_project_layout(tmp)
            self.assertEqual(result.status, hc.STATUS_FAIL)
            self.assertIn("main.py", result.detail)

    def test_complete_layout_passes(self):
        with tempfile.TemporaryDirectory() as tmp:
            for rel in hc.REQUIRED_FILES:
                path = os.path.join(tmp, rel)
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with open(path, "w") as fh:
                    fh.write("stub\n")
            result = hc.check_project_layout(tmp)
            self.assertEqual(result.status, hc.STATUS_PASS)


class TestConfigFiles(unittest.TestCase):
    def test_missing_mosquitto_config_warns(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = hc.check_config_files(tmp)
            self.assertEqual(result.status, hc.STATUS_WARN)
            self.assertIn("mosquitto.conf", result.detail)

    def test_present_config_passes(self):
        with tempfile.TemporaryDirectory() as tmp:
            with open(os.path.join(tmp, "mosquitto.conf"), "w") as fh:
                fh.write("listener 1883\n")
            result = hc.check_config_files(tmp)
            self.assertEqual(result.status, hc.STATUS_PASS)


class TestEnvironment(unittest.TestCase):
    def test_valid_configuration_passes(self):
        env = {"MQTT_HOST": "broker", "MQTT_PORT": "1883", "GOOGLE_API_KEY": "k"}
        results = hc.check_environment(env)
        by_name = {r.name: r for r in results}
        self.assertEqual(by_name["mqtt configuration"].status, hc.STATUS_PASS)
        self.assertIn("broker:1883", by_name["mqtt configuration"].detail)
        self.assertEqual(by_name["llm api keys"].status, hc.STATUS_PASS)

    def test_defaults_used_when_unset(self):
        results = hc.check_environment({})
        by_name = {r.name: r for r in results}
        self.assertEqual(by_name["mqtt configuration"].status, hc.STATUS_PASS)
        self.assertIn("localhost", by_name["mqtt configuration"].detail)

    def test_invalid_port_fails(self):
        results = hc.check_environment({"MQTT_PORT": "not-a-port"})
        by_name = {r.name: r for r in results}
        self.assertEqual(by_name["mqtt configuration"].status, hc.STATUS_FAIL)

    def test_out_of_range_port_fails(self):
        results = hc.check_environment({"MQTT_PORT": "70000"})
        by_name = {r.name: r for r in results}
        self.assertEqual(by_name["mqtt configuration"].status, hc.STATUS_FAIL)

    def test_missing_llm_keys_warn(self):
        results = hc.check_environment({})
        by_name = {r.name: r for r in results}
        self.assertEqual(by_name["llm api keys"].status, hc.STATUS_WARN)

    def test_any_llm_key_satisfies_check(self):
        results = hc.check_environment({"GEMINI_API_KEY": "k"})
        by_name = {r.name: r for r in results}
        self.assertEqual(by_name["llm api keys"].status, hc.STATUS_PASS)


class TestMqttProbe(unittest.TestCase):
    def test_reachable_broker_passes(self):
        listener, port = _make_listener()
        try:
            result = hc.check_mqtt_broker("127.0.0.1", port, timeout=1.0)
        finally:
            listener.close()
        self.assertEqual(result.status, hc.STATUS_PASS)

    def test_unreachable_broker_fails(self):
        listener, port = _make_listener()
        listener.close()  # free the port so nothing accepts
        result = hc.check_mqtt_broker("127.0.0.1", port, timeout=0.5)
        self.assertEqual(result.status, hc.STATUS_FAIL)
        self.assertIn("127.0.0.1", result.detail)


class TestSopDocument(unittest.TestCase):
    def test_real_sop_passes(self):
        result = hc.check_sop_document(hc.PROJECT_ROOT)
        self.assertEqual(result.status, hc.STATUS_PASS)
        self.assertIn("9 product temperature ranges", result.detail)

    def test_missing_sop_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = hc.check_sop_document(tmp)
            self.assertEqual(result.status, hc.STATUS_FAIL)
            self.assertIn("not found", result.detail)

    def test_malformed_sop_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            docs = os.path.join(tmp, "watched_docs")
            os.makedirs(docs)
            with open(os.path.join(docs, "cold_chain_SOP.txt"), "w") as fh:
                fh.write("No temperature table here.\n")
            result = hc.check_sop_document(tmp)
            self.assertEqual(result.status, hc.STATUS_FAIL)

    def test_valid_sop_in_temp_root_passes(self):
        with tempfile.TemporaryDirectory() as tmp:
            docs = os.path.join(tmp, "watched_docs")
            os.makedirs(docs)
            with open(os.path.join(docs, "cold_chain_SOP.txt"), "w") as fh:
                fh.write(
                    "<!-- PRODUCT_TEMP_RANGES\nDairy:2:6\nFrozen_Meat:-18:-12\n-->\n"
                )
            result = hc.check_sop_document(tmp)
            self.assertEqual(result.status, hc.STATUS_PASS)
            self.assertIn("2 product temperature ranges", result.detail)


class TestRunHealthChecks(unittest.TestCase):
    def test_returns_all_checks_without_probe(self):
        results = hc.run_health_checks(root=hc.PROJECT_ROOT, probe_mqtt=False)
        names = [r.name for r in results]
        self.assertIn("python version", names)
        self.assertIn("project layout", names)
        self.assertIn("sop document", names)
        self.assertNotIn("mqtt broker", names)

    def test_probe_uses_env_broker(self):
        listener, port = _make_listener()
        try:
            env = {"MQTT_HOST": "127.0.0.1", "MQTT_PORT": str(port)}
            results = hc.run_health_checks(
                root=hc.PROJECT_ROOT, probe_mqtt=True, env=env
            )
        finally:
            listener.close()
        by_name = {r.name: r for r in results}
        self.assertEqual(by_name["mqtt broker"].status, hc.STATUS_PASS)

    def test_probe_target_override(self):
        listener, port = _make_listener()
        try:
            results = hc.run_health_checks(
                root=hc.PROJECT_ROOT,
                probe_mqtt=True,
                env={"MQTT_HOST": "192.0.2.1"},  # unroutable test address
                mqtt_host="127.0.0.1",
                mqtt_port=port,
                mqtt_timeout=0.5,
            )
        finally:
            listener.close()
        by_name = {r.name: r for r in results}
        self.assertEqual(by_name["mqtt broker"].status, hc.STATUS_PASS)


class TestReporting(unittest.TestCase):
    def test_summarize_counts(self):
        results = [
            hc.CheckResult("a", hc.STATUS_PASS, ""),
            hc.CheckResult("b", hc.STATUS_WARN, ""),
            hc.CheckResult("c", hc.STATUS_FAIL, ""),
            hc.CheckResult("d", hc.STATUS_FAIL, ""),
        ]
        counts = hc.summarize(results)
        self.assertEqual(counts[hc.STATUS_PASS], 1)
        self.assertEqual(counts[hc.STATUS_WARN], 1)
        self.assertEqual(counts[hc.STATUS_FAIL], 2)

    def test_format_report_contains_every_check(self):
        results = [
            hc.CheckResult("python version", hc.STATUS_PASS, "3.11.2"),
            hc.CheckResult("mqtt broker", hc.STATUS_FAIL, "down"),
        ]
        report = hc.format_report(results)
        self.assertIn("LiveCold Health Report", report)
        self.assertIn("python version", report)
        self.assertIn("mqtt broker", report)
        self.assertIn("1 passed, 0 warning(s), 1 failed", report)

    def test_failed_property(self):
        self.assertTrue(hc.CheckResult("x", hc.STATUS_FAIL, "").failed)
        self.assertFalse(hc.CheckResult("x", hc.STATUS_WARN, "").failed)


class TestCli(unittest.TestCase):
    def test_healthy_checkout_exits_zero(self):
        stdout = io.StringIO()
        with mock.patch.dict(
            os.environ,
            {"MQTT_HOST": "localhost", "MQTT_PORT": "1883"},
            clear=False,
        ):
            with contextlib.redirect_stdout(stdout):
                code = hc.main(["--root", hc.PROJECT_ROOT, "--skip-mqtt"])
        self.assertEqual(code, 0)
        self.assertIn("LiveCold Health Report", stdout.getvalue())

    def test_broken_checkout_exits_one(self):
        with tempfile.TemporaryDirectory() as tmp:
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                code = hc.main(["--root", tmp, "--skip-mqtt"])
        self.assertEqual(code, 1)
        self.assertIn("FAIL", stdout.getvalue())

    def test_mqtt_probe_failure_exits_one(self):
        listener, port = _make_listener()
        listener.close()
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            code = hc.main(
                [
                    "--root",
                    hc.PROJECT_ROOT,
                    "--mqtt-host",
                    "127.0.0.1",
                    "--mqtt-port",
                    str(port),
                    "--mqtt-timeout",
                    "0.5",
                ]
            )
        self.assertEqual(code, 1)
        self.assertIn("mqtt broker", stdout.getvalue())


if __name__ == "__main__":
    unittest.main()
