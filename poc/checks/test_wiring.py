"""Repository wiring checks. Run from poc after installing PyYAML and the writer dependencies."""
import json
from pathlib import Path
import shlex
import sys
import tempfile
import unittest
from unittest.mock import patch
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / f) for f in ("pressure","consumers")]
import control
import consumer


class Wiring(unittest.TestCase):
    def test_consumer_build_sources(self):
        compose = yaml.safe_load((ROOT / "compose.yaml").read_text())
        for service in ("metrics-consumer","logs-consumer"):
            build = compose["services"][service]["build"]
            context = ROOT / build["context"]
            for line in (context / build["dockerfile"]).read_text().splitlines():
                if line.startswith("COPY "):
                    for src in shlex.split(line)[1:-1]:
                        self.assertTrue((context / src).exists(), f"missing COPY source {src}")

    def test_collector_passes_both_routes_through_gateway(self):
        config = yaml.safe_load((ROOT / "otel/otel-config.yaml").read_text())
        for route in ("metrics","logs"):
            names = config["service"]["pipelines"][route]["exporters"]
            self.assertEqual(len(names),1)
            exporter = config["exporters"][names[0]]
            self.assertEqual(exporter.get("endpoint"),"http://ingestion-gateway:8080")
            self.assertEqual(exporter.get("encoding"),"json")
            self.assertEqual(exporter.get("compression"),"none")

    def test_delivery_feedback(self):
        with tempfile.TemporaryDirectory() as d, patch.object(control,"ROOT",Path(d)):
            writer = control.Writer("logs")
            writer.lag = 3
            with patch.object(consumer,"feedback",writer):
                consumer.deliver("logs",[("debug",1,"test")],send=lambda *args:204)
            data = json.loads((Path(d)/"logs").read_text())
            self.assertEqual(data["age"],3)
            self.assertEqual(data["rejects"],0)
            self.assertTrue(data["at"]>=data["last"])

    def test_sample_contains_one_supported_green_gauge(self):
        import runpy
        import gateway
        payload = runpy.run_path(str(ROOT / "otel/sample.py"))["examples"]()["metrics"]
        seen, rows = gateway.Gate().apply("metrics", payload, 0, 100)
        self.assertEqual((seen, len(rows)), (2, 1))
        self.assertEqual(rows[0]["name"], "host.cpu.utilization")
        self.assertEqual(rows[0]["gauge"]["dataPoints"][0]["attributes"][0]["value"]["stringValue"],
                         "server-0000")
