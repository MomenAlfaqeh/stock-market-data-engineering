"""Offline tests for the local BI handoff. No SQL Server or Docker is used."""
import json
from pathlib import Path
from types import SimpleNamespace
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import hourly


class Handoff(unittest.TestCase):
    def setUp(self):
        self.run = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(hourly, "RUN", self.run))
        self.enterContext(patch.object(hourly, "note"))
        self.enterContext(patch.object(hourly.uuid, "uuid4", return_value=SimpleNamespace(hex="a"*32)))
        self.calls = []
        self.fail_verify = False

        def stub(args, log, *extra, **kwargs):
            self.calls.append(args)
            if self.fail_verify and args[-1] == "verify.py":
                raise subprocess.CalledProcessError(1, args)
            return []
        self.enterContext(patch.object(hourly, "command", side_effect=stub))
        (self.run / "airflow.done").write_text("a"*32)

    def publishers(self):
        return [args for args in self.calls if "-RunId" in args]

    def test_publish_after_verification_and_shutdown(self):
        (self.run / ".local").mkdir()
        (self.run / ".local/powerbi.enabled").touch()
        with patch.object(hourly, "ROOT", self.run):
            hourly.launch(None, True, None)
        self.assertEqual(len(self.publishers()), 1)
        self.assertEqual(self.calls[-1][-1], "a"*32)
        self.assertIn("stop", self.calls[-2])
        self.assertEqual(self.calls[-3][-1], "verify.py")
        self.assertNotIn("pipe-check", str(self.calls))

    def test_invalid_marker(self):
        (self.run / "airflow.done").write_text("b"*32)
        with self.assertRaises(RuntimeError):
            hourly.launch(None, True, None)
        self.assertFalse(self.publishers())

    def test_failed_verification(self):
        self.fail_verify = True
        with self.assertRaises(subprocess.CalledProcessError):
            hourly.launch(None, True, None)
        self.assertFalse(self.publishers())

    def test_project(self):
        folder = hourly.ROOT / "powerbi" / "Live"
        model = json.loads((folder/"Stocks.SemanticModel/model.bim").read_text(encoding="utf-8-sig"))["model"]
        self.assertEqual({t["name"] for t in model["tables"]}, {"Latest", "Daily"})
        for t in model["tables"]:
            query = t["partitions"][0]
            self.assertEqual(query["mode"], "directQuery")
            self.assertIn("StockLabGold", str(query["source"]))
        pages = list((folder/"Stocks.Report/definition/pages").glob("*/page.json"))
        self.assertEqual(len(pages), 2)
        for page in pages:
            obj = json.loads(page.read_text(encoding="utf-8-sig"))["objects"]
            self.assertEqual(obj["pageRefresh"][0]["properties"]["show"]["expr"]["Literal"]["Value"], "true")
