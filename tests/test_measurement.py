"""Ensure insufficient traffic cannot masquerade as an hour of evidence."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from p3.benchmark_replay import benchmark_config, summarize
from p3.benchmark_resources import summarize as resource_summary
from p3.load_profile import measured_load
from p3.dataset import file_hash


class ProbeCoverage(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.args = SimpleNamespace(cohort=root, acks=root/"acks", decisions=root/"decisions",
                                    analytics=root/"analytics", out=root/"report.json", rate=50, observer_interval=.25)
        events = [{"event_id":str(i)} for i in range(4)]
        self.write(root/"input.ndjson",events)
        (root/"flink-job.jar").write_bytes(b"fixture")
        (root/"cohort.json").write_text(json.dumps(dict(rows_total=4, warmup_rows=2, run_id="fixture",
                                    input_sha256=file_hash(root/"input.ndjson"),events_sha256="test")))
        self.acks = []
        self.decisions = []
        self.analytics = []
        for i,tick in enumerate((0,20,40,3600040)):
            self.acks.append(dict(offset=i,partition=0,key=str(i),offered_at_ms=tick,producer_ack_ms=tick+2,
                                  offer_elapsed_ms=tick))
            payload = dict(source=dict(offset=i,partition=0,topic="p3.fixture.transactions"),
                           run_id="fixture",event_id=str(i),decision_id=str(i),decision_status="SCORED",
                           rpc_started_at_ms=tick+3,decided_at_ms=tick+5)
            self.decisions.append(dict(payload=payload,key=str(i),partition=0,topic="p3.fixture.decisions",
                                       observed_at_ms=tick+10))
            self.analytics.append(dict(source_offset=i,decision_id=str(i),observed_at_ms=tick+20))

    @staticmethod
    def write(path, rows):
        path.write_text("".join(json.dumps(row)+"\n" for row in rows))

    def run_summary(self):
        self.write(self.args.acks,self.acks)
        self.write(self.args.decisions,self.decisions)
        self.write(self.args.analytics,self.analytics)
        with redirect_stdout(StringIO()):
            summarize(self.args)
        return json.loads(self.args.out.read_text())

    def test_sparse_hour_is_rejected_even_with_full_coverage_and_low_latency(self):
        report = self.run_summary()
        self.assertEqual(report["scored_coverage"],1)
        self.assertTrue(report["meets_latency_thresholds_on_this_run"])
        self.assertFalse(report["accepted_run"])
        self.assertFalse(report["load"]["checks"]["duration"])

    def test_duplicate_id_missing_ack_or_observation(self):
        self.acks[1]["key"] = "0"
        with self.assertRaises(ValueError):
            self.run_summary()
        self.acks[1]["key"] = "1"
        for rows in (self.acks,self.analytics,self.decisions):
            row = rows.pop()
            with self.assertRaises(ValueError):
                self.run_summary()
            rows.append(row)

    def test_preflight_and_image_are_bound_to_the_report(self):
        self.assertFalse(self.run_summary()["configuration_verified"])
        root = self.args.cohort
        path = root/"cohort.json"
        cohort = json.loads(path.read_text())
        cohort.update(preflight=benchmark_config(), measurement_rows=2)
        path.write_text(json.dumps(cohort))
        (root/"scorer-image.txt").write_text("sha256:" + "a"*64)
        self.args.out = root/"one.json"
        report = self.run_summary()
        self.assertTrue(report["configuration_verified"])
        (root/"scorer-image.txt").write_text("sha256:" + "b"*64)
        self.args.out = root/"two.json"
        self.assertNotEqual(report["config_hash"],self.run_summary()["config_hash"])
        cohort["preflight"]["compose.s1.yaml"] = "changed"
        path.write_text(json.dumps(cohort))
        with self.assertRaisesRegex(ValueError,"configuration changed"):
            self.run_summary()

    def test_ack_before_offer_is_invalid(self):
        self.acks[1]["producer_ack_ms"] = 19
        with self.assertRaisesRegex(ValueError,"producer coverage"):
            self.run_summary()


class ResourceSamples(unittest.TestCase):
    def test_wait_for_memory_before_launch_and_reject_without_headroom(self):
        from p3 import live_benchmark as bench
        with patch.object(bench.shutil,"disk_usage",return_value=SimpleNamespace(free=15*2**30)), \
                patch.object(bench,"memory_available_mib",side_effect=[512,bench.START_MIB,512]), \
                patch.object(bench.time,"sleep") as sleep:
            bench.check_resources()
            sleep.assert_called_once_with(5)
            with self.assertRaisesRegex(RuntimeError, "RAM"):
                bench.check_resources(wait=0)

    def test_elapsed_time_survives_wall_step_but_rejects_real_gap_and_sleep(self):
        ticks = [i*20 for i in range(195000)]
        stepped = [t + (840 if i >= 49224 else 0) for i,t in enumerate(ticks)]
        load = measured_load(stepped,ticks,15000,50,"CLOCK_BOOTTIME")
        self.assertTrue(load["passed"])
        self.assertFalse(load["wall_clock"]["checks"]["windows"])
        self.assertEqual(load["wall_span_difference_ms"],840)
        self.assertFalse(measured_load(stepped,stepped,15000,50,"CLOCK_BOOTTIME")["passed"])
        stepped[-1] += 8*3600000
        self.assertFalse(measured_load(stepped,ticks,15000,50,"nanoTime")["passed"])
        self.assertFalse(measured_load(stepped,stepped,15000,50,"CLOCK_BOOTTIME")["passed"])

    def test_peak_is_sum_within_one_poll_not_independent_container_maxima(self):
        root = Path(self.enterContext(TemporaryDirectory()))/"sample"
        runtime = root/"runtime"/root.name
        runtime.mkdir(parents=True)
        (root/"result.json").write_text(json.dumps({"run_id":root.name}))
        (runtime/"report.json").write_text(json.dumps({"run_id":root.name,"peak_pending_observed":9}))
        sample = dict(stats=dict(received=12,stored=10,dlq=1),disk_free=800,local_bytes=90,host_available_mib=960,
                      checkpoint=None,history={"op.historyA.rowsScanned":"500"})
        def stats(name, used):
            return json.dumps(dict(Name=f"p3-sample-{name}-1",MemUsage=used+" / 2GiB",CPUPerc="50%"))
        (root/"resources.log").write_text("\n".join([
            stats("a","1GiB"),stats("b","10MiB"),json.dumps(sample),"collector failed",
            stats("a","5MiB"),stats("b","1GiB"),json.dumps(sample)]))
        output = resource_summary(root)
        self.assertEqual(output["peaks"]["ram_mib"],1034)
        self.assertEqual(output["minimum_host_available_mib"],960)
        self.assertEqual(output["peaks"]["ack_lag_rows"],1)
        self.assertEqual(output["history_max_observed"]["rowsScanned"],500)
        self.assertEqual(output["log_errors"],1)
