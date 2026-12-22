"""Boundary tests with synthetic events only."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from p3 import live_ops as ops
from p3.capacity_release import mature
from p3.cli import check_reference_recipe
from p3.csv_replay import events
from p3.live_evidence import clock_time
from p3.live_review import DAY, validate_labels, replay_groups
from p3.live_stream import LiveStream
from p3.load_profile import load_check, repeats
from p3.review_policy import proxy_metrics, top_mask, top_proxies
from p3.scarff_live import delete_run
from live_fixture import POLICY, transaction


class LiveInputTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.spec = self.root/"features.json"
        self.spec.write_text(json.dumps({"features":[
            {"source_columns":[field], "transform":kind}
            for field,kind in (("TransactionAmt","number"), ("id_01","number"), ("ProductCD","preserve_utf8"))]}))

    def read(self, rows, identity=None):
        csv = self.root/"source.csv"
        csv.write_text("TransactionID,TransactionDT,TransactionAmt,ProductCD\n"+rows)
        extra = self.root/"identity.csv" if identity else None
        if extra:
            extra.write_text(identity)
        with closing(events(csv, extra, self.spec, Path(":memory:"), "live-test","train",Event())) as stream:
            return list(stream)

    def test_identity_can_never_replace_amount(self):
        source = "1,10,25,W\n2,11,100,H\n"
        for identity in ("TransactionID,TransactionAmt\n1,0", "TransactionID,id-01,id_01\n1,0,0",
                         "TransactionID,id_01\n,0"):
            with self.assertRaises(ValueError):
                self.read(source, identity)
        rows = self.read(source,"TransactionID,id-01\n1,42")
        self.assertEqual([row[2]["attributes"]["TransactionAmt"] for row in rows],[25,100])
        self.assertIsNone(rows[1][2]["attributes"]["id_01"])
        duplicate = self.read(source, "TransactionID,id_01\n1,4\n1,5\n")
        self.assertEqual(duplicate[0][2]["reason_code"],"CSV_IDENTITY_CONFLICT")

    def test_invalid_clock_quoted_newline_and_broken_tail(self):
        rows = self.read('0,10000000,42,W\n1,100,0,"A\nB"\n2,101,5,C\n3,123456,-1,R\n4,102,10,W\n')
        self.assertEqual([i[0] for i in rows],[None,100,101,101,102])
        self.assertEqual(rows[1][2]["attributes"]["ProductCD"],"A\nB")
        self.assertEqual([clock_time(i[2],"live-test") for i in rows],[None,100,101,None,102])
        self.assertIsNone(clock_time(dict(transaction(0),event_time_ms=transaction(0)["event_time_ms"]+1),"live-test"))
        with self.assertRaisesRegex(ValueError,"source.csv"):
            self.read('1,100,50,X\n2,101,2,"broken\n3,102,50,W\n')
        self.assertEqual(self.read("1,100\n2,101,5,W")[1][0],101)

    def test_truth_must_be_unique_binary_and_pinned(self):
        path = self.root/"labels"/"file.parquet"
        path.parent.mkdir()
        for ids, labels in [(["a","a"],[0,0]), (["a","b"],[0,2]), (["a","b"],[1,None]), (["a","b"],[0.,1.])]:
            pq.write_table(pa.table(dict(event_id=ids, transaction_dt=[1,2],is_fraud=labels)), path)
            with self.assertRaises(ValueError):
                validate_labels(path)
        pq.write_table(pa.table(dict(event_id=["a"], transaction_dt=[1],is_fraud=[1])),path)
        self.assertEqual(len(validate_labels(path)),64)
        (self.root/"dataset_manifest.json").write_text(json.dumps({"artifacts":{"labels/file.parquet":{"sha256":"bad"}}}))
        with self.assertRaises(ValueError):
            validate_labels(path)

    def test_cutoff_and_fixed_reference_recipes(self):
        for days in (0,1,7,14):
            t = 20*DAY
            times = t-days*DAY+np.array([-1,0,1])
            self.assertEqual(mature(times,t,days*DAY).tolist(),[True,days!=0,False])
        args = SimpleNamespace(group="model",action="history-a",baseline=self.root)
        for arm, family in (("snapshot-lightgbm","lightgbm"),("none","none"),("snapshot-xgboost","xgboost")):
            (self.root/"baseline_report.json").write_text(json.dumps({"b2":dict(arm=arm,family=family,profile="snapshot")}))
            if family=="xgboost":
                check_reference_recipe(args)
            else:
                with self.assertRaises(ValueError):
                    check_reference_recipe(args)
        (self.root/"report-lock.json").write_text(json.dumps({"selected_development_arm":"different"}))
        with self.assertRaises(ValueError):
            check_reference_recipe(SimpleNamespace(group="competition",action="predict",frozen=self.root))

    def test_proxy_numeric_ties_and_coverage(self):
        rows = [dict(event_id=str(i), day=0, score=.8, entity_proxy=key, label=y)
                for i,key,y in [(2,"a",1),(10,"a",0),(4,"b",None),(1,None,1)]]
        self.assertEqual([r["event_id"] for r in top_proxies(rows)],["10","4"])
        self.assertEqual(top_mask(np.array([.8,.8]),np.array([0,0]),np.array(["10","2"]),1).tolist(),[False,True])
        metrics = proxy_metrics(rows)
        self.assertEqual((metrics["selected"],metrics["fully_labeled"],metrics["ProxyPrecision@K"]),(2,1,1))

    @patch("p3.live_stream.scoring_model",return_value=POLICY)
    def test_replay_roles_and_unknown_source(self, _model):
        stream = LiveStream(self.root,"live-test","",None,100)
        protocol = {"protocol":{"roles":{"fit":{"first":1,"last":10},"policy":{"first":11,"last":15}}}}
        with closing(stream.connect()) as db, db:
            for offset,dt,threshold in [(1,4,.5),(2,6,.6),(3,12,.5)]:
                db.execute("""INSERT INTO events(offset,source_seen,status,score,transaction_dt,verification_checked,
                              verification_label) VALUES (?,1,'SCORED',.5,?,1,1)""",(offset,dt))
                db.execute("INSERT INTO evidence VALUES(?,'terminal','','decisions',?,NULL,?,0)",(offset,offset,threshold))
                if threshold <= .5:
                    db.execute("INSERT INTO alerts(offset,threshold,score) VALUES(?,?,.5)",(offset,threshold))
            groups = replay_groups(db,{"source_profile":"official_train"},protocol,True)
            self.assertEqual([r["recall"] for r in groups],[1,0,1])
            self.assertTrue(all(r["recall"] is None for r in replay_groups(db,{},protocol,True)))

    def test_guard_restore_and_scoped_cleanup(self):
        project = Mock(run="live-test")
        valid = "file:///checkpoints/live-test/"+("a"*32)+"/chk-22"
        ops.check_restore(project, valid)
        for invalid in (valid.replace("live-test","live-other"),valid+"/..","https://remote/",None):
            with self.assertRaises(ValueError):
                ops.check_restore(project,invalid)
        with self.assertRaises(ValueError):
            ops.compatible({"deployment":{"bundle":"a"}},{"bundle":"b"})
        storage = Mock()
        storage.execute.side_effect = [[("live-test",0),("other",0)], [("other",)], [("live-test","delayed-labels")],
                                       None,None, [("other",0)],[("other",)],[]]
        delete_run(storage,"live-test")
        deletes = [call.args[1] for call in storage.execute.call_args_list if call.args[0].startswith("DELETE ")]
        self.assertEqual(deletes,[("live-test",0),("live-test","delayed-labels")])

    def test_load_sparse_burst_and_repeats(self):
        ticks = list(range(0,3900000,20))
        valid = load_check(ticks,15000,50)
        self.assertTrue(valid["passed"])
        self.assertFalse(load_check(ticks[:15001]+[3900000],15000,50)["passed"])
        self.assertFalse(load_check([0]*15000+ticks[15000:],15000,50)["passed"])
        self.assertFalse(load_check(ticks,100,50)["passed"])
        self.assertFalse(load_check(ticks[:16000]+[ticks[15999]]*200+ticks[16200:],15000,50)["passed"])
        trial = dict(profile="live",config_hash="a",events_sha256="b",load=valid,accepted_run=True)
        runs = [dict(trial,run_id=str(i)) for i in range(3)]
        self.assertTrue(repeats(runs))
        self.assertFalse(repeats([runs[0]]*3))
        self.assertFalse(repeats(runs[:2]))
