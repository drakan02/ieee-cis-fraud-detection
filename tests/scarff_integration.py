"""Local B2 reference replay. No Kafka, Cassandra or changes to the served bundle."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

import pyarrow.parquet as pq

from p3 import scarff
from p3.dataset import content_hash
from p3.features import build_profile
from p3.serving import SnapshotScorer


class ScarffIntegration(unittest.TestCase):
    def test_reference_two_cutoffs(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        bundle = Path("bundles/p2-001/baseline")
        prepared = Path("runs/prepared-p2-001")
        run = "scarff-integration"
        sample = root/"sample"
        with redirect_stdout(StringIO()):
            scarff.sample(SimpleNamespace(run_id=run, prepared=prepared, bundle=bundle, days=36, start_day=81,
                                          per_day=40, out=sample))
        scorer = SnapshotScorer(bundle,Path("configs/s1-b2.json"))
        frame = build_profile(pq.read_table(sample/"events-sample.parquet"),scorer.spec)
        inputs = list(scarff.ndjson(sample/"input.ndjson"))
        rows = [scorer.decode(scorer.request_for_frame(frame,i,event["event_id"])) for i,event in enumerate(inputs)]
        outcomes = []
        for i,(event,score) in enumerate(zip(inputs,scorer.rank_decoded(rows),strict=True)):
            card, addr = (event["attributes"][k] for k in ("card1","addr1"))
            proxy = content_hash([int(card),int(addr)]) if None not in (card,addr) else None
            common = dict(event_id=event["event_id"],run_id=run,transaction_dt=event["transaction_dt"],
                          transaction_id=event["transaction_id"],
                          source=dict(topic=f"p3.{run}.transactions",partition=0,offset=i))
            outcomes.append({"topic":f"p3.{run}.history","key":event["event_id"],"partition":0,
                             "payload":dict(common,schema_version="p3.history-witness.v1",entity_proxy=proxy)})
            decision = {**score, **common, "schema_version":"p3.decision.v1", "decision_status":"SCORED",
                        "source_sequence":i,"decision_id":str(i),"action":"SHADOW"}
            outcomes.append({"topic":f"p3.{run}.decisions","key":str(i),"partition":0,"payload":decision})
        capture = root/"capture.ndjson"
        scarff.write_rows(capture,reversed(outcomes))
        reviews = root/"reviews.ndjson"
        args = SimpleNamespace(sample=sample,outcomes=capture,budget=100,out=reviews)
        scarff.export_reviews(args)
        before = reviews.read_bytes()
        scarff.export_reviews(args)
        self.assertEqual(before,reviews.read_bytes())
        outcomes[0]["topic"] = f"p3.{run}.decisions"
        wrong = root/"wrong.ndjson"
        scarff.write_rows(wrong,outcomes)
        with self.assertRaisesRegex(ValueError, "history witness"):
            scarff.export_reviews(SimpleNamespace(sample=sample,outcomes=wrong,budget=100,out=reviews))
        self.assertEqual(before,reviews.read_bytes())
        labels = root/"labels"
        scarff.disclose(SimpleNamespace(sample=sample,outcomes=capture,reviews=reviews,prepared=prepared,
                                       budget=100,delay=7,out=labels))
        self.assertGreater(json.loads((labels/"disclosure.json").read_text())["reviews"],0)
        captured = root/"labels.ndjson"
        scarff.write_rows(captured,({"topic":f"p3.{run}.{channel}","key":row["event_id"],"payload":row}
                        for channel in scarff.CHANNELS for row in scarff.ndjson(labels/f"{channel}.ndjson")))
        ids = []
        for day in (114,115):
            out = root/str(day)
            scarff.train(SimpleNamespace(sample=sample,captured_labels=captured,cutoff_day=day,delay=7,out=out))
            manifest = json.loads((out/"candidate.json").read_text())
            self.assertLessEqual(max(manifest["delayed_tree_days"]),day-8)
            self.assertEqual(manifest["activation"],"offline_shadow_candidate")
            ids.append(manifest["training_label_ids_sha256"])
        self.assertNotEqual(*ids)
