import json
import subprocess
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch
from queue_lab import Queue, LeaseLost
from generate_replay import generate

class QueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/"test.db"
        self.now=100
        self.q=Queue(self.path,lambda:self.now)

    def test_persistence(self):
        job=self.q.enqueue("a","digest",{})
        self.q.step("worker")
        reopened=Queue(self.path,lambda:self.now)
        self.assertEqual(reopened.jobs()[0]["state"],"succeeded")
        self.assertEqual(len(json.loads(reopened.jobs()[0]["result"])["sha256"]),64)
        self.assertEqual([e["kind"] for e in reopened.events()],["enqueued","claimed","succeeded"])
        self.assertEqual(job,1)

    def test_atomic_claim(self):
        self.q.enqueue("a","digest",{})
        barrier=threading.Barrier(12)
        def claim(i):
            barrier.wait()
            return self.q.claim(str(i))
        with ThreadPoolExecutor(max_workers=12) as pool:
            claims=list(pool.map(claim,range(12)))
        self.assertEqual(sum(c is not None for c in claims),1)
        self.assertEqual(len([e for e in self.q.events() if e["kind"]=="claimed"]),1)

    def test_concurrent_idempotency(self):
        barrier=threading.Barrier(10)
        def enqueue(i):
            barrier.wait()
            return self.q.enqueue("same","digest",{"a":1})
        with ThreadPoolExecutor(max_workers=10) as pool:
            ids=list(pool.map(enqueue,range(10)))
        self.assertEqual(len(set(ids)),1)
        self.assertEqual(len(self.q.jobs()),1)
        self.assertEqual(len(self.q.events()),10)

    def test_idempotency_conflict(self):
        self.q.enqueue("x","digest",{"a":1})
        with self.assertRaises(ValueError):
            self.q.enqueue("x","digest",{"a":2})
        self.assertEqual(len(self.q.events()),1)

    def test_delay_order(self):
        self.q.enqueue("delayed","digest",{},delay=3)
        self.q.enqueue("immediate","digest",{})
        self.assertEqual(self.q.claim("w")["key"],"immediate")
        self.assertIsNone(self.q.claim("w"))
        self.now+=3
        self.assertEqual(self.q.claim("w")["key"],"delayed")

    def test_exponential_backoff(self):
        self.q.enqueue("f","flaky",{"failures":2})
        self.q.step("w")
        self.assertEqual(self.q.jobs()[0]["available"],101)
        self.assertIsNone(self.q.step("w"))
        self.now=101; self.q.step("w")
        self.assertEqual(self.q.jobs()[0]["available"],103)
        self.now=102; self.assertIsNone(self.q.step("w"))
        self.now=103; self.q.step("w")
        self.assertEqual(self.q.jobs()[0]["state"],"succeeded")
        self.assertEqual(self.q.jobs()[0]["attempts"],3)

    def test_dead_letter(self):
        self.q.enqueue("r","reject",{},max_attempts=2)
        self.q.step("a")
        self.now+=1; self.q.step("b")
        self.assertEqual(self.q.jobs()[0]["state"],"dead")
        self.assertIsNone(self.q.claim("c"))

    def test_lease_fencing_even_same_owner(self):
        self.q.enqueue("a","digest",{})
        stale=self.q.claim("worker",lease=2)
        self.now+=2
        with self.assertRaises(LeaseLost): self.q.finish(stale,result={"bad":True})
        self.assertIsNone(self.q.claim("worker"))
        self.now+=1
        fresh=self.q.claim("worker")
        self.assertEqual(fresh["attempts"],2)
        with self.assertRaises(LeaseLost): self.q.finish(stale,result={"bad":True})
        self.q.finish(fresh,result={"ok":True})
        self.assertEqual(json.loads(self.q.jobs()[0]["result"]),{"ok":True})
        with self.assertRaises(LeaseLost): self.q.finish(fresh,result={})

    def test_lease_renewal_keeps_fence_and_prevents_early_reaping(self):
        self.q.enqueue("renew","digest",{})
        claim=self.q.claim("w",lease=2)
        self.now=101
        renewed=self.q.renew(claim,lease=5)
        self.assertEqual(renewed["lease_until"],106)
        self.assertEqual(renewed["attempts"],1)
        self.assertEqual(self.q.renew(claim,lease=1)["lease_until"],106)
        self.now=103
        self.assertIsNone(self.q.claim("other"))
        self.q.finish(claim,result={"ok":True})
        self.assertEqual([e["kind"] for e in self.q.events()],["enqueued","claimed","renewed","succeeded"])

    def test_renewal_cannot_resurrect_expired_or_superseded_claim(self):
        self.q.enqueue("renew","digest",{})
        old=self.q.claim("w",lease=1)
        self.now=101
        with self.assertRaises(LeaseLost): self.q.renew(old)
        self.assertIsNone(self.q.claim("w"))
        self.now=102
        new=self.q.claim("w")
        with self.assertRaises(LeaseLost): self.q.renew(old)
        with self.assertRaises(ValueError): self.q.renew(new,lease=0)
        self.assertEqual(self.q.renew(new,lease=20)["lease_until"],122)

    def test_expired_final_attempt_dead(self):
        self.q.enqueue("a","digest",{},max_attempts=1)
        self.q.claim("w",lease=1)
        self.now+=1
        self.assertIsNone(self.q.claim("another"))
        self.assertEqual(self.q.jobs()[0]["state"],"dead")

    def test_validation(self):
        for kind,payload in [("command",{}),("digest",[]),("flaky",{"failures":True})]:
            with self.assertRaises(ValueError): self.q.enqueue("x",kind,payload)
        self.assertEqual(self.q.jobs(),[])

    def test_enqueue_rolls_back_if_audit_insert_fails(self):
        with patch.object(self.q, "_event", side_effect=RuntimeError("audit failed")):
            with self.assertRaises(RuntimeError):
                self.q.enqueue("a", "digest", {})
        self.assertEqual(self.q.jobs(), [])
        self.assertEqual(self.q.events(), [])

    def test_finish_rolls_back_if_audit_insert_fails(self):
        self.q.enqueue("a", "digest", {})
        claim = self.q.claim("w")
        earlier_jobs = self.q.jobs()
        earlier_events = self.q.events()
        with patch.object(self.q, "_event", side_effect=RuntimeError("audit failed")):
            with self.assertRaises(RuntimeError):
                self.q.finish(claim, result={"ok": True})
        self.assertEqual(self.q.jobs(), earlier_jobs)
        self.assertEqual(self.q.events(), earlier_events)
        self.q.finish(claim, result={"ok": True})
        self.assertEqual(self.q.jobs()[0]["state"], "succeeded")

    def test_ephemeral_database_and_overflow_fail_cleanly(self):
        for path in (":memory:", ""):
            with self.assertRaisesRegex(ValueError, "persistent"):
                Queue(path)
        with self.assertRaisesRegex(ValueError, "SQLite integer range"):
            self.q.enqueue("oversize", "digest", {}, delay=1 << 63)
        self.assertEqual(self.q.jobs(), [])
        self.now = -1
        with self.assertRaisesRegex(ValueError, "clock"):
            self.q.enqueue("negative", "digest", {})

    def test_invalid_api_inputs_leave_claim_and_audit_unchanged(self):
        self.q.enqueue("a", "digest", {})
        for owner in (" ", "a" * 129, chr(0xD800)):
            with self.assertRaises(ValueError):
                self.q.claim(owner)
        claim = self.q.claim("worker")
        before = self.q.events()
        for kwargs in ({"result":"x"*65537},{"result":float("inf")},{"result":object()},
                       {"error":"x"*4097},{"error":" "},{"error":"bad","result":{}}):
            with self.assertRaises(ValueError):
                self.q.finish(claim, **kwargs)
        self.assertEqual(self.q.events(), before)
        self.assertEqual(self.q.jobs()[0]["state"], "running")
        self.q.finish(claim, result={"ok":True})

    def test_canonical_json_rejects_non_json_python_values(self):
        self.q.enqueue("a", "digest", {"1": "value"})
        baseline = self.q.events()
        for payload in ({1: "value"}, {"nested": {1: "value"}}, {"tuple": (1, 2)}):
            with self.assertRaises(ValueError):
                self.q.enqueue("a", "digest", payload)
        with self.assertRaises(ValueError):
            self.q.enqueue("b", [], {})
        self.assertEqual(self.q.events(), baseline)
        claim = self.q.claim("worker")
        for result in ({1: "ambiguous"}, {"tuple": (1, 2)}):
            with self.assertRaises(ValueError):
                self.q.finish(claim, result=result)
        self.q.finish(claim, result={"valid": [1, 2, None]})
        self.assertEqual(json.loads(self.q.jobs()[0]["result"]), {"valid": [1, 2, None]})

    def test_malformed_claim_handle_never_matches_fence(self):
        self.q.enqueue("a", "digest", {})
        claim = self.q.claim("worker")
        before = self.q.events()
        for bad in (None, {}, {**claim, "id": True}, {**claim, "attempts": True},
                    {**claim, "owner": ""}, {**claim, "id": 1 << 63}):
            with self.assertRaises(ValueError):
                self.q.finish(bad, result={"incorrect": True})
            with self.assertRaises(ValueError):
                self.q.renew(bad)
        self.assertEqual(self.q.events(), before)
        self.q.finish(claim, result={"correct": True})

    def test_cli_reports_invalid_local_database_and_worker(self):
        command=[sys.executable, str(Path(__file__).resolve().parents[1] / "queue_lab.py")]
        for arguments,expected in [(["--db",":memory:","jobs"],"persistent"),
                                   (["--db",str(self.path),"work","--lease","0"],"lease")]:
            result=subprocess.run(command+arguments,capture_output=True,text=True)
            self.assertEqual(result.returncode,2)
            self.assertIn(expected,result.stderr)
            self.assertNotIn("Traceback",result.stderr)

    def test_cli_valid_end_to_end(self):
        command=[sys.executable, str(Path(__file__).resolve().parents[1] / "queue_lab.py"),"--db",str(self.path)]
        def run(*args):
            return subprocess.run(command+list(args),capture_output=True,text=True,check=True).stdout
        self.assertEqual(run("enqueue","cli-job","digest",'{"text":"hello"}').strip(),"1")
        self.assertIn("Processed job 1",run("work","--owner","cli-worker"))
        self.assertEqual(json.loads(run("jobs"))[0]["state"],"succeeded")
        self.assertEqual([e["kind"] for e in json.loads(run("events"))],["enqueued","claimed","succeeded"])

    def test_deterministic_replay(self):
        a=generate(); b=generate()
        self.assertEqual(a,b)
        self.assertEqual(len(a),22)
        self.assertEqual(sum(e["kind"]=="renewed" for e in a),1)
        latest={e["job_id"]:e["snapshot"]["state"] for e in a}
        self.assertEqual(latest,{1:"succeeded",2:"succeeded",3:"dead",4:"succeeded"})

if __name__=="__main__":
    unittest.main()
