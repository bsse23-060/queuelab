"""SQLite-backed job queue. No network or arbitrary commands."""
import argparse
import hashlib
import json
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs(
 id INTEGER PRIMARY KEY, key TEXT UNIQUE NOT NULL, kind TEXT NOT NULL,
 payload TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('ready','running','succeeded','dead')),
 attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
 available INTEGER NOT NULL, lease_until INTEGER, owner TEXT, result TEXT, error TEXT
);
CREATE INDEX IF NOT EXISTS claim_idx ON jobs(state,available,id);
CREATE TABLE IF NOT EXISTS events(
 seq INTEGER PRIMARY KEY, at INTEGER NOT NULL, job_id INTEGER NOT NULL REFERENCES jobs(id),
 kind TEXT NOT NULL, note TEXT NOT NULL, snapshot TEXT NOT NULL
);
"""
STATES = ("ready", "running", "succeeded", "dead")
SQLITE_MAX_INTEGER = (1 << 63) - 1

def checked_text(value, name, limit):
    if not isinstance(value, str) or not value.strip() or len(value) > limit:
        raise ValueError(f"{name} must contain 1-{limit} characters")
    try:
        value.encode("utf-8")
    except UnicodeError as exc:
        raise ValueError(f"{name} is not valid UTF-8 text") from exc
    return value

def checked_json(value, name, limit):
    def verify(item, depth=0):
        if depth > 64:
            raise ValueError("JSON nesting exceeds 64 levels")
        if type(item) is dict:
            if any(type(key) is not str for key in item):
                raise ValueError("JSON object keys must be strings")
            for child in item.values():
                verify(child, depth+1)
        elif type(item) is list:
            for child in item:
                verify(child, depth+1)
        elif item is not None and type(item) not in (str, bool, int, float):
            raise ValueError("data must use JSON types")
    try:
        verify(value)
        data = encode(value)
    except (ValueError, TypeError, RecursionError) as exc:
        raise ValueError(f"{name} must be finite JSON-serializable data") from exc
    if len(data) > limit:
        raise ValueError(f"{name} exceeds {limit} encoded characters")
    return data


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


class LeaseLost(Exception):
    pass


class Queue:
    def __init__(self, path, clock=None):
        if str(path) in ("", ":memory:"):
            raise ValueError("Queue requires a persistent local SQLite file, not :memory: or an empty path")
        self.path = path
        self.clock = clock or (lambda: int(time.time()))
        with self.connection() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)

    def _now(self):
        now = self.clock()
        if type(now) is not int or not 0 <= now <= SQLITE_MAX_INTEGER - 3600:
            raise ValueError("clock must return nonnegative integer seconds within SQLite range")
        return now

    @contextmanager
    def connection(self):
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        try:
            yield db
        finally:
            db.close()

    @contextmanager
    def write(self):
        with self.connection() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def _event(self, db, now, job_id, kind, note):
        snapshot = dict(db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone())
        db.execute("INSERT INTO events(at,job_id,kind,note,snapshot) VALUES(?,?,?,?,?)",
                   (now, job_id, kind, note, encode(snapshot)))

    def enqueue(self, key, kind, payload, max_attempts=3, delay=0):
        checked_text(key, "key", 128)
        if kind not in ("digest","flaky","reject") or type(payload) is not dict:
            raise ValueError("supported operations: digest, flaky, reject; payload must be an object")
        if type(max_attempts) is not int or not 1 <= max_attempts <= 10 or type(delay) is not int or delay < 0:
            raise ValueError("max_attempts 1–10; delay nonnegative integer seconds")
        data = checked_json(payload, "payload", 4096)
        if kind == "flaky" and (type(payload.get("failures")) is not int or not 0 <= payload["failures"] <= 10):
            raise ValueError("flaky payload requires failures 0–10")
        with self.write() as db:
            now = self._now()
            if delay > SQLITE_MAX_INTEGER - now:
                raise ValueError('scheduled availability exceeds SQLite integer range')
            existing = db.execute("SELECT * FROM jobs WHERE key=?", (key,)).fetchone()
            if existing:
                if (existing["kind"], existing["payload"], existing["max_attempts"]) != (kind, data, max_attempts):
                    raise ValueError("idempotency key reused with a different task or attempt budget")
                self._event(db, now, existing["id"], "deduplicated", "Existing job returned")
                return existing["id"]
            job_id = db.execute("INSERT INTO jobs(key,kind,payload,state,max_attempts,available) VALUES(?,?,?,'ready',?,?)",
                                (key,kind,data,max_attempts,now+delay)).lastrowid
            self._event(db,now,job_id,"enqueued","Scheduled for "+str(now+delay))
            return job_id

    def _fail(self, db, job, now, error, expired=False):
        dead = job["attempts"] >= job["max_attempts"]
        wait = min(60, 2**(job["attempts"]-1))
        db.execute("UPDATE jobs SET state=?,available=?,lease_until=NULL,owner=NULL,error=? WHERE id=?",
                   ("dead" if dead else "ready", now if dead else now+wait, error, job["id"]))
        self._event(db, now, job["id"], "dead" if dead else ("lease_expired" if expired else "retry"),
                    error if dead else f"{error}; retry in {wait}s")

    def claim(self, owner, lease=10):
        checked_text(owner, "owner", 128)
        if type(lease) is not int or not 1 <= lease <= 3600:
            raise ValueError("lease must be 1-3600s")
        with self.write() as db:
            now = self._now()
            for job in db.execute("SELECT * FROM jobs WHERE state='running' AND lease_until<=? ORDER BY id", (now,)).fetchall():
                self._fail(db,job,now,"Lease expired",expired=True)
            job = db.execute("SELECT * FROM jobs WHERE state='ready' AND available<=? ORDER BY available,id LIMIT 1",(now,)).fetchone()
            if job is None:
                return None
            db.execute("UPDATE jobs SET state='running', attempts=attempts+1, owner=?, lease_until=? WHERE id=?",
                       (owner,now+lease,job["id"]))
            self._event(db,now,job["id"],"claimed",f"{owner} acquired attempt {job['attempts']+1} for {lease}s")
            return dict(db.execute("SELECT * FROM jobs WHERE id=?", (job["id"],)).fetchone())

    def _live_claim(self, db, job, now):
        if (type(job) is not dict or type(job.get("id")) is not int or job["id"] < 1
                or job["id"] > SQLITE_MAX_INTEGER or type(job.get("attempts")) is not int
                or not 1 <= job["attempts"] <= 10 or type(job.get("owner")) is not str
                or not job["owner"].strip()):
            raise ValueError("Invalid claim handle")
        live=db.execute("SELECT * FROM jobs WHERE id=?", (job["id"],)).fetchone()
        if not live or live["state"]!="running" or live["owner"]!=job["owner"] or live["attempts"]!=job["attempts"] or live["lease_until"]<=now:
            raise LeaseLost("Claim expired, superseded, or already completed")
        return live

    def renew(self, job, lease=10):
        """Extend the current fenced claim, never resurrect or shorten it."""
        if type(lease) is not int or not 1 <= lease <= 3600:
            raise ValueError("lease must be 1-3600s")
        with self.write() as db:
            now=self._now()
            live=self._live_claim(db,job,now)
            until=max(live["lease_until"],now+lease)
            if until>live["lease_until"]:
                db.execute("UPDATE jobs SET lease_until=? WHERE id=?",(until,job["id"]))
                self._event(db,now,job["id"],"renewed",f"Lease extended to {until}")
            return dict(db.execute("SELECT * FROM jobs WHERE id=?",(job["id"],)).fetchone())

    def finish(self, job, result=None, error=None):
        if error is not None and result is not None:
            raise ValueError("finish accepts an error or a result, not both")
        if error is None:
            encoded_result = checked_json(result, "result", 65536)
        else:
            error = checked_text(str(error), "error", 4096)
        with self.write() as db:
            now=self._now()
            live=self._live_claim(db,job,now)
            if error is not None:
                self._fail(db,live,now,str(error))
            else:
                db.execute("UPDATE jobs SET state='succeeded',result=?,error=NULL,lease_until=NULL,owner=NULL WHERE id=?",(encoded_result,job["id"]))
                self._event(db,now,job["id"],"succeeded","Result committed")

    def step(self, owner, lease=10):
        job=self.claim(owner,lease)
        if job is None:
            return None
        try:
            result=execute(job)
        except RuntimeError as exc:
            self.finish(job,error=str(exc))
        else:
            self.finish(job,result=result)
        return job["id"]

    def jobs(self):
        with self.connection() as db:
            return [dict(row) for row in db.execute("SELECT * FROM jobs ORDER BY id")]

    def events(self):
        with self.connection() as db:
            rows=[dict(row) for row in db.execute("SELECT * FROM events ORDER BY seq")]
        for row in rows:
            row["snapshot"]=json.loads(row["snapshot"])
        return rows


def execute(job):
    payload=json.loads(job["payload"])
    if job["kind"]=="reject":
        raise RuntimeError("Synthetic permanent failure")
    if job["kind"]=="flaky" and job["attempts"]<=payload["failures"]:
        raise RuntimeError("Synthetic transient failure")
    return {"sha256":hashlib.sha256(job["payload"].encode()).hexdigest()}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db",default="queue.db")
    commands=parser.add_subparsers(dest="cmd",required=True)
    enqueue=commands.add_parser("enqueue")
    enqueue.add_argument("key")
    enqueue.add_argument("kind",choices=["digest","flaky","reject"])
    enqueue.add_argument("payload",type=json.loads)
    enqueue.add_argument("--attempts",type=int,default=3)
    enqueue.add_argument("--delay",type=int,default=0)
    work=commands.add_parser("work")
    work.add_argument("--owner",default="worker-1")
    work.add_argument("--lease",type=int,default=10)
    work.add_argument("--watch",action="store_true")
    commands.add_parser("jobs")
    commands.add_parser("events")
    args=parser.parse_args()
    try:
        queue=Queue(args.db)
    except ValueError as exc:
        parser.error(str(exc))
    if args.cmd=="enqueue":
        try:
            print(queue.enqueue(args.key,args.kind,args.payload,args.attempts,args.delay))
        except ValueError as exc:
            parser.error(str(exc))
    elif args.cmd=="work":
        try:
            while True:
                job_id=None
                try:
                    job_id=queue.step(args.owner,args.lease)
                    if job_id is not None: print(f"Processed job {job_id}",flush=True)
                except LeaseLost:
                    print("Lease lost; discarded stale completion",flush=True)
                if not args.watch: break
                if job_id is None: time.sleep(0.25)
        except KeyboardInterrupt:
            return
        except ValueError as exc:
            parser.error(str(exc))
    else:
        print(json.dumps(getattr(queue,args.cmd)(),indent=2))


if __name__=="__main__":
    main()
