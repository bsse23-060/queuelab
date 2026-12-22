"""Create a deterministic, real SQLite event trace for the static UI."""
import json
import tempfile
from pathlib import Path
from queue_lab import Queue, execute

def generate():
    ticks=[0]
    with tempfile.TemporaryDirectory() as tmp:
        q=Queue(Path(tmp)/"lab.db",lambda:ticks[0])
        q.enqueue("invoice-104","digest",{"document":"demo invoice"})
        q.enqueue("mail-208","flaky",{"failures":2})
        q.enqueue("report-309","reject",{},max_attempts=2)
        q.enqueue("thumb-410","digest",{"image":"demo"},delay=2)
        q.enqueue("invoice-104","digest",{"document":"demo invoice"})
        q.step("worker-A"); q.step("worker-B"); q.step("worker-A")
        ticks[0]=1
        q.step("worker-B"); q.step("worker-A")
        ticks[0]=2
        q.claim("worker-C",lease=3)  # simulated process crash
        ticks[0]=3
        job=q.claim("worker-B",lease=2)
        ticks[0]=4
        q.renew(job,lease=3)
        q.finish(job,result=execute(job))
        ticks[0]=5
        q.claim("worker-A")  # reaps abandoned lease; nothing else ready
        ticks[0]=6
        q.step("worker-A")
        return q.events()

if __name__=="__main__":
    events=generate()
    Path(__file__).with_name("replay.js").write_text("window.QUEUE_REPLAY = "+json.dumps(events,indent=2)+";\n",encoding="utf-8")
    print(f"Generated {len(events)} transaction events")
