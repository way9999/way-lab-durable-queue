"""Fast, isolated consumer-level checks; child processes use this file as a worker."""

from contextlib import closing, contextmanager
import hashlib
import json
from pathlib import Path
import random
import sqlite3
import subprocess
import sys
import tempfile
import time

import project
from project import MAX_LEASE_SECONDS, Queue


ROOT = Path(__file__).resolve().parent


@contextmanager
def queue_clock(now):
    """Override only queue UTC; always restore it, including nested/error exits."""
    previous = project._now_us
    project._now_us = now
    try:
        yield
    finally:
        project._now_us = previous


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def wait_for(paths, processes=()):
    deadline = time.monotonic() + 8
    while not all(path.exists() for path in paths):
        for proc in processes:
            if proc.poll() is not None:
                stdout, stderr = proc.communicate()
                raise AssertionError(f"worker exited before readiness: {proc.returncode}, {stdout}, {stderr}")
        if time.monotonic() >= deadline:
            raise AssertionError("worker readiness deadline exceeded")
        time.sleep(0.005)


def wait_expired(claim):
    # Deadline itself is persisted UTC, not a duration relative to a restarted process.
    seconds = (claim["lease_until_us"] - time.time_ns() // 1_000) / 1_000_000
    if seconds > 0:
        time.sleep(seconds + 0.015)


def expect_value_error(call):
    try:
        call()
    except ValueError:
        return
    raise AssertionError("invalid input was accepted")


def child(args):
    mode, db, marker = args[:3]
    if mode == "--response-worker":
        operation, now, task, token, effects = args[3:]
        with queue_clock(lambda: int(now)), Queue(db) as queue:
            if operation == "enqueue":
                queue.enqueue({"response": ["lost", None]}, "lost-response")
            elif operation == "ack":
                require(queue.ack(int(task), int(token)), "worker ack was rejected")
            else:
                claim = queue.claim("effect-worker", 10)
                require(claim is not None, "effect worker needs a task")
                with closing(sqlite3.connect(effects)) as conn, conn:
                    conn.execute("INSERT INTO effects VALUES (?, ?)",
                                 (claim["task_id"], claim["token"]))
            # Test-only barrier: operation committed, no result sent to the caller.
            pending = Path(marker + ".tmp")
            pending.write_text("committed", encoding="utf-8")
            pending.replace(marker)
            while True:
                time.sleep(1)
    if mode == "--transaction-worker":
        operation, now, task, token = args[3:]
        with queue_clock(lambda: int(now)), Queue(db) as queue:
            queue._db.execute("PRAGMA cache_size=1")
            queue._db.execute("PRAGMA cache_spill=1")

            def before_commit(statement):
                if statement != "COMMIT":
                    return
                rows = queue._db.execute("SELECT * FROM tasks ORDER BY task_id").fetchall()
                sequence = queue._db.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()
                pending = Path(marker + ".tmp")
                pending.write_text(json.dumps([rows, sequence]), encoding="utf-8")
                pending.replace(marker)
                # SQL updates finished; COMMIT has not executed. Parent kills us.
                while True:
                    time.sleep(1)

            queue._db.set_trace_callback(before_commit)
            if operation == "enqueue":
                queue.enqueue({"new": "x" * 65536}, "new")
            elif operation == "claim":
                queue.claim("replacement", 10)
            elif operation == "reclaim_expired":
                queue.reclaim_expired()
            else:
                getattr(queue, operation)(int(task), int(token))
        raise AssertionError("transaction worker returned before termination")
    if mode == "--read-worker":
        with closing(sqlite3.connect(db, isolation_level=None)) as conn:
            conn.execute("BEGIN")
            rows = conn.execute("SELECT * FROM tasks ORDER BY task_id").fetchall()
            sequence = conn.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()
            pending = Path(marker + ".tmp")
            pending.write_text(json.dumps([rows, sequence]), encoding="utf-8")
            pending.replace(marker)
            wait_for([Path(args[3])])
            conn.execute("ROLLBACK")
        return 0
    if mode == "--lock-worker":
        with closing(sqlite3.connect(db, isolation_level=None)) as conn:
            conn.execute("BEGIN IMMEDIATE")
            Path(marker).write_text("locked", encoding="utf-8")
            wait_for([Path(args[3])])
            time.sleep(0.12)
            before_unlock = time.time_ns() // 1_000
            conn.execute("ROLLBACK")
            pending = Path(marker + ".released.tmp")
            pending.write_text(str(before_unlock), encoding="utf-8")
            pending.replace(marker + ".released")
        return 0
    with Queue(db) as queue:
        if mode == "--crash-worker":
            claim = queue.claim("doomed", 0.20)
            require(claim is not None, "crash worker needs a task")
            pending = Path(marker + ".tmp")
            pending.write_text(json.dumps(claim), encoding="utf-8")
            pending.replace(marker)
            # Parent kills this real process, never allowing ack or graceful teardown.
            while True:
                time.sleep(1)
        gate, output, worker, action = args[3:]
        Path(marker).write_text("ready", encoding="utf-8")
        wait_for([Path(gate)])
        if action == "enqueue":
            result = queue.enqueue({"shared": [1, True, None]}, "shared-key")
        elif action == "single":
            result = queue.claim(worker, 30)
        else:
            result = []
            while (claim := queue.claim(worker, 30)) is not None:
                result.append(claim)
        Path(output).write_text(json.dumps(result), encoding="utf-8")
    return 0


def race(folder, db, action, workers=6):
    folder.mkdir()
    gate = folder / "gate"
    processes = []
    markers = []
    outputs = []
    try:
        for i in range(workers):
            marker = folder / f"ready-{i}"
            output = folder / f"result-{i}.json"
            markers.append(marker)
            outputs.append(output)
            processes.append(subprocess.Popen(
                [sys.executable, str(Path(__file__).resolve()), "--race", str(db),
                 str(marker), str(gate), str(output), f"worker-{i}", action],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            ))
        wait_for(markers, processes)
        gate.write_text("start", encoding="utf-8")
        for proc in processes:
            stdout, stderr = proc.communicate(timeout=10)
            require(proc.returncode == 0, f"worker failed: {stdout}\n{stderr}")
        return [json.loads(path.read_text(encoding="utf-8")) for path in outputs]
    finally:
        for proc in processes:
            if proc.poll() is None:
                proc.kill()
            proc.communicate(timeout=5)


def basic(folder):
    db = folder / "basic.db"
    with Queue(db) as queue:
        require(queue.claim("empty", 1) is None, "empty queue must return None")
        first = queue.enqueue({"z": [1, True, None], "a": "中文"}, "first")
        require(queue.enqueue({"a": "中文", "z": [1, True, None]}, "first") == first,
                "object key order must not create another task")
        expect_value_error(lambda: queue.enqueue({"different": 1}, "first"))
        second = queue.enqueue(None, "second")
        before = time.time_ns() // 1_000
        claim = queue.claim("worker-a", 10)
        after = time.time_ns() // 1_000
        require(claim["task_id"] == first and claim["payload"]["a"] == "中文", "claim payload/FIFO")
        require(before + 10_000_000 <= claim["lease_until_us"] <= after + 10_000_000,
                "lease must be absolute UTC microseconds")
        require(not queue.ack(first, claim["token"] + 1), "wrong token accepted")
        require(not queue.nack(second, claim["token"]), "wrong task accepted")
        require(queue.nack(first, claim["token"]), "current nack rejected")
        require(not queue.ack(first, claim["token"]), "nacked token accepted")
        next_claim = queue.claim("worker-b", 10)
        require(next_claim["task_id"] == first and next_claim["token"] > claim["token"],
                "nack/reclaim must advance fencing token")
        require(not queue.ack(first, claim["token"]), "old token accepted after new claim")
        require(queue.ack(first, next_claim["token"]), "ack rejected")
        require(not queue.ack(first, next_claim["token"]), "ack must not repeat")
        require(not queue.nack(first, next_claim["token"]), "completed task nacked")
    with Queue(db) as queue:
        require(queue.enqueue({"a": "中文", "z": [1, True, None]}, "first") == first,
                "completed idempotency key lost on restart")
        claim = queue.claim("restart", 10)
        require(claim["task_id"] == second and claim["payload"] is None, "restart lost pending task")
        require(queue.ack(second, claim["token"]), "restart ack rejected")
        require(queue.claim("empty", 1) is None, "done tasks redelivered")
        require(queue.reclaim_expired() == 0, "unexpired/done tasks reclaimed")
    with closing(sqlite3.connect(db)) as conn:
        require(conn.execute("PRAGMA integrity_check").fetchone() == ("ok",), "SQLite integrity")
    return {"completed_tasks": 2, "integrity_check": "ok"}


def expiration(folder):
    db = folder / "expiry.db"
    now = [1_700_000_000_000_000]
    with queue_clock(lambda: now[0]), Queue(db) as queue:
        task = queue.enqueue(["retry"], "expiry")
        old = queue.claim("old", 0.04)
        require(queue.reclaim_expired() == 0, "live lease reclaimed")
        now[0] = old["lease_until_us"]
        require(not queue.ack(task, old["token"]), "expired ack accepted before reclaim")
        require(not queue.nack(task, old["token"]), "expired nack accepted before reclaim")
        require(queue.reclaim_expired() == 1, "explicit reclaim did not release lease")
        require(queue.reclaim_expired() == 0, "reclaim counted twice")
        current = queue.claim("new", 0.04)
        require(current["token"] > old["token"], "token reset after reclaim")
        require(not queue.ack(task, old["token"]), "stale ack changed current owner")
        require(not queue.nack(task, old["token"]), "stale nack changed current owner")
        now[0] = current["lease_until_us"]
        automatic = queue.claim("automatic", 10)
        require(automatic["task_id"] == task and automatic["token"] > current["token"],
                "claim did not automatically reclaim expired lease")
        require(not queue.ack(task, current["token"]), "expired owner fenced incorrectly")
        require(queue.ack(task, automatic["token"]), "current owner cannot ack")
    return {"deliveries": 3, "expired_and_stale_mutations_rejected": True}


def crash_restart(folder):
    db = folder / "crash.db"
    marker = folder / "crash-claim.json"
    with Queue(db) as queue:
        task = queue.enqueue({"recover": True}, "crash")
    proc = subprocess.Popen(
        [sys.executable, str(Path(__file__).resolve()), "--crash-worker", str(db), str(marker)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        wait_for([marker], [proc])
        claimed = json.loads(marker.read_text(encoding="utf-8"))
        proc.kill()
        stdout, stderr = proc.communicate(timeout=5)
        require(proc.returncode != 0, f"worker not forcibly terminated: {stdout} {stderr}")
        # New connection after actual termination: durable ownership still exists.
        with Queue(db) as queue:
            with closing(sqlite3.connect(db)) as conn:
                row = conn.execute("SELECT state, token, lease_until_us FROM tasks WHERE task_id = ?",
                                   (task,)).fetchone()
            require(row == ("leased", claimed["token"], claimed["lease_until_us"]),
                    "claim did not survive process death")
            wait_expired(claimed)
            recovered = queue.claim("survivor", 10)
            require(recovered["task_id"] == task and recovered["payload"] == {"recover": True},
                    "killed worker's task was lost")
            require(recovered["token"] > claimed["token"], "recovery token did not increase")
            require(not queue.ack(task, claimed["token"]), "killed worker's token remains valid")
            require(queue.ack(task, recovered["token"]), "recovered ack rejected")
        return {"worker_exit_code": proc.returncode, "redelivered_after_kill": True}
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.communicate(timeout=5)


def concurrency(folder):
    single_db = folder / "single.db"
    with Queue(single_db) as queue:
        task = queue.enqueue("single", "single")
    results = race(folder / "single-race", single_db, "single")
    claims = [item for item in results if item is not None]
    require(len(claims) == 1 and claims[0]["task_id"] == task,
            "concurrent claim produced more than one owner")
    db = folder / "many.db"
    with Queue(db) as queue:
        ids = {queue.enqueue({"n": i}, f"many-{i}") for i in range(24)}
    results = race(folder / "many-race", db, "drain")
    claims = [claim for batch in results for claim in batch]
    require(len(claims) == len(ids) and {item["task_id"] for item in claims} == ids,
            "concurrent drain duplicated or lost a task")
    with Queue(db) as queue:
        for claim in claims:
            require(queue.ack(claim["task_id"], claim["token"]), "concurrent claim cannot ack")
        require(queue.claim("empty", 1) is None, "drained task redelivered")
    duplicate_db = folder / "duplicate.db"
    # No parent creates this database: exercise simultaneous first-open too.
    duplicates = race(folder / "duplicate-race", duplicate_db, "enqueue")
    require(len(set(duplicates)) == 1, "concurrent idempotency created multiple IDs")
    with Queue(duplicate_db) as queue:
        claim = queue.claim("consumer", 10)
        require(claim["task_id"] == duplicates[0], "duplicate enqueue did not persist")
        require(queue.claim("other", 10) is None, "duplicate enqueue created multiple tasks")
        require(queue.ack(claim["task_id"], claim["token"]), "duplicate task ack")
    return {"processes_per_race": 6, "single_task_winners": 1,
            "distinct_concurrent_claims": 24, "concurrent_enqueue_ids": len(set(duplicates))}


def lock_contention(folder):
    db = folder / "locked.db"
    measurements = {}
    with Queue(db) as queue:
        task = queue.enqueue({"locked": True}, "locked")
        for scenario in ("wait", "timeout"):
            marker = folder / f"{scenario}-locked"
            gate = folder / f"{scenario}-release"
            released = Path(str(marker) + ".released")
            proc = subprocess.Popen(
                [sys.executable, str(ROOT / "selfcheck.py"), "--lock-worker",
                 str(db), str(marker), str(gate)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            try:
                wait_for([marker], [proc])
                if scenario == "wait":
                    # Release only after this connection actually attempts BEGIN.
                    def attempted(sql):
                        if sql == "BEGIN IMMEDIATE":
                            gate.write_text("attempted", encoding="utf-8")
                    queue._db.set_trace_callback(attempted)
                    start = time.perf_counter()
                    claim = queue.claim("waiter", 10)
                    elapsed = time.perf_counter() - start
                    queue._db.set_trace_callback(None)
                    wait_for([released])
                    lower_bound = int(released.read_text(encoding="utf-8"))
                    require(claim["task_id"] == task and claim["token"] == 1,
                            "waiting claim lost task or changed token twice")
                    require(claim["lease_until_us"] >= lower_bound + 10_000_000,
                            "write-lock wait consumed the lease")
                    require(elapsed >= 0.10, "claim did not wait for the real writer")
                    require(queue.nack(task, claim["token"]), "waiting owner cannot nack")
                    measurements["claim_wait_seconds"] = round(elapsed, 6)
                else:
                    # Shorten only the test connection's timeout, not the public default.
                    queue._db.execute("PRAGMA busy_timeout=30")
                    start = time.perf_counter()
                    try:
                        queue.claim("blocked", 10)
                    except sqlite3.OperationalError as exc:
                        require(exc.sqlite_errorcode == sqlite3.SQLITE_BUSY, "unexpected lock failure")
                    else:
                        raise AssertionError("claim ignored a held write lock")
                    measurements["busy_timeout_seconds"] = round(time.perf_counter() - start, 6)
                    require(not queue._db.in_transaction, "timeout left an open transaction")
                    gate.write_text("release", encoding="utf-8")
                    wait_for([released])
                    queue._db.execute("PRAGMA busy_timeout=5000")
                    claim = queue.claim("after-timeout", 10)
                    require(claim["task_id"] == task and claim["token"] == 2,
                            "failed claim mutated ownership or poisoned the connection")
                    require(queue.ack(task, claim["token"]), "post-timeout ack rejected")
                stdout, stderr = proc.communicate(timeout=5)
                require(proc.returncode == 0, f"lock holder failed: {stdout} {stderr}")
            finally:
                queue._db.set_trace_callback(None)
                if proc.poll() is None:
                    proc.kill()
                proc.communicate(timeout=5)
        require(queue.claim("empty", 1) is None, "lock recovery duplicated task")
    return {**measurements, "lease_sampled_after_lock": True, "connection_recovered": True}


def clock_jumps(folder):
    base = 1_700_000_000_000_000
    day = 86_400_000_000
    now = base
    # Inject only the queue clock, not system time or monotonic test deadlines.
    with queue_clock(lambda: now):
        with Queue(folder / "clock-forward.db") as queue:
            task = queue.enqueue("forward", "forward")
            old = queue.claim("old", 10)
            require(old["lease_until_us"] == base + 10_000_000, "injected UTC deadline")
            now = base + day
            require(not queue.ack(task, old["token"]) and not queue.nack(task, old["token"]),
                    "forward jump did not expire ownership")
            require(queue.reclaim_expired() == 1, "forward jump did not reclaim")
            now = base - day
            require(not queue.ack(task, old["token"]) and not queue.nack(task, old["token"]),
                    "rollback revived an explicitly reclaimed lease")
            current = queue.claim("new", 10)
            require(current["token"] == old["token"] + 1, "clock jump reset fencing")
            require(not queue.ack(task, old["token"]), "rollback bypassed new owner fencing")
            require(queue.ack(task, current["token"]), "new owner ack after rollback")
        now = base
        db = folder / "clock-backward.db"
        with Queue(db) as queue:
            task = queue.enqueue("backward", "backward")
            old = queue.claim("owner", 10)
        now = base - day
        with Queue(db) as queue:
            require(queue.reclaim_expired() == 0 and queue.claim("other", 10) is None,
                    "backward jump must delay reclamation even after restart")
            now = old["lease_until_us"] - 1
            require(queue.reclaim_expired() == 0, "deadline minus one microsecond reclaimed")
            now += 1
            require(not queue.ack(task, old["token"]) and not queue.nack(task, old["token"]),
                    "ownership must be rejected at the exact deadline")
            # Rejection does not revoke state; record rollback revival as a limitation.
            now -= 1
            accepted_after_rollback = queue.ack(task, old["token"])
            require(accepted_after_rollback, "current-wall-clock contract changed")
    return {"forward_jump_us": day, "backward_jump_us": -day,
            "exact_deadline_rejected": True, "restart_preserves_deadline": True,
            "unreclaimed_ack_after_clock_rollback": accepted_after_rollback,
            "reclaimed_and_replaced_tokens_remain_fenced": True}


def malformed(folder):
    db = folder / "invalid.db"
    cyclic = []
    cyclic.append(cyclic)
    bad_payloads = [float("nan"), float("inf"), {1: "not a JSON key"},
                    {"nested": [float("-inf")]}, {"set"}, b"bytes", (1, 2), cyclic,
                    "\ud800", "\udfff", "\ud83d\ude00",
                    {"nested": ["\ud83d\ude00"]}, {"\ud83d\ude00": "bad"},
                    {"\U0001f600": "astral", "\ud83d\ude00": "pair"},
                    {"nested": [{"\ud800": "bad"}]}]
    with Queue(db) as queue:
        for i, payload in enumerate(bad_payloads):
            expect_value_error(lambda p=payload, i=i: queue.enqueue(p, f"bad-{i}"))
        for key in (None, "", " ", 1, "\ud800"):
            expect_value_error(lambda key=key: queue.enqueue({}, key))
        for lease in (0, -1, True, "1", None, float("nan"), float("inf"), MAX_LEASE_SECONDS + 1):
            expect_value_error(lambda lease=lease: queue.claim("worker", lease))
        for worker in ("", " ", None, 1, "\ud800"):
            expect_value_error(lambda worker=worker: queue.claim(worker, 1))
        for method in (queue.ack, queue.nack):
            for value in (True, 0, -1, 1.0, "1", 2**63):
                expect_value_error(lambda method=method, value=value: method(value, 1))
                expect_value_error(lambda method=method, value=value: method(1, value))
        require(queue.claim("empty", 1) is None, "malformed payload left a task behind")
        # Failed requests must not poison the transaction/connection.
        task = queue.enqueue({"valid": [1, 2.5, False, None]}, "valid")
        claim = queue.claim("worker", 10)
        require(claim["task_id"] == task and queue.ack(task, claim["token"]),
                "connection unusable after validation failure")
        # A valid scalar must neither collide with an explicit surrogate pair nor
        # lose astral object keys on persistence/restart.
        scalar = queue.enqueue("\U0001f600", "unicode-scalar")
        expect_value_error(lambda: queue.enqueue("\ud83d\ude00", "unicode-scalar"))
        payload = {"\U0001f600": ["\U0001f600", "", "中文"]}
        nested = queue.enqueue(payload, "unicode-nested")
    with Queue(db) as queue:
        require(queue.enqueue("\U0001f600", "unicode-scalar") == scalar,
                "Unicode idempotency lost after restart")
        for task_id, expected in ((scalar, "\U0001f600"), (nested, payload)):
            claim = queue.claim("unicode", 10)
            require(claim["task_id"] == task_id and claim["payload"] == expected,
                    "Unicode payload changed across persistence")
            require(queue.ack(task_id, claim["token"]), "Unicode payload ack rejected")
        require(queue.claim("empty", 1) is None, "rejected Unicode payload was persisted")
    return {"invalid_payload_shapes": len(bad_payloads), "validation_rollback": "ok"}


def cli(folder):
    db = folder / "cli.db"

    def invoke(request, code=0):
        proc = subprocess.run([sys.executable, str(ROOT / "project.py"), str(db)],
                              input=request, capture_output=True, text=True, timeout=5)
        require(proc.returncode == code, f"CLI exit {proc.returncode}: {proc.stdout} {proc.stderr}")
        require(not proc.stderr, f"CLI emitted unexpected stderr: {proc.stderr}")
        response = json.loads(proc.stdout)
        require(response["ok"] == (code == 0), "CLI envelope disagrees with exit code")
        return response

    invalid = ["{", "[]", '{"op":"enqueue","payload":NaN,"idempotency_key":"bad"}',
               '{"op":"enqueue","payload":1e999,"idempotency_key":"bad"}',
               '{"op":"enqueue","payload":{"x":1,"x":2},"idempotency_key":"bad"}',
               '{"op":"enqueue","payload":null}', '{"op":[]}',
               '{"op":"claim","worker":"x","lease_seconds":true}',
               '{"op":"reclaim_expired","unexpected":1}', '{"op":"missing"}',
               r'{"op":"enqueue","payload":"\ud800","idempotency_key":"bad"}',
               r'{"op":"enqueue","payload":{"nested":[{"\udfff":1}]},"idempotency_key":"bad"}',
               r'{"op":"enqueue","payload":{"\ud83d\ude00":1,"\ud83d\ude00":2},"idempotency_key":"bad"}']
    for request in invalid:
        invoke(request, 2)
    unicode_task = invoke(r'{"op":"enqueue","payload":"\ud83d\ude00","idempotency_key":"unicode"}')["result"]
    require(invoke(json.dumps({"op": "enqueue", "payload": "\U0001f600",
                                "idempotency_key": "unicode"}))["result"]
            == unicode_task, "CLI escaped Unicode idempotency")
    unicode_claim = invoke('{"op":"claim","worker":"unicode","lease_seconds":10}')["result"]
    require(unicode_claim["task_id"] == unicode_task and unicode_claim["payload"] == "\U0001f600",
            "CLI valid surrogate escape pair did not decode to a Unicode scalar")
    require(invoke(json.dumps({"op": "ack", "task_id": unicode_task,
                               "token": unicode_claim["token"]}))["result"], "CLI Unicode ack")
    enqueue = '{"op":"enqueue","payload":{"cli":true},"idempotency_key":"cli"}'
    task = invoke(enqueue)["result"]
    require(invoke(enqueue)["result"] == task, "CLI duplicate enqueue")
    invoke('{"op":"enqueue","payload":false,"idempotency_key":"cli"}', 2)
    claim = invoke('{"op":"claim","worker":"cli","lease_seconds":10}')["result"]
    require(claim["task_id"] == task and claim["payload"] == {"cli": True}, "CLI payload roundtrip")
    require(invoke(json.dumps({"op": "nack", "task_id": task, "token": claim["token"]}))["result"],
            "CLI nack rejected")
    new = invoke('{"op":"claim","worker":"cli2","lease_seconds":10}')["result"]
    require(new["token"] > claim["token"], "CLI fencing token did not advance")
    require(not invoke(json.dumps({"op": "ack", "task_id": task, "token": claim["token"]}))["result"],
            "CLI accepted stale token")
    require(invoke(json.dumps({"op": "ack", "task_id": task, "token": new["token"]}))["result"],
            "CLI ack rejected")
    require(invoke('{"op":"claim","worker":"empty","lease_seconds":1}')["result"] is None,
            "CLI empty claim must return null")
    require(invoke('{"op":"reclaim_expired"}')["result"] == 0, "CLI reclaim count")
    return {"malformed_requests_rejected": len(invalid), "all_operations": "ok"}


class QueueOracle:
    """Small in-memory specification: no SQL, production helpers or real clock."""

    def __init__(self):
        self.tasks = []
        self.keys = {}

    @staticmethod
    def identity(value):
        # Type tags distinguish bool/int, int/float and signed zero independently
        # of the queue's canonical JSON encoder. Only valid JSON enters this model.
        if type(value) is dict:
            return (dict, tuple(sorted((key, QueueOracle.identity(item))
                                      for key, item in value.items())))
        if type(value) is list:
            return (list, tuple(QueueOracle.identity(item) for item in value))
        if type(value) is float:
            return (float, repr(value))
        return (type(value), value)

    def apply(self, op, args, now):
        if op == "enqueue":
            payload, key = args
            if key in self.keys:
                task = self.keys[key]
                if self.identity(payload) != self.identity(task["payload"]):
                    raise ValueError("conflicting key")
                return task["task_id"]
            task = {"task_id": len(self.tasks) + 1, "payload": payload,
                    "state": "pending", "token": 0, "deadline": None}
            self.tasks.append(task)
            self.keys[key] = task
            return task["task_id"]
        if op in ("claim", "reclaim_expired"):
            expired = [task for task in self.tasks
                       if task["state"] == "leased" and now >= task["deadline"]]
            for task in expired:
                task.update(state="pending", deadline=None)
            if op == "reclaim_expired":
                return len(expired)
            # Durations are a deliberately small, exactly specified test alphabet.
            durations = {0.000001: 1, 0.25: 250_000, 1: 1_000_000, 3: 3_000_000}
            for task in self.tasks:
                if task["state"] == "pending":
                    task.update(state="leased", token=task["token"] + 1,
                                deadline=now + durations[args[1]])
                    return {"task_id": task["task_id"], "payload": task["payload"],
                            "token": task["token"], "lease_until_us": task["deadline"]}
            return None
        task_id, token = args
        for task in self.tasks:
            if (task["task_id"] == task_id and task["state"] == "leased"
                    and task["token"] == token and now < task["deadline"]):
                task.update(state="done" if op == "ack" else "pending", deadline=None)
                return True
        return False


def state_machine(folder):
    seed = 720261213
    counts = {"operations": 0, "restarts": 0, "conflicts": 0, "claims": 0}
    for trace_number in range(6):
        rng = random.Random(seed + trace_number)
        oracle = QueueOracle()
        now = 1_700_000_000_000_000
        db = folder / f"model-{trace_number}.db"
        queue = Queue(db)
        history = []
        trace = []

        def step(op, *args):
            nonlocal queue, now
            trace.append((now, op, args))
            def fail(message):
                raise AssertionError(f"{message}: seed={seed + trace_number}, trace={trace!r}")
            if op == "restart":
                queue.close()
                queue = Queue(db)
                counts["restarts"] += 1
                return None
            if op == "advance":
                now += args[0]
                return None
            counts["operations"] += 1
            try:
                expected = oracle.apply(op, args, now)
            except ValueError:
                try:
                    queue.enqueue(*args)
                except ValueError:
                    counts["conflicts"] += 1
                    return None
                fail("enqueue conflict accepted")
            actual = getattr(queue, op)(*args)
            if QueueOracle.identity(actual) != QueueOracle.identity(expected):
                fail(f"model expected {expected!r}, got {actual!r}")
            if op == "claim" and expected is not None:
                history.append(expected)
                counts["claims"] += 1
            return expected

        with queue_clock(lambda: now):
            try:
                step("claim", "empty", 1)
                first = step("enqueue", {"b": [True, None], "a": "中文"}, "a")
                step("enqueue", {"a": "中文", "b": [True, None]}, "a")
                step("enqueue", {"a": False}, "a")
                second = step("enqueue", None, "b")
                old = step("claim", "old", 1)
                step("advance", 999_999)
                step("reclaim_expired")
                step("ack", first, old["token"] + 1)
                step("restart")
                step("advance", 1)
                step("ack", first, old["token"])
                step("nack", first, old["token"])
                current = step("claim", "replacement", 1)
                step("ack", first, old["token"])
                step("nack", first, current["token"])
                current = step("claim", "retry", 1)
                step("ack", first, current["token"])
                step("ack", first, current["token"])
                step("restart")
                step("enqueue", {"a": "中文", "b": [True, None]}, "a")
                step("enqueue", 0, "a")
                current = step("claim", "second", 0.000001)
                require(current["task_id"] == second, "model trace lost second task")
                step("advance", 1)
                step("reclaim_expired")
                step("reclaim_expired")
                step("ack", second, current["token"])
                # Canonical equality must not collapse Python-equal JSON numbers.
                for key, value, conflict in (("int", 1, 1.0), ("zero", 0.0, -0.0),
                                             ("bool", True, 1)):
                    step("enqueue", value, key)
                    step("enqueue", conflict, key)
                for _ in range(40):
                    action = rng.randrange(8)
                    if action == 0:
                        key = rng.choice(("x", "y", "z"))
                        step("enqueue", rng.choice((None, False, [1, "é"], {"n": 2})), key)
                    elif action <= 2:
                        step("claim", f"worker-{rng.randrange(3)}",
                             rng.choice((0.000001, 0.25, 1, 3)))
                    elif action <= 4:
                        owner = rng.choice(history)
                        step("ack" if action == 3 else "nack", owner["task_id"],
                             owner["token"] + rng.choice((0, 0, 1)))
                    elif action == 5:
                        step("advance", rng.choice((-1_000_000, 1, 250_000, 4_000_000)))
                    elif action == 6:
                        step("reclaim_expired")
                    else:
                        step("restart")
                step("ack", 999, 1)
                step("nack", 999, 1)
                step("advance", 100_000_000)
                step("restart")
                # Consumer-visible final drain exposes lost/extra tasks or bad state
                # even if an erroneous mutation initially returned the right value.
                while (owner := step("claim", "final", 3)) is not None:
                    step("ack", owner["task_id"], owner["token"])
                step("restart")
                for key, task in oracle.keys.items():
                    step("enqueue", task["payload"], key)
                step("claim", "done", 1)
            finally:
                queue.close()
    return {"seed": seed, "traces": 6, "random_steps_per_trace": 40, **counts,
            "oracle": "independent in-memory state machine; synthetic valid JSON"}


def input_hashes():
    manifest = ROOT / "input_hashes.json"
    if not manifest.exists():
        return {"scope": "standalone release; no private manifest or corpus required"}
    hashes = json.loads(manifest.read_text(encoding="utf-8"))
    require(type(hashes) is dict, "input_hashes.json must be an object")
    # Each entry is a workspace-relative filename -> SHA-256 hex digest.
    for name, expected in hashes.items():
        path = (ROOT / name).resolve()
        require(path.is_relative_to(ROOT), "input hash path escapes workspace")
        actual = hashlib.sha256(path.read_bytes()).hexdigest()
        require(actual == expected, f"input hash mismatch: {name}")
    data = ROOT / "data"
    present = {path.relative_to(ROOT).as_posix() for path in data.rglob("*") if path.is_file()}
    listed = {Path(name).as_posix() for name in hashes if Path(name).parts[:1] == ("data",)}
    require(present == listed, "data files missing from input manifest")
    return {"verified_files": len(hashes), "data_files": len(present), "manifest_sha256":
            hashlib.sha256(manifest.read_bytes()).hexdigest()}


def commit_contention(folder):
    """A real shared reader permits BEGIN/UPDATE but prevents COMMIT in DELETE mode."""
    base = 1_700_000_000_000_000
    results = {}
    for operation in ("enqueue", "claim", "ack", "nack", "reclaim_expired"):
        db = folder / f"commit-{operation}.db"
        marker = folder / f"commit-{operation}-reader"
        gate = folder / f"commit-{operation}-release"
        now = [base]
        with queue_clock(lambda: now[0]), Queue(db) as queue:
            task = queue.enqueue({"commit": operation}, "original")
            owner = None
            if operation != "enqueue":
                owner = queue.claim("original", 10)
            if operation in ("claim", "reclaim_expired"):
                now[0] = owner["lease_until_us"]
            if operation == "enqueue":
                attempt = lambda: queue.enqueue({"new": True}, "new")
            elif operation == "claim":
                attempt = lambda: queue.claim("replacement", 10)
            elif operation == "reclaim_expired":
                attempt = queue.reclaim_expired
            else:
                attempt = lambda: getattr(queue, operation)(task, owner["token"])
            proc = subprocess.Popen(
                [sys.executable, "-B", str(ROOT / "selfcheck.py"), "--read-worker",
                 str(db), str(marker), str(gate)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            statements = []
            try:
                wait_for([marker], [proc])
                before = json.loads(marker.read_text(encoding="utf-8"))
                require(queue._db.execute("PRAGMA journal_mode").fetchone()[0] == "delete",
                        "COMMIT contention requires rollback journal")
                queue._db.execute("PRAGMA busy_timeout=30")
                queue._db.set_trace_callback(statements.append)
                start = time.perf_counter()
                try:
                    attempt()
                except sqlite3.OperationalError as exc:
                    require(exc.sqlite_errorcode == sqlite3.SQLITE_BUSY,
                            f"{operation}: unexpected COMMIT failure")
                else:
                    raise AssertionError(f"{operation}: returned success before blocked COMMIT")
                elapsed = time.perf_counter() - start
                queue._db.set_trace_callback(None)
                require("COMMIT" in statements and "ROLLBACK" in statements,
                        f"{operation}: did not exercise COMMIT failure and rollback")
                require(not queue._db.in_transaction, f"{operation}: transaction leaked")
                gate.write_text("release", encoding="utf-8")
                stdout, stderr = proc.communicate(timeout=5)
                require(proc.returncode == 0, f"reader failed: {stdout} {stderr}")
                with closing(sqlite3.connect(db)) as observer:
                    after = [observer.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                             observer.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()]
                    require(json.loads(json.dumps(after)) == before,
                            f"{operation}: failed COMMIT persisted state or consumed an ID/token")
                queue._db.execute("PRAGMA busy_timeout=5000")
                retried = attempt()
                if operation == "enqueue":
                    require(retried == task + 1, "rolled-back enqueue consumed an ID")
                    require(queue.enqueue({"new": True}, "new") == retried,
                            "enqueue retry lost idempotency")
                    for expected in (task, retried):
                        claim = queue.claim("drain", 10)
                        require(claim["task_id"] == expected and claim["token"] == 1,
                                "enqueue rollback/retry changed FIFO or duplicated delivery")
                        require(queue.ack(expected, claim["token"]), "drain ack rejected")
                elif operation == "ack":
                    require(retried is True and not queue.ack(task, owner["token"]),
                            "ack retry did not complete original ownership exactly once")
                else:
                    if operation == "nack":
                        require(retried is True, "nack retry rejected original ownership")
                    elif operation == "reclaim_expired":
                        require(type(retried) is int and retried == 1
                                and queue.reclaim_expired() == 0, "reclaim retry lost expired lease")
                    claim = retried if operation == "claim" else queue.claim("retry", 10)
                    require(claim["task_id"] == task and claim["token"] == owner["token"] + 1,
                            f"{operation}: failed COMMIT consumed fencing generation")
                    require(not queue.ack(task, owner["token"])
                            and not queue.nack(task, owner["token"]), "stale owner was revived")
                    require(queue.ack(task, claim["token"]), "retry owner could not ack")
                require(queue.claim("empty", 10) is None, "COMMIT recovery duplicated work")
                results[operation] = {"busy_seconds": round(elapsed, 6),
                                      "rollback_snapshot_unchanged": True, "same_connection_retry": True}
            finally:
                queue._db.set_trace_callback(None)
                if proc.poll() is None:
                    proc.kill()
                proc.communicate(timeout=5)
        with Queue(db) as restarted:
            require(restarted.enqueue({"commit": operation}, "original") == task,
                    "restart lost original idempotency key")
            if operation == "enqueue":
                require(restarted.enqueue({"new": True}, "new") == retried,
                        "restart lost retried enqueue key")
            require(restarted.claim("restart-empty", 10) is None, "restart resurrected completed task")
    return {"operations": results, "shared_reader_processes": len(results),
            "scope": "30ms test timeout; persisted rows and sequence, API retry and restart"}


def transaction_crash(folder):
    """Kill writers after dirty pages spill, before COMMIT; recover hot journals."""
    results = {}
    for operation in ("enqueue", "claim", "ack", "nack", "reclaim_expired"):
        db, marker = folder / f"kill-{operation}.db", folder / f"kill-{operation}.json"
        now = 1_700_000_000_000_000
        payload = {"original": "x" * 65536}
        with queue_clock(lambda: now), Queue(db) as queue:
            task = queue.enqueue(payload, "original")
            owner = None if operation == "enqueue" else queue.claim("original", 10)
            if operation in ("claim", "reclaim_expired"):
                now = owner["lease_until_us"]

        def snapshot():
            with closing(sqlite3.connect(db)) as conn:
                rows = conn.execute("SELECT * FROM tasks ORDER BY task_id").fetchall()
                sequence = conn.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()
                require(conn.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                        f"{operation}: SQLite integrity failed")
                return json.loads(json.dumps([rows, sequence]))

        before = snapshot()
        disk_before = hashlib.sha256(db.read_bytes()).hexdigest()
        proc = subprocess.Popen(
            [sys.executable, "-B", str(ROOT / "selfcheck.py"), "--transaction-worker",
             str(db), str(marker), operation, str(now), str(task),
             str(owner["token"] if owner else 0)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            wait_for([marker], [proc])
            require(json.loads(marker.read_text(encoding="utf-8")) != before,
                    f"{operation}: no uncommitted mutation")
            proc.kill()
            stdout, stderr = proc.communicate(timeout=5)
            require(proc.returncode != 0, f"writer not killed: {stdout} {stderr}")
            with Path(str(db) + "-journal").open("rb") as stream:
                require(stream.read(8) == bytes.fromhex("d9d505f920a163d7"),
                        f"{operation}: no valid hot journal header")
            require(hashlib.sha256(db.read_bytes()).hexdigest() != disk_before,
                    f"{operation}: dirty pages never reached database file")
            require(snapshot() == before, f"{operation}: recovery lost rows, ID, token or owner")
            with queue_clock(lambda: now), Queue(db) as queue:
                require(queue.enqueue(payload, "original") == task, "original key lost")
                expect_value_error(lambda: queue.enqueue({"different": True}, "original"))
                if operation == "enqueue":
                    new = queue.enqueue({"new": "x" * 65536}, "new")
                    require(new == task + 1, "killed enqueue consumed ID/key")
                    require(queue.enqueue({"new": "x" * 65536}, "new") == new,
                            "retried enqueue duplicated")
                    for expected in (task, new):
                        claim = queue.claim("drain", 10)
                        require(claim["task_id"] == expected and claim["token"] == 1,
                                "killed enqueue changed FIFO/token")
                        require(queue.ack(expected, claim["token"]), "drain ack rejected")
                elif operation == "ack":
                    require(queue.ack(task, owner["token"]), "killed ack lost ownership")
                else:
                    if operation == "nack":
                        require(queue.nack(task, owner["token"]), "killed nack lost ownership")
                    if operation == "reclaim_expired":
                        require(queue.reclaim_expired() == 1 and queue.reclaim_expired() == 0,
                                "killed reclaim lost expired lease/count")
                    claim = queue.claim("retry", 10)
                    require(claim["task_id"] == task and claim["payload"] == payload
                            and claim["token"] == owner["token"] + 1,
                            "killed transaction lost payload or consumed token")
                    require(not queue.ack(task, owner["token"])
                            and not queue.nack(task, owner["token"]), "old token accepted")
                    require(queue.ack(task, claim["token"]), "recovered owner ack rejected")
                require(queue.claim("empty", 10) is None, "crash duplicated work")
            with Queue(db) as restarted:
                require(restarted.enqueue(payload, "original") == task, "restart lost key")
                require(restarted.claim("restart", 10) is None, "restart resurrected work")
            results[operation] = {"worker_exit_code": proc.returncode, "hot_journal": True,
                                  "dirty_database_pages": True, "snapshot_restored": True,
                                  "retry_and_restart": True}
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.communicate(timeout=5)
    return {"operations": results, "scope": "five pre-COMMIT kills; DELETE journal; not power loss"}


def lost_response(folder):
    """Kill after commit but before response; external storage is deliberately separate."""
    base = 1_700_000_000_000_000
    payload = {"response": ["lost", None]}
    exits = {}

    def terminate(operation, db, task=0, token=0, effects="unused"):
        marker = folder / f"response-{operation}.ready"
        proc = subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), "--response-worker",
             str(db), str(marker), operation, str(base), str(task), str(token), str(effects)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            wait_for([marker], [proc])
            require(marker.read_text(encoding="utf-8") == "committed", "missing commit barrier")
            proc.kill()
            stdout, stderr = proc.communicate(timeout=5)
            require(proc.returncode != 0, "response worker exited normally")
            require(stdout == "" and stderr == "", f"unexpected worker response: {stdout} {stderr}")
            exits[operation] = proc.returncode
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.communicate(timeout=5)

    db = folder / "response-enqueue.db"
    terminate("enqueue", db)
    with closing(sqlite3.connect(db)) as conn:
        rows = conn.execute("SELECT task_id, state, token FROM tasks").fetchall()
    require(rows == [(1, "pending", 0)], "enqueue commit lost or duplicated before retry")
    with queue_clock(lambda: base), Queue(db) as queue:
        require(queue.enqueue(payload, "lost-response") == 1, "lost enqueue response changed ID")
        expect_value_error(lambda: queue.enqueue({"changed": True}, "lost-response"))
        claimed = queue.claim("enqueue-retry", 10)
        require(claimed == {"task_id": 1, "payload": payload, "token": 1,
                            "lease_until_us": base + 10_000_000}, "retried enqueue corrupted task")
        require(queue.ack(1, 1), "enqueue retry task could not finish")
        require(queue.claim("empty", 10) is None, "enqueue retry created another delivery")

    db = folder / "response-ack.db"
    with queue_clock(lambda: base), Queue(db) as queue:
        task = queue.enqueue(payload, "lost-response")
        claim = queue.claim("ack-worker", 10)
    terminate("ack", db, task, claim["token"])
    with closing(sqlite3.connect(db)) as conn:
        require(conn.execute("SELECT state, token FROM tasks").fetchall() == [("done", 1)],
                "ack did not commit before lost response")
    with queue_clock(lambda: base + 10_000_000), Queue(db) as queue:
        require(queue.ack(task, claim["token"]) is False, "repeated ack must report no transition")
        require(queue.nack(task, claim["token"]) is False, "done task was requeued")
        require(queue.reclaim_expired() == 0, "done ack was reclaimed")
        require(queue.enqueue(payload, "lost-response") == task, "done key was lost")
        require(queue.claim("restart", 10) is None, "committed ack was redelivered")

    db = folder / "response-effect.db"
    effects = folder / "external-effects.db"
    with closing(sqlite3.connect(effects)) as conn, conn:
        conn.execute("CREATE TABLE effects(task_id INTEGER NOT NULL, token INTEGER NOT NULL)")
    with Queue(db) as queue:
        task = queue.enqueue({"synthetic_effect": True}, "effect")
    terminate("effect", db, effects=effects)
    with closing(sqlite3.connect(db)) as conn:
        rows = conn.execute("SELECT task_id, state, token, lease_until_us FROM tasks").fetchall()
    require(rows == [(task, "leased", 1, base + 10_000_000)], "effect worker acked or lost lease")
    with closing(sqlite3.connect(effects)) as conn:
        require(conn.execute("SELECT * FROM effects").fetchall() == [(task, 1)],
                "external effect did not survive termination")
    with queue_clock(lambda: base + 10_000_000), Queue(db) as queue:
        require(queue.ack(task, 1) is False, "expired effect owner accepted at deadline")
        recovered = queue.claim("effect-recovery", 10)
        require(recovered == {"task_id": task, "payload": {"synthetic_effect": True},
                              "token": 2, "lease_until_us": base + 20_000_000},
                "effect not redelivered with new fencing generation")
        require(queue.ack(task, 1) is False and queue.nack(task, 1) is False,
                "old owner changed recovered task")
        with closing(sqlite3.connect(effects)) as conn, conn:
            conn.execute("INSERT INTO effects VALUES (?, ?)", (task, recovered["token"]))
        require(queue.ack(task, recovered["token"]), "recovered effect ack rejected")
    with Queue(db) as queue:
        require(queue.claim("done", 10) is None, "effect task redelivered after ack")
        require(queue.enqueue({"synthetic_effect": True}, "effect") == task, "effect key lost")
    with closing(sqlite3.connect(effects)) as conn:
        require(conn.execute("SELECT * FROM effects ORDER BY rowid").fetchall() == [(task, 1), (task, 2)],
                "expected two separately committed external effects")
    return {"worker_exit_codes": exits, "enqueue_retry_same_id": True,
            "ack_retry": False, "committed_ack_not_redelivered": True,
            "external_effect_count": 2, "effect_task_count": 1,
            "scope": "three real post-commit kills; separate synthetic effect store; controlled UTC"}


def main():
    total = time.perf_counter()
    results = {"input_hashes": input_hashes(), "checks": []}
    with tempfile.TemporaryDirectory(prefix="durable-queue-check-") as temp:
        folder = Path(temp)
        for check in (basic, expiration, crash_restart, concurrency, lock_contention,
                      commit_contention, transaction_crash, lost_response, clock_jumps,
                      state_machine, malformed, cli):
            start = time.perf_counter()
            detail = check(folder)
            results["checks"].append({"name": check.__name__, "status": "passed",
                                       "seconds": round(time.perf_counter() - start, 6),
                                       "measurements": detail})
    results["status"] = "passed"
    results["seconds"] = round(time.perf_counter() - total, 6)
    print(json.dumps(results, ensure_ascii=True, indent=2))
    return 0


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] in ("--crash-worker", "--race", "--lock-worker", "--read-worker",
                                           "--transaction-worker", "--response-worker"):
        sys.exit(child(sys.argv[1:]))
    sys.exit(main())