"""Fast, isolated consumer-level checks; child processes use this file as a worker."""

from contextlib import closing, contextmanager
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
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
    if mode in ("--history-worker", "--recovery-worker"):
        if mode == "--recovery-worker":
            print("opening-armed", flush=True)
            require(sys.stdin.readline().strip() == "go", "recovery open gate missing")
        with Queue(db) as queue:
            if mode == "--recovery-worker":
                rows = queue._db.execute("SELECT * FROM tasks ORDER BY task_id").fetchall()
                sequence = queue._db.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()
                print(json.dumps({"snapshot_sha256": hashlib.sha256(
                    json.dumps([rows, sequence]).encode("utf-8")).hexdigest(),
                    "integrity": queue._db.execute("PRAGMA integrity_check").fetchone()[0]}), flush=True)
            print("ready", flush=True)
            for line in sys.stdin:
                request = json.loads(line)
                queue._db.execute(f"PRAGMA busy_timeout={30 if request.get('commit_busy') else 5000}")
                statements = []
                queue._db.set_trace_callback(statements.append if request.get("commit_busy") else None)
                print("armed", flush=True)
                require(sys.stdin.readline().strip() == "go", "history gate missing")
                with queue_clock(lambda: request["now"]):
                    start = time.monotonic_ns()
                    try:
                        result = {"result": getattr(queue, request["op"])(*request["args"])}
                    except ValueError:
                        result = {"error": "ValueError"}
                    except sqlite3.OperationalError as exc:
                        require(request.get("commit_busy") and exc.sqlite_errorcode == sqlite3.SQLITE_BUSY,
                                "unexpected history SQLite failure")
                        require("COMMIT" in statements and "ROLLBACK" in statements
                                and not queue._db.in_transaction, "history busy did not roll back COMMIT")
                        result = {"error": "SQLITE_BUSY"}
                    end = time.monotonic_ns()
                print(json.dumps({**request, **result, "start": start, "end": end}), flush=True)
        return 0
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
                print(hashlib.sha256(json.dumps([rows, sequence]).encode("utf-8")).hexdigest(), flush=True)
                Path(marker).touch()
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
            # Flush the snapshot before readiness; no cross-process file open
            # can race Windows rename-handle closure.
            print(json.dumps([rows, sequence]), flush=True)
            Path(marker).touch()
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
            print(before_unlock, flush=True)
            Path(marker + ".released").touch()
        return 0
    with Queue(db) as queue:
        if mode == "--crash-worker":
            claim = queue.claim("doomed", 0.20)
            require(claim is not None, "crash worker needs a task")
            print(json.dumps(claim), flush=True)
            Path(marker).touch()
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
    import subprocess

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
                [sys.executable, "-S", "-B", str(Path(__file__).resolve()), "--race", str(db),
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
    boundaries = numeric_boundaries(folder)
    return {"completed_tasks": 2, "integrity_check": "ok", "numeric_boundaries": boundaries,
            "page_capacity": page_capacity(folder), "length_limits": length_limits(folder),
            "read_length_limit": read_length_limit(folder), "query_only": query_only(folder),
            "authorization": authorization(folder)}


def authorization(folder):
    """Deny real SQLite writes; later claim denial must roll back earlier reclaim."""
    cases = []
    for operation in ("enqueue", "claim", "ack", "nack", "reclaim_expired"):
        db = folder / f"authorization-{operation}.db"
        now = [1_700_000_000_000_000]
        model = QueueOracle()

        def call(queue, op, args):
            expected = model.apply(op, args, now[0])
            actual = getattr(queue, op)(*args)
            require(QueueOracle.identity(actual) == QueueOracle.identity(expected),
                    f"authorization {operation}: model mismatch in {op}")
            return actual

        def snapshot():
            with closing(sqlite3.connect(db)) as observer:
                require(observer.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                        f"authorization {operation}: database integrity")
                return (observer.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                        observer.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall())

        payloads = [{"job": index} for index in range(4)]
        keys = [f"seed-{index}" for index in range(4)]
        with queue_clock(lambda: now[0]), Queue(db) as queue:
            ids = [call(queue, "enqueue", [payload, key]) for payload, key in zip(payloads, keys)]
            live = call(queue, "claim", ["live", 10])
            expired = [call(queue, "claim", ["expired", 1]) for _ in range(2)]
            now[0] = expired[0]["lease_until_us"]
            before = snapshot()
            require([row[3] for row in before[0]] == ["leased", "leased", "leased", "pending"],
                    "authorization fixture lost mixed ownership")
            args = {"enqueue": [{"job": "new"}, "new"], "claim": ["denied", 1],
                    "ack": [ids[0], live["token"]], "nack": [ids[0], live["token"]],
                    "reclaim_expired": []}[operation]
            action = sqlite3.SQLITE_INSERT if operation == "enqueue" else sqlite3.SQLITE_UPDATE
            column = "token" if operation == "claim" else "state"
            denied = []
            statements = []

            def authorize(code, table, field, database, source):
                if code == action and table == "tasks" and (operation == "enqueue" or field == column):
                    denied.append((code, table, field))
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK

            queue._db.set_authorizer(authorize)
            queue._db.set_trace_callback(statements.append)
            try:
                try:
                    getattr(queue, operation)(*args)
                except sqlite3.DatabaseError as exc:
                    require(type(exc) is sqlite3.DatabaseError and exc.sqlite_errorcode == sqlite3.SQLITE_AUTH,
                            f"authorization {operation}: wrong error/outcome classification")
                    error = exc.sqlite_errorname
                else:
                    raise AssertionError(f"authorization {operation}: authorization operation falsely succeeded")
            finally:
                queue._db.set_trace_callback(None)
                queue._db.set_authorizer(None)
            require(denied and not queue._db.in_transaction and snapshot() == before,
                    f"authorization {operation}: denial changed rows or sequence")
            require(any(sql.strip().upper() == "ROLLBACK" for sql in statements)
                    and not any(sql.strip().upper() == "COMMIT" for sql in statements),
                    f"authorization {operation}: denial did not roll back")
            if operation == "claim":
                reclaim_index = next((i for i, sql in enumerate(statements)
                                      if "WHERE state = 'leased' AND lease_until_us <=" in sql), -1)
                read_index = next((i for i, sql in enumerate(statements)
                                   if "SELECT task_id, payload_json, token" in sql), -1)
                require(0 <= reclaim_index < read_index,
                        "authorization claim: denial happened before automatic reclaim/read")
            result = call(queue, operation, args)
            if operation == "enqueue":
                payloads.append(args[0])
                keys.append(args[1])
            for owner in expired:
                for finish in ("ack", "nack"):
                    require(call(queue, finish, [owner["task_id"], owner["token"]]) is False,
                            "authorization retry revived expired ownership")
            call(queue, "ack", [ids[0], live["token"]])
            call(queue, "reclaim_expired", [])
            # A successful claim retry remains leased; release it before FIFO drain.
            if operation == "claim":
                require(call(queue, "nack", [result["task_id"], result["token"]]),
                        "authorization claim retry lost ownership")
            while (owner := call(queue, "claim", ["drain", 1])) is not None:
                require(call(queue, "ack", [owner["task_id"], owner["token"]]),
                        "authorization retry could not complete task")
            snapshot()
        with queue_clock(lambda: now[0]), Queue(db) as restarted:
            for payload, key in zip(payloads, keys):
                call(restarted, "enqueue", [payload, key])
                expect_value_error(lambda: restarted.enqueue(["conflict"], key))
            require(call(restarted, "claim", ["restart", 1]) is None,
                    "authorization restart redelivered completed task")
            require(snapshot()[1] == [("tasks", len(payloads))],
                    "authorization failure consumed task ID")
        cases.append({"operation": operation, "error": error, "denied": denied,
                      "snapshot_unchanged": True, "same_connection_retry": True,
                      "preceding_reclaim_rolled_back": 2 if operation == "claim" else 0,
                      "retry_result": result, "completed_tasks": len(payloads),
                      "restart_idempotency": True})
    return {"cases": cases,
            "scope": "connection-local authorizer denies statement preparation; claim denial follows executed reclaim; not VM-midstatement or filesystem I/O"}


def query_only(folder):
    """Real read-only connection errors; preserve state, then retry against the model."""
    cases = []
    for operation in ("enqueue", "claim", "ack", "nack", "reclaim_expired", "duplicate_enqueue"):
        db = folder / f"query-only-{operation}.db"
        now = [1_700_000_000_000_000]
        model = QueueOracle()

        def call(queue, op, args):
            expected = model.apply(op, args, now[0])
            actual = getattr(queue, op)(*args)
            require(QueueOracle.identity(actual) == QueueOracle.identity(expected),
                    f"query_only {operation}: model mismatch in {op}")
            return actual

        def snapshot():
            with closing(sqlite3.connect(db)) as observer:
                require(observer.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                        f"query_only {operation}: database integrity")
                return (observer.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                        observer.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall())

        payloads = [{"job": index} for index in range(3)]
        keys = [f"seed-{index}" for index in range(3)]
        with queue_clock(lambda: now[0]), Queue(db) as queue:
            ids = [call(queue, "enqueue", [payload, key]) for payload, key in zip(payloads, keys)]
            live = call(queue, "claim", ["live", 10])
            expired = call(queue, "claim", ["expired", 1])
            now[0] = expired["lease_until_us"]
            before = snapshot()
            require([row[3] for row in before[0]] == ["leased", "leased", "pending"],
                    "query_only fixture lost mixed ownership")
            op = "enqueue" if operation == "duplicate_enqueue" else operation
            args = {"enqueue": [{"job": "new"}, "new"], "claim": ["retry", 1],
                    "ack": [ids[0], live["token"]], "nack": [ids[0], live["token"]],
                    "reclaim_expired": [], "duplicate_enqueue": [payloads[0], keys[0]]}[operation]
            statements = []
            queue._db.execute("PRAGMA query_only=ON")
            queue._db.set_trace_callback(statements.append)
            try:
                try:
                    getattr(queue, op)(*args)
                except sqlite3.OperationalError as exc:
                    require(type(exc) is sqlite3.OperationalError
                            and exc.sqlite_errorcode == sqlite3.SQLITE_READONLY,
                            f"query_only {operation}: wrong error/outcome classification")
                    error = exc.sqlite_errorname
                else:
                    raise AssertionError(f"query_only {operation}: read-only operation falsely succeeded")
                require(not queue._db.in_transaction and snapshot() == before,
                        f"query_only {operation}: read-only failure changed rows or sequence")
                require(any(sql.strip().upper() == "BEGIN IMMEDIATE" for sql in statements),
                        f"query_only {operation}: did not attempt write transaction")
            finally:
                queue._db.set_trace_callback(None)
                queue._db.execute("PRAGMA query_only=OFF")
            result = call(queue, op, args)
            if operation == "enqueue":
                payloads.append(args[0])
                keys.append(args[1])
            for finish in ("ack", "nack"):
                require(call(queue, finish, [ids[1], expired["token"]]) is False,
                        "query_only retry revived expired ownership")
            call(queue, "ack", [ids[0], live["token"]])
            call(queue, "reclaim_expired", [])
            while (owner := call(queue, "claim", ["drain", 1])) is not None:
                require(call(queue, "ack", [owner["task_id"], owner["token"]]),
                        "query_only retry could not complete task")
            snapshot()
        with queue_clock(lambda: now[0]), Queue(db) as restarted:
            for payload, key in zip(payloads, keys):
                call(restarted, "enqueue", [payload, key])
                expect_value_error(lambda: restarted.enqueue(["conflict"], key))
            require(call(restarted, "claim", ["restart", 1]) is None,
                    "query_only restart redelivered completed task")
            require(snapshot()[1] == [("tasks", len(payloads))],
                    "query_only failure or duplicate consumed task ID")
        cases.append({"operation": operation, "error": error,
                      "snapshot_unchanged": True, "same_connection_retry": True,
                      "retry_result": result, "completed_tasks": len(payloads),
                      "restart_idempotency": True})
    return {"cases": cases,
            "scope": "connection-local query_only; BEGIN IMMEDIATE rejects even duplicate enqueue; not filesystem permissions or I/O"}


def read_length_limit(folder):
    """Fail while reading an existing payload after reclaim changed smaller rows."""
    db = folder / "read-length-limit.db"
    now = [1_700_000_000_000_000]
    model = QueueOracle()

    def call(queue, operation, args):
        expected = model.apply(operation, args, now[0])
        actual = getattr(queue, operation)(*args)
        require(QueueOracle.identity(actual) == QueueOracle.identity(expected),
                f"read length recovery output mismatch: {operation}")
        return actual

    def snapshot():
        with closing(sqlite3.connect(db)) as observer:
            require(observer.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                    "read length failure damaged database")
            return (observer.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                    observer.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall())

    with queue_clock(lambda: now[0]), Queue(db) as queue:
        payloads = [{"large": "x" * 8_192}, {"small": 1}, {"small": 2}]
        keys = ["large", "small-1", "small-2"]
        ids = [call(queue, "enqueue", [payload, key]) for payload, key in zip(payloads, keys)]
        owners = [call(queue, "claim", ["seed", 1]) for _ in ids]
        require(call(queue, "nack", [ids[0], owners[0]["token"]]),
                "could not prepare pending oversized payload")
        now[0] = owners[1]["lease_until_us"]
        before = snapshot()
        require([row[3] for row in before[0]] == ["pending", "leased", "leased"],
                "read length fixture lost expired leases")
        statements = []
        previous = queue._db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 4_096)
        queue._db.set_trace_callback(statements.append)
        try:
            try:
                queue.claim("read-failure", 1)
            except sqlite3.DataError as exc:
                require(type(exc) is sqlite3.DataError and exc.sqlite_errorcode == sqlite3.SQLITE_TOOBIG,
                        "read length failure returned wrong error/outcome classification")
                error = exc.sqlite_errorname
            else:
                raise AssertionError("read length ceiling unexpectedly accepted oversized payload")
        finally:
            queue._db.set_trace_callback(None)
            queue._db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, previous)
        # Trace identifies the failure phase; independent persisted/API checks prove rollback.
        require(any("SELECT task_id, payload_json, token" in sql for sql in statements),
                "length error happened before reading pending payload")
        require(not queue._db.in_transaction and snapshot() == before,
                "read length failure consumed token or persisted partial automatic reclaim")
        for owner in owners:
            for operation in ("ack", "nack"):
                require(call(queue, operation, [owner["task_id"], owner["token"]]) is False,
                        "read failure revived old ownership")
        require(call(queue, "reclaim_expired", []) == 2,
                "read failure lost rolled-back expired leases")
        completed = 0
        while (owner := call(queue, "claim", ["retry", 1])) is not None:
            require(call(queue, "ack", [owner["task_id"], owner["token"]]),
                    "read failure retry could not complete")
            completed += 1
        require(completed == 3 and call(queue, "reclaim_expired", []) == 0,
                "read failure retry lost or duplicated tasks")
        snapshot()
    with queue_clock(lambda: now[0]), Queue(db) as restarted:
        for payload, key in zip(payloads, keys):
            call(restarted, "enqueue", [payload, key])
            expect_value_error(lambda: restarted.enqueue(["conflict"], key))
        require(call(restarted, "claim", ["restart", 1]) is None,
                "read failure restart resurrected completed tasks")
        require(snapshot()[1] == before[1], "read failure/retry consumed a task ID")
    return {"error": error, "length_limit": 4_096, "expired_leases_preserved": 2,
            "snapshot_unchanged": True, "same_connection_retry": True,
            "completed_tasks": completed, "restart_idempotency": True,
            "scope": "existing payload read after automatic reclaim; not disk or journal I/O"}


def length_limits(folder):
    """Real SQLITE_TOOBIG at binding and row encoding; no host resource exhaustion."""
    base = 1_700_000_000_000_000
    results = []
    for case in ("enqueue_payload", "enqueue_key", "claim_worker", "claim_row"):
        db = folder / f"length-limit-{case}.db"
        now = [base]
        payloads = [{"first": "x" * 3_000 if case == "claim_row" else case},
                    {"second": case}]
        payload = {"length": "x" * 8_192}
        key = "k" * 8_192 if case == "enqueue_key" else "new"
        worker = "w" * (3_000 if case == "claim_row" else 8_192)
        enqueue = case.startswith("enqueue")
        if case == "enqueue_key":
            payload = {"length": case}
        with queue_clock(lambda: now[0]), Queue(db) as queue:
            ids = [queue.enqueue(value, key) for value, key in zip(payloads, ("first", "second"))]
            owners = [queue.claim("original", 1), queue.claim("original", 1)]
            now[0] = owners[0]["lease_until_us"]

            def snapshot():
                with closing(sqlite3.connect(db)) as observer:
                    require(observer.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                            "length failure damaged database")
                    return (observer.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                            observer.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall())

            def attempt():
                return queue.enqueue(payload, key) if enqueue else queue.claim(worker, 1)

            before = snapshot()
            previous = queue._db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 4_096)
            try:
                try:
                    attempt()
                except sqlite3.DataError as exc:
                    require(type(exc) is sqlite3.DataError
                            and exc.sqlite_errorcode == sqlite3.SQLITE_TOOBIG,
                            "length ceiling returned wrong error/outcome classification")
                    error = exc.sqlite_errorname
                else:
                    raise AssertionError("length ceiling unexpectedly accepted oversized write")
                require(not queue._db.in_transaction and snapshot() == before,
                        "SQLITE_TOOBIG consumed ID/token or persisted partial automatic reclaim")
                for owner in owners:
                    require(not queue.ack(owner["task_id"], owner["token"])
                            and not queue.nack(owner["task_id"], owner["token"]),
                            "expired ownership accepted after length failure")
            finally:
                queue._db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, previous)
            retried = attempt()
            if enqueue:
                require(type(retried) is int and retried == ids[-1] + 1,
                        "failed length enqueue consumed an ID")
                require(queue.enqueue(payload, key) == retried, "length retry duplicated key")
                expect_value_error(lambda: queue.enqueue({"different": True}, key))
                expected = [*zip(ids, payloads), (retried, payload)]
                owner = queue.claim("drain", 1)
            else:
                expected = list(zip(ids, payloads))
                owner = retried
            for index, (task, value) in enumerate(expected):
                if index:
                    owner = queue.claim("drain", 1)
                token = 2 if task in ids else 1
                require(owner == {"task_id": task, "payload": value, "token": token,
                                  "lease_until_us": now[0] + 1_000_000},
                        "length recovery changed FIFO, payload, token or deadline")
                require(queue.ack(task, token), "length recovery owner could not ack")
            require(queue.claim("empty", 1) is None and queue.reclaim_expired() == 0,
                    "length failure/retry duplicated delivery")
            snapshot()
        with Queue(db) as restarted:
            for task, value, retained_key in zip(ids, payloads, ("first", "second")):
                require(restarted.enqueue(value, retained_key) == task,
                        "length recovery lost retained key on restart")
            if enqueue:
                require(restarted.enqueue(payload, key) == retried,
                        "length retry key lost on restart")
            require(restarted.claim("restart-empty", 1) is None,
                    "length restart resurrected completed work")
        results.append({"case": case, "error": error, "length_limit": 4_096,
                        "snapshot_unchanged": True, "same_connection_retry": True,
                        "restart_idempotency": True, "completed_tasks": len(expected)})
    return {"cases": results,
            "scope": "connection-local SQLITE_LIMIT_LENGTH; binding and encoded row, not disk I/O"}


def page_capacity(folder):
    """Real SQLITE_FULL via a connection-local page ceiling, not a full host disk."""
    base = 1_700_000_000_000_000
    results = []
    for operation in ("enqueue", "claim"):
        db = folder / f"page-capacity-{operation}.db"
        now = [base]
        with queue_clock(lambda: now[0]), Queue(db) as queue:
            first = queue.enqueue({"first": operation}, "first")
            second = queue.enqueue({"second": operation}, "second")
            owners = [queue.claim("original", 1), queue.claim("original", 1)]
            now[0] = owners[0]["lease_until_us"]

            def snapshot():
                with closing(sqlite3.connect(db)) as observer:
                    require(observer.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                            "capacity failure damaged database")
                    return (observer.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                            observer.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall())

            before = snapshot()
            original_limit = queue._db.execute("PRAGMA max_page_count").fetchone()[0]
            pages = queue._db.execute("PRAGMA page_count").fetchone()[0]
            require(queue._db.execute(f"PRAGMA max_page_count={pages}").fetchone() == (pages,),
                    "test page ceiling was not installed")
            payload = {"capacity": "x" * 65_536}
            worker = "w" * 65_536

            def attempt():
                return (queue.enqueue(payload, "new") if operation == "enqueue"
                        else queue.claim(worker, 1))

            try:
                attempt()
            except sqlite3.OperationalError as exc:
                require(type(exc) is sqlite3.OperationalError
                        and exc.sqlite_errorcode == sqlite3.SQLITE_FULL,
                        "page ceiling returned the wrong error/outcome classification")
                error = exc.sqlite_errorname
            else:
                raise AssertionError("page ceiling unexpectedly accepted growing write")
            require(not queue._db.in_transaction and snapshot() == before,
                    "SQLITE_FULL consumed ID/token or persisted partial automatic reclaim")
            # The failed claim must not release either original lease.  Inspect via
            # an independent connection above; expired ack alone cannot prove this.
            for owner in owners:
                require(not queue.ack(owner["task_id"], owner["token"])
                        and not queue.nack(owner["task_id"], owner["token"]),
                        "expired ownership accepted after capacity failure")
            queue._db.execute(f"PRAGMA max_page_count={original_limit}")
            retried = attempt()
            if operation == "enqueue":
                require(type(retried) is int and retried == second + 1,
                        "failed capacity enqueue consumed an ID")
                require(queue.enqueue(payload, "new") == retried,
                        "capacity retry duplicated its key")
                expect_value_error(lambda: queue.enqueue({"different": True}, "new"))
                expected = (first, second, retried)
                owner = queue.claim("drain", 1)
            else:
                expected = (first, second)
                owner = retried
            for index, task in enumerate(expected):
                if index:
                    owner = queue.claim("drain", 1)
                token = 2 if task in (first, second) else 1
                expected_payload = ({"first": operation} if task == first else
                                    {"second": operation} if task == second else payload)
                require(owner == {"task_id": task, "payload": expected_payload,
                                  "token": token, "lease_until_us": now[0] + 1_000_000},
                        "capacity recovery changed FIFO, payload, token or deadline")
                require(queue.ack(task, token), "capacity recovery owner could not ack")
            require(queue.claim("empty", 1) is None and queue.reclaim_expired() == 0,
                    "capacity failure/retry duplicated delivery")
            snapshot()
        with Queue(db) as restarted:
            require(restarted.enqueue({"first": operation}, "first") == first
                    and restarted.enqueue({"second": operation}, "second") == second,
                    "capacity recovery lost retained keys on restart")
            if operation == "enqueue":
                require(restarted.enqueue(payload, "new") == retried,
                        "capacity retry key lost on restart")
            require(restarted.claim("restart-empty", 1) is None,
                    "capacity restart resurrected completed work")
        results.append({"operation": operation, "error": error, "page_ceiling": pages,
                        "snapshot_unchanged": True, "same_connection_retry": True,
                        "restart_idempotency": True, "completed_tasks": len(expected)})
    return {"cases": results,
            "scope": "connection-local max_page_count; not host disk, journal I/O or power loss"}


def numeric_boundaries(folder):
    """Synthetic near-limit DB fixtures; never mutate a consumer database."""
    from contextlib import ExitStack
    base, maximum = 1_700_000_000_000_000, 2**63 - 1
    now = [base]
    lease_cases = ((5e-324, 1), (0.000001, 1),
                   (1.0000000000000002e-6, 2), (MAX_LEASE_SECONDS, 31_536_000_000_000))
    with queue_clock(lambda: now[0]), Queue(folder / "lease-limits.db") as queue:
        for index, (seconds, micros) in enumerate(lease_cases):
            task = queue.enqueue({"lease_case": index}, str(index))
            owner = queue.claim("boundary", seconds)
            require(owner == {"task_id": task, "payload": {"lease_case": index},
                              "token": 1, "lease_until_us": base + micros},
                    "lease rounding/max duration mismatch")
            require(queue.ack(task, 1), "valid rounded lease could not complete")

    def snapshot(queue):
        return (queue._db.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                queue._db.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall())

    exhausted = []
    for finish in ("ack", "nack", "expire"):
        db = folder / f"token-limit-{finish}.db"
        now[0] = base
        with queue_clock(lambda: now[0]), ExitStack() as stack:
            queue = stack.enter_context(Queue(db))
            first = queue.enqueue({"first": finish}, "first")
            # Reach the finite boundary without 2**63 deliveries; fixture only.
            queue._db.execute("UPDATE tasks SET token=? WHERE task_id=?", (maximum - 1, first))
            owner = queue.claim("last-generation", 1)
            require(type(owner["token"]) is int and owner["token"] == maximum,
                    "last representable token was not issued exactly")
            require(not queue.ack(first, maximum - 1) and not queue.nack(first, maximum - 1),
                    "previous boundary generation accepted")
            second = queue.enqueue({"second": finish}, "second")
            follower = queue.claim("follower", 1)
            require(follower["task_id"] == second and follower["token"] == 1,
                    "boundary token leaked across tasks")
            if finish != "expire":
                require(getattr(queue, finish)(first, maximum), "final generation finish failed")
            now[0] = follower["lease_until_us"]
            if finish == "ack":
                recovered = queue.claim("follower-restart", 1)
                require(recovered["task_id"] == second and recovered["token"] == 2,
                        "completed max-token task blocked FIFO")
                require(queue.ack(second, 2), "follower completion failed")
            else:
                before = snapshot(queue)
                for attempt in range(2):
                    if attempt:
                        queue.close()
                        queue = stack.enter_context(Queue(db))
                    try:
                        queue.claim("must-not-wrap", 1)
                    except OverflowError:
                        pass
                    else:
                        raise AssertionError("exhausted token wrapped or skipped FIFO head")
                    require(not queue._db.in_transaction and snapshot(queue) == before,
                            "exhaustion persisted automatic reclaim or poisoned transaction")
                require(queue.reclaim_expired() == (2 if finish == "expire" else 1),
                        "failed claim partially reclaimed leases")
                require(not queue.ack(first, maximum) and not queue.nack(first, maximum),
                        "reclaim restored exhausted ownership")
                require(queue.enqueue({"after": finish}, "after") == second + 1,
                        "token exhaustion poisoned enqueue")
                exhausted.append(finish)
        with Queue(db) as restarted:
            require(restarted.enqueue({"first": finish}, "first") == first,
                    "boundary restart lost idempotency")
            if finish == "ack":
                require(restarted.claim("empty", 1) is None, "done max token redelivered")
            require(restarted._db.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                    "token boundary damaged database")

    db = folder / "id-limit.db"
    with Queue(db) as queue:
        retained = queue.enqueue({"retained": True}, "retained")
        queue._db.execute("UPDATE sqlite_sequence SET seq=? WHERE name='tasks'", (maximum - 1,))
        last = queue.enqueue({"last": True}, "last")
        require(type(last) is int and last == maximum, "last task ID not exact")
        before = snapshot(queue)
        try:
            queue.enqueue({"overflow": True}, "overflow")
        except sqlite3.OperationalError as exc:
            require(exc.sqlite_errorcode == sqlite3.SQLITE_FULL, "unexpected ID exhaustion error")
        else:
            raise AssertionError("task ID exhaustion reused an ID")
        require(not queue._db.in_transaction and snapshot(queue) == before,
                "failed enqueue changed tasks or sequence")
    with Queue(db) as queue:
        require(queue.enqueue({"retained": True}, "retained") == retained
                and queue.enqueue({"last": True}, "last") == last,
                "exhausted ID allocator broke retained keys after restart")
        expect_value_error(lambda: queue.enqueue({"conflict": True}, "last"))
        for expected in (retained, last):
            owner = queue.claim("drain-at-id-limit", 1)
            require(owner["task_id"] == expected and queue.ack(expected, owner["token"]),
                    "ID exhaustion prevented existing work from completing")
        require(queue.claim("empty", 1) is None, "ID exhaustion persisted rejected payload")
        require(queue._db.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                "ID boundary damaged database")
    return {"lease_cases": len(lease_cases), "last_token": maximum,
            "exhausted_head_cases": exhausted, "last_task_id": last,
            "scope": "synthetic near-limit fixtures; atomic failure, restart and consumer completion"}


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
    import subprocess

    db = folder / "crash.db"
    marker = folder / "crash-claim.json"
    with Queue(db) as queue:
        task = queue.enqueue({"recover": True}, "crash")
    proc = subprocess.Popen(
        [sys.executable, "-S", "-B", str(Path(__file__).resolve()), "--crash-worker", str(db), str(marker)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        wait_for([marker], [proc])
        claimed = json.loads(proc.stdout.readline())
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
    import subprocess

    db = folder / "locked.db"
    measurements = {}
    with Queue(db) as queue:
        task = queue.enqueue({"locked": True}, "locked")
        for scenario in ("wait", "timeout"):
            marker = folder / f"{scenario}-locked"
            gate = folder / f"{scenario}-release"
            released = Path(str(marker) + ".released")
            proc = subprocess.Popen(
                [sys.executable, "-S", "-B", str(ROOT / "selfcheck.py"), "--lock-worker",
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
                    lower_bound = int(proc.stdout.readline())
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
    return {"invalid_payload_shapes": len(bad_payloads), "validation_rollback": "ok",
            "json_identity": json_identity(folder), "text_identity": text_identity(folder)}


def json_identity(folder):
    """Typed consumer oracle for JSON identity, aliasing and invalid-input atomicity."""
    from copy import deepcopy
    import random

    seed = 65261213
    rng = random.Random(seed)
    atoms = [None, False, True, 0, 1, -1, 0.0, -0.0, 1.0, 1e300,
             10**80, "", "\x00\n", "中文", "\U0001f600", "é", "e\u0301"]

    def generate(depth):
        if depth == 0 or rng.randrange(3) == 0:
            return rng.choice(atoms)
        if rng.randrange(2):
            return [generate(depth - 1) for _ in range(rng.randrange(4))]
        return {key: generate(depth - 1) for key in rng.sample(
            ["", "a", "z", "\x00", "中文", "\U0001f600"], rng.randrange(4))}

    def reordered(value):
        if type(value) is dict:
            return {key: reordered(item) for key, item in reversed(list(value.items()))}
        if type(value) is list:
            return [reordered(item) for item in value]
        return value

    # Python equality conflates these pairs; the JSON contract must not.
    conflicts = [(1, 1.0), (True, 1), (False, 0), (0.0, -0.0),
                 ([1, 2], [2, 1]), ("é", "e\u0301"),
                 ({"a": [1]}, {"a": [1.0]}),
                 ({"é": None}, {"e\u0301": None}), (None, "null")]
    shared = {"z": [True, -0.0, "\U0001f600"], "a": {"\x00": 10**80}}
    dag = {"right": shared, "left": shared}
    payloads = [a for a, _ in conflicts] + [dag] + [generate(4) for _ in range(12)]
    expected = deepcopy(payloads)
    db = folder / "json-identity.db"
    now = 1_700_000_000_000_000

    def snapshot():
        with closing(sqlite3.connect(db)) as observer:
            require(observer.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                    "JSON identity damaged SQLite integrity")
            return (observer.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                    observer.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall())

    with queue_clock(lambda: now), Queue(db) as queue:
        ids = [queue.enqueue(value, f"json-{i}") for i, value in enumerate(payloads)]
        # Enqueue serializes now, not when a later consumer claims the task.
        shared["z"].append("caller mutation")
        shared["a"].clear()
        dag["later"] = True
        before = snapshot()
        for i, (_, other) in enumerate(conflicts):
            expect_value_error(lambda i=i, other=other: queue.enqueue(other, f"json-{i}"))
        cycle = {}
        cycle["self"] = cycle
        deep = None
        for _ in range(1500):
            deep = [deep]
        rejected = [cycle, deep, {"nested": [{"bad": float("nan")}]},
                    {"nested": [{"bad": "\ud800"}]}]
        for value in rejected:
            for key in ("invalid-json", "json-0"):
                expect_value_error(lambda value=value, key=key: queue.enqueue(value, key))
        require(snapshot() == before, "JSON rejection changed tasks, ownership or ID sequence")
    with queue_clock(lambda: now), Queue(db) as queue:
        for i, value in enumerate(expected):
            require(queue.enqueue(reordered(value), f"json-{i}") == ids[i],
                    "nested key permutation changed persisted idempotency")
            owner = queue.claim("json-consumer", 10)
            require(owner is not None and owner["task_id"] == ids[i]
                    and owner["token"] == 1
                    and QueueOracle.identity(owner["payload"]) == QueueOracle.identity(value),
                    "JSON restart/FIFO/typed round trip changed payload")
            if type(owner["payload"]) is dict:
                owner["payload"].clear()
            elif type(owner["payload"]) is list:
                owner["payload"].append("consumer mutation")
            require(queue.nack(ids[i], 1), "JSON first delivery nack rejected")
            again = queue.claim("json-redelivery", 10)
            require(again is not None and again["task_id"] == ids[i] and again["token"] == 2
                    and QueueOracle.identity(again["payload"]) == QueueOracle.identity(value),
                    "mutating claimed payload changed persisted redelivery")
            require(not queue.ack(ids[i], 1) and queue.ack(ids[i], 2), "JSON redelivery fencing")
        require(queue.claim("empty", 10) is None, "JSON rejects or retries created extra tasks")
    with Queue(db) as queue:
        for i, value in enumerate(expected):
            require(queue.enqueue(reordered(value), f"json-{i}") == ids[i],
                    "JSON completed key lost after second restart")
        require(queue.claim("empty", 10) is None, "JSON completed task resurrected")
    require(snapshot()[1] == [("tasks", len(expected))], "JSON failure consumed task ID")
    return {"seed": seed, "tasks": len(expected), "conflicts_rejected": len(conflicts),
            "invalid_calls_rejected": 2 * len(rejected), "deliveries": 2 * len(expected),
            "restart_idempotency": True, "caller_and_consumer_mutation_isolated": True,
            "scope": "bounded synthetic JSON values; typed oracle, not production encoder; no resource stress"}


def text_identity(folder):
    """Exact text identities survive SQLite bindings, ownership changes and restart."""
    keys = ["key", " key", "key ", "KEY", "key\x00", "key\x00tail",
            "é", "e\u0301", "\U0001f600", "\x00", "\u200b", "\u00a0key\u00a0"]
    invalid = ["", " \t\r\n", "\u00a0\u2003", "\ud800", "x\udfff", "\ud83d\ude00"]
    db = folder / "text-identity.db"
    now = [1_700_000_000_000_000]
    payload = {"synthetic": "same payload for every distinct key"}

    def snapshot():
        with closing(sqlite3.connect(db)) as observer:
            return (observer.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                    observer.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall())

    with queue_clock(lambda: now[0]), Queue(db) as queue:
        ids = [queue.enqueue(payload, key) for key in keys]
        require(ids == list(range(1, len(keys) + 1)), "distinct text keys were folded")
        before = snapshot()
        for key in invalid:
            expect_value_error(lambda key=key: queue.enqueue(payload, key))
        for worker in invalid:
            expect_value_error(lambda worker=worker: queue.claim(worker, 1))
        require(snapshot() == before and not queue._db.in_transaction,
                "invalid text consumed an ID, token or pending task")
    with queue_clock(lambda: now[0]), Queue(db) as queue:
        for task, key in zip(ids, keys):
            require(queue.enqueue(payload, key) == task, "text key changed on restart")
            expect_value_error(lambda key=key: queue.enqueue(["conflict"], key))
            owner = queue.claim(key, 1)
            require(owner == {"task_id": task, "payload": payload, "token": 1,
                              "lease_until_us": now[0] + 1_000_000},
                    "text identity changed FIFO, payload or first ownership")
            before = snapshot()
            row = before[0][task - 1]
            require(row[1] == key and row[5] == key, "key or worker text was transformed")
            for worker in invalid:
                expect_value_error(lambda worker=worker: queue.claim(worker, 1))
            require(snapshot() == before, "invalid worker altered live ownership")
            now[0] = owner["lease_until_us"]
            require(not queue.ack(task, 1) and not queue.nack(task, 1),
                    "text owner accepted at its deadline")
            worker = "replacement:" + key
            again = queue.claim(worker, 1)
            require(again == {"task_id": task, "payload": payload, "token": 2,
                              "lease_until_us": now[0] + 1_000_000},
                    "text owner automatic reclaim or fencing changed")
            require(snapshot()[0][task - 1][5] == worker, "replacement worker changed")
            require(not queue.ack(task, 1) and queue.ack(task, 2), "text owner fencing")
    with Queue(db) as queue:
        for task, key in zip(ids, keys):
            require(queue.enqueue(payload, key) == task, "done text key lost on restart")
        require(queue.claim("empty", 1) is None, "text key retry created another task")
        require(queue._db.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                "text identity damaged database")
    rows, sequence = snapshot()
    require([row[1] for row in rows] == keys and all(row[3] == "done" and row[4] == 2
            and row[5:7] == (None, None) for row in rows)
            and sequence == [("tasks", len(keys))], "text identity final state or sequence")
    return {"distinct_keys": len(keys), "conflicts_rejected": len(keys),
            "invalid_calls_rejected": len(invalid) * (2 + len(keys)),
            "deliveries": 2 * len(keys), "restart_idempotency": True,
            "worker_text_preserved": True,
            "scope": "synthetic exact text identity; no normalization or resource stress"}


def cli_numeric_boundaries(folder, invoke):
    """Real JSON CLI against synthetic exhausted allocators; no long waits."""
    maximum = 2**63 - 1
    db = folder / "cli-token-limit.db"

    def send(op, code=0, **fields):
        return invoke(json.dumps({"op": op, **fields}), code, db)

    def snapshot():
        with closing(sqlite3.connect(db)) as conn:
            require(conn.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                    "CLI limit failure damaged database")
            return (conn.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                    conn.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall())

    with Queue(db) as queue:
        first = queue.enqueue({"boundary": "token"}, "first")
        follower = queue.enqueue({"follower": True}, "follower")
        queue._db.execute("UPDATE tasks SET token=? WHERE task_id=?", (maximum - 1, first))
    owner = send("claim", worker="last-generation", lease_seconds=MAX_LEASE_SECONDS)["result"]
    require(owner["task_id"] == first and type(owner["token"]) is int
            and owner["token"] == maximum and owner["payload"] == {"boundary": "token"},
            "CLI lost last fencing generation")
    require(send("nack", task_id=first, token=maximum)["result"] is True,
            "CLI could not nack last fencing generation")
    # Expired follower makes a failed claim's automatic reclaim observable.
    with closing(sqlite3.connect(db, isolation_level=None)) as conn:
        conn.execute("UPDATE tasks SET state='leased',worker='fixture',token=1,lease_until_us=0 "
                     "WHERE task_id=?", (follower,))
    before = snapshot()
    error = send("claim", 2, worker="exhausted", lease_seconds=1)["error"]
    require(error["type"] == "OverflowError" and snapshot() == before,
            "CLI exhausted claim changed owner/token/FIFO or committed automatic reclaim")
    require(send("enqueue", payload={"boundary": "token"}, idempotency_key="first")["result"] == first,
            "CLI restart lost exhausted task's retained key")

    db = folder / "cli-id-limit.db"
    with Queue(db) as queue:
        queue._db.execute("INSERT INTO sqlite_sequence(name,seq) VALUES ('tasks',?)", (maximum - 1,))
        last = queue.enqueue({"boundary": "id"}, "last")
    require(last == maximum, "CLI ID fixture did not reach boundary")
    before = snapshot()
    error = send("enqueue", 2, payload={"rejected": True}, idempotency_key="overflow")["error"]
    require(error["type"] == "OperationalError" and snapshot() == before,
            "CLI ID exhaustion changed tasks/sequence or lost structured SQLite error")
    duplicate = send("enqueue", payload={"boundary": "id"}, idempotency_key="last")["result"]
    require(type(duplicate) is int and duplicate == maximum, "CLI truncated retained maximum ID")
    require(send("enqueue", 2, payload={"conflict": True}, idempotency_key="last")["error"]["type"]
            == "ValueError" and snapshot() == before, "CLI allocator exhaustion hid key conflict")
    owner = send("claim", worker="drain", lease_seconds=MAX_LEASE_SECONDS)["result"]
    require(owner["task_id"] == maximum and type(owner["task_id"]) is int
            and owner["token"] == 1 and owner["payload"] == {"boundary": "id"},
            "CLI allocator exhaustion prevented existing delivery")
    require(send("ack", task_id=maximum, token=1)["result"] is True,
            "CLI could not finish maximum task ID")
    require(send("claim", worker="empty", lease_seconds=1)["result"] is None,
            "CLI failed enqueue left deliverable work")
    snapshot()
    return {"requests": 10, "structured_limit_errors": 2, "last_token": maximum,
            "last_task_id": maximum, "failed_claim_reclaim_rolled_back": True,
            "scope": "real CLI; synthetic near-limit databases; not resource stress"}


def cli_invoke(request, code, database):
    import os
    import subprocess

    # The wire protocol is UTF-8 even when Python's text stdin is not.
    proc = subprocess.run(
        [sys.executable, "-S", "-B", str(ROOT / "project.py"), str(database)],
        input=request.encode("utf-8"), capture_output=True, timeout=10,
        env=dict(os.environ, PYTHONIOENCODING="cp1252:strict", PYTHONUTF8="0"))
    require(proc.returncode == code and not proc.stderr,
            f"CLI exit {proc.returncode}: {proc.stdout} {proc.stderr}")
    response = json.loads(proc.stdout)
    require(response["ok"] == (code == 0), "CLI envelope disagrees with exit code")
    return response


def cli_requests(folder):
    import os
    import subprocess
    encoding_env = dict(os.environ, PYTHONIOENCODING="cp1252:strict", PYTHONUTF8="0")
    db = folder / "cli.db"

    def invoke(request, code=0):
        return cli_invoke(request, code, db)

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
                                "idempotency_key": "unicode"}, ensure_ascii=False))["result"]
            == unicode_task, "CLI escaped Unicode idempotency")
    unicode_claim = invoke('{"op":"claim","worker":"unicode","lease_seconds":10}')["result"]
    require(unicode_claim["task_id"] == unicode_task and unicode_claim["payload"] == "\U0001f600",
            "CLI valid surrogate escape pair did not decode to a Unicode scalar")
    require(invoke(json.dumps({"op": "ack", "task_id": unicode_task,
                               "token": unicode_claim["token"]}))["result"], "CLI Unicode ack")
    enqueue = json.dumps({"op": "enqueue", "payload": {"cli": True},
                          "idempotency_key": " cli\x00\U0001f600 "}, ensure_ascii=False)
    task = invoke(enqueue)["result"]
    invalid_bytes = subprocess.run(
        [sys.executable, "-S", "-B", str(ROOT / "project.py"), str(db)],
        input=b'{"op":"enqueue","payload":false,"idempotency_key":"bad-bytes"}\xff',
        capture_output=True, env=encoding_env, timeout=10)
    require(invalid_bytes.returncode == 2 and not invalid_bytes.stderr,
            "invalid UTF-8 CLI input must return a structured error")
    byte_error = json.loads(invalid_bytes.stdout.decode("utf-8"))
    require(not byte_error["ok"] and byte_error["error"]["type"] == "UnicodeDecodeError",
            "invalid UTF-8 CLI input error envelope changed")
    with closing(sqlite3.connect(db)) as conn:
        require(conn.execute("SELECT state FROM tasks WHERE task_id = ?", (task,)).fetchone()
                == ("pending",), "invalid UTF-8 input changed the existing task")
    require(invoke(json.dumps(json.loads(enqueue)))["result"] == task,
            "CLI escaped/raw key identity or duplicate enqueue")
    conflict = json.loads(enqueue)
    conflict["payload"] = False
    invoke(json.dumps(conflict), 2)
    worker = " cli\x00\U0001f600 "
    claim = invoke(json.dumps({"op": "claim", "worker": worker, "lease_seconds": 10},
                              ensure_ascii=False))["result"]
    with closing(sqlite3.connect(db)) as conn:
        require(conn.execute("SELECT idempotency_key, worker FROM tasks WHERE task_id = ?",
                             (task,)).fetchone() == (worker, worker), "CLI text identity changed")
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
    return {"malformed_requests_rejected": len(invalid), "all_operations": "ok",
            "invalid_utf8_rejected": 1, "existing_task_preserved": True}


def cli(folder):
    # Independent databases and subprocess UTC: overlap the two CLI histories,
    # never the in-process clock-controlled queue checks.
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=1) as executor:
        normal = executor.submit(cli_requests, folder)
        boundaries = cli_numeric_boundaries(folder, cli_invoke)
        return {**normal.result(), "numeric_boundaries": boundaries}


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
            durations = {0.000001: 1, 0.25: 250_000, 1: 1_000_000, 3: 3_000_000, 10: 10_000_000}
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
    import random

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


def commit_retry_deadlines(folder):
    """A failed COMMIT grants no ownership extension to a later retry."""
    import subprocess

    base = 1_700_000_000_000_000
    results = []
    for operation in ("ack", "nack"):
        db = folder / f"retry-deadline-{operation}.db"
        marker = folder / f"retry-deadline-{operation}-reader"
        gate = folder / f"retry-deadline-{operation}-release"
        model = QueueOracle()
        now = [base]
        with queue_clock(lambda: now[0]), Queue(db) as original, Queue(db) as competitor:
            def call(queue, op, args):
                expected = model.apply(op, args, now[0])
                actual = getattr(queue, op)(*args)
                require(QueueOracle.identity(actual) == QueueOracle.identity(expected),
                        f"COMMIT retry {op} at {now[0]}: {actual!r} != {expected!r}")
                return actual

            owners = []
            for offset in (-1, 0, 1):
                now[0] = base + 10 * len(owners)
                call(original, "enqueue", [{"retry": operation, "offset": offset}, str(offset)])
                owners.append(call(original, "claim", ["original", 1]))
            proc = subprocess.Popen(
                [sys.executable, "-S", "-B", str(ROOT / "selfcheck.py"), "--read-worker",
                 str(db), str(marker), str(gate)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            statements = []
            try:
                wait_for([marker], [proc])
                before = json.loads(proc.stdout.readline())
                original._db.execute("PRAGMA busy_timeout=30")
                original._db.set_trace_callback(statements.append)
                for owner in owners:
                    now[0] = owner["lease_until_us"] - 1
                    statements.clear()
                    try:
                        getattr(original, operation)(owner["task_id"], owner["token"])
                    except sqlite3.OperationalError as exc:
                        require(exc.sqlite_errorcode == sqlite3.SQLITE_BUSY, "unexpected retry failure")
                    else:
                        raise AssertionError("ownership mutation returned before blocked COMMIT")
                    require("COMMIT" in statements and "ROLLBACK" in statements
                            and not original._db.in_transaction, "retry did not roll back COMMIT")
                original._db.set_trace_callback(None)
                gate.touch()
                stdout, stderr = proc.communicate(timeout=5)
                require(proc.returncode == 0 and not stdout and not stderr, "retry reader failed")
                with closing(sqlite3.connect(db)) as observer:
                    after = [observer.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                             observer.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()]
                require(json.loads(json.dumps(after)) == before, "failed retries changed durable state")
                original._db.execute("PRAGMA busy_timeout=5000")
                for offset, owner in zip((-1, 0, 1), owners):
                    task, token, deadline = owner["task_id"], owner["token"], owner["lease_until_us"]
                    now[0] = deadline + offset
                    accepted = call(original, operation, [task, token])
                    require(accepted is (offset == -1), "retry reused pre-failure lease validation")
                    replacement = None
                    if operation == "nack" or offset != -1:
                        # Another connection observes a later UTC, then the original rolls back.
                        now[0] = deadline + 1
                        if offset == 0:
                            call(competitor, "reclaim_expired", [])
                        replacement = call(competitor, "claim", ["replacement", 1])
                        require(replacement["task_id"] == task and replacement["token"] == token + 1,
                                "failed COMMIT consumed a generation or changed FIFO")
                        now[0] = deadline - 1
                        for stale_op in ("ack", "nack"):
                            require(call(original, stale_op, [task, token]) is False,
                                    "clock rollback revived replaced ownership")
                        now[0] = deadline + 1
                        call(competitor, "ack", [task, replacement["token"]])
                    results.append({"operation": operation, "retry_offset_us": offset,
                                    "accepted": accepted, "replacement_token":
                                    replacement["token"] if replacement else None})
                require(call(original, "claim", ["empty", 1]) is None, "retry duplicated work")
            finally:
                original._db.set_trace_callback(None)
                if proc.poll() is None:
                    proc.kill()
                proc.communicate(timeout=5)
        with Queue(db) as restarted:
            for offset, owner in zip((-1, 0, 1), owners):
                require(restarted.enqueue({"retry": operation, "offset": offset}, str(offset))
                        == owner["task_id"], "retry restart lost completed key")
            require(restarted.claim("restart-empty", 1) is None, "retry restart resurrected task")
    return {"cases": results, "commit_busy_rollbacks": 6, "shared_reader_processes": 2,
            "stale_token_checks": 10,
            "scope": "ack/nack retry at deadline -1/0/+1 us; two connection UTC; not exhaustive"}


def commit_contention(folder):
    """A real shared reader permits BEGIN/UPDATE but prevents COMMIT in DELETE mode."""
    import subprocess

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
                [sys.executable, "-S", "-B", str(ROOT / "selfcheck.py"), "--read-worker",
                 str(db), str(marker), str(gate)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            statements = []
            try:
                wait_for([marker], [proc])
                before = json.loads(proc.stdout.readline())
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


def cancellation(folder):
    """Real VM cancellation: distinguish known rollback from uncertain COMMIT."""
    from copy import deepcopy

    base = 1_700_000_000_000_000
    cases = []
    for operation in ("enqueue", "claim", "ack", "nack", "reclaim_expired"):
        for threshold in (1, 8, 20, 40, 80):
            db = folder / f"cancel-{operation}-{threshold}.db"
            model = QueueOracle()
            now = base

            def call(queue, op, args):
                expected = model.apply(op, args, now)
                actual = getattr(queue, op)(*args)
                require(QueueOracle.identity(actual) == QueueOracle.identity(expected),
                        f"cancellation retry output mismatch: {operation}/{threshold}/{op}")
                return actual

            def snapshot():
                with closing(sqlite3.connect(db)) as conn:
                    require(conn.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                            "cancellation damaged database integrity")
                    return [conn.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                            conn.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()]

            def matches(rows, expected):
                actual = [[r[0], json.loads(r[2]), r[3], r[4], r[6]] for r in rows]
                wanted = [[t["task_id"], t["payload"], t["state"], t["token"], t["deadline"]]
                          for t in expected.tasks]
                return QueueOracle.identity(actual) == QueueOracle.identity(wanted)

            with queue_clock(lambda: now), Queue(db) as queue:
                for i in range(4):
                    call(queue, "enqueue", [{"i": i, "nested": [True, 1.0]}, f"seed-{i}"])
                    if i < 3:
                        call(queue, "claim", ["seed", 1 if i < 2 else 3])
                now += 1_000_000
                args = ([{"new": True}, "new"] if operation == "enqueue" else
                        ["replacement", 1] if operation == "claim" else
                        [3, 1] if operation in ("ack", "nack") else [])
                before = snapshot()
                committed = deepcopy(model)
                expected = committed.apply(operation, args, now)
                ticks = 0
                statements = []

                def cancel():
                    nonlocal ticks
                    ticks += 1
                    return int(ticks == threshold)

                queue._db.set_trace_callback(statements.append)
                queue._db.set_progress_handler(cancel, 1)
                error = None
                try:
                    actual = getattr(queue, operation)(*args)
                except sqlite3.OperationalError as exc:
                    require(exc.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT,
                            "unexpected cancellation error")
                    error = exc
                finally:
                    queue._db.set_progress_handler(None, 0)
                    queue._db.set_trace_callback(None)
                require(not queue._db.in_transaction, "cancellation leaked a transaction")
                after = snapshot()
                if error is None:
                    require(QueueOracle.identity(actual) == QueueOracle.identity(expected)
                            and matches(after[0], committed), "cancellation success lost transition")
                    model = committed
                    outcome = "returned"
                elif isinstance(error, project.CommitOutcomeUnknown):
                    require("COMMIT" in statements and isinstance(error.__cause__, sqlite3.Error)
                            and error.__cause__.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT,
                            "unknown outcome lost original COMMIT error")
                    if after == before:
                        outcome = "unknown_rolled_back"
                    else:
                        require(matches(after[0], committed), "uncertain COMMIT left a partial transition")
                        model = committed
                        outcome = "unknown_committed"
                else:
                    require(after == before, "ordinary cancellation error hid a committed operation")
                    outcome = "rolled_back"
                # Test-only observer resolves uncertainty before retry, not a public recovery API.
                call(queue, operation, args)
                now = base + 10_000_000
                while (delivery := call(queue, "claim", ["drain", 1])) is not None:
                    call(queue, "ack", [delivery["task_id"], delivery["token"]])
                require(matches(snapshot()[0], model), "cancellation retry changed persisted state")
            with queue_clock(lambda: now), Queue(db) as restarted:
                for key, task in model.keys.items():
                    call(restarted, "enqueue", [task["payload"], key])
                    expect_value_error(lambda: restarted.enqueue(["conflict"], key))
                require(call(restarted, "claim", ["restart", 1]) is None,
                        "cancellation restart resurrected completed work")
                final = snapshot()
                require(matches(final[0], model) and final[1] == [("tasks", len(model.tasks))],
                        "cancellation consumed an ID or lost a generation")
            cases.append({"operation": operation, "threshold": threshold,
                          "progress_calls": ticks, "outcome": outcome,
                          "retry_and_restart": True})
    require(any(c["outcome"] == "rolled_back" for c in cases), "no cancellation rollback exercised")
    return {"cases": cases, "scope": "one-shot VM cancellation; observer-resolved retry; not power loss"}

def recovery_cancellation(folder, operation, before, now):
    """Cancel three SQL phases on the same connection that recovered a hot journal."""
    from copy import deepcopy
    import shutil

    source = folder / f"recovery-{operation}.db"
    cases = []
    for phase in ("begin", "write", "commit"):
        db = folder / f"cancel-recovery-{operation}-{phase}.db"
        shutil.copyfile(source, db)
        shutil.copyfile(str(source) + "-journal", str(db) + "-journal")
        model = QueueOracle()
        model.apply("enqueue", [{"original": "x" * 65536}, "original"], 1_700_000_000_000_000)
        if operation != "enqueue":
            model.apply("claim", ["original", 10], 1_700_000_000_000_000)
        args = {"enqueue": [{"recovery": True}, "cancel-retry"], "claim": ["retry", 1],
                "ack": [1, 1], "nack": [1, 1], "reclaim_expired": []}[operation]

        def snapshot():
            with closing(sqlite3.connect(db)) as conn:
                require(conn.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                        "recovery cancellation damaged integrity")
                return json.loads(json.dumps([
                    conn.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                    conn.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()]))

        def matches(state, expected):
            actual = [[r[0], json.loads(r[2]), r[3], r[4], r[6]] for r in state[0]]
            wanted = [[t["task_id"], t["payload"], t["state"], t["token"], t["deadline"]]
                      for t in expected.tasks]
            return (QueueOracle.identity(actual) == QueueOracle.identity(wanted)
                    and state[1] == [["tasks", len(expected.tasks)]])

        def call(queue, op, values):
            expected = model.apply(op, values, utc[0])
            actual = getattr(queue, op)(*values)
            require(QueueOracle.identity(actual) == QueueOracle.identity(expected),
                    f"recovery cancellation retry mismatch: {operation}/{phase}/{op}")
            return actual

        utc = [now]
        with queue_clock(lambda: utc[0]), Queue(db) as queue:
            require(snapshot() == before, "cancellation opener failed exact hot recovery")
            candidate = deepcopy(model)
            candidate.apply(operation, args, now)
            ticks = 0
            statements = []
            armed = False
            fired = False

            def cancel():
                nonlocal ticks, fired
                ticks += 1
                if armed and not fired:
                    fired = True
                    return 1
                return 0

            def trace(statement):
                nonlocal armed
                statements.append(statement)
                target = (statement == "BEGIN IMMEDIATE" if phase == "begin" else
                          statement.lstrip().startswith(("INSERT", "UPDATE")) if phase == "write" else
                          statement == "COMMIT")
                if target:
                    armed = True

            queue._db.set_trace_callback(trace)
            queue._db.set_progress_handler(cancel, 1)
            error = None
            try:
                getattr(queue, operation)(*args)
            except sqlite3.OperationalError as exc:
                error = exc
            finally:
                queue._db.set_progress_handler(None, 0)
                queue._db.set_trace_callback(None)
            require(error is not None and error.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT
                    and ticks > 0 and not queue._db.in_transaction,
                    f"recovery cancellation missing or transaction leaked: {operation}/{phase}")
            after = snapshot()
            if isinstance(error, project.CommitOutcomeUnknown):
                require(phase == "commit" and "COMMIT" in statements
                        and isinstance(error.__cause__, sqlite3.Error)
                        and error.__cause__.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT,
                        "recovery uncertain COMMIT lost cause")
                if after == before:
                    outcome = "unknown_rolled_back"
                else:
                    require(matches(after, candidate), "recovery COMMIT partially persisted")
                    model = candidate
                    outcome = "unknown_committed"
            else:
                require(after == before, "ordinary recovery cancellation hid a committed write")
                outcome = "rolled_back"
            # Independent test observer resolves uncertainty before retry, not the API.
            call(queue, operation, args)
            require(matches(snapshot(), model), "recovery retry consumed ID/token or lost state")
            utc[0] += 20_000_000
            while (delivery := call(queue, "claim", ["drain", 1])) is not None:
                call(queue, "ack", [delivery["task_id"], delivery["token"]])
        with queue_clock(lambda: utc[0]), Queue(db) as restarted:
            for key, task in model.keys.items():
                call(restarted, "enqueue", [task["payload"], key])
                expect_value_error(lambda: restarted.enqueue(["conflict"], key))
            require(call(restarted, "claim", ["empty", 1]) is None
                    and matches(snapshot(), model), "recovery cancellation restart lost completion")
        cases.append({"operation": operation, "phase": phase, "progress_calls": ticks,
                      "outcome": outcome, "same_connection_retry": True, "restart": True})
    return {"cases": cases, "scope": "copied hot journals; three post-recovery VM phases; observer-resolved retry; not power loss"}



def first_open_cancellation(folder, operation, before, now):
    """Interrupt constructor VM statements on hot copies, not recovery I/O itself."""
    import shutil

    source = folder / f"recovery-{operation}.db"
    cases = []
    for phase in ("pragma", "begin"):
        db = folder / f"cancel-open-{operation}-{phase}.db"
        shutil.copyfile(source, db)
        shutil.copyfile(str(source) + "-journal", str(db) + "-journal")
        original_connect = sqlite3.connect
        connections = []
        statements = []
        fired = False

        class OpeningConnection(sqlite3.Connection):
            closed = False

            def close(self):
                super().close()
                self.closed = True

        def trace(statement):
            statements.append(statement.strip())

        def cancel():
            nonlocal fired
            target = ("PRAGMA synchronous=FULL" if phase == "pragma" else "BEGIN IMMEDIATE")
            if not fired and statements and statements[-1] == target:
                fired = True
                return 1
            return 0

        def connect(*args, **kwargs):
            conn = original_connect(*args, **kwargs, factory=OpeningConnection)
            connections.append(conn)
            conn.set_trace_callback(trace)
            conn.set_progress_handler(cancel, 1)
            return conn

        error = None
        sqlite3.connect = connect
        try:
            queue = Queue(db)
            queue.close()
        except sqlite3.OperationalError as exc:
            error = exc
        finally:
            sqlite3.connect = original_connect
            # Capture cleanup before emergency cleanup; never hide an open connection.
            closed = len(connections) == 1 and connections[0].closed
            for conn in connections:
                if not conn.closed:
                    conn.close()
        require(fired and error is not None and error.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT,
                f"constructor cancellation not reached: {operation}/{phase}")
        require(closed, f"failed constructor leaked connection: {operation}/{phase}")
        try:
            connections[0].execute("SELECT 1")
        except sqlite3.ProgrammingError:
            pass
        else:
            raise AssertionError("failed constructor connection remains usable")

        journal = Path(str(db) + "-journal")
        hot_after_error = journal.exists() and journal.read_bytes()[:8] == bytes.fromhex("d9d505f920a163d7")
        model = QueueOracle()
        model.apply("enqueue", [{"original": "x" * 65536}, "original"], 1_700_000_000_000_000)
        if operation != "enqueue":
            model.apply("claim", ["original", 10], 1_700_000_000_000_000)
        args = {"enqueue": [{"retry": True}, "open-retry"], "claim": ["retry", 1],
                "ack": [1, 1], "nack": [1, 1], "reclaim_expired": []}[operation]

        def call(queue, op, values):
            expected = model.apply(op, values, utc[0])
            actual = getattr(queue, op)(*values)
            require(QueueOracle.identity(actual) == QueueOracle.identity(expected),
                    f"first-open retry mismatch: {operation}/{phase}/{op}")
            return actual

        utc = [now]
        with queue_clock(lambda: utc[0]), Queue(db) as queue:
            with closing(original_connect(db)) as observer:
                restored = json.loads(json.dumps([
                    observer.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                    observer.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()]))
                require(restored == before and observer.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                        "failed first open lost committed rows, sequence or integrity")
            call(queue, operation, args)
            utc[0] += 20_000_000
            while (delivery := call(queue, "claim", ["drain", 1])) is not None:
                call(queue, "ack", [delivery["task_id"], delivery["token"]])
        with queue_clock(lambda: utc[0]), Queue(db) as restarted:
            for key, task in model.keys.items():
                call(restarted, "enqueue", [task["payload"], key])
                expect_value_error(lambda: restarted.enqueue(["conflict"], key))
            require(call(restarted, "claim", ["empty", 1]) is None,
                    "first-open restart duplicated work")
        cases.append({"operation": operation, "phase": phase, "error": type(error).__name__,
                      "connection_closed": closed, "hot_journal_after_error": hot_after_error,
                      "exact_recovery": True, "retry_and_restart": True, "statements": statements})
    return {"cases": cases, "scope": "constructor VM cancellation on hot copies; not interruption inside recovery I/O"}


def transaction_crash(folder):
    """Kill writers after dirty pages spill, before COMMIT; recover hot journals."""
    import subprocess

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
            [sys.executable, "-S", "-B", str(ROOT / "selfcheck.py"), "--transaction-worker",
             str(db), str(marker), operation, str(now), str(task),
             str(owner["token"] if owner else 0)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            wait_for([marker], [proc])
            require(proc.stdout.readline().strip() != hashlib.sha256(json.dumps(before).encode("utf-8")).hexdigest(),
                    f"{operation}: no uncommitted mutation")
            proc.kill()
            stdout, stderr = proc.communicate(timeout=5)
            require(proc.returncode != 0, f"writer not killed: {stdout} {stderr}")
            with Path(str(db) + "-journal").open("rb") as stream:
                require(stream.read(8) == bytes.fromhex("d9d505f920a163d7"),
                        f"{operation}: no valid hot journal header")
            require(hashlib.sha256(db.read_bytes()).hexdigest() != disk_before,
                    f"{operation}: dirty pages never reached database file")
            recovery_copy = folder / f"recovery-{operation}.db"
            import shutil
            shutil.copyfile(db, recovery_copy)
            shutil.copyfile(str(db) + "-journal", str(recovery_copy) + "-journal")
            cancelled = recovery_cancellation(folder, operation, before, now)
            opening = first_open_cancellation(folder, operation, before, now)
            require(snapshot() == before, f"{operation}: recovery lost rows, ID, token or owner")
            # Preserve an unrecovered copy for mixed-consumer recovery, while
            # retaining every original single-connection rollback/retry assertion.
            mixed = hot_recovery_history(folder, operation, before, now)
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
                                  "retry_and_restart": True, "mixed_recovery": mixed,
                                  "recovery_cancellation": cancelled, "first_open_cancellation": opening}
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.communicate(timeout=5)
    return {"operations": results, "scope": "five pre-COMMIT kills; DELETE journal; not power loss"}


def lost_response(folder):
    """Kill after commit but before response; external storage is deliberately separate."""
    import subprocess

    base = 1_700_000_000_000_000
    payload = {"response": ["lost", None]}
    exits = {}

    def terminate(operation, db, task=0, token=0, effects="unused"):
        marker = folder / f"response-{operation}.ready"
        proc = subprocess.Popen(
            [sys.executable, "-S", "-B", str(Path(__file__).resolve()), "--response-worker",
             str(db), str(marker), operation, str(base), str(task), str(token), str(effects)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            wait_for([marker], [proc])
            proc.kill()
            stdout, stderr = proc.communicate(timeout=5)
            require(marker.read_text(encoding="utf-8") == "committed", "missing commit barrier")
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


def resource_fencing(folder):
    """Task-local generations cannot fence writes to a shared external resource."""
    base = 1_700_000_000_000_000
    db = folder / "resource-queue.db"
    effects = folder / "resource-effects.db"
    now = [base]
    with queue_clock(lambda: now[0]), Queue(db) as queue:
        first = queue.enqueue({"resource": "shared", "value": "older"}, "resource-a")
        second = queue.enqueue({"resource": "shared", "value": "newer"}, "resource-b")
        for generation in (1, 2):
            claim = queue.claim("retry-a", 10)
            require(claim["task_id"] == first and claim["token"] == generation,
                    "first task generation or FIFO changed")
            require(queue.nack(first, generation), "setup nack rejected")
        older = queue.claim("old-owner", 10)
        newer = queue.claim("new-owner", 20)
        require(older == {"task_id": first, "payload": {"resource": "shared", "value": "older"},
                          "token": 3, "lease_until_us": base + 10_000_000}, "older claim changed")
        require(newer == {"task_id": second, "payload": {"resource": "shared", "value": "newer"},
                          "token": 1, "lease_until_us": base + 20_000_000}, "newer claim changed")
        with closing(sqlite3.connect(effects)) as conn:
            with conn:
                conn.execute("CREATE TABLE resources(name TEXT PRIMARY KEY, token INTEGER, value TEXT)")
                conn.executemany("INSERT INTO resources VALUES (?, 0, 'initial')",
                                 [(name,) for name in ("strict", "delayed", "equal-strict", "equal-inclusive")])

            def write(name, token, value, inclusive=False):
                # Deliberately insufficient external policy: compare task token
                # as if it were a global resource version, in an atomic UPDATE.
                comparator = "<=" if inclusive else "<"
                with conn:
                    return conn.execute(
                        f"UPDATE resources SET token = ?, value = ? WHERE name = ? AND token {comparator} ?",
                        (token, value, name, token)).rowcount == 1

            require(write("strict", older["token"], "older"), "initial strict write rejected")
            require(write("equal-strict", 1, "older"), "initial equal strict write rejected")
            require(write("equal-inclusive", 1, "older", True), "initial inclusive write rejected")
            now[0] = older["lease_until_us"]
            require(queue.ack(first, 3) is False and queue.nack(first, 3) is False,
                    "expired owner mutated queue at deadline")
            require(write("strict", newer["token"], "newer") is False,
                    "task token unexpectedly behaved as a global increasing version")
            require(write("equal-strict", newer["token"], "newer") is False,
                    "strict comparator unexpectedly accepted equal task generations")
            require(write("equal-inclusive", newer["token"], "newer", True), "inclusive new write rejected")
            require(write("equal-inclusive", 1, "stale", True), "inclusive policy did not admit stale equal token")
            require(write("delayed", newer["token"], "newer"), "first observed write rejected")
            require(write("delayed", older["token"], "stale"), "expected stale higher task token accepted")
            require(queue.ack(second, newer["token"]), "valid second task ack rejected")
    with closing(sqlite3.connect(effects)) as conn:
        rows = conn.execute("SELECT * FROM resources ORDER BY name").fetchall()
    require(rows == [("delayed", 3, "stale"), ("equal-inclusive", 1, "stale"),
                     ("equal-strict", 1, "older"), ("strict", 3, "older")],
            "external policy counterexamples did not persist")
    with queue_clock(lambda: base + 10_000_000), Queue(db) as queue:
        require(queue.enqueue({"resource": "shared", "value": "newer"}, "resource-b") == second,
                "completed second task key lost on restart")
        recovered = queue.claim("recovery", 10)
        require(recovered["task_id"] == first and recovered["token"] == 4,
                "first task did not retain its own fencing sequence")
        require(queue.ack(first, 3) is False and queue.nack(first, 1) is False,
                "stale task generations accepted after restart")
        require(queue.ack(first, 4) and queue.claim("empty", 10) is None, "recovery failed to drain")
    return {"tasks": 2, "shared_resources": 1, "older_task_token": 3, "newer_task_token": 1,
            "valid_writes_rejected": 2, "stale_writes_accepted": 2,
            "queue_stale_ownership_rejected": True,
            "scope": "synthetic external policies; task-local tokens are not resource versions"}


def hot_recovery_history(folder, operation, before, now):
    """Three gated fresh openers recover a copied hot journal, then mix API calls."""
    import subprocess

    db = folder / f"recovery-{operation}.db"
    model = QueueOracle()
    payload = {"original": "x" * 65536}
    base = 1_700_000_000_000_000
    model.apply("enqueue", [payload, "original"], base)
    owner = None if operation == "enqueue" else model.apply("claim", ["original", 10], base)
    workers = []
    histories = []

    def call(queue, op, args, utc):
        expected = model.apply(op, args, utc)
        with queue_clock(lambda: utc):
            actual = getattr(queue, op)(*args)
        require(QueueOracle.identity(actual) == QueueOracle.identity(expected),
                f"hot recovery consumer mismatch: {op}")
        return actual

    def batch(calls, times, busy=False):
        nonlocal model
        for proc, (op, args), utc in zip(workers, calls, times):
            proc.stdin.write(json.dumps({"op": op, "args": args, "now": utc,
                                         "commit_busy": busy}) + "\n")
            proc.stdin.flush()
        for proc in workers:
            require(proc.stdout.readline().strip() == "armed", "recovery worker did not arm")
        history = []
        for proc in workers:
            proc.stdin.write("go\n")
            proc.stdin.flush()
            if busy:
                history.append(json.loads(proc.stdout.readline()))
        if not busy:
            history = [json.loads(proc.stdout.readline()) for proc in workers]
        with closing(sqlite3.connect(db)) as conn:
            snapshot = [[task, json.loads(value), state, token, deadline]
                        for task, value, state, token, deadline in conn.execute(
                            "SELECT task_id,payload_json,state,token,lease_until_us FROM tasks ORDER BY task_id")]
        matched = history_matches(model, history, snapshot)
        require(matched is not None, f"no legal post-recovery serialization: {history!r}")
        model = matched
        histories.append(history)
        return history

    try:
        # No SQLite connection touches this copy before all three openers are gated.
        for _ in range(3):
            workers.append(subprocess.Popen(
                [sys.executable, "-S", "-B", str(ROOT / "selfcheck.py"),
                 "--recovery-worker", str(db), "unused"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
        for proc in workers:
            require(proc.stdout.readline().strip() == "opening-armed", "recovery opener did not arm")
        for proc in workers:
            proc.stdin.write("go\n")
            proc.stdin.flush()
        digest = hashlib.sha256(json.dumps(before).encode("utf-8")).hexdigest()
        for proc in workers:
            opened = json.loads(proc.stdout.readline())
            require(opened == {"snapshot_sha256": digest, "integrity": "ok"},
                    "concurrent opener did not recover exact committed state/sequence")
            require(proc.stdout.readline().strip() == "ready", "recovery opener not ready")
        with closing(sqlite3.connect(db)) as conn:
            restored = [conn.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                        conn.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()]
        require(json.loads(json.dumps(restored)) == before, "concurrent recovery changed committed rows")
        # Recovery has completed on these same connections. A real shared reader
        # now blocks COMMIT, not BEGIN/UPDATE; each failed write must be atomic.
        args = ({"enqueue": [{"recovery": 1}, "recovery-key"],
                 "claim": ["recovered-0", 1], "ack": [1, 1],
                 "nack": [1, 1], "reclaim_expired": []})[operation]
        failed_times = ([owner["lease_until_us"] - offset for offset in (3, 2, 1)]
                        if operation in ("ack", "nack") else [now, now + 1, now + 2])
        with closing(sqlite3.connect(db, isolation_level=None)) as reader:
            # The parent is a separate process from all three writers; reuse it
            # for the shared lock instead of starting five more interpreters.
            reader.execute("BEGIN")
            locked = [reader.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                      reader.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()]
            require(json.loads(json.dumps(locked)) == before,
                    "post-recovery reader saw altered committed state")
            failed = batch([(operation, args)] * 3, failed_times, busy=True)
            require(all(h.get("error") == "SQLITE_BUSY" for h in failed),
                    "post-recovery writes did not all roll back at COMMIT")
            with closing(sqlite3.connect(db)) as conn:
                unchanged = [conn.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                             conn.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()]
                require(conn.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                        "post-recovery COMMIT rollback damaged integrity")
            require(json.loads(json.dumps(unchanged)) == before,
                    "post-recovery COMMIT rollback consumed rows, IDs, tokens or ownership")
            reader.execute("ROLLBACK")
        if owner is None:
            batch([("claim", [f"recovered-{i}", 1]) for i in range(3)], [now - 1, now, now + 1])
        else:
            deadline = owner["lease_until_us"]
            finish = "ack" if operation == "ack" else "nack"
            batch([(finish, [1, 1]), ("claim", ["replacement", 1]), ("reclaim_expired", [])],
                  [deadline - 1, deadline, deadline + 1])
        batch([("enqueue", [{"recovery": value}, "recovery-key"]) for value in (1, 1, 2)],
              [now - 1, now, now + 1])
        utc = max([now] + [t["deadline"] for t in model.tasks if t["state"] == "leased"])
        batch([("claim", ["boundary", 1]), ("reclaim_expired", []), ("ack", [1, 1])],
              [utc, utc + 1, utc - 1])
        utc = max([utc] + [t["deadline"] for t in model.tasks if t["state"] == "leased"]) + 1
        with Queue(db) as queue:
            while (delivery := call(queue, "claim", ["drain", 1], utc)) is not None:
                call(queue, "ack", [delivery["task_id"], delivery["token"]], utc)
        stale = batch([("ack", [1, 1]), ("nack", [1, 1]), ("reclaim_expired", [])],
                      [base - 1, base, base + 1])
        require(stale[0].get("result") is False and stale[1].get("result") is False,
                "post-recovery clock rollback revived completed ownership")
        for proc in workers:
            proc.stdin.close()
            proc.wait(timeout=10)
            require(proc.returncode == 0 and not proc.stderr.read(), "recovery worker failed")
        with Queue(db) as queue:
            for key, task in model.keys.items():
                call(queue, "enqueue", [task["payload"], key], utc)
                expect_value_error(lambda: queue.enqueue(["conflict", task["payload"]], key))
            require(call(queue, "claim", ["restart-empty", 1], utc) is None,
                    "post-recovery restart resurrected work")
        return {"processes": 3, "batches": len(histories), "operations": sum(map(len, histories)),
                "restored_snapshots": 3, "histories": histories,
                "shared_reader_transactions": 1, "commit_busy_rollbacks": len(failed),
                "scope": "copied hot journal; fresh openers; COMMIT rollback and same-connection retries; bounded UTC"}
    finally:
        for proc in workers:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=5)
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream and not stream.closed:
                    stream.close()


def history_matches(model, history, snapshot):
    """Enumerate only three-call orders, preserving non-overlapping real-time edges."""
    from copy import deepcopy
    from itertools import permutations

    for order in permutations(range(len(history))):
        positions = {index: position for position, index in enumerate(order)}
        if any(a["end"] < b["start"] and positions[i] > positions[j]
               for i, a in enumerate(history) for j, b in enumerate(history)):
            continue
        candidate = deepcopy(model)
        for index in order:
            call = history[index]
            # A verified failed COMMIT is an atomic no-op, not a successful model transition.
            if call.get("error") == "SQLITE_BUSY":
                if call.get("commit_busy") is not True or "result" in call:
                    break
                continue
            try:
                expected = {"result": candidate.apply(call["op"], call["args"], call["now"])}
            except ValueError:
                expected = {"error": "ValueError"}
            actual = {key: call[key] for key in ("result", "error") if key in call}
            if QueueOracle.identity(actual) != QueueOracle.identity(expected):
                break
        else:
            state = [[t["task_id"], t["payload"], t["state"], t["token"], t["deadline"]]
                     for t in candidate.tasks]
            if QueueOracle.identity(state) == QueueOracle.identity(snapshot):
                return candidate
    return None


def commit_retry_history(folder):
    """COMMIT rollback, forced worker exit, then mixed retries with fresh ownership."""
    import subprocess

    db = folder / "commit-history.db"
    base = 1_700_000_000_000_000
    model = QueueOracle()
    workers = []
    histories = []
    ordered_edges = 0
    terminations = []

    def start_worker():
        proc = subprocess.Popen(
            [sys.executable, "-S", "-B", str(ROOT / "selfcheck.py"),
             "--history-worker", str(db), "unused"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        workers.append(proc)
        require(proc.stdout.readline().strip() == "ready", "COMMIT history worker startup failed")
        return proc

    def snapshot():
        with closing(sqlite3.connect(db)) as conn:
            return [[task, json.loads(payload), state, token, deadline]
                    for task, payload, state, token, deadline in conn.execute(
                        "SELECT task_id,payload_json,state,token,lease_until_us FROM tasks ORDER BY task_id")]

    def call(queue, op, args, now):
        expected = model.apply(op, args, now)
        with queue_clock(lambda: now):
            actual = getattr(queue, op)(*args)
        require(QueueOracle.identity(actual) == QueueOracle.identity(expected),
                f"COMMIT history consumer mismatch: {op}: {actual!r} != {expected!r}")
        return actual

    def batch(calls, times, busy=False, serial=False):
        nonlocal model, ordered_edges
        for proc, (op, args), now in zip(workers, calls, times):
            proc.stdin.write(json.dumps({"op": op, "args": args, "now": now,
                                         "commit_busy": busy}) + "\n")
            proc.stdin.flush()
        for proc in workers:
            require(proc.stdout.readline().strip() == "armed", "COMMIT history worker did not arm")
        history = [None] * 3
        for index in (2, 0, 1):
            proc = workers[index]
            proc.stdin.write("go\n")
            proc.stdin.flush()
            if serial:
                history[index] = json.loads(proc.stdout.readline())
        for index, proc in enumerate(workers):
            if history[index] is None:
                history[index] = json.loads(proc.stdout.readline())
        matched = history_matches(model, history, snapshot())
        require(matched is not None, f"no legal COMMIT retry serialization: {history!r}")
        model = matched
        ordered_edges += sum(a["end"] < b["start"] for a in history for b in history)
        histories.append(history)
        return history

    with Queue(db):
        pass
    try:
        for _ in range(3):
            start_worker()
        for operation in ("ack", "nack", "enqueue", "claim", "reclaim_expired"):
            now = base + len(histories) * 10_000_000
            with Queue(db) as queue:
                task = call(queue, "enqueue", [{"history": operation}, operation], now)
                owner = call(queue, "claim", ["original", 1], now)
                if operation in ("claim", "reclaim_expired"):
                    call(queue, "enqueue", [{"follower": operation}, f"{operation}-follower"], now)
            deadline = owner["lease_until_us"]
            args = [task, owner["token"]]
            if operation == "enqueue":
                args = [{"retry": 1}, "enqueue-retry"]
            elif operation == "claim":
                args = ["replacement", 1]
            elif operation == "reclaim_expired":
                args = []
            failed_times = ([deadline - 3, deadline - 2, deadline - 1]
                            if operation in ("ack", "nack", "enqueue")
                            else [deadline, deadline + 1, deadline + 2])
            marker = folder / f"history-{operation}-reader"
            gate = folder / f"history-{operation}-release"
            reader = subprocess.Popen(
                [sys.executable, "-S", "-B", str(ROOT / "selfcheck.py"), "--read-worker",
                 str(db), str(marker), str(gate)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                wait_for([marker], [reader])
                before = json.loads(reader.stdout.readline())
                failed = batch([(operation, args)] * 3, failed_times, busy=True, serial=True)
                require(all(h.get("error") == "SQLITE_BUSY" for h in failed),
                        "COMMIT history did not fail all three writes")
                # The failed call returned after ROLLBACK, but this process never
                # retries or closes Queue gracefully. Other workers stay alive.
                index = len(terminations) % len(workers)
                doomed = workers[index]
                require(doomed.poll() is None, "COMMIT worker exited before forced termination")
                doomed.kill()
                stdout, stderr = doomed.communicate(timeout=5)
                require(doomed.returncode != 0 and not stdout and not stderr,
                        "COMMIT worker termination produced an unexpected response")
                terminations.append({"operation": operation, "worker": index,
                                     "exit_code": doomed.returncode})
                gate.touch()
                stdout, stderr = reader.communicate(timeout=5)
                require(reader.returncode == 0 and not stdout and not stderr, "COMMIT history reader failed")
                with closing(sqlite3.connect(db)) as conn:
                    after = [conn.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                             conn.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()]
                require(json.loads(json.dumps(after)) == before, "COMMIT history failures changed rows/IDs")
            finally:
                if reader.poll() is None:
                    reader.kill()
                reader.communicate(timeout=5)
            # Queue initialization itself needs a write lock: release the shared
            # reader before replacing only the dead worker's connection/process.
            replacement = start_worker()
            workers[index] = replacement
            workers.pop()
            with closing(sqlite3.connect(db)) as conn:
                require(conn.execute("PRAGMA integrity_check").fetchone() == ("ok",),
                        "COMMIT worker restart damaged database integrity")
                recovered = [conn.execute("SELECT * FROM tasks ORDER BY task_id").fetchall(),
                             conn.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall()]
            require(json.loads(json.dumps(recovered)) == before,
                    "COMMIT worker restart consumed rows, IDs or tokens before retry")
            if operation in ("enqueue", "claim", "reclaim_expired"):
                if operation == "enqueue":
                    retries = batch([("enqueue", [{"retry": value}, "enqueue-retry"])
                                     for value in (1, 1, 2)],
                                    [deadline - 1, deadline, deadline + 1])
                    ids = [h["result"] for h in retries if "result" in h]
                    require(ids and set(ids) == {task + 1}
                            and any(h.get("error") == "ValueError" for h in retries),
                            "enqueue rollback consumed ID/key or lost conflicting-key rejection")
                else:
                    batch([(operation, args), ("claim", ["competitor", 1]),
                           ("reclaim_expired", [])], [deadline, deadline + 1, deadline - 1])
                # Consumer drain checks FIFO, rolled-back reclamation and every token.
                now = max([deadline] + [t["deadline"] for t in model.tasks
                                        if t["state"] == "leased"]) + 1
                with Queue(db) as queue:
                    while (delivery := call(queue, "claim", ["drain", 1], now)) is not None:
                        call(queue, "ack", [delivery["task_id"], delivery["token"]], now)
                stale = [task, owner["token"]]
                fenced = batch([("ack", stale), ("nack", stale), ("reclaim_expired", [])],
                               [deadline - 1, deadline - 2, deadline - 3], serial=True)
                require(fenced[0].get("result") is False and fenced[1].get("result") is False,
                        "new-operation retry revived drained ownership after UTC rollback")
                continue
            batch([(operation, args), ("claim", ["replacement", 1]), ("reclaim_expired", [])],
                  [deadline - 1, deadline, deadline + 1])
            # Advance past any competitor lease, then roll old workers back before
            # the original deadline. Replacement or completion must still fence them.
            now = max([deadline] + [t["deadline"] for t in model.tasks if t["state"] == "leased"]) + 1
            with Queue(db) as queue:
                replacement = call(queue, "claim", ["drain", 1], now)
            fenced = batch([("ack", args), ("nack", args), ("reclaim_expired", [])],
                           [deadline - 1, deadline - 2, deadline - 3], serial=True)
            require(fenced[0].get("result") is False and fenced[1].get("result") is False,
                    "UTC rollback revived COMMIT retry ownership")
            with Queue(db) as queue:
                if replacement is not None:
                    require(replacement["task_id"] == task and replacement["token"] > owner["token"],
                            "COMMIT retry drain did not fence original generation")
                    call(queue, "ack", [task, replacement["token"]], now)
                require(call(queue, "claim", ["empty", 1], now) is None, "COMMIT retry duplicated work")
        for proc in workers:
            proc.stdin.close()
            proc.wait(timeout=10)
            require(proc.returncode == 0 and not proc.stderr.read(), "COMMIT history worker failed")
        with Queue(db) as restarted:
            for key, task in model.keys.items():
                call(restarted, "enqueue", [task["payload"], key], now)
                expect_value_error(lambda: restarted.enqueue(["conflict", task["payload"]], key))
            require(call(restarted, "claim", ["restart-empty", 1], now) is None,
                    "COMMIT history restart resurrected work")
        return {"processes": 3, "shared_reader_processes": 5, "batches": len(histories),
                "operations": sum(map(len, histories)), "commit_busy_rollbacks": 15,
                "ordered_edges": ordered_edges, "histories": histories,
                "forced_terminations": terminations, "spawned_worker_processes": 3 + len(terminations),
                "scope": "five-operation COMMIT rollback then kill/restart and mixed UTC retries; bounded schedules"}
    finally:
        for proc in workers:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=5)
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream and not stream.closed:
                    stream.close()


def concurrent_history(folder):
    """Persistent real processes; independent bounded linearizability oracle."""
    import subprocess

    import random

    db = folder / "history.db"
    model = QueueOracle()
    workers = []
    now = 1_700_000_000_000_000
    histories = []
    conflicts = 0
    seeds = (230261213, 230261214, 230261215)
    ordered_edges = 0
    skewed_batches = 0
    try:
        for _ in range(3):
            workers.append(subprocess.Popen(
                [sys.executable, "-S", "-B", str(ROOT / "selfcheck.py"),
                 "--history-worker", str(db), "unused"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
        for proc in workers:
            require(proc.stdout.readline().strip() == "ready", "history worker startup failed")
        for batch in range(8 + 12 * len(seeds)):
            if batch == 0:
                calls = [("enqueue", [{"v": v}, "shared"]) for v in (1, 1, 2)]
            elif batch == 1:
                calls = [("claim", [f"owner-{i}", 1]) for i in range(3)]
            elif batch == 2:
                calls = [("ack", [1, 1]), ("nack", [1, 1]),
                         ("enqueue", [model.tasks[0]["payload"], "shared"])]
            elif batch == 3:
                calls = [("enqueue", [{"fresh": i}, f"fresh-{i}"]) for i in range(3)]
            elif batch == 4:
                calls = [("claim", [f"fresh-owner-{i}", 1]) for i in range(3)]
            elif batch == 5:
                leased = next(t for t in model.tasks if t["state"] == "leased")
                now = leased["deadline"]
                calls = [("reclaim_expired", []), ("claim", ["replacement", 1]),
                         ("ack", [leased["task_id"], leased["token"]])]
            elif batch == 6:
                leased = next(t for t in model.tasks if t["state"] == "leased")
                calls = [("nack", [leased["task_id"], leased["token"]]),
                         ("claim", ["competitor", 1]),
                         ("ack", [leased["task_id"], leased["token"] - 1])]
            elif batch == 7:
                calls = [("enqueue", [{"v": 3}, "shared"]),
                         ("ack", [1, 1]), ("reclaim_expired", [])]
            else:
                offset = (batch - 8) % 12
                seed = seeds[(batch - 8) // 12]
                if offset == 0:
                    rng = random.Random(seed)
                leased = [t for t in model.tasks if t["state"] == "leased"]
                if leased:
                    now = rng.choice(leased)["deadline"] + (-1, 0, 1)[offset % 3]
                else:
                    now += rng.choice((-1_000_000, 0, 1_000_000))
                key = f"seed-{seed}-{rng.randrange(3)}"
                payload = rng.choice((None, 1, 1.0, True, {"seed": seed, "v": [0.0, -0.0]}))
                if offset == 0:
                    calls = [("enqueue", [payload, key])] * 2 + [("enqueue", [[payload], key])]
                elif offset == 1:
                    calls = [("claim", [f"seed-owner-{i}", rng.choice((0.000001, 0.25, 1, 3))])
                             for i in range(3)]
                else:
                    calls = []
                    for i in range(3):
                        op = rng.choice(("enqueue", "claim", "ack", "nack", "reclaim_expired"))
                        if op == "enqueue":
                            chosen = rng.choice(list(model.keys))
                            value = model.keys[chosen]["payload"] if rng.randrange(2) else payload
                            args = [value, chosen]
                        elif op == "claim":
                            args = [f"mixed-{i}", rng.choice((0.000001, 0.25, 1, 3))]
                        elif op in ("ack", "nack"):
                            task = rng.choice(model.tasks)
                            args = [task["task_id"], max(1, task["token"] + rng.choice((-1, 0, 1)))]
                        else:
                            args = []
                        calls.append((op, args))
                    # Guarantee fresh keys beyond the initial duplicate race.
                    if offset in (4, 8):
                        calls[0] = ("enqueue", [payload, f"seed-{seed}-fresh-{offset}"])
            # Worker-local UTC is not an ordering clock. In particular, a later
            # transaction may sample an earlier UTC and revive an unreclaimed lease.
            times = [now] * 3
            if batch == 5:
                times = [now + 1, now, now - 1]
            elif batch >= 8:
                shifts = [-1, 0, 1]
                rng.shuffle(shifts)
                times = [now + shift for shift in shifts]
            skewed_batches += len(set(times)) > 1
            for proc, (op, args), sampled in zip(workers, calls, times):
                proc.stdin.write(json.dumps({"op": op, "args": args, "now": sampled}) + "\n")
                proc.stdin.flush()
            for proc in workers:
                require(proc.stdout.readline().strip() == "armed", "history worker did not arm")
            order = list(range(3))
            if batch >= 8:
                rng.shuffle(order)
            history = [None] * 3
            for position, index in enumerate(order):
                proc = workers[index]
                proc.stdin.write("go\n")
                proc.stdin.flush()
                # Alternate overlapping, serial and one-before-two schedules.
                if batch >= 8 and (offset % 3 == 1 or (offset % 3 == 2 and position == 0)):
                    history[index] = json.loads(proc.stdout.readline())
            for index, proc in enumerate(workers):
                if history[index] is None:
                    history[index] = json.loads(proc.stdout.readline())
            ordered_edges += sum(a["end"] < b["start"] for a in history for b in history)
            with closing(sqlite3.connect(db)) as conn:
                snapshot = [[task, json.loads(payload), state, token, deadline]
                            for task, payload, state, token, deadline in conn.execute(
                                "SELECT task_id,payload_json,state,token,lease_until_us "
                                "FROM tasks ORDER BY task_id")]
            matched = history_matches(model, history, snapshot)
            require(matched is not None, f"no legal serialization: {history!r}; {snapshot!r}")
            model = matched
            conflicts += sum("error" in call for call in history)
            histories.append(history)
        for proc in workers:
            proc.stdin.close()
            proc.wait(timeout=10)
            require(proc.returncode == 0 and not proc.stderr.read(), "history worker failed")
        # Restart and drain through consumers, comparing every result to the model.
        now = max([now] + [t["deadline"] for t in model.tasks if t["state"] == "leased"]) + 1
        with queue_clock(lambda: now), Queue(db) as queue:
            while True:
                expected = model.apply("claim", ["drain", 1], now)
                actual = queue.claim("drain", 1)
                require(QueueOracle.identity(actual) == QueueOracle.identity(expected),
                        "history restart/drain claim mismatch")
                if actual is None:
                    break
                args = [actual["task_id"], actual["token"]]
                require(queue.ack(*args) == model.apply("ack", args, now), "history drain ack")
            require(all(t["state"] == "done" for t in model.tasks), "history drain left live tasks")
            for key, task in model.keys.items():
                require(queue.enqueue(task["payload"], key) == task["task_id"],
                        "history completed key lost")
        return {"processes": 3, "batches": len(histories), "operations": sum(map(len, histories)),
                "seeds": seeds, "seeded_batches": 12 * len(seeds), "ordered_edges": ordered_edges,
                "skewed_batches": skewed_batches, "conflicts": conflicts, "histories": histories,
                "scope": "44 three-call histories; 37 with distinct worker UTC; real-time edges and persisted state; not exhaustive"}
    finally:
        for proc in workers:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=5)
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream and not stream.closed:
                    stream.close()


def main():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Lock
    import tempfile
    import subprocess

    total = time.perf_counter()
    results = {"input_hashes": input_hashes(), "checks": []}
    progress_lock = Lock()

    def progress(check, status, start):
        event = {"check": check.__name__, "status": status}
        if status != "started":
            event["seconds"] = round(time.perf_counter() - start, 6)
        with progress_lock:
            print(json.dumps(event), file=sys.stderr, flush=True)

    def measured(check, folder, isolated=False):
        start = time.perf_counter()
        progress(check, "started", start)
        try:
            if isolated:
                folder.mkdir()
                proc = subprocess.run(
                    [sys.executable, "-S", "-B", str(ROOT / "selfcheck.py"),
                     "--check-worker", check.__name__, str(folder)],
                    capture_output=True, text=True, timeout=35)
                require(proc.returncode == 0 and not proc.stderr,
                        f"isolated {check.__name__} failed: {proc.stdout}\n{proc.stderr}")
                detail = json.loads(proc.stdout)
            else:
                detail = check(folder)
        except BaseException:
            progress(check, "failed", start)
            raise
        progress(check, "passed", start)
        return {"name": check.__name__, "status": "passed",
                "seconds": round(time.perf_counter() - start, 6), "measurements": detail}

    with tempfile.TemporaryDirectory(prefix="durable-queue-check-") as temp:
        folder = Path(temp)
        # Clock-controlled lanes run in separate interpreters and directories.
        with ThreadPoolExecutor(max_workers=3) as executor:
            # Split the longest serial group across the same three slots. Each
            # component has its own database directory and process-local UTC.
            commit_start = time.perf_counter()
            commit_result = executor.submit(measured, commit_contention,
                                            folder / "commit-contention", True)
            crash_result = executor.submit(measured, transaction_crash,
                                           folder / "transaction-crash", True)
            cli_result = executor.submit(measured, cli, folder)
            commit_parts = {name: executor.submit(measured, check, folder / name, True)
                            for name, check in (("mixed_process_retries", commit_retry_history),
                                                ("cancellation", cancellation),
                                                ("deadline_retries", commit_retry_deadlines))}
            state_result = executor.submit(measured, state_machine,
                                           folder / "state-machine", True)
            history_result = executor.submit(measured, concurrent_history,
                                             folder / "concurrent-history", True)
            pending = {transaction_crash: crash_result,
                       state_machine: state_result, concurrent_history: history_result}
            for check in (basic, expiration, crash_restart, concurrency, lock_contention,
                          commit_contention, transaction_crash, lost_response, resource_fencing,
                          clock_jumps, state_machine, concurrent_history, malformed):
                if check is commit_contention:
                    result = commit_result.result()
                    for name, future in commit_parts.items():
                        result["measurements"][name] = future.result()["measurements"]
                    result["seconds"] = round(time.perf_counter() - commit_start, 6)
                else:
                    result = pending[check].result() if check in pending else measured(check, folder)
                results["checks"].append(result)
            results["checks"].append(cli_result.result())
    results["status"] = "passed"
    results["seconds"] = round(time.perf_counter() - total, 6)
    print(json.dumps(results, ensure_ascii=True, indent=2))
    return 0


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--check-worker":
        checks = {check.__name__: check for check in
                  (transaction_crash, commit_contention, state_machine, concurrent_history,
                   commit_retry_history, cancellation, commit_retry_deadlines)}
        require(sys.argv[2] in checks, "unsupported isolated check")
        print(json.dumps(checks[sys.argv[2]](Path(sys.argv[3])), ensure_ascii=True))
        sys.exit(0)
    if len(sys.argv) > 1 and sys.argv[1] in ("--crash-worker", "--race", "--lock-worker", "--read-worker",
                                           "--transaction-worker", "--response-worker", "--history-worker",
                                           "--recovery-worker"):
        sys.exit(child(sys.argv[1:]))
    sys.exit(main())