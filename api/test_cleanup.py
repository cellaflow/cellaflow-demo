"""Unit tests for expired-run cleanup. No engine: workers, processes and the clock are controlled.

Agent processes are replaced by ``FakeProcess`` (one test uses a real child), the without-Cellaflow
worker by a ``NaiveWorker`` that runs until it is stopped, and time by ``Clock``. The tests use no
fixtures, so they run under pytest or by calling the ``test_*`` functions directly.
"""

import contextlib
import logging
import multiprocessing as mp
import os
import shutil
import tempfile
import threading
import time
from pathlib import Path
from unittest import mock

os.environ.setdefault("DEMO_RUNS_PER_IP_PER_MINUTE", "100")
os.environ.setdefault("DEMO_MAX_ACTIVE_RUNS", "100")

from fastapi import HTTPException  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

import agents  # noqa: E402
import app as demo  # noqa: E402

REAL_NOW_MS = demo.now_ms


def wait_for(condition, timeout: float = 5.0, what: str = "condition") -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.005)
    raise AssertionError(f"timed out waiting for {what}")


def within(seconds: float, fn, *args):
    """Calls fn on a thread and fails, instead of hanging, if it blocks (a held lock)."""
    box: dict = {}

    def target() -> None:
        try:
            box["result"] = fn(*args)
        except BaseException as exc:  # noqa: BLE001
            box["error"] = exc

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(seconds)
    assert not thread.is_alive(), f"{fn.__name__} blocked: a lock is held"
    if "error" in box:
        raise box["error"]
    return box.get("result")


class Clock:
    def __init__(self) -> None:
        self.offset_ms = 0

    def __call__(self) -> int:
        return REAL_NOW_MS() + self.offset_ms

    def advance(self, seconds: float) -> None:
        self.offset_ms += int(seconds * 1000)


class FakeProcess:
    """Stands in for a multiprocessing.Process and records which thread called what."""

    def __init__(self, ctx: "FakeCtx", target, args, daemon) -> None:
        self.ctx = ctx
        self.args = args
        self.pid = 4_000_000 + len(ctx.processes)  # not a real pid: signalling it would be a bug
        self.alive = False
        self.exitcode = None
        self.done = threading.Event()
        self.started = threading.Event()
        self.calls: list = []
        self.kill_calls = 0
        self.closed = False
        self._note("create")

    def _note(self, method: str) -> None:
        self.calls.append((method, threading.get_ident()))

    def start(self) -> None:
        self._note("start")
        self.ctx.starting.set()
        assert self.ctx.start_gate.wait(10)
        self.alive = True
        self.started.set()

    def is_alive(self) -> bool:
        self._note("is_alive")
        if self.ctx.is_alive_failures > 0:
            self.ctx.is_alive_failures -= 1
            raise OSError("liveness check failed")
        return self.alive

    def join(self, timeout=None) -> None:
        self._note("join")
        if self.ctx.join_failures > 0:
            self.ctx.join_failures -= 1
            raise InterruptedError("join interrupted")
        self.done.wait(timeout)

    def kill(self) -> None:
        self._note("kill")
        self.kill_calls += 1
        if self.ctx.stubborn and not self.ctx.allow_death.is_set():
            return
        self.exit(self.ctx.kill_exit_code)

    def exit(self, code: int) -> None:
        if self.alive:
            self.alive = False
            self.exitcode = code
            self.done.set()

    def close(self) -> None:
        self._note("close")
        self.closed = True

    def threads(self) -> set:
        return {ident for _, ident in self.calls}


class FakeCtx:
    def __init__(self) -> None:
        self.processes: list = []
        self.start_gate = threading.Event()
        self.start_gate.set()
        self.starting = threading.Event()
        self.stubborn = False  # kill() has no effect until allow_death is set
        self.allow_death = threading.Event()
        self.kill_exit_code = -9  # 0 simulates a process that completed as the kill landed
        self.join_failures = 0  # the next this-many join() calls raise InterruptedError
        self.is_alive_failures = 0  # the next this-many is_alive() calls raise OSError

    def Process(self, target=None, args=(), daemon=None) -> FakeProcess:  # noqa: N802
        process = FakeProcess(self, target, args, daemon)
        self.processes.append(process)
        return process

    def release_all(self) -> None:
        self.start_gate.set()
        self.allow_death.set()
        for process in list(self.processes):
            process.exit(0)


class NaiveWorker:
    """The without-Cellaflow agent: runs until stopped, the way a killed agent ends."""

    def __init__(self) -> None:
        self.stops: list = []
        self.threads: list = []
        self.finish = threading.Event()

    def __call__(self, number, orders_path, emails_path, report, stopped) -> None:
        self.stops.append(stopped)
        self.threads.append(threading.get_ident())
        while not self.finish.is_set():
            if stopped.is_set():
                raise agents.Stopped()
            time.sleep(0.002)


class Sandbox:
    def __init__(self, ctx, worker, clock, tmp) -> None:
        self.ctx, self.worker, self.clock, self.tmp = ctx, worker, clock, tmp
        self.runs: list = []

    def start(self, count: int = 1):
        run = demo.create_run()
        self.runs.append(run)
        demo.launch(run, count)
        return run

    def age(self, run, seconds: float) -> None:
        """Moves the clock so that the run is `seconds` old."""
        self.clock.offset_ms = 0
        self.clock.advance(seconds - (REAL_NOW_MS() - run.created_ms) / 1000)

    def running(self, run, processes: int = 1) -> None:
        wait_for(lambda: len(self.ctx.processes) >= processes
                 and all(p.started.is_set() for p in self.ctx.processes)
                 and len(self.worker.stops) >= processes, what="agents running")

    def supervisors(self, run) -> list:
        return [a.supervisor for arm in demo.ARMS for a in run.agents[arm]]


@contextlib.contextmanager
def sandbox(restart_delay: float = 0.01, ctx=None):
    tmp = tempfile.mkdtemp(prefix="demo-cleanup-")
    sb = Sandbox(ctx or FakeCtx(), NaiveWorker(), Clock(), tmp)
    patches = [
        mock.patch.object(demo, "DATA_DIR", Path(tmp)),
        mock.patch.object(demo, "now_ms", sb.clock),
        mock.patch.object(demo, "RESTART_DELAY_SECONDS", restart_delay),
        mock.patch.object(demo, "POLL_SECONDS", 0.005),
        mock.patch.object(demo, "AGENT_DEADLINE_SECONDS", 600.0),
        mock.patch.object(demo, "CTX", sb.ctx),
        mock.patch.object(agents, "run_naive_agent", sb.worker),
    ]
    with contextlib.ExitStack() as stack:
        for p in patches:
            stack.enter_context(p)
        try:
            yield sb
        finally:
            sb.ctx.release_all()
            sb.worker.finish.set()
            for run in sb.runs:
                for thread in demo.retire_run(run):
                    thread.join(5)
                    assert not thread.is_alive(), "a supervisor outlived its test"
                demo.RUNS.pop(run.id, None)
            shutil.rmtree(tmp, ignore_errors=True)


@contextlib.contextmanager
def captured_log():
    records: list = []

    class Handler(logging.Handler):
        def emit(self, record) -> None:
            records.append(record.getMessage())

    handler = Handler()
    demo.log.addHandler(handler)
    try:
        yield records
    finally:
        demo.log.removeHandler(handler)


def states(run) -> list:
    return [a.state for arm in demo.ARMS for a in run.agents[arm]]


# --- Late restart --------------------------------------------------------------------------


def test_a_restart_after_a_kill_happens_while_the_run_is_live():
    with sandbox() as sb:
        run = sb.start(1)
        sb.running(run)
        demo.kill(run, 1)
        wait_for(lambda: len(sb.ctx.processes) == 2 and len(sb.worker.stops) == 2,
                 what="both arms restarted")
        assert sb.ctx.processes[0].exitcode == -9
        assert [a.attempt for arm in demo.ARMS for a in run.agents[arm]] == [2, 2]
        assert [a.kills for arm in demo.ARMS for a in run.agents[arm]] == [1, 1]


def test_a_restart_delay_that_outlasts_the_ttl_does_not_restart():
    with sandbox() as sb:
        entered, gate = threading.Semaphore(0), threading.Event()

        def delay(run) -> bool:
            entered.release()
            assert gate.wait(10)
            return run.retire_event.is_set()

        with mock.patch.object(demo, "wait_restart_delay", delay):
            run = sb.start(1)
            sb.running(run)
            demo.kill(run, 1)
            assert entered.acquire(timeout=5) and entered.acquire(timeout=5)
            sb.clock.advance(demo.RUN_TTL_SECONDS + 1)  # the TTL passes during the delay
            gate.set()
            for thread in sb.supervisors(run):
                thread.join(5)
                assert not thread.is_alive()
        assert len(sb.ctx.processes) == 1 and len(sb.worker.stops) == 1
        assert states(run) == ["killed", "killed"]


def test_retirement_interrupts_the_restart_delay():
    with sandbox(restart_delay=60) as sb:
        run = sb.start(1)
        sb.running(run)
        demo.kill(run, 1)
        wait_for(lambda: states(run) == ["killed", "killed"], what="both killed")
        started = time.monotonic()
        threads = demo.retire_run(run)
        for thread in threads:
            thread.join(5)
            assert not thread.is_alive()
        assert time.monotonic() - started < 5
        assert len(sb.ctx.processes) == 1


def test_a_kill_that_completes_the_process_first_is_not_restarted():
    ctx = FakeCtx()
    ctx.kill_exit_code = 0  # the process finished normally as the kill landed
    with sandbox(ctx=ctx) as sb:
        run = sb.start(1)
        sb.running(run)
        demo.kill(run, 1)
        agent = run.agents[demo.CELLAFLOW][0]
        wait_for(lambda: agent.state == "done", what="the agent to be done")
        time.sleep(0.1)
        assert len(sb.ctx.processes) == 1 and agent.attempt == 1
        assert agent.kills == 1  # the kill was still accepted and counted


# --- Kill before launch --------------------------------------------------------------------


def test_a_kill_before_the_child_exists_still_kills_it_and_restarts():
    ctx = FakeCtx()
    ctx.start_gate.clear()
    with sandbox(ctx=ctx) as sb:
        run = sb.start(1)
        assert ctx.starting.wait(5)  # the supervisor is inside Process.start()
        demo.kill(run, 1)  # nothing to signal yet: this must only be a request
        ctx.start_gate.set()
        wait_for(lambda: len(ctx.processes) == 2, what="the restart")
        first = ctx.processes[0]
        assert first.exitcode == -9 and first.kill_calls >= 1
        ctx.processes[1].exit(0)
        agent = run.agents[demo.CELLAFLOW][0]
        wait_for(lambda: agent.state == "done", what="done after the restart")
        assert agent.kills == 1 and agent.attempt == 2


def test_an_attempt_whose_stop_is_already_set_launches_nothing():
    with sandbox() as sb:
        run = demo.Run(id="direct")
        for arm in demo.ARMS:
            agent = demo.Agent(number=1, arm=arm, attempt=1)
            agent.kill_requested = True
            agent.stop.set()
            assert demo.run_attempt(run, agent, 1, agent.stop) == "killed"
        assert sb.ctx.processes == [] and sb.worker.stops == []


def test_an_attempt_in_an_expired_run_launches_nothing():
    with sandbox() as sb:
        run = demo.Run(id="direct")
        run.created_ms -= (demo.RUN_TTL_SECONDS + 1) * 1000
        for arm in demo.ARMS:
            agent = demo.Agent(number=1, arm=arm, attempt=1)
            assert demo.run_attempt(run, agent, 1, agent.stop) == "expired"
        assert sb.ctx.processes == [] and sb.worker.stops == []


def test_the_naive_agent_checks_for_a_stop_before_it_writes():
    tmp = tempfile.mkdtemp(prefix="demo-naive-")
    try:
        orders, emails = os.path.join(tmp, "orders.jsonl"), os.path.join(tmp, "emails.jsonl")
        with mock.patch.dict(agents.STEP_SECONDS, {"price": 0, "order": 0, "confirm": 0}):
            def run_until(stop_at):
                stop = threading.Event()

                def report(kind, **fields):
                    if (fields.get("step"), fields.get("state")) == stop_at:
                        stop.set()  # a kill arrives just before the step's write

                try:
                    agents.run_naive_agent(1, orders, emails, report, stop)
                except agents.Stopped:
                    return True
                return False

            assert run_until(("price", "running"))
            assert not os.path.exists(orders)
            assert run_until(("order", "running"))
            assert not os.path.exists(orders)
            assert run_until(("confirm", "running"))
            assert len(agents.read_records(orders)) == 1
            assert not os.path.exists(emails)
            # A stop before the agent begins reports and writes nothing.
            stop = threading.Event()
            stop.set()
            reports = []
            try:
                agents.run_naive_agent(1, orders, emails, lambda *a, **k: reports.append(a), stop)
                raise AssertionError("expected Stopped")
            except agents.Stopped:
                pass
            assert reports == []
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# --- Ownership -------------------------------------------------------------------------------


def test_only_the_supervisor_touches_its_process_and_no_pid_is_signalled():
    with sandbox() as sb:
        def no_raw_signal(*args, **kwargs):
            raise AssertionError("a pid was signalled directly")

        with mock.patch.object(demo.os, "kill", no_raw_signal):
            run = sb.start(1)
            sb.running(run)
            demo.kill(run, 1)  # from this thread, not the supervisor's
            wait_for(lambda: sb.ctx.processes[0].exitcode == -9, what="the kill")
        supervisor = run.agents[demo.CELLAFLOW][0].supervisor.ident
        process = sb.ctx.processes[0]
        methods = {m for m, _ in process.calls}
        assert {"start", "is_alive", "join", "kill", "close"} <= methods
        assert process.threads() == {supervisor}
        assert threading.get_ident() != supervisor
        # The naive agent also runs on its own supervisor thread.
        assert sb.worker.threads[0] == run.agents[demo.NAIVE][0].supervisor.ident


def test_a_transient_join_failure_does_not_make_the_supervisor_forget_the_child():
    ctx = FakeCtx()
    ctx.join_failures = 30
    ctx.is_alive_failures = 30
    with sandbox(ctx=ctx) as sb:
        run = sb.start(1)
        sb.running(run)
        agent = run.agents[demo.CELLAFLOW][0]
        wait_for(lambda: ctx.join_failures == 0 and ctx.is_alive_failures == 0,
                 what="the transient failures")
        process = ctx.processes[0]
        time.sleep(0.05)
        assert agent.supervisor.is_alive() and process.alive
        assert process.kill_calls == 0  # a monitor failure alone never kills early
        process.exit(0)
        wait_for(lambda: agent.state == "done", what="a normal finish")
        assert process.closed and len(ctx.processes) == 1


def test_the_deadline_kills_the_child_even_while_is_alive_keeps_failing():
    ctx = FakeCtx()
    ctx.is_alive_failures = 10**9  # the liveness check never works
    with sandbox(ctx=ctx) as sb, mock.patch.object(demo, "AGENT_DEADLINE_SECONDS", 0.05):
        run = sb.start(1)
        sb.running(run)
        process = ctx.processes[0]
        wait_for(lambda: process.kill_calls >= 1, what="a deadline kill")
        assert not process.alive  # killed although is_alive never answered
        ctx.is_alive_failures = 0
        wait_for(lambda: process.closed, what="the child to be reaped")


def test_a_stop_kills_the_child_even_while_is_alive_keeps_failing():
    ctx = FakeCtx()
    with sandbox(ctx=ctx) as sb:
        run = sb.start(1)
        sb.running(run)
        process = ctx.processes[0]
        ctx.is_alive_failures = 10**9
        demo.kill(run, 1)
        wait_for(lambda: process.kill_calls >= 1, what="a stop kill")
        assert not process.alive
        ctx.is_alive_failures = 0
        wait_for(lambda: process.closed, what="the child to be reaped")


def test_a_kill_that_finds_no_process_is_not_treated_as_exit():
    ctx = FakeCtx()
    with sandbox(ctx=ctx) as sb:
        run = sb.start(1)
        sb.running(run)
        process = ctx.processes[0]

        def gone() -> None:
            process.kill_calls += 1
            if process.kill_calls == 1:
                raise ProcessLookupError()
            process.exit(-9)

        process.kill = gone
        demo.kill(run, 1)
        wait_for(lambda: process.kill_calls >= 2, what="a retried kill")
        wait_for(lambda: process.closed, what="the child to be reaped")


def test_each_attempt_has_its_own_stop_event_made_before_it_runs():
    with sandbox() as sb:
        run = sb.start(1)
        first = [a.stop for arm in demo.ARMS for a in run.agents[arm]]
        assert all(a.supervisor is not None and a.supervisor.ident is not None
                   for arm in demo.ARMS for a in run.agents[arm])
        sb.running(run)
        demo.kill(run, 1)
        assert all(e.is_set() for e in first)
        wait_for(lambda: len(sb.worker.stops) == 2, what="restart")
        second = [a.stop for arm in demo.ARMS for a in run.agents[arm]]
        assert all(not e.is_set() for e in second)
        assert all(a is not b for a, b in zip(first, second))


# --- Retirement and the reaper ---------------------------------------------------------------


def test_the_reaper_keeps_files_and_record_while_a_supervisor_is_alive_then_cleans_up():
    ctx = FakeCtx()
    ctx.stubborn = True  # the kill does not take effect: the child stays alive
    with sandbox(ctx=ctx) as sb:
        run = sb.start(1)
        sb.running(run)
        (run.dir / "orders-with_cellaflow.jsonl").write_text("{}\n")
        sb.age(run, demo.RUN_TTL_SECONDS + demo.RETENTION_GRACE_SECONDS - 1)
        demo.reap_once()
        assert not run.retiring  # not yet at the reap age

        sb.age(run, demo.RUN_TTL_SECONDS + demo.RETENTION_GRACE_SECONDS + 1)
        demo.reap_once()
        assert run.retiring and demo.RUNS.get(run.id) is run
        assert all(e.is_set() for arm in demo.ARMS for e in [a.stop for a in run.agents[arm]])
        wait_for(lambda: ctx.processes[0].kill_calls >= 2, what="repeated kill attempts")
        assert run.dir.exists()
        assert run.agents[demo.CELLAFLOW][0].supervisor.is_alive()
        demo.reap_once()  # a second pass changes nothing while the child lives
        assert run.dir.exists() and demo.RUNS.get(run.id) is run

        ctx.allow_death.set()  # the child finally dies
        for thread in sb.supervisors(run):
            thread.join(5)
        demo.reap_once()  # the next pass removes it
        assert not run.dir.exists()
        assert run.id not in demo.RUNS
        assert ctx.processes[0].exitcode == -9


def test_the_api_hides_a_retiring_run_and_keeps_410_before_that():
    ctx = FakeCtx()
    ctx.stubborn = True
    client = TestClient(demo.app)
    with sandbox(ctx=ctx) as sb:
        run = sb.start(1)
        sb.running(run)
        url = f"/api/runs/{run.id}"
        assert client.get(url).status_code == 200
        sb.age(run, demo.RUN_TTL_SECONDS + 1)
        assert client.get(url).status_code == 200  # expired runs stay readable
        assert client.post(f"{url}/agents/1/kill").status_code == 410
        assert client.post(f"{url}/agents", json={"agents": 1}).status_code == 410
        sb.age(run, demo.RUN_TTL_SECONDS + demo.RETENTION_GRACE_SECONDS + 1)
        demo.reap_once()
        assert demo.RUNS.get(run.id) is run  # kept: its child is alive
        assert client.get(url).status_code == 404
        assert client.post(f"{url}/agents/1/kill").status_code == 404
        assert client.post(f"{url}/agents", json={"agents": 1}).status_code == 404


def test_the_response_schema_and_timing_are_unchanged():
    with sandbox() as sb:
        run = sb.start(1)
        s = run.snapshot()
        assert set(s) == {"id", "order_id", "step_seconds", "created_ms", "now_ms", "expires_ms",
                          "max_agents", "lease_lapses_ms", "arms"}
        assert set(s["arms"][demo.NAIVE]) == {"orders", "confirmations", "agents"}
        assert set(s["arms"][demo.CELLAFLOW]["agents"][0]) == {
            "number", "state", "attempt", "kills", "steps", "step_by", "outcome", "confirmation",
            "placed_by", "started_ms", "killed_ms", "finished_ms"}
        assert s["arms"][demo.NAIVE]["agents"][0]["attempt"] == 1
        assert s["expires_ms"] - s["created_ms"] == demo.RUN_TTL_SECONDS * 1000
        assert demo.RETENTION_GRACE_SECONDS == 60


def test_events_for_a_retiring_run_are_ignored():
    with sandbox() as sb:
        run = sb.start(1)
        sb.running(run)
        event = {"step": "price", "state": "done"}
        demo.apply_event(run.id, demo.NAIVE, 1, 1, "step", event)
        assert run.agent(demo.NAIVE, 1).steps["price"] == "done"
        demo.retire_run(run)
        demo.apply_event(run.id, demo.NAIVE, 1, 1, "step", {"step": "order", "state": "done"})
        assert run.agent(demo.NAIVE, 1).steps["order"] == "pending"


def test_a_failed_removal_leaves_the_record_and_is_retried():
    with sandbox() as sb:
        run = demo.create_run()
        sb.runs.append(run)
        (run.dir / "orders.jsonl").write_text("{}\n")
        sb.age(run, demo.RUN_TTL_SECONDS + demo.RETENTION_GRACE_SECONDS + 1)
        real_rmtree = shutil.rmtree
        calls = []

        def flaky(path, *a, **k):
            calls.append(path)
            if len(calls) == 1:
                raise OSError("disk says no")
            return real_rmtree(path, *a, **k)

        with captured_log() as messages, mock.patch.object(demo.shutil, "rmtree", flaky):
            demo.reap_once()
            assert demo.RUNS.get(run.id) is run and run.dir.exists()
            assert any("could not remove" in m for m in messages)
            demo.reap_once()
        assert not run.dir.exists() and run.id not in demo.RUNS
        assert len(calls) == 2


def test_a_missing_entry_inside_an_existing_directory_is_not_a_successful_removal():
    with sandbox() as sb:
        run = demo.create_run()
        sb.runs.append(run)
        (run.dir / "orders.jsonl").write_text("{}\n")
        real_rmtree = shutil.rmtree
        calls = []

        def vanishing_entry(path, *a, **k):
            calls.append(path)
            if len(calls) == 1:
                raise FileNotFoundError("a nested entry vanished")  # the root still exists
            return real_rmtree(path, *a, **k)

        with captured_log() as messages, mock.patch.object(demo.shutil, "rmtree", vanishing_entry):
            assert demo.cleanup_run(run) is False
            assert demo.RUNS.get(run.id) is run and run.dir.exists()
            assert any("could not remove" in m for m in messages)
            assert demo.cleanup_run(run) is True  # retried
        assert not run.dir.exists() and run.id not in demo.RUNS


def test_a_directory_that_is_already_gone_counts_as_removed():
    with sandbox() as sb:
        run = demo.create_run()
        sb.runs.append(run)
        shutil.rmtree(run.dir)
        assert demo.cleanup_run(run) is True
        assert run.id not in demo.RUNS


def test_a_retiring_run_is_retried_even_if_the_clock_moves_backward():
    ctx = FakeCtx()
    ctx.stubborn = True
    with sandbox(ctx=ctx) as sb:
        run = sb.start(1)
        sb.running(run)
        sb.age(run, demo.RUN_TTL_SECONDS + demo.RETENTION_GRACE_SECONDS + 1)
        demo.reap_once()
        assert run.retiring and run.dir.exists()
        sb.age(run, 0)  # the wall clock jumps back: the run no longer looks due
        assert not run.reap_due()
        ctx.allow_death.set()
        for thread in sb.supervisors(run):
            thread.join(5)
            assert not thread.is_alive()
        demo.reap_once()
        assert not run.dir.exists() and run.id not in demo.RUNS


def test_a_run_that_was_replaced_is_not_deleted_from_the_registry():
    with sandbox() as sb:
        run = demo.create_run()
        sb.runs.append(run)
        impostor = demo.Run(id=run.id)
        with mock.patch.object(demo.shutil, "rmtree", lambda *a, **k: demo.RUNS.update({run.id: impostor})):
            assert demo.cleanup_run(run)
        assert demo.RUNS[run.id] is impostor
        demo.RUNS.pop(run.id)


def test_no_lock_is_held_while_files_are_removed():
    with sandbox() as sb:
        run, other = demo.create_run(), demo.create_run()
        sb.runs += [run, other]
        sb.age(run, demo.RUN_TTL_SECONDS + demo.RETENTION_GRACE_SECONDS + 1)
        inside, release = threading.Event(), threading.Event()
        real_rmtree = shutil.rmtree

        def slow(path, *a, **k):
            inside.set()
            assert release.wait(10)
            return real_rmtree(path, *a, **k)

        with mock.patch.object(demo.shutil, "rmtree", slow):
            reaper = threading.Thread(target=demo.reap_once, daemon=True)
            reaper.start()
            assert inside.wait(5)
            # While the removal is stuck, neither the global lock nor the run's is held.
            assert within(2, demo.find_run, other.id) is other
            assert within(2, lambda: other.snapshot()["id"]) == other.id
            try:
                within(2, demo.find_run, run.id)
                raise AssertionError("a retiring run must be hidden")
            except HTTPException as exc:
                assert exc.status_code == 404
            assert within(2, demo.admit_run, "203.0.113.9") is None
            release.set()
            reaper.join(5)
            assert not reaper.is_alive()
        assert not run.dir.exists() and run.id not in demo.RUNS


def test_a_slow_cleanup_of_one_run_does_not_wait_for_a_live_one():
    ctx = FakeCtx()
    ctx.stubborn = True
    with sandbox(ctx=ctx) as sb:
        live = sb.start(1)
        sb.running(live)
        sb.age(live, demo.RUN_TTL_SECONDS + demo.RETENTION_GRACE_SECONDS + 1)
        started = time.monotonic()
        demo.reap_once()  # must not join the live supervisor
        assert time.monotonic() - started < 2
        assert within(2, lambda: live.lock.acquire(False) and live.lock.release() is None)
        assert within(2, lambda: demo.RUNS_LOCK.acquire(False) and demo.RUNS_LOCK.release() is None)


# --- Snapshot and launch races ---------------------------------------------------------------


def test_a_snapshot_in_progress_finishes_before_files_can_be_removed():
    with sandbox() as sb:
        run = demo.create_run()
        sb.runs.append(run)
        sb.age(run, demo.RUN_TTL_SECONDS + demo.RETENTION_GRACE_SECONDS + 1)
        reading, release = threading.Event(), threading.Event()

        def slow_read(path):
            reading.set()
            assert release.wait(10)
            return []

        result: dict = {}
        with mock.patch.object(agents, "read_records", slow_read):
            snap = threading.Thread(target=lambda: result.update(s=run.snapshot()), daemon=True)
            snap.start()
            assert reading.wait(5)  # the snapshot holds the run's lock, mid-read
            reaper = threading.Thread(target=demo.reap_once, daemon=True)
            reaper.start()
            time.sleep(0.2)
            assert reaper.is_alive() and run.dir.exists()  # retirement waits for the reader
            assert not run.retiring
            release.set()
            snap.join(5)
            reaper.join(5)
        assert result["s"]["id"] == run.id  # the reader got its answer
        assert not run.dir.exists()


def test_a_snapshot_of_a_retiring_run_reads_no_files():
    with sandbox() as sb:
        run = demo.create_run()
        sb.runs.append(run)
        demo.retire_run(run)
        with mock.patch.object(agents, "read_records", side_effect=AssertionError("file read")):
            try:
                run.snapshot()
                raise AssertionError("expected 404")
            except HTTPException as exc:
                assert exc.status_code == 404


def test_retirement_cannot_miss_a_launch_and_nothing_launches_after_it():
    ctx = FakeCtx()
    ctx.start_gate.clear()  # supervisors are mid-launch when the run is retired
    with sandbox(ctx=ctx) as sb:
        run = sb.start(2)
        threads = demo.retire_run(run)
        assert len(threads) == 4 and all(t is not None for t in threads)
        assert set(threads) == set(sb.supervisors(run))
        try:
            demo.launch(run, 1)
            raise AssertionError("launch after retirement must fail")
        except HTTPException as exc:
            assert exc.status_code == 404
        assert len(run.agents[demo.NAIVE]) == 2
        ctx.start_gate.set()
        for thread in threads:
            thread.join(5)
            assert not thread.is_alive()
        # Whatever had started was stopped, and nothing was admitted again.
        assert all(p.exitcode is not None for p in ctx.processes)
        assert len(ctx.processes) <= 2


def test_launch_and_kill_after_the_ttl_are_refused_under_the_lock():
    with sandbox() as sb:
        run = sb.start(1)
        sb.running(run)
        sb.age(run, demo.RUN_TTL_SECONDS + 1)
        for call in (lambda: demo.launch(run, 1), lambda: demo.kill(run, 1)):
            try:
                call()
                raise AssertionError("expected 410")
            except HTTPException as exc:
                assert exc.status_code == 410
        assert len(run.agents[demo.NAIVE]) == 1 and run.kills == 0


def test_a_run_directory_is_created_exclusively():
    with sandbox() as sb:
        taken = Path(sb.tmp) / "taken"
        taken.mkdir()
        (taken / "marker").write_text("x")
        with mock.patch.object(demo, "new_run_id", side_effect=["taken", "fresh"]):
            run = demo.create_run()
        sb.runs.append(run)
        assert run.id == "fresh" and run.dir.is_dir()
        assert "taken" not in demo.RUNS and (taken / "marker").exists()
        with mock.patch.object(demo, "new_run_id", return_value="taken"):
            try:
                demo.create_run()
                raise AssertionError("expected 503")
            except HTTPException as exc:
                assert exc.status_code == 503


def test_a_run_id_already_in_the_registry_is_never_reused_even_without_a_directory():
    with sandbox() as sb:
        existing = demo.Run(id="gone")  # registered, but its directory is absent
        demo.RUNS["gone"] = existing
        try:
            with mock.patch.object(demo, "new_run_id", side_effect=["gone", "fresh"]):
                run = demo.create_run()
            sb.runs.append(run)
            assert run.id == "fresh" and run.dir.is_dir()
            assert demo.RUNS["gone"] is existing  # not overwritten
            assert not (Path(sb.tmp) / "gone").exists()  # and no directory made for it
            with mock.patch.object(demo, "new_run_id", return_value="gone"):
                try:
                    demo.create_run()
                    raise AssertionError("expected 503")
                except HTTPException as exc:
                    assert exc.status_code == 503
            assert demo.RUNS["gone"] is existing
        finally:
            demo.RUNS.pop("gone", None)


# --- A real child ----------------------------------------------------------------------------


class RealProcess:
    """A real forkserver process that just sleeps, behind the interface the supervisor uses."""

    def __init__(self, process) -> None:
        self.process = process
        self.threads = set()
        self.final_exitcode = None

    def __getattr__(self, name):
        attribute = getattr(self.process, name)
        if callable(attribute):
            def call(*a, **k):
                self.threads.add(threading.get_ident())
                if name == "close":
                    self.final_exitcode = self.process.exitcode
                return attribute(*a, **k)
            return call
        return attribute


class RealCtx:
    def __init__(self) -> None:
        self.context = mp.get_context("forkserver")
        self.processes: list = []

    def Process(self, target=None, args=(), daemon=None):  # noqa: N802
        real = RealProcess(self.context.Process(target=time.sleep, args=(120,), daemon=True))
        self.processes.append(real)
        return real

    def release_all(self) -> None:
        pass


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def test_a_real_child_is_killed_restarted_and_reaped_by_its_supervisor():
    ctx = RealCtx()
    with sandbox(ctx=ctx) as sb:
        run = sb.start(1)
        wait_for(lambda: len(ctx.processes) == 1 and run.agents[demo.CELLAFLOW][0].pid,
                 timeout=30, what="the child")
        first = ctx.processes[0]
        pid = run.agents[demo.CELLAFLOW][0].pid
        assert alive(pid)
        demo.kill(run, 1)
        wait_for(lambda: first.final_exitcode is not None, timeout=30, what="the kill")
        assert first.final_exitcode == -9
        wait_for(lambda: not alive(pid), what="the child to be gone")
        wait_for(lambda: len(ctx.processes) == 2 and run.agents[demo.CELLAFLOW][0].pid,
                 timeout=30, what="the restart")
        second_pid = run.agents[demo.CELLAFLOW][0].pid
        assert alive(second_pid) and second_pid != pid
        assert first.threads == {run.agents[demo.CELLAFLOW][0].supervisor.ident}

        # Retirement kills the new child, and the supervisor does not restart it.
        sb.age(run, demo.RUN_TTL_SECONDS + demo.RETENTION_GRACE_SECONDS + 1)
        demo.reap_once()
        wait_for(lambda: not run.agents[demo.CELLAFLOW][0].supervisor.is_alive(), timeout=30,
                 what="the supervisor")
        assert not alive(second_pid) and len(ctx.processes) == 2
        demo.reap_once()
        assert not run.dir.exists() and run.id not in demo.RUNS
