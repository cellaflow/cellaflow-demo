"""The live demo behind cellaflow.com: several agents place one order, and you can kill them.

Every agent in a run is started twice, at the same moment, in two arms (see ``agents.py``):
without Cellaflow, where an agent keeps its progress in memory, and with Cellaflow, where each
agent is a real Python SDK client in its own OS process, talking to a real engine.

Killing an agent requests a stop in both arms at the same moment: the thread that supervises the
Cellaflow process SIGKILLs it, and the other agent stops at its next check. Both acknowledge
cooperatively, so they do not stop at literally the same instant. Both are restarted two seconds
later, while the run is live. The TTL only prevents fresh admission (launches, kills, restarts).
A run is retired a minute after it expires; retirement requests every attempt to stop, and its
files are removed once every thread working for it has exited. The Cellaflow agent gets back, from
the engine, every result it had already produced; the other starts again from step 1.

The counters the page shows are read from the shop's and the outbox's files, never from what
the agents report.
"""

from __future__ import annotations

import logging
import multiprocessing as mp
import os
import secrets
import shutil
import signal
import threading
import time
import uuid
from collections import defaultdict, deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

import agents

ENGINE_TARGET = os.environ.get("ENGINE_TARGET", "localhost:50051")
MAX_AGENTS_PER_RUN = int(os.environ.get("DEMO_MAX_AGENTS_PER_RUN", "8"))
MAX_ACTIVE_RUNS = int(os.environ.get("DEMO_MAX_ACTIVE_RUNS", "6"))
#: 0 means no cap, which is the default. Killing agents is the point of the demo, and a
#: visitor who sees a budget counting down treats it as a reason to be sparing. What bounds
#: a run's cost is its TTL and the per-IP rate limit, both of which still apply. Set this to
#: a positive number to re-impose a cap without a deploy.
MAX_KILLS_PER_RUN = int(os.environ.get("DEMO_MAX_KILLS_PER_RUN", "0"))
RUN_TTL_SECONDS = int(os.environ.get("DEMO_RUN_TTL_SECONDS", "180"))
#: A run is kept this long past its TTL so a page polling it sees the final state. Then it is
#: retired, and its files are removed once every thread working for it has exited.
RETENTION_GRACE_SECONDS = 60
#: How often a supervisor looks at its agent's process, and at its stop request, while waiting.
POLL_SECONDS = 0.1
RUNS_PER_IP_PER_MINUTE = int(os.environ.get("DEMO_RUNS_PER_IP_PER_MINUTE", "6"))
RESTART_DELAY_SECONDS = float(os.environ.get("DEMO_RESTART_DELAY_SECONDS", "2"))
#: An agent process still running after this long is stopped, so nothing outlives its run.
AGENT_DEADLINE_SECONDS = float(os.environ.get("DEMO_AGENT_DEADLINE_SECONDS", "120"))
#: The engine's default lease, which the SDK's decorators use. A lease whose holder was killed
#: lapses within this long of its last heartbeat; the page counts down from the kill.
LEASE_TTL_MS = 20_000
DATA_DIR = Path(os.environ.get("DEMO_DATA_DIR", "/tmp/cellaflow-demo"))
ALLOWED_ORIGINS = [
    o.strip()
    for o in os.environ.get(
        "DEMO_ALLOWED_ORIGINS", "https://cellaflow.com,https://www.cellaflow.com,http://localhost:3000"
    ).split(",")
    if o.strip()
]

NAIVE = "without_cellaflow"
CELLAFLOW = "with_cellaflow"
ARMS = (NAIVE, CELLAFLOW)

log = logging.getLogger("cellaflow_demo")

# Agent processes come from a fork server with the SDK already imported, so starting one takes
# milliseconds and its imported code is shared rather than copied.
CTX = mp.get_context("forkserver")
CTX.set_forkserver_preload(["agents", "cellaflow", "grpc"])


def now_ms() -> int:
    return int(time.time() * 1000)


@dataclass
class Agent:
    number: int
    arm: str
    state: str = "running"  # running | killed | restarting | done | error
    attempt: int = 0
    kills: int = 0
    steps: Dict[str, str] = field(default_factory=lambda: {s: "pending" for s in agents.STEPS})
    #: For a step whose result came from the engine, which agent produced it.
    step_by: Dict[str, int] = field(default_factory=dict)
    outcome: Optional[str] = None
    confirmation: Optional[str] = None
    placed_by: Optional[int] = None
    started_ms: int = field(default_factory=now_ms)
    killed_ms: Optional[int] = None
    finished_ms: Optional[int] = None
    kill_requested: bool = False
    #: Informational only. Nothing signals this pid: the supervisor owns the Process.
    pid: Optional[int] = None
    #: Set, under the run's lock, to stop the current attempt (a kill or a retirement). A new
    #: Event is made for every attempt, before that attempt's state becomes "running".
    stop: threading.Event = field(default_factory=threading.Event)
    #: The thread that runs this agent. Set, and started, under the run's lock.
    supervisor: Optional[threading.Thread] = None

    def snapshot(self) -> dict:
        return {
            "number": self.number,
            "state": self.state,
            "attempt": self.attempt,
            "kills": self.kills,
            "steps": dict(self.steps),
            "step_by": dict(self.step_by),
            "outcome": self.outcome,
            "confirmation": self.confirmation,
            "placed_by": self.placed_by,
            "started_ms": self.started_ms,
            "killed_ms": self.killed_ms,
            "finished_ms": self.finished_ms,
        }


@dataclass
class Run:
    id: str
    created_ms: int = field(default_factory=now_ms)
    lock: threading.Lock = field(default_factory=threading.Lock)
    agents: dict = field(default_factory=lambda: {arm: [] for arm in ARMS})
    kills: int = 0
    #: Per step, when the lease of a killed holder lapses at the latest. Cleared once anyone
    #: completes the step.
    lease_lapses: Dict[str, int] = field(default_factory=dict)
    #: Set under ``lock`` when the run is being retired: nothing new may start, and every
    #: attempt has been told to stop. Never cleared. A retiring run is invisible to the API.
    retiring: bool = False
    #: Set together with ``retiring``; wakes a supervisor waiting out its restart delay.
    retire_event: threading.Event = field(default_factory=threading.Event)

    @property
    def dir(self) -> Path:
        return DATA_DIR / self.id

    def path(self, kind: str, arm: str) -> str:
        return str(self.dir / f"{kind}-{arm}.jsonl")

    @property
    def coordination_id(self) -> str:
        # Names the shared work for SCOPE_SHARED. Unique per run, so visitors never share a key.
        return f"order-{agents.ORDER_ID}-{self.id}"

    def session_id(self, number: int, attempt: int) -> str:
        # A new session per attempt. Every step is keyed independently of the session: placing
        # the order and sending the confirmation are shared across the run, and pricing is keyed
        # per agent. So a restarted agent gets every recorded result back from the engine by key,
        # whichever session it is in.
        return f"session-{self.id}-agent-{number}-{attempt}"

    def expired(self) -> bool:
        return now_ms() - self.created_ms > RUN_TTL_SECONDS * 1000

    def reap_due(self) -> bool:
        return now_ms() - self.created_ms > (RUN_TTL_SECONDS + RETENTION_GRACE_SECONDS) * 1000

    def launchable(self) -> bool:
        """Whether a fresh attempt may start. Call with ``lock`` held."""
        return not self.retiring and not self.expired()

    def agent(self, arm: str, number: int) -> Agent:
        return self.agents[arm][number - 1]

    def snapshot(self) -> dict:
        with self.lock:
            if self.retiring:
                # Checked before any file is read: files are removed only after retirement.
                raise no_such_run()
            arms = {
                arm: {
                    "orders": agents.read_records(self.path("orders", arm)),
                    "confirmations": agents.read_records(self.path("emails", arm)),
                    "agents": [a.snapshot() for a in self.agents[arm]],
                }
                for arm in ARMS
            }
            lapses = dict(self.lease_lapses)
        return {
            "id": self.id,
            "order_id": agents.ORDER_ID,
            "step_seconds": agents.STEP_SECONDS,
            "created_ms": self.created_ms,
            "now_ms": now_ms(),
            "expires_ms": self.created_ms + RUN_TTL_SECONDS * 1000,
            "max_agents": MAX_AGENTS_PER_RUN,
            "lease_lapses_ms": lapses,
            "arms": arms,
        }


RUNS: dict[str, Run] = {}
RUNS_LOCK = threading.Lock()


def no_such_run() -> HTTPException:
    return HTTPException(404, "No such run. Runs expire after three minutes; start a new one.")


def run_ended() -> HTTPException:
    return HTTPException(410, "This run has ended. Start a new one.")


def find_run(run_id: str) -> Run:
    with RUNS_LOCK:
        run = RUNS.get(run_id)
    # The locks are never nested: the global one is released before the run's is taken.
    if run is None:
        raise no_such_run()
    with run.lock:
        retiring = run.retiring
    if retiring:
        raise no_such_run()
    return run


# --- Progress reports from agents -----------------------------------------------------------


def apply_event(run_id: str, arm: str, number: int, attempt: int, kind: str, fields: dict) -> None:
    """Records an agent's report, unless it comes from an attempt that has since been killed."""
    with RUNS_LOCK:
        run = RUNS.get(run_id)
    if run is None:
        return
    with run.lock:
        if run.retiring:
            return
        agent = run.agent(arm, number)
        if attempt != agent.attempt or agent.state != "running":
            return
        if kind == "step":
            step, state = fields["step"], fields["state"]
            agent.steps[step] = state
            if fields.get("by") is not None:
                agent.step_by[step] = fields["by"]
            # Leases exist only on the Cellaflow side, so only an agent there ends the wait.
            if arm == CELLAFLOW and state in ("done", "received", "recovered"):
                run.lease_lapses.pop(step, None)
            if fields.get("confirmation"):
                agent.confirmation = fields["confirmation"]
                agent.placed_by = fields.get("placed_by")
        elif kind == "finished":
            agent.outcome = fields.get("outcome")
            agent.confirmation = fields.get("confirmation") or agent.confirmation
            agent.placed_by = fields.get("placed_by") or agent.placed_by


EVENTS = CTX.Queue()


def drain_events() -> None:
    while True:
        event = EVENTS.get()
        try:
            apply_event(event.pop("run"), event.pop("arm"), event.pop("number"),
                        event.pop("attempt"), event.pop("kind"), event)
        except Exception:  # an event for a run that is gone, or malformed: drop it
            log.exception("dropped an agent event")


threading.Thread(target=drain_events, name="events", daemon=True).start()


# --- Running, killing and restarting agents -------------------------------------------------


def run_attempt(run: Run, agent: Agent, attempt: int, stop: threading.Event) -> str:
    """Runs one attempt of one agent, on the calling (supervisor) thread.

    Returns finished, killed, error or expired (not started: the run ended first).
    """
    if agent.arm == CELLAFLOW:
        return run_cellaflow_attempt(run, agent, attempt, stop)

    def report(kind: str, **fields: Any) -> None:
        apply_event(run.id, agent.arm, agent.number, attempt, kind, fields)

    with run.lock:
        if not run.launchable() or stop.is_set():
            return "killed" if agent.kill_requested else "expired"
    try:
        agents.run_naive_agent(agent.number, run.path("orders", agent.arm),
                               run.path("emails", agent.arm), report, stop)
        return "finished"
    except agents.Stopped:
        return "killed"
    except Exception:
        log.exception("agent failed")
        return "error"


def run_cellaflow_attempt(run: Run, agent: Agent, attempt: int, stop: threading.Event) -> str:
    """Starts, watches, kills and reaps one agent process. Only this thread touches it."""
    with run.lock:
        # Rechecked here, where the process is about to start: a kill or a retirement since
        # the attempt was admitted must not leave a child running.
        if not run.launchable() or stop.is_set():
            return "killed" if agent.kill_requested else "expired"
    try:
        process = CTX.Process(
            target=agents.run_cellaflow_agent,
            args=(agent.number, attempt, run.session_id(agent.number, attempt),
                  run.coordination_id, run.path("orders", agent.arm),
                  run.path("emails", agent.arm), ENGINE_TARGET, EVENTS, run.id),
            daemon=True,
        )
        process.start()
    except Exception:
        log.exception("could not start an agent process")
        return "error"
    with run.lock:
        agent.pid = process.pid
    deadline = time.monotonic() + AGENT_DEADLINE_SECONDS
    reason: Optional[str] = None  # why this thread is killing the process, if it is
    # A kill that arrived before the process existed is seen on the first pass. This thread
    # does not return until the process has actually terminated, however long that takes: the
    # reaper treats a live supervisor as a live child and leaves the run's files alone.
    # Each poll decides on its own whether a stop or the deadline calls for a kill, whether or not
    # the liveness check works. Only a definite "not alive" ends the loop; if the check raises,
    # the child is still owned, so it is killed when due and the next poll tries again. A monitor
    # failure during a normal run only retries; it never kills early.
    while True:
        try:
            if not process.is_alive():
                break
        except Exception:
            log.warning("could not check an agent process; will retry", exc_info=True)
        if reason is None:
            if stop.is_set():
                reason = "stop"
            elif time.monotonic() >= deadline:
                reason = "deadline"
        if reason is not None:
            try:
                process.kill()
            except ProcessLookupError:
                pass  # already gone; the next liveness check confirms it
            except Exception:
                log.exception("could not kill an agent process; will retry")
        try:
            process.join(POLL_SECONDS)
        except Exception:
            log.warning("could not wait on an agent process; will retry", exc_info=True)
            time.sleep(POLL_SECONDS)
    exitcode = process.exitcode
    try:
        process.close()
    except Exception:
        pass
    if exitcode == 0:
        # It completed, even if a kill was in flight. A finished agent is not restarted.
        return "finished"
    if reason == "stop" and exitcode == -signal.SIGKILL:
        return "killed"
    return "error"


def admit_attempt(run: Run, agent: Agent) -> Optional[tuple]:
    """Admits a restart: returns (attempt, stop), or None when the run no longer allows one."""
    with run.lock:
        if not run.launchable():
            return None
        agent.attempt += 1
        agent.stop = threading.Event()
        agent.kill_requested = False
        agent.pid = None
        # A restart begins with nothing in memory. What the Cellaflow agent recovers
        # comes back from the engine, step by step, as it reports in.
        agent.steps = {s: "pending" for s in agents.STEPS}
        agent.step_by = {}
        agent.state = "running"
        return agent.attempt, agent.stop


def wait_restart_delay(run: Run) -> bool:
    """Waits out the restart delay. Returns True if the run was retired meanwhile."""
    return run.retire_event.wait(RESTART_DELAY_SECONDS)


def supervise(run: Run, arm: str, number: int) -> None:
    """Runs an agent until it finishes, restarting it after every kill while the run lives."""
    agent = run.agent(arm, number)
    first = True
    while True:
        if first:
            # Attempt 1 was admitted, with its stop Event, when launch() made the agent.
            with run.lock:
                if not run.launchable():
                    agent.state = "error"
                    agent.finished_ms = now_ms()
                    return
                attempt, stop = agent.attempt, agent.stop
            first = False
        else:
            admitted = admit_attempt(run, agent)
            if admitted is None:
                return
            attempt, stop = admitted
        result = run_attempt(run, agent, attempt, stop)
        with run.lock:
            agent.pid = None
            if result == "killed":
                agent.state = "killed"
            else:
                agent.state = "done" if result == "finished" else "error"
                agent.finished_ms = now_ms()
        if result != "killed":
            return
        if wait_restart_delay(run):
            return


def launch(run: Run, count: int) -> None:
    """Starts `count` new agents in both arms at the same moment."""
    failed = False
    with run.lock:
        # Everything below is decided under the run's lock, so two concurrent requests cannot
        # both pass the cap, and a retirement cannot slip in between creating an agent and
        # recording the thread that runs it.
        if run.retiring:
            raise no_such_run()
        if run.expired():
            raise run_ended()
        if len(run.agents[NAIVE]) + count > MAX_AGENTS_PER_RUN:
            raise HTTPException(400, f"A run holds at most {MAX_AGENTS_PER_RUN} agents.")
        for _ in range(count):
            number = len(run.agents[NAIVE]) + 1
            for arm in ARMS:
                # Attempt 1 is admitted here, with its own stop Event, already running.
                agent = Agent(number=number, arm=arm, attempt=1)
                thread = threading.Thread(target=supervise, args=(run, arm, number),
                                          name=f"{run.id}|{arm}|{number}", daemon=True)
                agent.supervisor = thread
                run.agents[arm].append(agent)
                try:
                    thread.start()
                except RuntimeError:
                    log.exception("could not start a supervisor")
                    agent.state = "error"
                    agent.finished_ms = now_ms()
                    failed = True
    if failed:
        raise HTTPException(503, "The demo is busy. Try again in a minute.")


def kill(run: Run, number: int) -> None:
    """Kills agent `number` on both sides at the same moment."""
    with run.lock:
        if run.retiring:
            raise no_such_run()
        if run.expired():
            raise run_ended()
        if not 1 <= number <= len(run.agents[NAIVE]):
            raise HTTPException(404, "No such agent.")
        if MAX_KILLS_PER_RUN and run.kills >= MAX_KILLS_PER_RUN:
            raise HTTPException(429, f"A run allows {MAX_KILLS_PER_RUN} kills. Start a new one.")
        targets = [run.agent(arm, number) for arm in ARMS]
        if not any(a.state == "running" for a in targets):
            raise HTTPException(409, "That agent is not running.")
        run.kills += 1
        killed_at = now_ms()
        for agent in targets:
            if agent.state != "running":
                continue
            agent.kill_requested = True
            agent.kills += 1
            agent.killed_ms = killed_at
            if agent.arm == CELLAFLOW:
                # A lease this agent held stops being renewed now, and lapses within its TTL.
                for step, state in agent.steps.items():
                    if state == "running":
                        run.lease_lapses[step] = killed_at + LEASE_TTL_MS
            # Only a request: the thread that owns the attempt kills its process or stops.
            agent.stop.set()


# --- Limits and housekeeping -------------------------------------------------------------------

RECENT_RUNS_BY_IP: dict[str, deque] = defaultdict(deque)


def client_ip(request: Request) -> str:
    # Caddy, the only thing in front of this, sets X-Forwarded-For to the client's address.
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[-1].strip()
    return request.client.host if request.client else "unknown"


def admit_run(ip: str) -> None:
    cutoff = time.time() - 60
    with RUNS_LOCK:
        recent = RECENT_RUNS_BY_IP[ip]
        while recent and recent[0] < cutoff:
            recent.popleft()
        if len(recent) >= RUNS_PER_IP_PER_MINUTE:
            raise HTTPException(429, "Too many runs from this address. Try again in a minute.")
        active = sum(1 for r in RUNS.values() if not r.expired())
        if active >= MAX_ACTIVE_RUNS:
            raise HTTPException(503, "The demo is busy. Try again in a minute.")
        recent.append(time.time())


def retire_run(run: Run) -> list:
    """Marks the run retiring and tells every attempt to stop. Returns its supervisor threads.

    All under the run's lock, so no launch, kill or attempt admission can follow it, and no
    supervisor can be missed. Nothing here waits on a thread or touches the filesystem.
    """
    with run.lock:
        run.retiring = True
        run.retire_event.set()
        threads = []
        for arm in ARMS:
            for agent in run.agents[arm]:
                agent.stop.set()
                if agent.supervisor is not None:
                    threads.append(agent.supervisor)
        return threads


def cleanup_run(run: Run) -> bool:
    """One attempt to remove a run past its reap age. Returns True once it is gone.

    No lock is held while files are removed. The record stays, to be tried again on the next
    pass, while any supervisor is alive (its child may still be running) or removal fails.
    """
    threads = retire_run(run)
    if any(t.is_alive() for t in threads):
        return False
    try:
        shutil.rmtree(run.dir)
    except FileNotFoundError:
        # Only a success if the directory really is gone: rmtree can also raise this for a
        # missing entry inside a directory that still exists.
        if os.path.lexists(run.dir):
            log.exception("could not remove the files of run %s; will retry", run.id)
            return False
    except OSError:
        log.exception("could not remove the files of run %s; will retry", run.id)
        return False
    with RUNS_LOCK:
        if RUNS.get(run.id) is run:
            del RUNS[run.id]
    return True


def reap_once() -> None:
    """One reaper pass: retires and removes the runs past their reap age."""
    with RUNS_LOCK:
        # A run already marked retiring is always retried, whatever the wall clock says now.
        due = [run for run in RUNS.values() if run.retiring or run.reap_due()]
        for ip in [ip for ip, q in RECENT_RUNS_BY_IP.items() if not q or q[-1] < time.time() - 60]:
            del RECENT_RUNS_BY_IP[ip]
    for run in due:
        try:
            cleanup_run(run)
        except Exception:
            log.exception("cleanup of run %s failed", run.id)


def reap_expired_runs() -> None:
    while True:
        time.sleep(30)
        try:
            reap_once()
        except Exception:
            log.exception("reaper pass failed")


threading.Thread(target=reap_expired_runs, name="reaper", daemon=True).start()


# --- HTTP -----------------------------------------------------------------------------------

app = FastAPI(title="Cellaflow demo", docs_url=None, redoc_url=None, openapi_url=None)
app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_methods=["GET", "POST"],
    allow_headers=["content-type"],
)


class AgentsRequest(BaseModel):
    agents: int = Field(ge=1, le=MAX_AGENTS_PER_RUN)


@app.get("/api/healthz")
def healthz() -> dict:
    return {"ok": True}


def new_run_id() -> str:
    return uuid.uuid4().hex[:12] + secrets.token_hex(2)


def create_run() -> Run:
    """Makes a run and its directory. The directory is created exclusively, so an id that is
    already in use, even by leftover files, is never shared."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    for _ in range(5):
        run = Run(id=new_run_id())
        # The id is checked, the directory made and the run registered in one step. A retired
        # run's record can outlive its directory (and the reverse), so neither check alone
        # is enough. Only a single mkdir happens under the lock: nothing is deleted there.
        with RUNS_LOCK:
            if run.id in RUNS:
                continue
            try:
                run.dir.mkdir()
            except FileExistsError:
                continue
            RUNS[run.id] = run
        return run
    raise HTTPException(503, "The demo is busy. Try again in a minute.")


@app.post("/api/runs")
def start_run(body: AgentsRequest, request: Request) -> dict:
    admit_run(client_ip(request))
    run = create_run()
    launch(run, body.agents)
    return run.snapshot()


@app.post("/api/runs/{run_id}/agents")
def add_agents(run_id: str, body: AgentsRequest) -> dict:
    run = find_run(run_id)
    if run.expired():
        raise run_ended()
    launch(run, body.agents)
    return run.snapshot()


@app.post("/api/runs/{run_id}/agents/{number}/kill")
def kill_agent(run_id: str, number: int) -> dict:
    run = find_run(run_id)
    if run.expired():
        raise run_ended()
    kill(run, number)
    return run.snapshot()


@app.get("/api/runs/{run_id}")
def get_run(run_id: str) -> dict:
    return find_run(run_id).snapshot()
