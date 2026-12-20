# Demo design

The landing page lets a visitor start several agents that all try to place one order, add more
agents while the order is being placed, and see how many orders actually went through, with and
without Cellaflow.

## What the visitor does

1. Picks how many agents to start (1 to 8) and presses Start.
2. While the order is in flight, adds more agents.
3. Kills any running agent. It restarts two seconds later on its own.

Each agent is started twice at the same moment, once in each arm, so the two arms see identical
arrivals. A kill requests a stop in both arms at the same moment, and both restart together
while the run is live. Each side acknowledges cooperatively, so they do not stop at literally the
same instant.

## What every agent does

Three steps: price the cart (1 s), place the order (5 s), send the customer a confirmation (2 s).

| | Without Cellaflow | With Cellaflow |
| :--- | :--- | :--- |
| Progress | Kept in memory | Recorded by the engine, step by step |
| Placing the order | Checks whether the order exists; if not, places it | `place_order`, a `SCOPE_SHARED` tool keyed on the order id: one agent places it, the rest get its confirmation |
| Sending the confirmation | Sends it | `send_confirmation`, shared the same way: one email |
| Killed and restarted | Starts again at step 1 with no record of what it did. If the order exists by then, it assumes the rest was handled and stops, so its confirmation is never sent | Gets back from the engine, by key, every result it already produced, and carries on from there. Pricing the cart has no side effect and simply runs again |
| Killed while holding a lease | Nothing is held | The lease stops being renewed and lapses within the engine's 20 s default. Until then the other agents wait; then one of them, or the restarted agent, does the step once |

The without-Cellaflow arm is the check-then-act guard agents typically write for themselves. It is
correct for one agent that never crashes, and every overlap or restart breaks it.

## What is real and what is simulated

- **Real:** the engine (`ghcr.io/cellaflow/cellaflow:0.3.0`, the open edition) and the Python SDK
  (`cellaflow==0.10.0` from PyPI). Every agent in the Cellaflow arm is its own OS process and its
  own session, and a kill is `SIGKILL` to that process. The engine sees a process die mid-call.
- **Stopped, not killed:** agents in the other arm hold nothing outside their own memory, so they
  are stopped at their next pause, which ends them the same way. A kill is a request carried by
  an `Event`; the supervising thread acts on it.
- **Simulated:** the shop and the outbox, which append to files after a pause. The agents run
  scripted steps, not an LLM: the demo is about what happens at the action.
- **States on the page:** each step reports whether it ran, waited on another agent's lease, was
  received from another agent, or was recovered from this agent's own record after a restart. A
  step is "waiting" only when the engine answered IN_PROGRESS for it.

The counters are read from each arm's shop and outbox files, never from what agents report.

## Limits

| Limit | Value | Setting |
| :--- | :--- | :--- |
| Agents per run | 8 | `DEMO_MAX_AGENTS_PER_RUN` |
| Kills per run | unlimited | `DEMO_MAX_KILLS_PER_RUN`, 0 for no cap |
| Run lifetime | 180 s | `DEMO_RUN_TTL_SECONDS` |
| Active runs | 6 | `DEMO_MAX_ACTIVE_RUNS` |
| New runs per IP per minute | 6 | `DEMO_RUNS_PER_IP_PER_MINUTE` |
| Step durations | 1 s, 5 s, 2 s | `DEMO_PRICE_SECONDS`, `DEMO_ORDER_SECONDS`, `DEMO_CONFIRM_SECONDS` |
| Restart after a kill | 2 s | `DEMO_RESTART_DELAY_SECONDS` |

Runs live in memory. An agent process still running after two minutes is stopped. The engine's
data is wiped daily. Each run has its own coordination id, and each agent its own session, so
visitors never share keys.

## Run lifecycle and cleanup

A run is live for its TTL (180 s). After that it is expired: it can still be read, but adding
agents or killing one answers 410, and no new attempt starts, so a kill's restart that falls due
after the TTL does not happen. A minute later (TTL + 60 s) the run is retired and its files are
removed. The 60 s grace is fixed, and the public response schema is unchanged.

**Who owns what.** Every agent has one supervisor thread, recorded on the agent and started under
the run's lock together with the agent itself. Each attempt has its own stop `Event`, made before
the attempt's state becomes `running`. A kill and retirement only *request* a stop by
setting that Event (the kill API still counts the kill and the lease lapse); the TTL does not
stop anything, it only prevents fresh admission (launches, kills and restarts). The supervisor alone
starts the agent's `Process`, kills it, joins it and reaps it, polling about every 100 ms. Nothing
signals a raw pid, and no other thread touches a `Process`. The supervisor does not exit until the
child has actually terminated, retrying the kill if it stalls. If watching the process itself
fails (`is_alive` or `join` raising), it logs, retries, and after five failures in a row also
tries to kill the child; it never exits while the child may be alive. If the process completes as the
kill lands, that is a normal finish and it is not restarted; if the kill terminated it, it is
restarted only while the run is live. A kill that arrives before the child exists is seen as soon
as it does. The without-Cellaflow agent checks its stop at each pause and again just before it
writes to the shop or the outbox.

**Checks under the run's lock.** Whether the run is retiring or expired is rechecked, under the
run's lock, when a launch is requested, when a kill is requested, when an attempt is admitted and
right before its process starts. The restart delay waits on an Event that retirement sets, and
expiry is checked again after it.

**Retirement.** The reaper (every 30 s, or `reap_once()` in tests) copies the runs past TTL + 60 s
while holding the global lock, then releases it. For each it takes the run's lock, marks the run
retiring, sets every attempt's stop `Event` and reads the supervisor threads, and releases it. From
then on the API treats the run as gone (404), and events for it are ignored. The record stays in
the same registry while any
supervisor thread is alive, because its child may still be running. When all have exited the
reaper removes the run's directory, and only after that succeeds deletes the registry entry (if it
is still the same object). A run already marked retiring is retried on every pass even if the wall
clock has moved backward. If a thread is alive or removal fails, the record and files stay, the
failure is logged, and the next pass retries. A `FileNotFoundError` from removal counts as success
only if the run's directory is really gone. No thread is joined and no file is deleted while the
global or a run lock is held, and the two locks are never nested. A snapshot reads files only
under the run's lock after checking it is not retiring, so a read in progress finishes before
retirement can begin and before any file can be removed. A run's id is checked against the
registry and its directory created exclusively (one `mkdir`, no deletion) under the global lock
together with registering it, so an id collision never shares leftover files or replaces a record.

## Security

Only Caddy is reachable from the internet (80 and 443). The demo API and the engine publish no
ports on the host; the engine is reachable only on the compose network.
