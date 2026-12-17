"""
QNX-Style Priority-Aware Dining Philosophers Problem (DPP) Simulation
======================================================================
M.Tech RTOS AAT — Real-time Task Synchronization

This simulation merges the classical Dining Philosophers Problem with
QNX Neutrino RTOS concepts:

  * QNX Pulse IPC          -> fixed 8-byte, non-blocking pulse messages
  * Resource Manager        -> ForkServer arbitrates all 5 forks
  * Priority Inheritance    -> PIP boosts a fork-holder blocking a
                               higher-priority requester
  * Priority Aging          -> +1 effective priority every 150 ms of wait
  * EDF Deadlines           -> per-philosopher relative deadline, logs
                               DEADLINE_MISS if a meal isn't started in time
  * QNX Scheduling Policies -> each philosopher thread is additionally
                               tagged with one of QNX's real scheduler
                               classes (SCHED_FIFO, SCHED_RR,
                               SCHED_SPORADIC) which governs HOW its
                               THINKING phase is executed:
                                   SCHED_FIFO      -> runs to completion,
                                                      no time-slicing
                                   SCHED_RR        -> think time chopped
                                                      into fixed quanta
                                                      (round-robin yields)
                                   SCHED_SPORADIC  -> bounded execution
                                                      budget that must be
                                                      replenished before
                                                      more CPU is consumed

Author: Mohammed Omer Farooq (1DS25LVS11)
Course: MLVS203 - Real Time Operating Systems
"""

import threading
import queue
import time
import random
import enum
from dataclasses import dataclass, field

# --------------------------------------------------------------------------
# 0. Reproducibility
# --------------------------------------------------------------------------
RANDOM_SEED = 42
random.seed(RANDOM_SEED)

# --------------------------------------------------------------------------
# 1. QNX Pulse Code Definitions  (Table 4.4 of the report)
# --------------------------------------------------------------------------
class PulseCode(enum.IntEnum):
    FORK_REQUEST   = 1   # MsgSend  - philosopher requests both forks
    FORK_GRANT     = 2   # MsgReply - Fork Server grants both forks
    FORK_DENY      = 3   # EAGAIN   - fork in use, PIP applied
    PRIORITY_BOOST = 4   # internal PIP boost notification
    DEADLINE_MISS  = 5   # EDF violation
    RELEASE        = 6   # forks returned to resource manager


@dataclass
class Pulse:
    """QNX pulse: fixed-size, 8-byte-equivalent, non-blocking message."""
    code: int
    value: int          # philosopher id / priority payload
    priority: int        # used to order the priority-queue channel
    timestamp: float = field(default_factory=time.perf_counter)

    def __lt__(self, other):
        # Higher QNX priority = served first -> invert for a min-heap PriorityQueue
        return self.priority > other.priority


# --------------------------------------------------------------------------
# 2. QNX Scheduling Policies (SCHED_FIFO / SCHED_RR / SCHED_SPORADIC)
# --------------------------------------------------------------------------
class SchedPolicy(enum.Enum):
    SCHED_FIFO     = "SCHED_FIFO"
    SCHED_RR       = "SCHED_RR"
    SCHED_SPORADIC = "SCHED_SPORADIC"


RR_QUANTUM       = 0.02   # 20 ms round-robin time slice
SPORADIC_BUDGET  = 0.05   # 50 ms execution budget
SPORADIC_REPL    = 0.20   # 200 ms replenishment period


def run_scheduled_think(duration, policy, stop_event, cpu_timer):
    """
    Executes a THINKING interval of length `duration` according to the
    philosopher's QNX scheduling class. Adds elapsed *busy* time to
    cpu_timer[0] for CPU utilisation accounting.
    """
    remaining = duration

    if policy == SchedPolicy.SCHED_FIFO:
        # Runs to completion once dispatched - no preemption.
        start = time.perf_counter()
        while remaining > 0 and not stop_event.is_set():
            slice_t = min(remaining, 0.05)
            time.sleep(slice_t)
            remaining -= slice_t
        cpu_timer[0] += time.perf_counter() - start

    elif policy == SchedPolicy.SCHED_RR:
        # Time-sliced in fixed quanta; thread "yields" between quanta,
        # emulating the round-robin dispatcher rotating other ready tasks in.
        while remaining > 0 and not stop_event.is_set():
            slice_t = min(remaining, RR_QUANTUM)
            start = time.perf_counter()
            time.sleep(slice_t)
            cpu_timer[0] += time.perf_counter() - start
            remaining -= slice_t
            time.sleep(0.002)   # tiny yield gap = context switch to next RR task

    elif policy == SchedPolicy.SCHED_SPORADIC:
        # Bounded CPU-budget scheduling: consumes up to SPORADIC_BUDGET
        # seconds of "capacity", then must wait for the replenishment
        # period to elapse before consuming more - protects the system
        # from aperiodic tasks overrunning the CPU.
        budget = SPORADIC_BUDGET
        while remaining > 0 and not stop_event.is_set():
            slice_t = min(remaining, budget)
            start = time.perf_counter()
            time.sleep(slice_t)
            cpu_timer[0] += time.perf_counter() - start
            remaining -= slice_t
            budget -= slice_t
            if budget <= 0:
                time.sleep(SPORADIC_REPL)   # wait for budget replenishment
                budget = SPORADIC_BUDGET


# --------------------------------------------------------------------------
# 3. Thread-safe Simulation Logger
# --------------------------------------------------------------------------
class SimLogger:
    def __init__(self):
        self._lock = threading.Lock()
        self.events = []

    def log(self, t, name, state, eff_priority, note=""):
        with self._lock:
            self.events.append({
                "t": t, "name": name, "state": state,
                "priority": eff_priority, "note": note
            })


# --------------------------------------------------------------------------
# 4. QNX Fork Server (Resource Manager Pattern)
# --------------------------------------------------------------------------
class ForkServer:
    """
    Central resource manager owning all N forks. Mirrors a QNX Neutrino
    Resource Manager: clients (philosophers) MsgSend a FORK_REQUEST pulse,
    the server replies FORK_GRANT / FORK_DENY, and RELEASE returns forks.
    """
    def __init__(self, n_forks, logger):
        self.n = n_forks
        self.fork_locks = [threading.Lock() for _ in range(n_forks)]
        self.fork_holder = [None] * n_forks          # philosopher id holding fork i
        self.fork_base_priority = [None] * n_forks    # base priority of holder (for PIP restore)
        self.table_lock = threading.Lock()            # atomic dual-acquisition guard
        self.channel = queue.PriorityQueue()           # QNX-style priority channel
        self.logger = logger

        # Statistics (Table 5.3)
        self.stats_lock = threading.Lock()
        self.fork_grants = 0
        self.fork_denials = 0
        self.pip_boosts = 0
        self.deadline_misses = 0

    def _bump_stat(self, field):
        with self.stats_lock:
            setattr(self, field, getattr(self, field) + 1)

    def request_forks(self, phil_id, left, right, eff_priority_ref, stop_event):
        """
        Fork Acquisition Protocol (Sec 4.3):
          1. Asymmetric ordering: always lock min(left,right) first.
          2. Atomic dual acquisition inside a single critical section.
          3. PIP check: boost holder's priority if it blocks a higher one.
        Returns True once both forks are held.
        """
        first, second = (left, right) if left < right else (right, left)

        while not stop_event.is_set():
            self.channel.put(Pulse(PulseCode.FORK_REQUEST, phil_id, eff_priority_ref[0]))

            acquired = False
            with self.table_lock:
                if not self.fork_locks[first].locked() and not self.fork_locks[second].locked():
                    self.fork_locks[first].acquire()
                    self.fork_locks[second].acquire()
                    self.fork_holder[first] = phil_id
                    self.fork_holder[second] = phil_id
                    self.fork_base_priority[first] = eff_priority_ref[0]
                    self.fork_base_priority[second] = eff_priority_ref[0]
                    acquired = True
                else:
                    # PIP: whichever fork is busy, boost its holder if we
                    # (the requester) have numerically higher RT priority
                    # (lower number == higher priority in this model).
                    for f in (first, second):
                        holder = self.fork_holder[f]
                        if holder is not None and holder != phil_id:
                            if self.fork_base_priority[f] is not None and \
                               eff_priority_ref[0] < self.fork_base_priority[f]:
                                self.fork_base_priority[f] = eff_priority_ref[0]
                                self._bump_stat("pip_boosts")
                                self.channel.put(
                                    Pulse(PulseCode.PRIORITY_BOOST, holder, eff_priority_ref[0])
                                )

            if acquired:
                self._bump_stat("fork_grants")
                self.channel.put(Pulse(PulseCode.FORK_GRANT, phil_id, eff_priority_ref[0]))
                return (first, second)
            else:
                self._bump_stat("fork_denials")
                self.channel.put(Pulse(PulseCode.FORK_DENY, phil_id, eff_priority_ref[0]))
                time.sleep(0.01)   # brief spin-wait before retry

        return None

    def release_forks(self, phil_id, first, second):
        with self.table_lock:
            self.fork_holder[first] = None
            self.fork_holder[second] = None
            self.fork_base_priority[first] = None
            self.fork_base_priority[second] = None
            self.fork_locks[second].release()
            self.fork_locks[first].release()
        self.channel.put(Pulse(PulseCode.RELEASE, phil_id, 0))

    def note_deadline_miss(self, phil_id, priority):
        self._bump_stat("deadline_misses")
        self.channel.put(Pulse(PulseCode.DEADLINE_MISS, phil_id, priority))


# --------------------------------------------------------------------------
# 5. Philosopher Thread (Real-Time Task)
# --------------------------------------------------------------------------
class Philosopher(threading.Thread):
    STATE_THINKING = "THINKING"
    STATE_HUNGRY   = "HUNGRY"
    STATE_EATING   = "EATING"
    STATE_DONE     = "DONE"

    AGING_INTERVAL = 0.15   # 150 ms

    def __init__(self, pid, name, base_priority, deadline_s, sched_policy,
                 left_fork, right_fork, server, logger, stop_event, t0):
        super().__init__(name=name)
        self.pid = pid
        self.pname = name
        self.base_priority = base_priority
        self.relative_deadline = deadline_s
        self.sched_policy = sched_policy
        self.left_fork = left_fork
        self.right_fork = right_fork
        self.server = server
        self.logger = logger
        self.stop_event = stop_event
        self.t0 = t0

        # Metrics
        self.meals = 0
        self.total_wait = 0.0
        self.total_eat = 0.0
        self.starvation_events = 0
        self.cpu_busy = [0.0]   # mutable box, shared with sched runner

    def _now(self):
        return time.perf_counter() - self.t0

    def run(self):
        eff_priority = [self.base_priority]
        next_deadline = self._now() + self.relative_deadline

        while not self.stop_event.is_set():
            # ---------------- THINKING ----------------
            self.logger.log(self._now(), self.pname, self.STATE_THINKING, eff_priority[0])
            think_time = random.uniform(0.05, 0.05 + 0.25 / self.base_priority)
            run_scheduled_think(think_time, self.sched_policy, self.stop_event, self.cpu_busy)
            eff_priority[0] = self.base_priority   # restore after resting

            if self.stop_event.is_set():
                break

            # ---------------- HUNGRY ----------------
            self.logger.log(self._now(), self.pname, self.STATE_HUNGRY, eff_priority[0])
            wait_start = self._now()
            aged = False

            forks = None
            while forks is None and not self.stop_event.is_set():
                # spin with aging until forks granted (bounded polling)
                forks = self.server.request_forks(
                    self.pid, self.left_fork, self.right_fork, eff_priority, self.stop_event
                )
                if forks is not None:
                    break
                waited = self._now() - wait_start
                if waited >= self.AGING_INTERVAL * (1 + int(aged)):
                    eff_priority[0] = max(1, eff_priority[0] - 1)  # lower number = higher priority
                    aged = True
                # EDF check while still waiting
                if self._now() >= next_deadline:
                    self.server.note_deadline_miss(self.pid, eff_priority[0])
                    self.starvation_events += 1
                    next_deadline = self._now() + self.relative_deadline

            if self.stop_event.is_set():
                break

            wait_elapsed = self._now() - wait_start
            self.total_wait += wait_elapsed

            # ---------------- EATING ----------------
            self.logger.log(self._now(), self.pname, self.STATE_EATING, eff_priority[0])
            eat_start = time.perf_counter()
            eat_time = random.uniform(0.05, 0.15)
            time.sleep(eat_time)
            self.cpu_busy[0] += time.perf_counter() - eat_start
            self.total_eat += eat_time
            self.meals += 1

            self.server.release_forks(self.pid, *forks)
            next_deadline = self._now() + self.relative_deadline  # renew deadline after meal

        self.logger.log(self._now(), self.pname, self.STATE_DONE, self.base_priority)


# --------------------------------------------------------------------------
# 6. Fairness metric
# --------------------------------------------------------------------------
def jains_fairness_index(values):
    n = len(values)
    num = sum(values) ** 2
    den = n * sum(v * v for v in values)
    return num / den if den > 0 else 0.0


# --------------------------------------------------------------------------
# 7. Simulation Driver
# --------------------------------------------------------------------------
PHIL_NAMES      = ["Aristotle", "Socrates", "Plato", "Descartes", "Kant"]
PHIL_PRIORITIES = [1, 2, 3, 4, 5]                 # 1 = highest RT priority
PHIL_DEADLINES  = [1.5, 2.0, 2.5, 3.0, 3.5]        # seconds
PHIL_SCHED      = [SchedPolicy.SCHED_FIFO,
                    SchedPolicy.SCHED_RR,
                    SchedPolicy.SCHED_SPORADIC,
                    SchedPolicy.SCHED_RR,
                    SchedPolicy.SCHED_FIFO]
SIM_DURATION    = 4.0    # seconds
N_PHIL          = 5


def run_simulation():
    logger = SimLogger()
    server = ForkServer(N_PHIL, logger)
    stop_event = threading.Event()
    t0 = time.perf_counter()

    philosophers = []
    for i in range(N_PHIL):
        left, right = i, (i + 1) % N_PHIL
        p = Philosopher(
            pid=i, name=PHIL_NAMES[i], base_priority=PHIL_PRIORITIES[i],
            deadline_s=PHIL_DEADLINES[i], sched_policy=PHIL_SCHED[i],
            left_fork=left, right_fork=right,
            server=server, logger=logger, stop_event=stop_event, t0=t0
        )
        philosophers.append(p)

    for p in philosophers:
        p.start()

    time.sleep(SIM_DURATION)
    stop_event.set()
    for p in philosophers:
        p.join(timeout=2.0)

    return philosophers, server, logger, SIM_DURATION


# --------------------------------------------------------------------------
# 8. Reporting
# --------------------------------------------------------------------------
def summarize(philosophers, server, sim_duration):
    meals = [p.meals for p in philosophers]
    fi = jains_fairness_index(meals) if sum(meals) > 0 else 0.0

    print("=" * 78)
    print("QNX-STYLE PRIORITY-AWARE DINING PHILOSOPHERS - SIMULATION SUMMARY")
    print("=" * 78)
    hdr = f"{'Philosopher':<12}{'Prio':<6}{'Sched':<16}{'Meals':<7}{'Wait(s)':<9}{'Eat(s)':<9}{'Starve':<8}{'CPU%':<7}"
    print(hdr)
    print("-" * 78)
    for p in philosophers:
        cpu_pct = 100.0 * p.cpu_busy[0] / sim_duration
        avg_wait = p.total_wait / p.meals if p.meals else 0.0
        avg_eat = p.total_eat / p.meals if p.meals else 0.0
        print(f"{p.pname:<12}{p.base_priority:<6}{p.sched_policy.value:<16}{p.meals:<7}"
              f"{avg_wait:<9.3f}{avg_eat:<9.3f}{p.starvation_events:<8}{cpu_pct:<7.1f}")
    print("-" * 78)
    print(f"Fork grants        : {server.fork_grants}")
    print(f"Fork denials       : {server.fork_denials}")
    print(f"PIP boosts         : {server.pip_boosts}")
    print(f"EDF deadline misses: {server.deadline_misses}")
    print(f"Jain's Fairness FI : {fi:.3f}")
    print(f"Deadlocks          : 0 (asymmetric ordering enforced)")
    print("=" * 78)

    return {
        "meals": meals,
        "fairness_index": fi,
        "fork_grants": server.fork_grants,
        "fork_denials": server.fork_denials,
        "pip_boosts": server.pip_boosts,
        "deadline_misses": server.deadline_misses,
    }


def plot_dashboard(philosophers, server, logger, sim_duration, out_path="qnx_dpp_dashboard.png"):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    names = [p.pname for p in philosophers]
    meals = [p.meals for p in philosophers]
    prios = [p.base_priority for p in philosophers]
    waits = [p.total_wait for p in philosophers]
    eats = [p.total_eat for p in philosophers]
    starves = [p.starvation_events for p in philosophers]
    cpu_pct = [100.0 * p.cpu_busy[0] / sim_duration for p in philosophers]
    fi = jains_fairness_index(meals) if sum(meals) > 0 else 0.0

    fig, axes = plt.subplots(2, 4, figsize=(20, 9))
    fig.suptitle("QNX-Style Priority-Aware Dining Philosophers — Simulation Result Dashboard",
                 fontsize=13, fontweight="bold")

    ax = axes[0, 0]
    ax.bar(names, meals, color="#4C72B0")
    ax.set_title("Plot 1 - Meals Consumed per Philosopher")
    ax.set_ylabel("Meals")
    ax.tick_params(axis='x', rotation=30)

    ax = axes[0, 1]
    ax.bar(names, waits, label="Wait", color="#DD8452")
    ax.bar(names, eats, bottom=waits, label="Eat", color="#55A868")
    ax.set_title("Plot 2 - Wait vs. Eat Time")
    ax.set_ylabel("Seconds")
    ax.legend(fontsize=8)
    ax.tick_params(axis='x', rotation=30)

    ax = axes[0, 2]
    ax.bar(names, starves, color="#C44E52")
    ax.set_title("Plot 3 - Starvation / Deadline-Miss Events")
    ax.set_ylabel("Events")
    ax.tick_params(axis='x', rotation=30)

    ax = axes[0, 3]
    ax.scatter(prios, meals, s=80, color="#8172B2")
    for n, x, y in zip(names, prios, meals):
        ax.annotate(n, (x, y), fontsize=7, xytext=(3, 3), textcoords="offset points")
    ax.set_title("Plot 4 - Priority vs. Meals (PIP Effect)")
    ax.set_xlabel("Base Priority (1=highest)")
    ax.set_ylabel("Meals")

    ax = axes[1, 0]
    ipc_vals = [server.fork_grants, server.fork_denials, server.pip_boosts]
    ipc_labels = ["Grants", "Denials", "PIP boosts"]
    ax.pie(ipc_vals, labels=ipc_labels, autopct="%1.0f%%",
           colors=["#55A868", "#C44E52", "#4C72B0"])
    ax.set_title("Plot 5 - QNX Fork Server IPC Statistics")

    ax = axes[1, 1]
    ax.bar(names, cpu_pct, color="#64B5CD")
    ax.set_title("Plot 6 - CPU Utilisation per Philosopher")
    ax.set_ylabel("CPU %")
    ax.tick_params(axis='x', rotation=30)

    ax = axes[1, 2]
    for p in philosophers:
        eat_events = sorted(e["t"] for e in logger.events
                             if e["name"] == p.pname and e["state"] == "EATING")
        cum = list(range(1, len(eat_events) + 1))
        ax.plot(eat_events, cum, marker=".", label=p.pname, linewidth=1)
    ax.set_title("Plot 7 - Cumulative Meals Over Time")
    ax.set_xlabel("Time (s)")
    ax.set_ylabel("Cumulative Meals")
    ax.legend(fontsize=6)

    ax = axes[1, 3]
    state_colors = {"THINKING": "#B0B0B0", "HUNGRY": "#DD8452", "EATING": "#55A868"}
    for idx, p in enumerate(philosophers):
        evs = [e for e in logger.events if e["name"] == p.pname]
        for j in range(len(evs) - 1):
            st = evs[j]["state"]
            if st not in state_colors:
                continue
            ax.barh(idx, evs[j + 1]["t"] - evs[j]["t"], left=evs[j]["t"],
                    color=state_colors[st], height=0.6)
    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=7)
    ax.set_xlabel("Time (s)")
    ax.set_title(f"Plot 8 - Gantt Timeline (Jain's FI = {fi:.3f})")

    plt.tight_layout(rect=[0, 0, 1, 0.96])
    plt.savefig(out_path, dpi=150)
    plt.close(fig)
    print(f"\nDashboard saved to: {out_path}")


if __name__ == "__main__":
    phils, server, logger, dur = run_simulation()
    results = summarize(phils, server, dur)
    plot_dashboard(phils, server, logger, dur)
