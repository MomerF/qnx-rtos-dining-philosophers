# QNX-Style Priority-Aware Dining Philosophers RTOS Simulation

A deterministic, real-time simulation of the **Dining Philosophers Problem** modeled on **QNX Neutrino RTOS** microkernel principles — featuring **Pulse IPC**, a centralized **ForkServer Resource Manager**, **Priority Inheritance Protocol (PIP)**, **Priority Aging**, **EDF deadline tracking**, and multi-policy scheduling (`SCHED_FIFO`, `SCHED_RR`, `SCHED_SPORADIC`).

![QNX-Style Dining Philosophers Simulation Dashboard](qnx_dpp_dashboard.png)

---

## Key RTOS Mechanisms Implemented

- **Deadlock Prevention (Asymmetric Resource Ordering):** Breaks circular wait while preserving high fork concurrency.
- **QNX-Style Resource Manager & Pulse IPC:** Philosophers request/release forks through a centralized `ForkServer` tracking grants, denials, and priority boosts.
- **Priority Inheritance Protocol (PIP):** Temporarily elevates lower-priority fork holders to prevent unbounded priority inversion.
- **Starvation Prevention (Priority Aging):** Dynamically promotes waiting tasks to maintain fairness across priority levels.
- **EDF Deadline Monitoring:** Tracks per-meal deadlines across all philosophers.

---

## Verified Simulation Results

| Metric | Result |
| :--- | :---: |
| **Deadlocks** | **0** |
| **Starvation / EDF Deadline Misses** | **0** |
| **Jain's Fairness Index** | **0.946** |
| **8-Panel Analytics Dashboard** | Meals, Wait vs. Eat Time, Starvation/EDF, PIP Effect, ForkServer IPC Stats, CPU Utilization, Cumulative Meals, Gantt Timeline |

---

## Quick Start

```bash
pip install matplotlib numpy
python rtos_simulation.py
```

*Course: Real Time Operating Systems (`MLVS203`), M.Tech VLSI Design & Embedded Systems, DSCE Bengaluru.*
