# Sigverify -> Scheduler Demo Architecture

This repository is a multi-process demo of a high-throughput transaction pipeline with replay verification controls.

## Executive Summary

The system runs four main processes:

- `core`: orchestrates processes, owns shared memory regions, and generates replay traffic.
- `ingress`: generates normal TPU traffic.
- `sigverify`: verifies transaction signatures and forwards results.
- `scheduler`: queues/schedules work to internal worker threads and reports replay completion.

The demo shows:

- separation of normal TPU traffic from replay traffic,
- strict delivery behavior for replay paths,
- slot-level control messages (`length`, `dump`),
- completion feedback from scheduler to core with status codes.

## Packet Flow Diagram

```mermaid
flowchart LR
  CORE[core loop]
  INGRESS[ingress]
  SIGV[sigverify]
  SCHED[scheduler]
  WORKERS[worker threads]

  INGRESS -->|TPU packets| SIGV
  CORE -->|Replay packets| SIGV
  SIGV -->|Verified packet metadata| SCHED
  CORE -->|leader-slot-status| SCHED
  CORE -->|replay-status| SCHED
  SCHED -->|slot-complete status| CORE
  SCHED -->|scheduled work| WORKERS
  WORKERS -->|work complete| SCHED
```

## Data Planes

Allocator usage across data planes:
- packet bytes are allocated in the shared allocator and passed by offset/length through queues (not copied inline in queue messages).
- scheduler dispatch batches (`TransactionItem[]`) are also allocated in the same shared allocator and referenced by offset.
- consumers free allocator offsets after processing.

1. Normal TPU path
- `ingress` writes tx messages to `ingress -> sigverify` queue.
- `sigverify` verifies signatures.
- valid TPU txs are forwarded best-effort to scheduler.
- invalid TPU txs are dropped in `sigverify`.

2. Replay path
- `core_status_sender` generates replay txs and writes to dedicated `replay -> sigverify` queue.
- `sigverify` prioritizes replay queue when non-empty.
- replay txs are forwarded with must-send behavior.
- replay signature failures are flagged to scheduler.

## Control Planes

1. Core status stream (`core -> scheduler`, MPMC)
- current slot
- percent progress in slot
- leader status

2. Slot verification stream (`core -> scheduler`, SPSC)
- `SLOT_LENGTH`: expected tx count for a replay slot.
- `SLOT_DUMP`: stop scheduling queued txs for that slot, drain in-flight only.

3. Replay completion stream (`scheduler -> core`, SPSC)
- `status=0`: normal completion (expected replay txs completed).
- `status=1`: slot dump completed (queued dropped, in-flight drained).
- `status=2`: replay signature failure path completed (stop slot, drain in-flight).

## Failure/Recovery Semantics

- `core` monitors all child processes and restarts generations.
- replay in-flight state is retained in `core` across generation restarts.
- if scheduler restarts, core can re-push still-in-flight replay slots.
- scheduler tracks replay slot progress and only reports completion after in-flight work is fully drained for terminal paths.

## Demo Fault Injection

Replay generation injects an invalid signature periodically for testing:

- every 8 slots,
- on the 8192nd replay transaction in that slot.

This drives the `status=2` completion behavior end-to-end.

## Repository Layout

- `core/`: orchestration, shared memory setup, core status sender.
- `ingress/`: normal traffic generation.
- `sigverify/`: signature verification and forwarding logic.
- `scheduler/`: queueing, scheduling, worker coordination, completion signaling.
- `*_types/`: shared message definitions used across processes.
