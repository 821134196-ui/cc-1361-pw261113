"""Pointwise delivery: a local ordered-topic split broker.

Public entry points:
    Broker          - durable local message broker (produce/fetch/ack/takeover)
    MigrationManager- restartable route migration (drain / key-segment)
    Producer        - retrying producer with idempotency keys
    Consumer        - prefetch consumer with delayed acks and crash/failover
    run_scenario    - run one validated migration scenario
    run_benchmark   - compare drain vs key-segment migration
"""

from .broker import Broker, ProduceResult, Delivery, AckResult, TakeoverResult
from .errors import BrokerError, TransientProduceError, MigrationTimeout, ConsumerCrash
from .runner import ScenarioConfig, ScenarioResult, run_scenario, run_benchmark, run_drill
from .workload import Workload, WorkEvent, FaultPlan, build_workload
from .reconcile import reconcile

__all__ = [
    "Broker",
    "ProduceResult",
    "Delivery",
    "AckResult",
    "TakeoverResult",
    "BrokerError",
    "TransientProduceError",
    "MigrationTimeout",
    "ConsumerCrash",
    "ScenarioConfig",
    "ScenarioResult",
    "run_scenario",
    "run_benchmark",
    "run_drill",
    "Workload",
    "WorkEvent",
    "FaultPlan",
    "build_workload",
    "reconcile",
]

__version__ = "1.0.0"
