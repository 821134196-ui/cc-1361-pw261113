"""Error types for the local broker."""


class BrokerError(Exception):
    """Base class for broker-side failures."""


class TransientProduceError(BrokerError):
    """Simulated transient producer/transport failure (safe to retry)."""


class MigrationTimeout(BrokerError):
    """A migration barrier did not reach its predicate within the deadline."""


class MigrationStateError(BrokerError):
    """Migration state machine was driven from an invalid state."""


class ConsumerCrash(Exception):
    """Raised by a fault-injected handler to simulate an abrupt consumer death.

    The consumer loop treats this as a hard crash: the current batch's leases
    are left unacked in the durable store and are reclaimed by the next
    consumer's cursor takeover.
    """

    def __init__(self, delivery):
        self.delivery = delivery
        super().__init__(f"simulated consumer crash at {delivery}")
