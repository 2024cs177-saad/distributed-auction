import time


class FailureDetector:

    def __init__(self, timeout=3.0, clock=time.monotonic):
        if timeout <= 0:
            raise ValueError("timeout must be positive")

        self.timeout = timeout
        self.clock = clock
        self.last_heartbeat = clock()

    def receive_heartbeat(self):
        self.last_heartbeat = self.clock()

    def has_timed_out(self):
        return self.clock() - self.last_heartbeat >= self.timeout