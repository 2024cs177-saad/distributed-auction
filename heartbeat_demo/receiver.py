"""Follow one fixed demo leader. No log replication or voting here."""
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import grpc

from src.failure_detector import FailureDetector
from . import heartbeat_pb2 as messages
from . import heartbeat_pb2_grpc as rpc


class Follower(rpc.DemoNodeServicer):
    def __init__(self):
        self.detector = FailureDetector(timeout=3.0)
        self.lock = threading.Lock()  # The gRPC worker and monitor share the timer.
        self.started = False
        self.suspected = False

    def AppendEntries(self, request, context):
        # Fixed identities and term for the demo. Real validation belongs to consensus.
        if request.leader_id != "node-1" or request.term != 1 or request.entries:
            return messages.AppendEntriesReply(accepted=False)

        with self.lock:
            self.detector.receive_heartbeat()
            self.started = True
            if self.suspected:
                print("RESUMED - heartbeats are back", flush=True)
            self.suspected = False
            print("Heartbeat received from node-1", flush=True)
        return messages.AppendEntriesReply(accepted=True)

    def check_timeout(self):
        with self.lock:
            if self.started and not self.suspected and self.detector.has_timed_out():
                self.suspected = True
                gap = time.monotonic() - self.detector.last_heartbeat
                print(f"TIMEOUT - no heartbeat for {gap:.2f}s, leader suspected", flush=True)


def main():
    follower = Follower()
    server = grpc.server(ThreadPoolExecutor(max_workers=2),
                         options=[("grpc.so_reuseport", 0)])
    rpc.add_DemoNodeServicer_to_server(follower, server)
    server.add_insecure_port("127.0.0.1:50052")
    server.start()
    print("node-2 listening on 127.0.0.1:50052, waiting for first heartbeat", flush=True)
    try:
        while True:
            time.sleep(0.05)
            follower.check_timeout()
    except KeyboardInterrupt:
        print("Receiver stopped")
    finally:
        server.stop(0).wait()


if __name__ == "__main__":
    main()
