import argparse
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import grpc

from . import heartbeat_pb2 as messages
from . import heartbeat_pb2_grpc as rpc
from .receiver import Follower


# Follower nodes and port numbers
FOLLOWERS = {
    "node-2": "127.0.0.1:50052",
    "node-3": "127.0.0.1:50053"
}

# Prevent multiple threads printing at the same time
OUTPUT_LOCK = threading.Lock()


# ----------------------------------------
# FOLLOWER NODE
# ----------------------------------------

def run_follower(name):

    follower = Follower()

    with ThreadPoolExecutor(max_workers=2) as pool:

        server = grpc.server(
            pool,
            options=[("grpc.so_reuseport", 0)]
        )

        rpc.add_DemoNodeServicer_to_server(
            follower,
            server
        )

        server.add_insecure_port(FOLLOWERS[name])

        server.start()

        print(
            f"{name} listening on {FOLLOWERS[name]}",
            flush=True
        )

        try:
            while True:

                time.sleep(0.05)

                # Check whether leader heartbeat has stopped
                follower.check_timeout()

        finally:
            server.stop(0).wait()


# ----------------------------------------
# SEND HEARTBEATS TO FOLLOWERS
# ----------------------------------------

def send_to(name, stop):

    heartbeat = messages.AppendEntriesRequest(
        leader_id="node-1",
        term=1
    )

    with grpc.insecure_channel(FOLLOWERS[name]) as channel:

        peer = rpc.DemoNodeStub(channel)

        while not stop.is_set():

            try:

                # Send heartbeat through gRPC
                reply = peer.AppendEntries(
                    heartbeat,
                    timeout=0.8
                )

                if reply.accepted:
                    status = "ACK"
                else:
                    status = "REJECTED"

            except grpc.RpcError as error:

                status = (
                    f"NO ACK ({error.code().name}), retrying"
                )

            with OUTPUT_LOCK:

                print(
                    f"node-1 -> {name}: {status}",
                    flush=True
                )

            # Wait one second before the next heartbeat
            stop.wait(1.0)


# ----------------------------------------
# LEADER NODE
# ----------------------------------------

def run_leader():

    stop = threading.Event()

    with ThreadPoolExecutor(
        max_workers=len(FOLLOWERS)
    ) as pool:

        workers = [
            pool.submit(send_to, name, stop)
            for name in FOLLOWERS
        ]

        try:

            while True:

                time.sleep(0.2)

                for worker in workers:

                    if worker.done():
                        worker.result()

        finally:

            stop.set()


# ----------------------------------------
# MAIN FUNCTION
# ----------------------------------------

def main():

    parser = argparse.ArgumentParser(
        description="Distributed Auction Heartbeat Cluster"
    )

    parser.add_argument(
        "node",
        choices=["node-1", "node-2", "node-3"]
    )

    name = parser.parse_args().node

    try:

        if name == "node-1":

            print("Node 1 started as LEADER")
            run_leader()

        else:

            print(f"{name} started as FOLLOWER")
            run_follower(name)

    except KeyboardInterrupt:

        print(f"{name} stopped")


if __name__ == "__main__":
    main()