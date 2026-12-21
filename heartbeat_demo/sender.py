"""Send empty AppendEntries calls to one local follower."""
import time

import grpc

from . import heartbeat_pb2 as messages
from . import heartbeat_pb2_grpc as rpc


def main():
    heartbeat = messages.AppendEntriesRequest(leader_id="node-1", term=1)
    with grpc.insecure_channel("127.0.0.1:50052") as channel:
        follower = rpc.DemoNodeStub(channel)
        try:
            while True:
                try:
                    reply = follower.AppendEntries(heartbeat, timeout=0.8)
                    print("Heartbeat acknowledged" if reply.accepted else "Rejected", flush=True)
                except grpc.RpcError as error:
                    print(f"No acknowledgement ({error.code().name}), retrying", flush=True)
                time.sleep(1)
        except KeyboardInterrupt:
            print("Sender stopped")


if __name__ == "__main__":
    main()
