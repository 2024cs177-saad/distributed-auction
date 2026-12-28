"""The fake cluster with real gRPC connections between its nodes. For tests only."""

from concurrent.futures import ThreadPoolExecutor

import grpc

from proto import cluster_pb2_grpc as cluster_grpc
from src.cluster_service import SERVER_OPTIONS, ClusterService
from src.contracts import Consensus, LogicalClock, PeerTransport, TransportError
from src.peer_transport import GrpcPeerTransport
from tests.unit.fake_cluster import FakeCluster
from tests.unit.fakes import FakeLogicalClock, FakeNetwork


def start_server(
    servicer: cluster_grpc.ClusterServiceServicer, address: str = "127.0.0.1:0"
) -> tuple[grpc.Server, str]:
    """Start a server and return it with the address that it listens on."""
    server = grpc.server(ThreadPoolExecutor(max_workers=8), options=SERVER_OPTIONS)
    cluster_grpc.add_ClusterServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port(address)
    server.start()
    return server, f"127.0.0.1:{port}"


class LinkedTransport:
    """Adds the broken links of a FakeNetwork to a real transport."""

    def __init__(self, node_id: str, network: FakeNetwork, transport: PeerTransport) -> None:
        self._node_id, self._network, self._transport = node_id, network, transport

    def request_vote(self, peer_id, request, *, deadline):
        return self._call(self._transport.request_vote, peer_id, request, deadline)

    def append_entries(self, peer_id, request, *, deadline):
        return self._call(self._transport.append_entries, peer_id, request, deadline)

    def _call(self, send, peer_id, request, deadline):
        self._check(self._node_id, peer_id)
        response = send(peer_id, request, deadline=deadline)
        self._check(peer_id, self._node_id)
        return response

    def _check(self, source: str, target: str) -> None:
        if self._network.is_blocked(source, target):
            raise TransportError(f"link {source} -> {target} is blocked")


class _CurrentNode:
    """Passes messages to whichever object the network holds for this node now."""

    def __init__(self, node_id: str, network: FakeNetwork) -> None:
        self._node_id, self._network = node_id, network

    def handle_request_vote(self, request):
        return self._network.node(self._node_id).handle_request_vote(request)

    def handle_append_entries(self, request):
        return self._network.node(self._node_id).handle_append_entries(request)


class GrpcCluster(FakeCluster):
    rpc_deadline = 5.0  # Real seconds here; long enough for a busy computer.

    def __init__(self, size: int = 3) -> None:
        self.clocks: dict[str, LogicalClock] = {}
        self.servers: list[grpc.Server] = []
        self.addresses: dict[str, str] = {}
        self.real_transports: list[GrpcPeerTransport] = []
        super().__init__(size)

    def make_clock(self, node_id: str) -> LogicalClock:
        return self.clocks.setdefault(node_id, FakeLogicalClock())

    def make_transport(self, node_id: str) -> PeerTransport:
        if not self.addresses:  # All addresses must be known before the first node starts.
            for each_id in self.node_ids:
                node: Consensus = _CurrentNode(each_id, self.network)
                server, address = start_server(ClusterService(node, self.make_clock(each_id)))
                self.servers.append(server)
                self.addresses[each_id] = address
        peers = {peer: address for peer, address in self.addresses.items() if peer != node_id}
        transport = GrpcPeerTransport(
            peers, clock=self.make_clock(node_id), now=lambda: self.time
        )
        self.real_transports.append(transport)
        return LinkedTransport(node_id, self.network, transport)

    def close(self) -> None:
        for transport in self.real_transports:
            transport.close()
        for stopping in [server.stop(0) for server in self.servers]:
            stopping.wait(timeout=5)
