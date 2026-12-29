import pytest

from tests.unit.fake_cluster import FakeCluster
from tests.unit.grpc_cluster import GrpcCluster


@pytest.fixture(params=[FakeCluster, GrpcCluster], ids=["memory", "grpc"])
def make_cluster(request):
    """Run a test twice: with direct calls and with real gRPC connections."""
    clusters = []

    def make(size: int = 3):
        clusters.append(request.param(size))
        return clusters[-1]

    yield make
    for cluster in clusters:
        cluster.close()
