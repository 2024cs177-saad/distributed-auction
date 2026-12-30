"""Random crashes, lost and late messages and broken disks, checked against Raft's rules.

Each seed always gives the same run, so a failure can be repeated exactly:
    python -m pytest "tests/unit/test_random_failures.py::test_rules_hold[17]"
"""

import random

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import StorageError, TransportError
from src.election import _MAX_UNAPPLIED_ENTRIES
from tests.unit.fake_cluster import FakeCluster
from tests.unit.fakes import FakeHardStateStore, FakePeerTransport
from tests.unit.observers import LeadershipRecord, RecordedLog

SEEDS = range(60)
STEPS = 500


class BrokenDisk:
    """Can fail before writing, or write the data and still report an error."""

    failure: str | None = None  # "before" or "after"

    def _write(self, write, *args):
        if self.failure == "before":
            raise StorageError("simulated disk failure")
        result = write(*args)
        if self.failure == "after":
            raise StorageError("simulated error although the data was written")
        return result


class CheckedStore(BrokenDisk, FakeHardStateStore):
    """Fails the test if a node goes back to an older term or changes its vote."""

    def save_hard_state(self, state) -> None:
        try:
            self._write(super().save_hard_state, state)
        except ValueError as error:
            raise AssertionError(f"broken promise: {error}") from error


class CheckedLog(BrokenDisk, RecordedLog):
    """Reports every commit to the cluster."""

    def __init__(self, node_id: str, nodes: "RandomCluster") -> None:
        super().__init__(node_id, nodes.leadership)
        self._nodes = nodes

    def append_local(self, entry) -> None:
        self._write(super().append_local, entry)

    def merge_entries(self, prev_index, prev_term, entries):
        return self._write(super().merge_entries, prev_index, prev_term, entries)

    def advance_commit(self, through_index) -> None:
        self._write(self._advance_and_check, through_index)

    def _advance_and_check(self, through_index) -> None:
        super().advance_commit(through_index)
        self._nodes.check_commit(self)

    def apply_committed(self, through_index) -> None:
        self._write(super().apply_committed, through_index)


class SlowTransport(FakePeerTransport):
    """Other things happen while a message or its reply is on the way."""

    def __init__(self, node_id: str, nodes: "RandomCluster") -> None:
        super().__init__(node_id, nodes.network)
        self._nodes = nodes

    def _call(self, peer_id, handler, request, deadline):
        self._let_others_run()
        response = super()._call(peer_id, handler, request, deadline)
        self._let_others_run()
        self._check_deadline(deadline)
        return response

    def _let_others_run(self) -> None:
        self._nodes.run_events_during_a_call()
        if self._nodes.transports[self._node_id] is not self:
            raise TransportError("the sender crashed during the call")


class RandomCluster(FakeCluster):
    def __init__(self, seed: int) -> None:
        self.random = random.Random(seed)
        self.leadership = LeadershipRecord()
        self.committed: list[cluster.LogEntry] = []
        self._depth = 0
        super().__init__(self.random.choice((3, 5)))
        self.stores = {node_id: CheckedStore() for node_id in self.node_ids}
        self.logs = {node_id: CheckedLog(node_id, self) for node_id in self.node_ids}
        for node_id in self.node_ids:
            self.restart(node_id)
        self.hold_calls = True

    def make_transport(self, node_id: str) -> SlowTransport:
        return SlowTransport(node_id, self)

    def check_commit(self, log: CheckedLog) -> None:
        """A commit is final, so all nodes must agree on it, and a majority must have it."""
        count = log.progress().commit_index
        entries = list(log.entries_from(1, limit=count))
        known = len(self.committed)
        assert entries[:known] == self.committed[:count], "a committed entry was replaced"
        for entry in entries[known:]:
            copies = sum(other.term_at(entry.log_index) == entry.term
                         for other in self.logs.values())
            assert copies > len(self.node_ids) // 2, f"{entry.log_index} has {copies} copies"
            self.committed.append(entry)

    def run_events_during_a_call(self) -> None:
        if self.hold_calls and self._depth < 3:
            self._depth += 1
            for _ in range(self.random.choice((0, 0, 1, 3))):
                self.run_event()
            self._depth -= 1

    def run_event(self) -> None:
        self.time += self.random.uniform(0, 0.03)
        node_id = self.random.choice(self.node_ids)
        events = (
            (40, self.run_timer),
            (40, self.run_held_call),
            (12, self.add_entry),
            (2, lambda node_id: self.monitors[node_id].expire()),
            (1.5, self.restart),
            (1.5, self.break_link),
            (0.5, self.network.isolate),
            (1.5, lambda _: self.network.heal()),
            (1, self.break_disk),
            (2, self.repair_disk),
        )
        weights, actions = zip(*events)
        self.random.choices(actions, weights)[0](node_id)

    def run_timer(self, node_id: str) -> None:
        try:
            self.nodes[node_id].on_timer(self.time)
        except StorageError:
            pass  # The real timer loop logs this and goes on.

    def run_held_call(self, _: str) -> None:
        if self.held_calls:
            self.held_calls.pop(self.random.randrange(len(self.held_calls)))()

    def add_entry(self, _: str) -> None:
        """Every leader accepts entries, also one that was already replaced."""
        for node_id in self.leaders():
            progress = self.logs[node_id].progress()
            if progress.last_log_index - progress.last_applied >= _MAX_UNAPPLIED_ENTRIES:
                continue  # It would wait for room, but this test has only one thread.
            entry = cluster.LogEntry(no_op=cluster.NoOp())  # What a safe read adds.
            if self.random.random() < 0.8:
                bid = auction.BidRequest(request_id=f"{node_id}-{self.time}")
                entry = cluster.LogEntry(bid=bid)
            self.nodes[node_id]._propose(entry, deadline=self.time + 1)

    def break_link(self, node_id: str) -> None:
        self.network.block(node_id, self.random.choice(self.node_ids))

    def break_disk(self, node_id: str) -> None:
        disk = self.random.choice((self.stores, self.logs))[node_id]
        disk.failure = self.random.choice(("before", "after"))

    def repair_disk(self, node_id: str) -> None:
        self.stores[node_id].failure = None
        self.logs[node_id].failure = None

    def recover(self) -> None:
        """Repair everything. The cluster must then agree again without help."""
        self.network.heal()
        for node_id in self.node_ids:
            self.repair_disk(node_id)
        self.release_calls()
        for turn in range(60):
            self.time += 0.1
            if not self.leaders():
                self.monitors[self.node_ids[turn % len(self.node_ids)]].expire()
            for node_id in self.node_ids:
                self.run_timer(node_id)


@pytest.mark.parametrize("seed", SEEDS)
def test_rules_hold(seed) -> None:
    nodes = RandomCluster(seed)
    for _ in range(STEPS):
        nodes.run_event()
    nodes.recover()

    nodes.leadership.check_one_leader_per_term()
    assert len(nodes.leaders()) == 1
    logs = [log.entries_from(1, limit=10_000) for log in nodes.logs.values()]
    assert logs.count(logs[0]) == len(logs)
    assert list(logs[0]) == nodes.committed
    for log in nodes.logs.values():
        assert log.progress().last_applied == len(nodes.committed)


def test_same_seed_repeats_the_same_run() -> None:
    first, second = RandomCluster(7), RandomCluster(7)
    for _ in range(STEPS):
        first.run_event()
        second.run_event()
        assert (first.time, first.committed) == (second.time, second.committed)
    assert [log.progress() for log in first.logs.values()] == [
        log.progress() for log in second.logs.values()
    ]
