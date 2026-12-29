"""Heartbeats and the follower side of AppendEntries."""

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import HardState, LogProgress, StorageError

FOLLOWER = auction.NODE_ROLE_FOLLOWER
CANDIDATE = auction.NODE_ROLE_CANDIDATE


def no_op(index: int, term: int) -> cluster.LogEntry:
    return cluster.LogEntry(log_index=index, term=term, no_op=cluster.NoOp())


def invalid_no_op(index: int, term: int) -> cluster.LogEntry:
    """A no-op with content, which can only be a field that this version does not know."""
    entry = no_op(index, term)
    entry.no_op.MergeFromString(b"\x08\x01")
    return entry


INVALID_NO_OP = invalid_no_op(1, 9)
INVALID_NO_OP_AT_2 = invalid_no_op(2, 9)


def append(
    term: int,
    leader: str = "n2",
    prev: tuple[int, int] = (0, 0),
    entries: tuple[cluster.LogEntry, ...] = (),
    commit: int = 0,
) -> cluster.AppendEntriesRequest:
    return cluster.AppendEntriesRequest(
        term=term, leader_id=leader, prev_log_index=prev[0], prev_log_term=prev[1],
        entries=entries, leader_commit=commit,
    )


# The leader side.


def test_new_leader_announces_itself_at_once(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    assert [nodes.nodes[n].leader_id() for n in nodes.node_ids] == ["n1"] * 3


def test_leader_sends_one_heartbeat_per_interval(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    before = nodes.monitors["n2"].reset_count
    nodes.nodes["n1"].on_timer(nodes.time)
    nodes.nodes["n1"].on_timer(nodes.time + 0.05)
    assert nodes.monitors["n2"].reset_count == before
    nodes.heartbeat("n1")
    assert nodes.monitors["n2"].reset_count == before + 1


def test_heartbeats_prevent_new_elections(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    for _ in range(20):
        for follower in ("n2", "n3"):
            nodes.monitors[follower].expire()
        nodes.heartbeat("n1")  # Arrives just before the followers check their timers.
        for follower in ("n2", "n3"):
            nodes.nodes[follower].on_timer(nodes.time)
    assert nodes.leaders() == ["n1"]
    assert all(nodes.term(node_id) == 1 for node_id in nodes.node_ids)


def test_new_leader_is_elected_when_heartbeats_stop_and_the_old_one_steps_down(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    nodes.network.isolate("n1")
    nodes.heartbeat("n1")
    nodes.time_out("n2")
    assert nodes.nodes["n3"].leader_id() == "n2"
    assert nodes.leaders() == ["n1", "n2"]  # n1 cannot know yet; the terms differ.
    assert (nodes.term("n1"), nodes.term("n2")) == (1, 2)

    nodes.network.heal()
    nodes.heartbeat("n1")  # The replies carry the higher term.
    assert nodes.leaders() == ["n2"]
    nodes.heartbeat("n2")
    assert nodes.nodes["n1"].leader_id() == "n2"
    assert nodes.stores["n1"].load_hard_state() == HardState(2, None)


def test_scheduled_heartbeat_is_not_sent_after_losing_leadership(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    nodes.hold_calls = True
    nodes.heartbeat("n1")
    nodes.nodes["n1"].handle_append_entries(append(term=2, leader="n2"))
    nodes.monitors["n3"].expire()
    nodes.release_calls()
    assert nodes.monitors["n3"].election_timeout_expired(nodes.time)


def test_heartbeat_from_an_earlier_term_is_not_sent_after_winning_again(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    nodes.hold_calls = True
    nodes.heartbeat("n1")
    old_calls, nodes.held_calls = nodes.held_calls, []
    nodes.hold_calls = False
    nodes.network.isolate("n3")  # n3 stays in term 1, so it would accept them.
    nodes.nodes["n1"].handle_append_entries(append(term=2, leader="n2"))
    nodes.time_out("n1")
    assert nodes.leaders() == ["n1"]
    nodes.network.heal()
    nodes.monitors["n3"].expire()
    for call in old_calls:  # Leader again, but these belong to term 1.
        call()
    assert nodes.monitors["n3"].election_timeout_expired(nodes.time)


def test_restarted_leader_comes_back_as_a_follower(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    nodes.restart("n1")
    assert nodes.role("n1") == FOLLOWER
    assert nodes.term("n1") == 1
    nodes.time_out("n2")
    assert nodes.leaders() == ["n2"]
    assert nodes.nodes["n1"].leader_id() == "n2"


# The follower side.


def test_candidate_follows_the_leader_of_its_own_term(make_cluster) -> None:
    nodes = make_cluster()
    nodes.network.isolate("n1")
    nodes.time_out("n1")
    assert nodes.role("n1") == CANDIDATE
    assert nodes.nodes["n1"].handle_append_entries(append(term=1)).success
    assert nodes.role("n1") == FOLLOWER
    assert nodes.nodes["n1"].leader_id() == "n2"
    assert nodes.stores["n1"].load_hard_state() == HardState(1, "n1")  # The vote stays.


def test_old_leader_is_refused_and_does_not_restart_the_timer(make_cluster) -> None:
    nodes = make_cluster()
    node = nodes.nodes["n1"]
    node.handle_append_entries(append(term=5, leader="n2"))
    nodes.monitors["n1"].expire()
    response = node.handle_append_entries(append(term=4, leader="n3"))
    assert response == cluster.AppendEntriesResponse(term=5, success=False)
    assert node.leader_id() == "n2"
    assert nodes.monitors["n1"].election_timeout_expired(nodes.time)


def test_log_mismatch_is_refused_but_restarts_the_timer(make_cluster) -> None:
    nodes = make_cluster()
    node = nodes.nodes["n1"]
    nodes.monitors["n1"].expire()
    response = node.handle_append_entries(append(term=1, prev=(3, 1), commit=3))
    assert response == cluster.AppendEntriesResponse(term=1, success=False)
    assert not response.HasField("match_index")
    assert node.leader_id() == "n2"
    assert not nodes.monitors["n1"].election_timeout_expired(nodes.time)


def test_entries_are_stored_and_repeating_them_is_safe(make_cluster) -> None:
    nodes = make_cluster()
    request = append(term=2, entries=(no_op(1, 1), no_op(2, 2)))
    for _ in range(2):
        response = nodes.nodes["n1"].handle_append_entries(request)
        assert response == cluster.AppendEntriesResponse(term=2, success=True, match_index=2)
    assert nodes.logs["n1"].progress() == LogProgress(2, 2, 0, 0)


def test_empty_heartbeat_reports_a_match_index_of_zero(make_cluster) -> None:
    response = make_cluster().nodes["n1"].handle_append_entries(append(term=1))
    assert response.success
    assert response.HasField("match_index")
    assert response.match_index == 0


def test_commit_stops_at_what_this_request_confirms(make_cluster) -> None:
    nodes = make_cluster()
    node, log = nodes.nodes["n1"], nodes.logs["n1"]
    node.handle_append_entries(append(term=1, entries=(no_op(1, 1), no_op(2, 1), no_op(3, 1))))
    # The leader committed 3, but this heartbeat only confirms entry 1.
    node.handle_append_entries(append(term=1, prev=(1, 1), commit=3))
    assert log.progress() == LogProgress(3, 1, 1, 1)
    node.handle_append_entries(append(term=1, prev=(3, 1), commit=2))
    assert log.progress() == LogProgress(3, 1, 2, 2)
    node.handle_append_entries(append(term=1, prev=(3, 1), commit=1))  # Never goes back.
    assert log.progress() == LogProgress(3, 1, 2, 2)


def test_conflicting_uncommitted_entries_are_replaced(make_cluster) -> None:
    nodes = make_cluster()
    node = nodes.nodes["n1"]
    node.handle_append_entries(append(term=1, entries=(no_op(1, 1), no_op(2, 1))))
    node.handle_append_entries(
        append(term=2, leader="n3", prev=(1, 1), entries=(no_op(2, 2),), commit=2)
    )
    assert nodes.logs["n1"].entries_from(1, limit=5) == (no_op(1, 1), no_op(2, 2))
    assert nodes.logs["n1"].progress().last_applied == 2


@pytest.mark.parametrize(
    "bad",
    [
        append(term=9, leader=""),
        append(term=9, leader="stranger"),
        append(term=9, leader="n1"),
        append(term=0),
        append(term=2**63),
        append(term=9, commit=2**63),
        append(term=9, prev=(2**63, 1)),
        append(term=9, prev=(1, 0)),
        append(term=9, prev=(0, 1)),
        append(term=9, prev=(1, 10)),
        append(term=9, entries=(no_op(2, 1),)),  # Gap.
        append(term=9, entries=(no_op(1, 2), no_op(2, 1))),  # Term goes back.
        append(term=9, entries=(no_op(1, 0),)),
        append(term=9, entries=(no_op(1, 10),)),  # Newer than the leader.
        append(term=9, entries=(cluster.LogEntry(log_index=1, term=1),)),
        append(term=9, entries=(cluster.LogEntry(log_index=1, term=1, bid=auction.BidRequest()),)),
        append(term=1, leader="n3"),  # Term 1 already has leader n2.
        append(term=9, entries=(INVALID_NO_OP,)),
        append(term=9, leader="n3", entries=(no_op(1, 1), INVALID_NO_OP_AT_2)),
    ],
)
def test_malformed_request_changes_nothing(make_cluster, bad) -> None:
    nodes = make_cluster()
    node = nodes.nodes["n1"]
    node.handle_append_entries(append(term=1, entries=(no_op(1, 1),)))
    before = node.status()
    resets = nodes.monitors["n1"].reset_count
    with pytest.raises(ValueError):
        node.handle_append_entries(bad)
    assert node.status() == before
    assert node.leader_id() == "n2"
    assert nodes.monitors["n1"].reset_count == resets


def test_failed_save_is_never_a_success(make_cluster) -> None:
    nodes = make_cluster()
    nodes.stores["n1"].fail_saves = True
    with pytest.raises(StorageError):
        nodes.nodes["n1"].handle_append_entries(append(term=1, entries=(no_op(1, 1),)))
    assert nodes.nodes["n1"].leader_id() is None
    assert nodes.logs["n1"].progress().last_log_index == 0
