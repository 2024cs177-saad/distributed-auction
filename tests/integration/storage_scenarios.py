"""Shared test data and a small StateMachine double for storage integration tests."""

from collections.abc import Callable

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import AuctionTransaction, RecordedRequest

AUCTION_ID = "A001"
BOB_UUID = "a82f91bc-87e6-4b86-9244-d2d2eab00948"
ALICE_UUID = "3bb96a2e-7f74-4d00-9d5e-d783500016b7"


def bid(
    index: int, request_id: str, amount: int, *, bidder_id: str = BOB_UUID, name: str = "Bob"
) -> cluster.LogEntry:
    return cluster.LogEntry(
        log_index=index, term=2, logical_clock=100 + index,
        bid=auction.BidRequest(
            request_id=request_id, auction_id=AUCTION_ID, amount_lkr=amount,
            bidder_id=bidder_id, bidder_name=name,
        ),
    )


def outcome(entry: cluster.LogEntry, code: int) -> auction.ClientResult:
    return auction.ClientResult(
        code=code, request_id=entry.bid.request_id, committed_log_index=entry.log_index,
    )


def accepted(entry: cluster.LogEntry) -> auction.ClientResult:
    result = outcome(entry, auction.RESULT_CODE_OK)
    result.auction.CopyFrom(auction.Auction(
        auction_id=AUCTION_ID, item_name="Laptop", starting_price_lkr=50_000,
        status=auction.AUCTION_STATUS_OPEN, highest_bid_lkr=entry.bid.amount_lkr,
        highest_bidder_id=entry.bid.bidder_id, highest_bidder_name=entry.bid.bidder_name,
    ))
    return result


def accept_bid(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
    """Script a successful result without evaluating auction rules."""
    result = accepted(entry)
    tx.put_auction(result.auction)
    tx.put_request(entry.bid.request_id, RecordedRequest(entry.bid, result))
    return result


class ScriptedMachine:
    def __init__(
        self, script: Callable[[cluster.LogEntry, AuctionTransaction], auction.ClientResult | None]
    ) -> None:
        self._script = script

    def apply(
        self, entry: cluster.LogEntry, transaction: AuctionTransaction
    ) -> auction.ClientResult | None:
        return self._script(entry, transaction)
