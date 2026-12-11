import random
from dataclasses import dataclass, field
from typing import Dict, List, Tuple
import market_data_pb2 as pb

@dataclass
class OrderBook:
    instrument_id: int
    symbol: str
    depth: int
    bids: Dict[float, int] = field(default_factory=dict)  # price -> qty
    asks: Dict[float, int] = field(default_factory=dict)  # price -> qty
    seq_num: int = 0

    def get_snapshot(self, is_clear: bool = False) -> pb.MarketDataMessage:
        if is_clear:
            return pb.MarketDataMessage(
                instrument_id=self.instrument_id,
                sequence_number=self.seq_num,
                snapshot=pb.Snapshot(is_clear=True)
            )

        sorted_bids = sorted(self.bids.items(), key=lambda x: x[0], reverse=True)[:self.depth]
        sorted_asks = sorted(self.asks.items(), key=lambda x: x[0])[:self.depth]

        return pb.MarketDataMessage(
            instrument_id=self.instrument_id,
            sequence_number=self.seq_num,
            snapshot=pb.Snapshot(
                bids=[pb.PriceLevel(price=p, quantity=q) for p, q in sorted_bids],
                asks=[pb.PriceLevel(price=p, quantity=q) for p, q in sorted_asks],
                is_clear=False
            )
        )

    def generate_random_event(self) -> pb.MarketDataMessage:
        self.seq_num += 1
        
        # 5% chance to emit a mid-stream reset snapshot (as discussed in the video)
        if random.random() < 0.05 and (self.bids or self.asks):
            return self.get_snapshot(is_clear=False)

        side = random.choice([pb.BID, pb.ASK])
        book = self.bids if side == pb.BID else self.asks
        base_price = 100.0 if side == pb.BID else 100.5

        # Dynamic probability: higher chance to delete as book fills up
        delete_prob = min(0.4, len(book) / (self.depth * 2.5))
        
        if not book or random.random() > (delete_prob + 0.3):
            # ADD new level
            offset = round(random.uniform(0.05, 2.0), 2)
            price = round(base_price - offset if side == pb.BID else base_price + offset, 2)
            qty = random.randint(10, 500)
            book[price] = qty
            update_type = pb.ADD
        elif random.random() < delete_prob:
            # DELETE existing level
            price = random.choice(list(book.keys()))
            qty = 0
            del book[price]
            update_type = pb.DELETE
        else:
            # MODIFY existing level
            price = random.choice(list(book.keys()))
            qty = random.randint(10, 500)
            book[price] = qty
            update_type = pb.MODIFY

        return pb.MarketDataMessage(
            instrument_id=self.instrument_id,
            sequence_number=self.seq_num,
            incremental=pb.IncrementalUpdate(
                side=side,
                update_type=update_type,
                level=pb.PriceLevel(price=price, quantity=qty)
            )
        )
