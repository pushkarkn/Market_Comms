import sys
from pathlib import Path
sys.path.append(str(Path(__file__).resolve().parent.parent))
import asyncio
import grpc
import market_data_pb2 as pb
import market_data_pb2_grpc as pb_grpc
import sys

class ClientOrderBook:
    def __init__(self):
        self.bids = {}
        self.asks = {}
        self.last_seq = 0

    def apply_message(self, msg: pb.MarketDataMessage):
        self.last_seq = msg.sequence_number
        payload_type = msg.WhichOneof("payload")

        if payload_type == "snapshot":
            self.bids.clear()
            self.asks.clear()
            if msg.snapshot.is_clear:
                print(f"[Inst {msg.instrument_id}] Cache cleared (Unsubscribed).")
                return
            for b in msg.snapshot.bids:
                self.bids[b.price] = b.quantity
            for a in msg.snapshot.asks:
                self.asks[a.price] = a.quantity
            print(f"[Inst {msg.instrument_id}] SNAPSHOT (Seq {self.last_seq}) | Bids: {len(self.bids)}, Asks: {len(self.asks)}")

        elif payload_type == "incremental":
            inc = msg.incremental
            book = self.bids if inc.side == pb.BID else self.asks
            if inc.update_type == pb.DELETE:
                book.pop(inc.level.price, None)
            else:
                book[inc.level.price] = inc.level.quantity
            print(f"[Inst {msg.instrument_id}] DELTA (Seq {self.last_seq}) | {pb.UpdateType.Name(inc.update_type)} {pb.Side.Name(inc.side)} @ {inc.level.price} ({inc.level.quantity})")

async def run_client():
    async with grpc.aio.insecure_channel("localhost:50051") as channel:
        stub = pb_grpc.MarketDataServiceStub(channel)
        req_queue = asyncio.Queue()

        async def request_generator():
            while True:
                req = await req_queue.get()
                if req is None:
                    break
                yield req

        stream = stub.StreamMarketData(request_generator())
        local_books = {1: ClientOrderBook(), 2: ClientOrderBook()}

        async def consume():
            async for msg in stream:
                local_books[msg.instrument_id].apply_message(msg)

        consumer_task = asyncio.create_task(consume())

        # Demo flow: Subscribe -> Wait -> Unsubscribe -> Exit
        await req_queue.put(pb.SubscriptionRequest(instrument_id=1, action=pb.SUBSCRIBE))
        await asyncio.sleep(4)
        await req_queue.put(pb.SubscriptionRequest(instrument_id=1, action=pb.UNSUBSCRIBE))
        await asyncio.sleep(1)
        await req_queue.put(None)
        await consumer_task

if __name__ == "__main__":
    asyncio.run(run_client())
