import sys
from pathlib import Path
sys.path.append(str(Path(__file__).resolve().parent.parent))
import asyncio
import json
import grpc
import market_data_pb2 as pb
import market_data_pb2_grpc as pb_grpc
from order_book import OrderBook
import sys


class MarketDataServicer(pb_grpc.MarketDataServiceServicer):
    def __init__(self, books: dict[int, OrderBook]):
        self.books = books
        # instrument_id -> set of client asyncio.Queues
        self.subscribers: dict[int, set[asyncio.Queue]] = {inst_id: set() for inst_id in books}

    async def StreamMarketData(self, request_iterator, context):
        client_queue: asyncio.Queue[pb.MarketDataMessage] = asyncio.Queue()
        client_subs: set[int] = set()

        async def read_client_requests():
            try:
                async for req in request_iterator:
                    inst_id = req.instrument_id
                    if inst_id not in self.books:
                        continue

                    if req.action == pb.SUBSCRIBE and inst_id not in client_subs:
                        client_subs.add(inst_id)
                        self.subscribers[inst_id].add(client_queue)
                        # Send immediate initial snapshot
                        await client_queue.put(self.books[inst_id].get_snapshot())

                    elif req.action == pb.UNSUBSCRIBE and inst_id in client_subs:
                        client_subs.remove(inst_id)
                        self.subscribers[inst_id].discard(client_queue)
                        # Send empty snapshot to signal client cache wipe
                        await client_queue.put(self.books[inst_id].get_snapshot(is_clear=True))
            except asyncio.CancelledError:
                pass
            finally:
                for inst_id in client_subs:
                    self.subscribers[inst_id].discard(client_queue)

        reader_task = asyncio.create_task(read_client_requests())

        try:
            while not context.cancelled():
                msg = await client_queue.get()
                yield msg
        finally:
            reader_task.cancel()

    async def market_generator_loop(self):
        while True:
            await asyncio.sleep(0.25)  # 4 ticks per second
            for inst_id, book in self.books.items():
                msg = book.generate_random_event()
                for q in list(self.subscribers[inst_id]):
                    await q.put(msg)

async def serve():
    with open("server/config.json") as f:
        config = json.load(f)

    books = {
        item["id"]: OrderBook(item["id"], item["symbol"], item["depth"])
        for item in config["instruments"]
    }

    server = grpc.aio.server()
    servicer = MarketDataServicer(books)
    pb_grpc.add_MarketDataServiceServicer_to_server(servicer, server)
    server.add_insecure_port("[::]:50051")

    await server.start()
    print("Market Data Server running on port 50051...")
    await asyncio.gather(server.wait_for_termination(), servicer.market_generator_loop())

if __name__ == "__main__":
    asyncio.run(serve())
