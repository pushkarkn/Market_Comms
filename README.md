# gRPC Market Data Dissemination Simulator

An asynchronous Python client-server market data simulator built with **gRPC bidirectional streaming** and **Protocol Buffers**.

## Architecture
- **Bidirectional Streaming (`StreamMarketData`):** Clients dynamically subscribe and unsubscribe to instruments over a single persistent stream.
- **Snapshot & Incremental Protocol:** Delivers full point-in-time order book snapshots on initial subscription (and periodic mid-stream resets), followed by lightweight `ADD`, `MODIFY`, and `DELETE` delta updates.
- **Cache Invalidation:** Sends an empty reset snapshot upon unsubscription to signal client-side cache cleanup.

## Quickstart
1. **Install dependencies:**
   ```bash
   python -m venv .venv
   source .venv/bin/activate  # Windows: .venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```
2. **Generate gRPC stubs:**
   ```bash
   python -m grpc_tools.protoc -I./proto --python_out=. --grpc_python_out=. ./proto/market_data.proto
   ```
3. **Run Server & Client (in separate terminals):**
   ```bash
   python server/server.py
   python client/client.py
   ```
