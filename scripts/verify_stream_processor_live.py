"""Live runtime verification for Stage 5 Stream Processor.

Spins up:
1. Market Simulator WebSocket server (port 8765)
2. Feed Gateway subscribing to all 8 symbols and publishing to Kafka 'market.ticks'
3. Stream Processor consuming from 'market.ticks' with group 'market-processor'

Verifies:
- Live data pipeline flow
- Partition assignments for consumer group
- Symbol state updates
- Telemetry metrics
"""

from __future__ import annotations

import asyncio
import logging
import os
import subprocess
import sys

from services.feed_gateway.config import GatewayConfig
from services.feed_gateway.gateway import FeedGateway
from services.stream_processor.config import ProcessorConfig
from services.stream_processor.processor import StreamProcessor
from simulator.config import SimulatorConfig
from simulator.engine import SimulatorEngine
from simulator.server import SimulatorServer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("verify_pipeline")


async def main() -> None:
    port = 8765
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = "market.ticks"
    group_id = "market-processor"
    symbols = ["AAPL", "MSFT", "NVDA", "GOOG", "AMZN", "TSLA", "META", "AMD"]

    logger.info("1. Starting Market Simulator on port %d...", port)
    sim_cfg = SimulatorConfig(
        host="127.0.0.1",
        port=port,
        symbols=symbols,
        events_per_second=50.0,
        duplicate_rate=0.08,
        out_of_order_rate=0.08,
    )
    engine = SimulatorEngine(sim_cfg)
    server = SimulatorServer(sim_cfg, engine)
    server_task = asyncio.create_task(server.start())
    await asyncio.sleep(0.3)

    logger.info("2. Starting Feed Gateway connecting to ws://127.0.0.1:%d/ws...", port)
    gw_cfg = GatewayConfig(
        ws_url=f"ws://127.0.0.1:{port}/ws",
        kafka_bootstrap_servers=bootstrap,
        kafka_topic=topic,
        symbols=symbols,
        reconnect_initial_delay=1.0,
    )
    gateway = FeedGateway(gw_cfg)
    gateway_task = asyncio.create_task(gateway.run())

    logger.info("3. Starting Stream Processor (group='%s', topic='%s')...", group_id, topic)
    proc_cfg = ProcessorConfig(
        kafka_bootstrap_servers=bootstrap,
        kafka_topic=topic,
        consumer_group=group_id,
        auto_offset_reset="latest",
        enable_auto_commit=False,
        commit_interval_records=20,
        commit_interval_seconds=1.0,
    )
    processor = StreamProcessor(proc_cfg)
    processor_task = asyncio.create_task(processor.run())

    logger.info("Pipeline running. Collecting events for 6 seconds...")
    await asyncio.sleep(6.0)

    # Inspect consumer group via Docker Kafka
    logger.info("4. Inspecting Kafka Consumer Group '%s'...", group_id)
    try:
        cmd = [
            "docker",
            "compose",
            "exec",
            "kafka",
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--describe",
            "--group",
            group_id,
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, check=True)
        print("\n--- Kafka Consumer Group Describe ---")
        print(res.stdout)
        print("------------------------------------\n")
    except Exception as e:
        logger.warning("Failed to describe consumer group: %s", e)

    # Inspect Processor Telemetry and State
    logger.info("5. Stream Processor State & Telemetry:")
    metrics = processor.metrics
    print("\n--- Stream Processor Telemetry ---")
    print(f"Events Consumed:     {metrics.events_consumed}")
    print(f"Events Processed:    {metrics.events_processed}")
    print(f"Duplicates Detected: {metrics.duplicates_detected}")
    print(f"Out-of-Order Events: {metrics.out_of_order_detected}")
    print(f"Validation Errors:   {metrics.validation_errors}")
    print(f"Processing Errors:   {metrics.processing_errors}")
    print(f"Assigned Partitions: {metrics.assigned_partitions}")
    print("----------------------------------\n")

    print("--- Per-Symbol State Snapshot ---")
    for sym in symbols:
        st = processor.state_store.get_symbol_state(sym)
        if st and st.last_price is not None:
            prev_str = f"${st.previous_price:>8.2f}" if st.previous_price else "     N/A"
            time_str = st.last_event_time.isoformat() if st.last_event_time else "N/A"
            seq_str = (
                f"{st.last_provider_sequence:>5d}"
                if st.last_provider_sequence is not None
                else "  N/A"
            )
            print(
                f"Symbol: {st.symbol:5s} | "
                f"Price: ${st.last_price:>8.2f} (prev: {prev_str}) | "
                f"Seq: {seq_str} | "
                f"Events: {st.events_processed:>3d} | "
                f"Last Time: {time_str}"
            )
        else:
            print(f"Symbol: {sym:5s} | No state recorded yet")
    print("---------------------------------\n")

    # Assertions for verification
    assert metrics.events_consumed > 0, "No events consumed by Stream Processor"
    assert metrics.events_processed > 0, "No events processed by Stream Processor"
    assert len(metrics.assigned_partitions) > 0, "No partitions assigned to Stream Processor"

    logger.info("6. Shutting down pipeline components gracefully...")
    await processor.stop()
    await processor_task
    await gateway.stop()
    await gateway_task
    await server.stop()
    await server_task
    logger.info("Pipeline verification complete and SUCCESSFUL!")


if __name__ == "__main__":
    asyncio.run(main())
