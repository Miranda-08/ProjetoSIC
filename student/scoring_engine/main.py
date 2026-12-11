#!/usr/bin/env python3
"""Reference solution - Kafka wrapper around Engine.

Delivery guarantee: at-least-once, made harmless by idempotent state.
  1. poll a batch
  2. Engine.handle() every record and send the results
  3. producer.flush()            <- the output is durable (acks=all)
  4. commit offsets              <- only now; the low-water mark keeps the offsets of records that
                                    still belong to an open window
A crash between 3 and 4 replays some input. The replay is harmless because (a) the leaderboard is an
idempotent merge, (b) closed windows are remembered with their slot mask, and (c) every output key
is deterministic, so a repeated record overwrites itself in the compacted topics and in InfluxDB.
"""
import json
import logging
import os
import signal
import sys
import time

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable
from kafka.structs import OffsetAndMetadata, TopicPartition

from engine import Engine, T_BUOY, T_CONTROL, T_RIDE, T_TELEMETRY

log = logging.getLogger("scoring-engine")
BOOT = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPICS = {
    T_TELEMETRY: os.environ.get("TOPIC_TELEMETRY", "nazare.athlete.telemetry"),
    T_BUOY: os.environ.get("TOPIC_BUOY", "nazare.buoy.conditions"),
    T_RIDE: os.environ.get("TOPIC_RIDE", "nazare.ride.events"),
    T_CONTROL: os.environ.get("TOPIC_CONTROL", "nazare.heat.control"),
}
OUT = {
    "leaderboard": os.environ.get("TOPIC_LEADERBOARD", "nazare.leaderboard"),
    "windows": os.environ.get("TOPIC_WINDOWS", "nazare.metrics.window"),
    "late": os.environ.get("TOPIC_LATE", "nazare.telemetry.late"),
}
GROUP = os.environ.get("GROUP_ID", "scoring-engine")
IDLE_S = float(os.environ.get("IDLE_S", "2"))     # a caught-up partition silent for this long is idle
BEST_N = int(os.environ.get("BEST_N", "2"))
WINDOW_MS = int(os.environ.get("WINDOW_MS", "30000"))
LATENESS_MS = int(os.environ.get("LATENESS_MS", "20000"))
KIND = {v: k for k, v in TOPICS.items()}
running = True


def _stop(*_):
    global running
    running = False


def connect(factory, what):
    while running:
        try:
            return factory()
        except NoBrokersAvailable:
            log.info("Kafka not available for %s yet, retrying in 5 s", what)
            time.sleep(5)
    sys.exit(0)


def partitions(consumer, topic):
    for _ in range(60):
        ps = consumer.partitions_for_topic(topic)
        if ps:
            return [TopicPartition(topic, p) for p in sorted(ps)]
        time.sleep(1)
    raise RuntimeError(f"topic {topic} not found (did kafka-init run?)")


def load_closed_windows(engine):
    """Read the compacted windows topic from the beginning to its current end."""
    c = connect(lambda: KafkaConsumer(bootstrap_servers=BOOT, enable_auto_commit=False,
                                      value_deserializer=lambda b: json.loads(b)), "window registry")
    tps = partitions(c, OUT["windows"])
    c.assign(tps)
    c.seek_to_beginning(*tps)
    end = c.end_offsets(tps)
    n = 0
    while any(c.position(tp) < end[tp] for tp in tps):
        for _, recs in c.poll(timeout_ms=500).items():
            for r in recs:
                engine.restore_window(r.value)
                n += 1
    c.close()
    log.info("restored %d closed windows from %s", n, OUT["windows"])


def commit(consumer, engine, tel_tps, buoy_tps):
    nxt = {tp.partition: consumer.position(tp) for tp in tel_tps}
    offsets = {TopicPartition(TOPICS[T_TELEMETRY], p): o for p, o in engine.commit_offsets(nxt).items()}
    for tp in buoy_tps:
        offsets[tp] = consumer.position(tp)
    try:
        meta = {tp: OffsetAndMetadata(o, "", -1) for tp, o in offsets.items()}
    except TypeError:                       # older kafka-python: two-field tuple
        meta = {tp: OffsetAndMetadata(o, "") for tp, o in offsets.items()}
    consumer.commit(meta)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    engine = Engine(OUT, BEST_N, WINDOW_MS, LATENESS_MS)
    errors = []
    producer = connect(lambda: KafkaProducer(
        bootstrap_servers=BOOT, acks="all", retries=5, linger_ms=20,
        key_serializer=lambda k: k.encode(), value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode()),
        "producer")
    consumer = connect(lambda: KafkaConsumer(
        bootstrap_servers=BOOT, group_id=GROUP, enable_auto_commit=False, auto_offset_reset="earliest",
        max_poll_records=500, value_deserializer=lambda b: json.loads(b)), "consumer")

    load_closed_windows(engine)
    tel = partitions(consumer, TOPICS[T_TELEMETRY])
    buoy = partitions(consumer, TOPICS[T_BUOY])
    ride = partitions(consumer, TOPICS[T_RIDE])
    ctrl = partitions(consumer, TOPICS[T_CONTROL])
    consumer.assign(tel + buoy + ride + ctrl)
    for tp in tel + buoy:                           # resume from the committed offset, else the beginning
        off = consumer.committed(tp)
        consumer.seek(tp, off) if off is not None else consumer.seek_to_beginning(tp)
    consumer.seek_to_beginning(*(ride + ctrl))      # derived state is rebuilt from the full history
    log.info("started: telemetry=%d buoy=%d ride=%d control=%d partitions", len(tel), len(buoy), len(ride), len(ctrl))

    clock = tel + buoy                              # the partitions that drive the watermark
    for tp in clock:
        engine.add_source(KIND[tp.topic], tp.partition)
    last_seen = {tp: time.time() for tp in clock}
    last_log = time.time()
    while running:
        batches = consumer.poll(timeout_ms=500)
        now = time.time()
        for tp, recs in batches.items():
            kind = KIND[tp.topic]
            if tp in last_seen and recs:
                last_seen[tp] = now
            for r in recs:
                for topic, key, value in engine.handle(kind, tp.partition, r.offset, r.key, r.value):
                    producer.send(topic, key=key, value=value).add_errback(errors.append)
        # Idle detection: caught up with the end of the log AND silent for IDLE_S. A partition that still has a
        # backlog is never idle, whatever its timestamps say.
        ends = consumer.end_offsets(clock)
        for tp in clock:
            idle = consumer.position(tp) >= ends[tp] and now - last_seen[tp] >= IDLE_S
            for topic, key, value in engine.set_idle(KIND[tp.topic], tp.partition, idle):
                producer.send(topic, key=key, value=value).add_errback(errors.append)
        producer.flush()
        if errors:
            raise RuntimeError(f"produce failed: {errors[0]!r}")   # crash: the supervisor restarts us, nothing was committed
        commit(consumer, engine, tel, buoy)
        if time.time() - last_log > 30:
            log.info("stats %s watermark=%s open_windows=%d", engine.stats, engine.win.watermark, len(engine.win.open))
            last_log = time.time()
    log.info("stopping; stats %s", engine.stats)
    consumer.close()
    producer.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
