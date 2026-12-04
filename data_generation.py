"""
Synthetic payment-transaction generator -> Kafka.

Examples:
    python data_generation.py                                   # 1,000 ev/s until Ctrl-C
    python data_generation.py --rate 100 --duration 60          # smoke test
    python data_generation.py --rate 20000 --workers 4 --duration 1800 \
        --burst-every 300 --burst-seconds 30 --burst-multiplier 3  # stress test with bursts
    python data_generation.py --rate 0 --total 5000000 --workers 4 # as fast as possible, 5M events
"""

import argparse
import json
import multiprocessing as mp
import random
import signal
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

# --------------------------------------------------------------------------- #
# Event model
# --------------------------------------------------------------------------- #
TX_TYPES, TX_W = zip(*[("purchase", 70), ("transfer", 12), ("topup", 10), ("refund", 5), ("withdrawal", 3)])
STATUSES, STATUS_W = zip(*[("success", 93), ("failed", 5), ("pending", 2)])
METHODS, METHOD_W = zip(*[("card", 55), ("wallet", 35), ("bnpl", 10)])
CHANNELS, CHANNEL_W = zip(*[("app", 70), ("web", 20), ("pos", 10)])
CITIES = ["Tehran", "Mashhad", "Isfahan", "Shiraz", "Tabriz", "Karaj", "Ahvaz", "Qom"]
FAILURE_REASONS = ["insufficient_funds", "card_expired", "bank_timeout", "fraud_suspected", "limit_exceeded"]

def fmt_ts(ts: float) -> str:
    """ClickHouse DateTime64(3)-friendly UTC timestamp: 'YYYY-MM-DD HH:MM:SS.mmm'."""
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

producer = Producer(
    {
        "bootstrap.servers": "localhost:9094,localhost:9095",
        "acks": "all",
        "enable.idempotence": True
    }
)

def make_transaction(rng: random.Random, n_users: int, n_merchants: int, late_ratio: float) -> dict:
    # Skew: ~20% of traffic comes from the top 1% of users (hot keys -> partition skew).
    if rng.random() < 0.2:
        uid = rng.randrange(max(1, n_users // 100))
    else:
        uid = rng.randrange(n_users)
        
    tx_type = rng.choices(TX_TYPES, TX_W)[0]
    status = rng.choices(STATUSES, STATUS_W)[0]

    now = time.time()
    event_ts = now
    if rng.random() < late_ratio:          # late / out-of-order events
        event_ts -= rng.uniform(5, 300)

    # Log-normal amounts in IRR (median ~2M rial), rounded to 1,000.
    amount = max(1_000, int(round(rng.lognormvariate(14.5, 1.2), -3)))

    return {
        "event_id": str(uuid.uuid4()),
        "transaction_id": f"tx-{uuid.uuid4().hex[:16]}",
        "user_id": f"u-{uid:07d}",
        "merchant_id": f"m-{rng.randrange(n_merchants):05d}" if tx_type in ("purchase", "refund") else None,
        "tx_type": tx_type,
        "status": status,
        "failure_reason": rng.choice(FAILURE_REASONS) if status == "failed" else None,
        "amount": amount,
        "currency": "IRR",
        "payment_method": rng.choices(METHODS, METHOD_W)[0],
        "channel": rng.choices(CHANNELS, CHANNEL_W)[0],
        "city": rng.choice(CITIES),
        "device_id": f"d-{uid:07d}-{rng.randrange(3)}",
        "ip": f"10.{rng.randrange(256)}.{rng.randrange(256)}.{rng.randrange(1, 255)}",
        "event_time": fmt_ts(event_ts),
        "produced_at": fmt_ts(now),    
    }
    
def make_bad(rng: random.Random, ev: dict) -> bytes:
    """Poison messages so the sink's validation + DLQ path gets exercised."""
    kind = rng.randrange(4)
    if kind == 0:
        return b'{"event_id": "' + ev["event_id"].encode() + b'", "amount": '  
    if kind == 1:
        ev.pop("amount")                                                       
    elif kind == 2:
        ev["amount"] = -ev["amount"]                                           
    else:
        ev["event_time"] = "not-a-timestamp"                                
    return json.dumps(ev, separators=(",", ":")).encode()

# --------------------------------------------------------------------------- #
# Producer worker
# --------------------------------------------------------------------------- #
def producer_config(args) -> dict:
    return {
        "bootstrap.servers": args.bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 20,
        "batch.size": 1_000_000,
        "queue.buffering.max.messages": 500_000,
        "client.id": "tx-generator",
    }
    
    
def current_rate(base: float, elapsed: float, args) -> float:
    if args.burst_every and (elapsed % args.burst_every) >= args.burst_every - args.burst_seconds:
        return base * args.burst_multiplier
    return base

def worker(idx: int, args, stop, counters) -> None:
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # main process handles Ctrl-C
    rng = random.Random(None if args.seed is None else args.seed + idx)
    producer = Producer(producer_config(args))

    base_rate = args.rate / args.workers
    quota = None
    if args.total is not None:
        quota = args.total // args.workers + (1 if idx < args.total % args.workers else 0)

    failed = [0]

    def on_delivery(err, _msg):
        if err is not None:
            failed[0] += 1

    sent = nbytes = 0
    rep_sent = rep_bytes = rep_failed = 0
    credit = 0.0
    start = last = last_report = time.monotonic()

    def report():
        nonlocal rep_sent, rep_bytes, rep_failed
        with counters.get_lock():
            counters[0] += sent - rep_sent
            counters[1] += nbytes - rep_bytes
            counters[2] += failed[0] - rep_failed
        rep_sent, rep_bytes, rep_failed = sent, nbytes, failed[0]

    while not stop.is_set() and (quota is None or sent < quota):
        now = time.monotonic()
        if base_rate > 0:
            r = current_rate(base_rate, now - start, args)
            credit = min(credit + r * (now - last), r)  # never build up more than 1s of backlog
            last = now
            n = int(credit)
            if n == 0:
                producer.poll(0)
                time.sleep(0.001)
                continue
            credit -= n
        else:
            n = 1_000  # unthrottled

        if quota is not None:
            n = min(n, quota - sent)

        for _ in range(n):
            ev = make_transaction(rng, args.users, args.merchants, args.late_ratio)
            key = ev["user_id"].encode()  # same user -> same partition -> per-user ordering
            if args.bad_ratio and rng.random() < args.bad_ratio:
                value = make_bad(rng, ev)
            else:
                value = json.dumps(ev, separators=(",", ":")).encode()

            while True:
                try:
                    producer.produce(args.topic, key=key, value=value, on_delivery=on_delivery)
                    break
                except BufferError:  # local queue full -> let librdkafka drain
                    producer.poll(0.05)
            sent += 1
            nbytes += len(value)

        producer.poll(0)
        if now - last_report >= 1.0:
            report()
            last_report = now

    undelivered = producer.flush(30)
    failed[0] += undelivered
    report()


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def parse_args():
    p = argparse.ArgumentParser(description="Produce synthetic transaction events to Kafka.")
    p.add_argument("--bootstrap", default="localhost:9094,localhost:9095")
    p.add_argument("--topic", default="events")
    p.add_argument("--rate", type=float, default=1_000, help="target events/sec in total (0 = unthrottled)")
    p.add_argument("--workers", type=int, default=1, help="producer processes (use >1 above ~20k ev/s)")
    p.add_argument("--total", type=int, default=None, help="stop after N events")
    p.add_argument("--duration", type=float, default=None, help="stop after N seconds")
    p.add_argument("--users", type=int, default=100_000)
    p.add_argument("--merchants", type=int, default=5_000)
    p.add_argument("--bad-ratio", type=float, default=0.001, help="fraction of malformed events (for DLQ)")
    p.add_argument("--late-ratio", type=float, default=0.01, help="fraction of events with event_time in the past")
    p.add_argument("--burst-every", type=float, default=0, help="seconds between bursts (0 = no bursts)")
    p.add_argument("--burst-seconds", type=float, default=30)
    p.add_argument("--burst-multiplier", type=float, default=3)
    p.add_argument("--seed", type=int, default=None)
    return p.parse_args()


def main():
    args = parse_args()
    stop = mp.Event()
    counters = mp.Array("q", 3)  # sent, bytes, failed

    procs = [mp.Process(target=worker, args=(i, args, stop, counters), daemon=True) for i in range(args.workers)]
    for proc in procs:
        proc.start()

    rate_txt = "unthrottled" if args.rate <= 0 else f"{args.rate:,.0f} ev/s"
    print(f"Producing to '{args.topic}' @ {args.bootstrap} | {rate_txt} | workers={args.workers} | Ctrl-C to stop")

    start = time.monotonic()
    prev_sent = prev_bytes = 0
    try:
        while any(proc.is_alive() for proc in procs):
            time.sleep(1)
            elapsed = time.monotonic() - start
            with counters.get_lock():
                sent, nbytes, failed = counters[:]
            print(
                f"[{elapsed:6.0f}s] {sent - prev_sent:>8,} ev/s | {(nbytes - prev_bytes) / 1e6:6.2f} MB/s "
                f"| total {sent:>12,} | {nbytes / 1e9:7.3f} GB | failed {failed:,}",
                flush=True,
            )
            prev_sent, prev_bytes = sent, nbytes
            if args.duration is not None and elapsed >= args.duration:
                stop.set()
    except KeyboardInterrupt:
        print("\nStopping, flushing producers...")
        stop.set()

    for proc in procs:
        proc.join()

    elapsed = time.monotonic() - start
    sent, nbytes, failed = counters[:]
    avg = nbytes / sent if sent else 0
    print(
        f"Done: {sent:,} events, {nbytes / 1e9:.3f} GB, avg {avg:.0f} B/event, "
        f"{sent / elapsed:,.0f} ev/s avg, {failed:,} delivery failures"
    )


if __name__ == "__main__":
    main()