

"""
ShopStream order producer  (runs on YOUR laptop, outside Docker)

Simulates an e-commerce site and publishes JSON order events to Kafka topic `orders`.
It deliberately produces the same "dirty" data real systems produce:
  * malformed JSON          (a buggy mobile app)
  * invalid values          (negative price)
  * duplicate events        (producer retry / at-least-once delivery)
  * late events             (phone was offline, event arrives 3 minutes late)
  * fraud bursts            (a bot placing many orders within seconds)
  * occasional big-ticket orders
"""
import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone

# product_id, name, category, base price, weight (how often it is bought)
PRODUCTS = [
    ("p-001", "Wireless Earbuds", "electronics", 49.99, 10),
    ("p-002", "Phone Case",       "accessories", 9.99,  15),
    ("p-003", "Running Shoes",    "fashion",     79.00, 10),
    ("p-004", "Coffee Beans 1kg", "grocery",     18.50, 15),
    ("p-005", "Yoga Mat",         "sports",      25.00, 8),
    ("p-006", "Smart Watch",      "electronics", 199.00, 5),
    ("p-007", "Denim Jacket",     "fashion",     89.90, 6),
    ("p-008", "Protein Powder",   "grocery",     39.00, 8),
    ("p-009", "Gaming Laptop",    "electronics", 1499.00, 1),
]
COUNTRIES = ["IN", "US", "GB", "DE", "SG"]
PAYMENTS = ["card", "upi", "wallet", "cod"]
BAD_PAYLOADS = ["NOT_JSON_AT_ALL", '{"order_id": "o-broken", "price": ', "", '{"hello": "world"}']


def iso(dt):
    """datetime -> '2026-11-30T00:10:05.123Z'"""
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class OrderGenerator:
    def __init__(self, seed=None):
        self.rng = random.Random(seed)
        self.seq = 0
        self.last_payload = None   # remembered so we can re-send it as a duplicate

    def _order(self, event_time, user_id=None):
        self.seq += 1
        pid, _, category, price, _ = self.rng.choices(PRODUCTS, weights=[p[4] for p in PRODUCTS])[0]
        return {
            "order_id": f"o-{self.seq:07d}",
            "user_id": user_id or f"u-{self.rng.randint(1, 200):04d}",
            "product_id": pid,
            "category": category,
            "price": round(price * self.rng.uniform(0.95, 1.05), 2),
            "quantity": self.rng.choice([1, 1, 1, 2, 3]),
            "country": self.rng.choice(COUNTRIES),
            "payment_method": self.rng.choice(PAYMENTS),
            "event_time": iso(event_time),
        }

    def next_messages(self, n, now=None):
        """Return n (key, json_string) tuples, mixing good and bad data."""
        now = now or datetime.now(timezone.utc)
        out = []
        for _ in range(n):
            r = self.rng.random()
            if r < 0.03:                                   # 3% malformed JSON
                out.append((None, self.rng.choice(BAD_PAYLOADS)))
            elif r < 0.05:                                 # 2% invalid business data
                o = self._order(now)
                o["price"] = -abs(o["price"])
                out.append((o["user_id"], json.dumps(o)))
            elif r < 0.08 and self.last_payload:           # 3% duplicates
                out.append(self.last_payload)
            elif r < 0.10:                                 # 2% late events (3 min old)
                o = self._order(now - timedelta(minutes=3))
                out.append((o["user_id"], json.dumps(o)))
            else:                                          # 90% normal
                o = self._order(now)
                msg = (o["user_id"], json.dumps(o))
                self.last_payload = msg
                out.append(msg)
        return out

    def fraud_burst(self, now=None, size=6):
        """One bot user places `size` orders within a few seconds."""
        now = now or datetime.now(timezone.utc)
        bot = f"u-bot-{self.rng.randint(1, 9)}"
        msgs = []
        for i in range(size):
            o = self._order(now + timedelta(milliseconds=200 * i), user_id=bot)
            msgs.append((bot, json.dumps(o)))
        return msgs


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--eps", type=int, default=5, help="events per second")
    ap.add_argument("--burst-every", type=int, default=40, help="seconds between fraud bursts (0=off)")
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()

    from kafka import KafkaProducer   # imported here so the generator can be tested without Kafka
    producer = KafkaProducer(
        # three brokers as advertised to the HOST (EXTERNAL listeners in your compose file)
        bootstrap_servers=["localhost:9092", "localhost:9094", "localhost:9096"],
        key_serializer=lambda k: k.encode() if k else None,
        value_serializer=lambda v: v.encode(),
        acks="all",        # wait for all in-sync replicas (min.insync.replicas=2) -> no data loss
        linger_ms=20,      # tiny batching delay = better throughput
    )
    gen = OrderGenerator(args.seed)
    sent, last_burst, t0 = 0, time.time(), time.time()
    print(f"Producing {args.eps} events/sec to topic 'orders' ... Ctrl+C to stop")
    try:
        while True:
            batch = gen.next_messages(args.eps)
            if args.burst_every and time.time() - last_burst >= args.burst_every:
                batch += gen.fraud_burst()
                last_burst = time.time()
                print("  >>> fraud burst sent")
            for key, value in batch:
                producer.send("orders", key=key, value=value)
            sent += len(batch)
            if int(time.time() - t0) % 5 == 0:
                print(f"sent {sent} events")
            time.sleep(1)
    except KeyboardInterrupt:
        producer.flush()
        print(f"\nStopped. Total sent: {sent}")


if __name__ == "__main__":
    main()
