"""Consumer: Kafka (warehouse-events) -> Cassandra. Ошибочные события -> DLQ."""
import base64
import glob
import json
import logging
import os
import re
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

from cassandra import ConsistencyLevel, DriverException, InvalidRequest
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT, NoHostAvailable
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import BatchStatement, BatchType, UNSET_VALUE
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField
from prometheus_client import Counter, Gauge, Histogram, generate_latest, CONTENT_TYPE_LATEST

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("consumer")

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
HOSTS = os.getenv("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3").split(",")
TOPIC, DLQ_TOPIC, GROUP = "warehouse-events", "warehouse-events-dlq", "warehouse-state-consumer"
QUORUM = ConsistencyLevel.QUORUM  # и запись, и чтение (см. README)

ORDER_EVENTS = {"ORDER_CREATED", "ORDER_COMPLETED"}
PRODUCT_EVENTS = {"PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
                  "PRODUCT_RELEASED", "INVENTORY_COUNTED"}

# ---------- метрики ----------
LAG = Gauge("consumer_lag", "Lag by partition", ["topic", "partition"])
PROCESSED = Counter("events_processed", "Processed events", ["event_type"])  # -> events_processed_total
DURATION = Histogram("event_processing_duration_seconds", "Event processing time")
WRITE_ERRORS = Counter("cassandra_write_errors", "Cassandra write errors")  # -> cassandra_write_errors_total

db = q = consumer = deserializer = dlq = None
assigned = set()


class EventError(Exception):
    """Проблема самого события -> в DLQ."""

    def __init__(self, code, reason):
        super().__init__(reason)
        self.code, self.reason = code, reason


# ---------- Cassandra: подключение, миграции, запросы ----------
def connect():
    profile = ExecutionProfile(
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="dc1")),
        consistency_level=QUORUM, request_timeout=10)
    while True:
        try:
            return Cluster(HOSTS, protocol_version=4,
                           execution_profiles={EXEC_PROFILE_DEFAULT: profile}).connect()
        except Exception as e:
            log.warning("Cassandra not ready: %s", e)
            time.sleep(5)


def migrate(session):
    """Применяет все migrations/*.cql по порядку. Повторный запуск безопасен."""
    for path in sorted(glob.glob("/app/migrations/*.cql")):
        text = re.sub(r"--.*", "", open(path, encoding="utf-8").read())
        for stmt in (s.strip() for s in text.split(";")):
            if not stmt:
                continue
            try:
                session.execute(stmt)
            except InvalidRequest as e:
                if "conflicts with an existing column" not in str(e):  # ALTER ADD уже применён
                    raise


def prepare(s):
    p = s.prepare
    return SimpleNamespace(
        processed=p("SELECT status FROM warehouse.processed_events WHERE event_id=?"),
        zone=p("SELECT available_quantity, reserved_quantity FROM warehouse.inventory_by_product_zone "
               "WHERE product_id=? AND zone_id=?"),
        total=p("SELECT total_available, total_reserved, last_event_ts FROM warehouse.inventory_by_product "
                "WHERE product_id=?"),
        order=p("SELECT status, items FROM warehouse.orders WHERE order_id=?"),
        i_pz=p("INSERT INTO warehouse.inventory_by_product_zone "
               "(product_id, zone_id, available_quantity, reserved_quantity) VALUES (?,?,?,?)"),
        i_z=p("INSERT INTO warehouse.inventory_by_zone "
              "(zone_id, product_id, available_quantity, reserved_quantity) VALUES (?,?,?,?)"),
        i_p=p("INSERT INTO warehouse.inventory_by_product "
              "(product_id, total_available, total_reserved, last_event_ts) VALUES (?,?,?,?)"),
        i_h=p("INSERT INTO warehouse.inventory_events_by_product "
              "(product_id, event_ts, event_id, zone_id, event_type, delta_available, delta_reserved, supplier_id) "
              "VALUES (?,?,?,?,?,?,?,?)"),
        i_order=p("INSERT INTO warehouse.orders (order_id, status, items) VALUES (?,?,?)"),
        u_order=p("UPDATE warehouse.orders SET status='COMPLETED' WHERE order_id=?"),
        i_proc=p("INSERT INTO warehouse.processed_events (event_id, event_type, status, processed_at) "
                 "VALUES (?,?,?,toTimestamp(now()))"),
    )


def get_zone(p, z):
    r = db.execute(q.zone, (p, z)).one()
    return [r.available_quantity, r.reserved_quantity] if r else [0, 0]


def get_total(p):
    r = db.execute(q.total, (p,)).one()
    return [r.total_available, r.total_reserved, r.last_event_ts] if r else [0, 0, 0]


# ---------- бизнес-логика ----------
def validate(ev):
    t = ev.get("event_type")
    if t not in ORDER_EVENTS | PRODUCT_EVENTS:
        raise EventError("UNKNOWN_EVENT_TYPE", f"unknown event_type: {t}")
    if t in PRODUCT_EVENTS - {"INVENTORY_COUNTED"} and ev["quantity"] <= 0:
        raise EventError("VALIDATION_ERROR", f"Invalid quantity: {ev['quantity']} (must be positive)")
    if t == "INVENTORY_COUNTED" and ev["counted_quantity"] < 0:
        raise EventError("VALIDATION_ERROR", f"Invalid counted_quantity: {ev['counted_quantity']}")
    if t == "ORDER_CREATED" and (not ev["items"] or any(i["quantity"] <= 0 for i in ev["items"])):
        raise EventError("VALIDATION_ERROR", "order must have items with positive quantity")


def process(ev, meta):
    """Возвращает APPLIED | DUPLICATE | STALE. Для плохих событий бросает EventError."""
    validate(ev)

    # --- идемпотентность ---
    if db.execute(q.processed, (ev["event_id"],)).one():
        return "DUPLICATE"

    t, ts = ev["event_type"], ev["timestamp"]
    p, z, qty = ev.get("product_id"), ev.get("zone_id"), ev.get("quantity")
    order_stmt = None

    # --- каждое событие = список изменений (товар, зона, +-available, +-reserved) ---
    if t == "PRODUCT_RECEIVED":
        # явная работа с версиями схемы: V1 без supplier_id, V2 с ним
        log.info("PRODUCT_RECEIVED schema_version=%s", 2 if "supplier_id" in ev else 1)
        deltas = [(p, z, qty, 0)]
    elif t == "PRODUCT_SHIPPED":
        deltas = [(p, z, -qty, 0)]
    elif t == "PRODUCT_MOVED":
        deltas = [(p, ev["from_zone_id"], -qty, 0), (p, ev["to_zone_id"], qty, 0)]
    elif t == "PRODUCT_RESERVED":
        deltas = [(p, z, -qty, qty)]
    elif t == "PRODUCT_RELEASED":
        deltas = [(p, z, qty, -qty)]
    elif t == "INVENTORY_COUNTED":
        deltas = [(p, z, ev["counted_quantity"] - get_zone(p, z)[0], 0)]
    elif t == "ORDER_CREATED":
        if db.execute(q.order, (ev["order_id"],)).one():
            raise EventError("ORDER_EXISTS", f"order {ev['order_id']} already exists")
        deltas = [(i["product_id"], i["zone_id"], -i["quantity"], i["quantity"]) for i in ev["items"]]
        order_stmt = (q.i_order, (ev["order_id"], "CREATED", json.dumps(ev["items"])))
    else:  # ORDER_COMPLETED: available не меняется, списываем только reserved
        o = db.execute(q.order, (ev["order_id"],)).one()
        if o is None:
            raise EventError("ORDER_NOT_FOUND", f"order {ev['order_id']} not found")
        if o.status == "COMPLETED":
            raise EventError("ORDER_ALREADY_COMPLETED", f"order {ev['order_id']} already completed")
        deltas = [(i["product_id"], i["zone_id"], 0, -i["quantity"]) for i in json.loads(o.items)]
        order_stmt = (q.u_order, (ev["order_id"],))

    # --- читаем текущее состояние ---
    zones, totals = {}, {}
    for dp, dz, _, _ in deltas:
        if dp not in totals:
            totals[dp] = get_total(dp)
        if (dp, dz) not in zones:
            zones[(dp, dz)] = get_zone(dp, dz)

    # --- события вне порядка: событие старше последнего обработанного по товару игнорируем ---
    status = "APPLIED"
    if t in PRODUCT_EVENTS and any(tot[2] > ts for tot in totals.values()):
        status = "STALE"

    # --- считаем новое состояние ---
    if status == "APPLIED":
        for dp, dz, da, dr in deltas:
            zr, tr = zones[(dp, dz)], totals[dp]
            if zr[0] + da < 0 or zr[1] + dr < 0:
                raise EventError("INSUFFICIENT_STOCK",
                                 f"{dp}@{dz}: available={zr[0]}, reserved={zr[1]}, delta=({da},{dr})")
            zr[0] += da
            zr[1] += dr
            tr[0] += da
            tr[1] += dr

    # --- один LOGGED batch: все таблицы + отметка «обработано» ---
    b = BatchStatement(BatchType.LOGGED, consistency_level=QUORUM)
    if status == "APPLIED":
        for (dp, dz), (av, rs) in zones.items():
            b.add(q.i_pz, (dp, dz, av, rs))
            b.add(q.i_z, (dz, dp, av, rs))
        for dp, (ta, tr_, last) in totals.items():
            b.add(q.i_p, (dp, ta, tr_, max(last, ts)))
        event_dt = datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
        supplier = ev.get("supplier_id") or UNSET_VALUE  # V1: колонку не пишем -> null
        for dp, dz, da, dr in deltas:
            b.add(q.i_h, (dp, event_dt, ev["event_id"], dz, t, da, dr, supplier))
        if order_stmt:
            b.add(*order_stmt)
    b.add(q.i_proc, (ev["event_id"], t, status))
    try:
        db.execute(b)
    except Exception:
        WRITE_ERRORS.inc()
        raise
    return status


# ---------- DLQ ----------
def send_dlq(msg, ev, code, reason):
    original = ev if ev is not None else {"raw_base64": base64.b64encode(msg.value() or b"").decode()}
    payload = {
        "original_event": original,
        "error_reason": reason,
        "error_code": code,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "kafka_metadata": {"partition": msg.partition(), "offset": msg.offset()},
    }
    dlq.produce(DLQ_TOPIC, key=msg.key(), value=json.dumps(payload, default=str).encode())
    if dlq.flush(10) > 0:
        raise RuntimeError("DLQ is unavailable")
    log.warning("DLQ code=%s partition=%s offset=%s reason=%s", code, msg.partition(), msg.offset(), reason)


def handle_once(msg):
    ev = None
    try:
        ev = deserializer(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
        result = process(ev, {})
        PROCESSED.labels(ev["event_type"]).inc()
        log.info("processed event_id=%s type=%s partition=%s offset=%s result=%s",
                 ev["event_id"], ev["event_type"], msg.partition(), msg.offset(), result)
    except EventError as e:
        send_dlq(msg, ev, e.code, e.reason)
    except (DriverException, NoHostAvailable):
        raise  # проблема инфраструктуры, а не события: ретрай ниже
    except Exception as e:  # битые байты, неизвестная схема и т.п.
        send_dlq(msg, ev, "DESERIALIZATION_ERROR" if ev is None else "INTERNAL_ERROR", str(e))


def handle(msg):
    start = time.perf_counter()
    while True:
        try:
            handle_once(msg)
            break
        except (DriverException, NoHostAvailable) as e:
            log.error("Cassandra unavailable, retrying: %s", e)
            time.sleep(2)  # offset не коммитим, пока не обработаем
    DURATION.observe(time.perf_counter() - start)


# ---------- /metrics и /health ----------
def update_lag():
    for topic, part in list(assigned):
        try:
            tp = TopicPartition(topic, part)
            low, high = consumer.get_watermark_offsets(tp, timeout=3)
            committed = consumer.committed([tp], timeout=3)[0].offset
            LAG.labels(topic, str(part)).set(high - (committed if committed >= 0 else low))
        except Exception as e:
            log.warning("lag calc failed: %s", e)


def healthy():
    try:
        consumer.list_topics(timeout=2)
        db.execute("SELECT now() FROM system.local")
        return True
    except Exception:
        return False


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/metrics":
            update_lag()
            code, ctype, body = 200, CONTENT_TYPE_LATEST, generate_latest()
        elif self.path == "/health":
            ok = healthy()
            code, ctype, body = (200 if ok else 503), "text/plain", (b"OK" if ok else b"UNAVAILABLE")
        else:
            code, ctype, body = 404, "text/plain", b"not found"
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def main():
    global db, q, consumer, deserializer, dlq
    db = connect()
    migrate(db)
    q = prepare(db)

    consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": GROUP,
                         "enable.auto.commit": False,  # offset коммитим сами, после записи в Cassandra
                         "auto.offset.reset": "earliest"})
    dlq = Producer({"bootstrap.servers": KAFKA, "acks": "all"})
    deserializer = AvroDeserializer(SchemaRegistryClient({"url": REGISTRY}))

    consumer.subscribe([TOPIC],
                       on_assign=lambda c, ps: assigned.update((p.topic, p.partition) for p in ps),
                       on_revoke=lambda c, ps: assigned.difference_update((p.topic, p.partition) for p in ps))
    threading.Thread(target=ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever, daemon=True).start()
    log.info("consumer started, group=%s", GROUP)

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.error("Kafka error: %s", msg.error())
            continue
        handle(msg)
        consumer.commit(message=msg, asynchronous=False)  # только после успешной обработки


if __name__ == "__main__":
    main()
