"""WMS-эмулятор. Запуск внутри контейнера:
  python producer.py PRODUCT_RECEIVED product_id=SKU-001 zone_id=ZONE-A quantity=100
  python producer.py PRODUCT_RECEIVED product_id=SKU-9 zone_id=ZONE-A quantity=5 version=2 supplier_id=SUP-001
  python producer.py PRODUCT_MOVED product_id=SKU-001 from_zone_id=ZONE-A to_zone_id=ZONE-B quantity=20
  python producer.py INVENTORY_COUNTED product_id=SKU-001 zone_id=ZONE-A counted_quantity=40
  python producer.py ORDER_CREATED order_id=O-1 items=SKU-001:ZONE-A:15,SKU-002:ZONE-A:5
  python producer.py ORDER_COMPLETED order_id=O-1
Необязательные: event_id=... (для дубликатов), ts=12:00 (UTC сегодня) или epoch ms, version=2.
  python producer.py register 1|2      # регистрация схемы ProductReceived с проверкой BACKWARD
  python producer.py poison            # мусор вместо Avro -> DLQ
"""
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient, Schema, record_subject_name_strategy
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC = "warehouse-events"


def f(name, typ="string"):
    return {"name": name, "type": typ}


BASE = [f("event_id"), f("event_type"), f("timestamp", "long")]
PZQ = [f("product_id"), f("zone_id"), f("quantity", "int")]
SUPPLIER = {"name": "supplier_id", "type": ["null", "string"], "default": None}  # V2: поле с default


def rec(name, fields):
    return {"type": "record", "name": name, "namespace": "warehouse", "fields": BASE + fields}


SCHEMAS = {
    ("PRODUCT_RECEIVED", 1): rec("ProductReceived", PZQ),
    ("PRODUCT_RECEIVED", 2): rec("ProductReceived", PZQ + [SUPPLIER]),
    ("PRODUCT_SHIPPED", 1): rec("ProductShipped", PZQ),
    ("PRODUCT_RESERVED", 1): rec("ProductReserved", PZQ),
    ("PRODUCT_RELEASED", 1): rec("ProductReleased", PZQ),
    ("PRODUCT_MOVED", 1): rec("ProductMoved", [f("product_id"), f("from_zone_id"), f("to_zone_id"),
                                               f("quantity", "int")]),
    ("INVENTORY_COUNTED", 1): rec("InventoryCounted", [f("product_id"), f("zone_id"),
                                                       f("counted_quantity", "int")]),
    ("ORDER_CREATED", 1): rec("OrderCreated", [f("order_id"), f("items", {
        "type": "array", "items": {"type": "record", "name": "OrderItem", "fields": PZQ}})]),
    ("ORDER_COMPLETED", 1): rec("OrderCompleted", [f("order_id")]),
}


def parse_ts(s):
    if s is None:
        return int(time.time() * 1000)
    if ":" in s:  # HH:MM сегодня по UTC
        h, m = s.split(":")
        d = datetime.now(timezone.utc).replace(hour=int(h), minute=int(m), second=0, microsecond=0)
        return int(d.timestamp() * 1000)
    return int(s)


def main():
    cmd, *args = sys.argv[1:]
    sr = SchemaRegistryClient({"url": REGISTRY})
    prod = Producer({"bootstrap.servers": KAFKA, "acks": "all"})

    if cmd == "poison":
        prod.produce(TOPIC, key=b"poison", value=b"\x00garbage-not-avro")
        prod.flush()
        return

    if cmd == "register":
        subject = "warehouse.ProductReceived"
        schema = Schema(json.dumps(SCHEMAS[("PRODUCT_RECEIVED", int(args[0]))]), "AVRO")
        sr.set_compatibility(subject_name=subject, level="BACKWARD")
        try:
            print("compatible with latest:", sr.test_compatibility(subject, schema))
        except Exception:
            print("first version of the subject")
        print("schema id:", sr.register_schema(subject, schema), "| versions:", sr.get_versions(subject))
        return

    kv = dict(a.split("=", 1) for a in args)
    version = int(kv.pop("version", 1))
    ev = {"event_id": kv.pop("event_id", str(uuid.uuid4())), "event_type": cmd,
          "timestamp": parse_ts(kv.pop("ts", None))}
    for k, v in kv.items():
        if k in ("quantity", "counted_quantity"):
            ev[k] = int(v)
        elif k == "items":  # PRODUCT:ZONE:QTY,PRODUCT:ZONE:QTY
            ev[k] = [{"product_id": p, "zone_id": z, "quantity": int(n)}
                     for p, z, n in (i.split(":") for i in v.split(","))]
        else:
            ev[k] = v

    serializer = AvroSerializer(sr, json.dumps(SCHEMAS[(cmd, version)]),
                                conf={"auto.register.schemas": True,
                                      "subject.name.strategy": record_subject_name_strategy})
    value = serializer(ev, SerializationContext(TOPIC, MessageField.VALUE))
    key = (ev.get("product_id") or ev.get("order_id")).encode()  # один товар -> одна партиция
    prod.produce(TOPIC, key=key, value=value)
    prod.flush()
    print("sent", ev["event_id"], cmd)


if __name__ == "__main__":
    main()
