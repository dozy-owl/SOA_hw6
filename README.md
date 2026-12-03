# Smart Warehouse

## 2
- inventory_by_product_zone: PK ((product_id), zone_id). Запросы «остаток в зоне» и «все зоны товара» идут в одну партицию.
- inventory_by_zone: PK ((zone_id), product_id). Запрос «все товары в зоне».
- inventory_by_product: PK product_id. Суммарный остаток, last_event_ts.
JOIN нет, данные дублируются под запросы. Partition key выбран по полю, которое всегда есть в WHERE.

## 8
Keyspace: NetworkTopologyStrategy, RF=3. Запись: QUORUM.
Чтение: QUORUM. Мы читаем остаток, чтобы изменить и записать обратно; чтение на ONE
может вернуть устаревшее значение и испортить остатки. При R+W>RF (2+2>3) чтение видит
последнюю запись. Цена: чуть выше latency.

## 10
Стратегия: BACKWARD (новая схема читает данные старой), новое поле всегда с default.
Добавление новой версии события:
1. Добавить поле с default в схему в producer.py.
2. python producer.py register N: Registry проверит совместимость и зарегистрирует схему.
3. Добавить обработку поля в consumer и задеплоить его первым.
4. Если поле нужно в БД, написать миграцию ALTER TABLE ... ADD.
5. Включить продюсеров с новой версией.