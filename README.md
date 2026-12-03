Запуск как прошено
Таблицы создаются автоматически при запуске

В Cassandra используется три основные таблицы для хранения остатков
В inventory_by_product_zone partition key — product_id, clustering key — zone_id. Это позволяет получать остатки товара по всем зонам или в конкретной зоне
В inventory_by_zone partition key — zone_id, clustering key — product_id. Так можно получить все товары в определенной зоне
В inventory_by_product ключом является product_id. Здесь хранятся суммарные остатки товара по всему складу
Данные дублируются в нескольких таблицах без JOIN. Для заказов и информации об обработанных событиях используются отдельные таблицы

Consumer читает сообщения из warehouse-events. Используется at-least-once, offset подтверждается после успешной обработки события. Дубликаты проверяются по event_id. Связанные таблицы обновляются через logged batch
Для каждого товара сохраняется время последнего обработанного события. Старые события и события с таким же timestamp игнорируются. Некорректные события отправляются в warehouse-events-dlq вместе с причиной ошибки и метаданными

Используются три ноды, NetworkTopologyStrategy и replication factor = 3
Для чтения и записи выбран кворум. При трех репликах достаточно ответа от двух, поэтому система продолжает работать при отключении одной ноды. ONE работает быстрее, но может вернуть устаревшие данные. ALL требует доступности всех трех нод, поэтому был выбран кворум

______________________________________________________________

Отправка события:
docker compose exec consumer python app/producer.py '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-100","zone_id":"ZONE-A","quantity":200}'

Проверка данных:
docker exec cassandra-1 cqlsh -e "SELECT * FROM warehouse.inventory_by_product_zone;"

Проверка состояния кластера:
docker exec cassandra-1 nodetool status

Отключение и восстановление ноды:
docker stop/start cassandra-2
