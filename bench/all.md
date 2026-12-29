# Отчёт Raft Benchmark

    ❌ Есть нарушения или ошибки тестов
    ID: d2b0800f022c404da4de8cb347b3d6be
    Toxiproxy · 197.533 с
    Пройдено: 16 · Нарушения: 2 · Ошибки: 0
    Пропущено: 0 · Прервано: 0
    Toxiproxy: ✅ Ожидаемый IP и трафик на одном канале · TCP с ожидаемого IP: 6/6 · прирост байтов: 6 из 6 измеренных каналов
    cas-basic: passed
    cas-json: passed
    complex-values: passed
    large-values: passed
    lease-independent-keys: passed
    lease-lock: passed
    lease-renewal: passed
    read-write-basic: passed
    read-your-write: passed
    cas-contention: passed
    cas-counter: failed
    concurrent-writes-same-key: passed
    concurrent-writes-diff-keys: passed
    dining-philosophers: passed
    lease-contention: passed
    cas-leader-failover: passed
    lease-leader-failover: passed
    sequential-leader-isolation: failed

## Прогон

    {
      "ID": "d2b0800f022c404da4de8cb347b3d6be",
      "Статус выполнения": "done",
      "Кластер": "aa2a02a747004cb681740842eb174166",
      "Режим": "Toxiproxy",
      "Узлы": [
        "10.92.108.240:8001",
        "10.92.108.240:8002",
        "10.92.108.240:8003"
      ],
      "Сьют": null,
      "План": [
        "cas-basic",
        "cas-json",
        "complex-values",
        "large-values",
        "lease-independent-keys",
        "lease-lock",
        "lease-renewal",
        "read-write-basic",
        "read-your-write",
        "cas-contention",
        "cas-counter",
        "concurrent-writes-same-key",
        "concurrent-writes-diff-keys",
        "dining-philosophers",
        "lease-contention",
        "cas-leader-failover",
        "lease-leader-failover",
        "sequential-leader-isolation"
      ],
      "Без сохранённого результата": [],
      "Создан (UTC)": "2026-12-29T11:14:48.852+00:00",
      "Начало": "2026-12-29T11:14:48.995+00:00",
      "Завершение": "2026-12-29T11:18:06.528+00:00",
      "Длительность": "197.533 с",
      "Причина завершения": null,
      "Параметры по тестам": {
        "cas-basic": {},
        "cas-json": {},
        "complex-values": {
          "iterations": 20,
          "max_depth": 3
        },
        "large-values": {
          "value_size_bytes": 1048576,
          "iterations": 3
        },
        "lease-independent-keys": {},
        "lease-lock": {},
        "lease-renewal": {},
        "read-write-basic": {
          "iterations": 20,
          "value_size_bytes": 64
        },
        "read-your-write": {
          "iterations": 30,
          "value_size_bytes": 64
        },
        "cas-contention": {
          "participants": 20,
          "rounds": 50
        },
        "cas-counter": {
          "participants": 10,
          "increments_per_client": 20,
          "max_attempts_per_increment": 250
        },
        "concurrent-writes-same-key": {
          "writers": 20,
          "rounds": 5,
          "value_size_bytes": 64
        },
        "concurrent-writes-diff-keys": {
          "writers": 30,
          "rounds": 5,
          "value_size_bytes": 64
        },
        "dining-philosophers": {
          "philosophers": 5,
          "meals_per_philosopher": 3,
          "ttl_s": 5.0,
          "eat_s": 0.02,
          "retry_s": 0.03
        },
        "lease-contention": {
          "participants": 20,
          "rounds": 10,
          "ttl_s": 10.0
        },
        "cas-leader-failover": {
          "election_timeout_s": 15.0,
          "recovery_timeout_s": 30.0,
          "stable_rounds": 3,
          "poll_interval_s": 0.25
        },
        "lease-leader-failover": {
          "election_timeout_s": 15.0,
          "recovery_timeout_s": 30.0,
          "stable_rounds": 3,
          "poll_interval_s": 0.25,
          "ttl_s": 30.0,
          "expiry_grace_s": 10.0
        },
        "sequential-leader-isolation": {
          "writes_per_stage": 5,
          "value_size_bytes": 64,
          "election_timeout_s": 15,
          "stable_rounds": 3,
          "poll_interval_s": 0.5,
          "no_quorum_observation_s": 5,
          "single_node_wait_s": 10,
          "no_quorum_write_attempts": 3,
          "log_sync_timeout_s": 15,
          "recovery_timeout_s": 30
        }
      },
      "Переопределения задания": {}
    }

## Готовность кластера

    {
      "Начало ожидания": "2026-12-29T11:15:07.464+00:00",
      "Дедлайн": "—",
      "Готов": "2026-12-29T11:15:10.565+00:00",
      "Ожидание до готовности или завершения": "3.101 с",
      "Последний подтверждённый лидер": 8002,
      "Последние доступные узлы": [
        8001,
        8002,
        8003
      ],
      "Последние недоступные узлы": []
    }


### Межузловые каналы Toxiproxy

На канале обнаружены ожидаемый IP и прирост трафика

| Направление | Listen | Ожидаемый IP | Замеченные IP | Прирост, Б |
|---|---|---|---|---:|
| 8001 → 8002 | 10.92.108.104:22212 | 10.92.108.240 | 10.92.108.240 | 1678728 |
| 8001 → 8003 | 10.92.108.104:22213 | 10.92.108.240 | 10.92.108.240 | 1675738 |
| 8002 → 8001 | 10.92.108.104:22221 | 10.92.108.240 | 10.92.108.240 | 941882 |
| 8002 → 8003 | 10.92.108.104:22223 | 10.92.108.240 | 10.92.108.240 | 932528 |
| 8003 → 8001 | 10.92.108.104:22231 | 10.92.108.240 | 10.92.108.240 | 6971628 |
| 8003 → 8002 | 10.92.108.104:22232 | 10.92.108.240 | 10.92.108.240 | 6959434 |

Замеров: 345. Прирост счётчиков суммируется за время наблюдения. Опрос может пропустить короткие соединения. Наблюдение не подтверждает личность процесса и не исключает прямые соединения.

## Тест 1 — passed

    cas-basic

Начало: 2026-12-29T11:15:10.577+00:00; конец: 2026-12-29T11:15:10.850+00:00; длительность: 0.273 с.
### Проверка — OK

    cas_missing_returns_404
    FAIL, узел=8003, HTTP=404, ошибка=not_found, редиректов=0, время=40.37 мс; значение/индекс='None'

### Проверка — OK

    cas_missing_does_not_create
    FAIL, узел=8003, HTTP=404, ошибка=not_found, редиректов=0, время=9.63 мс; значение/индекс='None'

### Проверка — OK

    write_null
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=41.65 мс; значение/индекс='6'

### Проверка — OK

    stored_null_is_present
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=13.71 мс; значение/индекс='None'

### Проверка — OK

    cas_from_null
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=26.08 мс; значение/индекс='7'

### Проверка — OK

    cas_replacement_visible
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=11.46 мс; значение/индекс='confirmed'

### Проверка — OK

    cas_wrong_expected_returns_412
    FAIL, узел=8003, HTTP=412, ошибка=mismatch, редиректов=0, время=23.10 мс; значение/индекс='None'

### Проверка — OK

    cas_mismatch_preserves_value
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=8.89 мс; значение/индекс='confirmed'

### Проверка — OK

    race_initialized
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=21.98 мс; значение/индекс='9'

### Проверка — OK

    race_one_winner_one_mismatch
    Ответов=2/2; успехов=1 (индексы: [1]); ожидаемых отказов=1; неожиданных ответов=0, INFO=0

### Проверка — OK

    race_winner_visible
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=7.25 мс; значение/индекс='right'


Метрики не предоставлены.
## Тест 2 — passed

    cas-json

Начало: 2026-12-29T11:15:13.629+00:00; конец: 2026-12-29T11:15:14.395+00:00; длительность: 0.766 с.
### Проверка — OK

    bool_number_write
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=32.85 мс

### Проверка — OK

    bool_number_initial
    Ожидалось true, получено true; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=11.92 мс

### Проверка — OK

    bool_number_mismatch
    expected=1; FAIL, узел=8003, HTTP=412, ошибка=mismatch, редиректов=0, время=22.98 мс

### Проверка — OK

    bool_number_preserved
    Ожидалось true, получено true; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=9.76 мс

### Проверка — OK

    bool_number_replace
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=21.10 мс

### Проверка — OK

    bool_number_replacement
    Ожидалось [false, 0], получено [false, 0]; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=9.52 мс

### Проверка — OK

    number_bool_write
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=26.70 мс

### Проверка — OK

    number_bool_initial
    Ожидалось 0, получено 0; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=14.43 мс

### Проверка — OK

    number_bool_mismatch
    expected=false; FAIL, узел=8003, HTTP=412, ошибка=mismatch, редиректов=0, время=22.19 мс

### Проверка — OK

    number_bool_preserved
    Ожидалось 0, получено 0; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=9.81 мс

### Проверка — OK

    number_bool_replace
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=23.01 мс

### Проверка — OK

    number_bool_replacement
    Ожидалось {"value": null}, получено {"value": null}; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=9.77 мс

### Проверка — OK

    array_order_write
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=23.83 мс

### Проверка — OK

    array_order_initial
    Ожидалось [1, 2, null], получено [1, 2, null]; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=11.84 мс

### Проверка — OK

    array_order_mismatch
    expected=[2, 1, null]; FAIL, узел=8003, HTTP=412, ошибка=mismatch, редиректов=0, время=25.43 мс

### Проверка — OK

    array_order_preserved
    Ожидалось [1, 2, null], получено [1, 2, null]; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=13.06 мс

### Проверка — OK

    array_order_replace
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=26.72 мс

### Проверка — OK

    array_order_replacement
    Ожидалось {"data": [null, {"flag": true, "items": [1, 2]}], "имя": "ключ"}, получено {"data": [null, {"flag": true, "items": [1, 2]}], "имя": "ключ"}; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=40.96 мс

### Проверка — OK

    nested_types_write
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=33.09 мс

### Проверка — OK

    nested_types_initial
    Ожидалось {"data": [null, {"flag": true, "items": [1, 2]}], "имя": "ключ"}, получено {"data": [null, {"flag": true, "items": [1, 2]}], "имя": "ключ"}; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=8.20 мс

### Проверка — OK

    nested_types_mismatch
    expected={"data": [null, {"flag": 1, "items": [1, 2]}], "имя": "ключ"}; FAIL, узел=8003, HTTP=412, ошибка=mismatch, редиректов=0, время=22.22 мс

### Проверка — OK

    nested_types_preserved
    Ожидалось {"data": [null, {"flag": true, "items": [1, 2]}], "имя": "ключ"}, получено {"data": [null, {"flag": true, "items": [1, 2]}], "имя": "ключ"}; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=14.41 мс

### Проверка — OK

    nested_types_replace
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=38.53 мс

### Проверка — OK

    nested_types_replacement
    Ожидалось [true, 1, {"a": []}], получено [true, 1, {"a": []}]; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=7.57 мс

### Проверка — OK

    missing_field_write
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=42.70 мс

### Проверка — OK

    missing_field_initial
    Ожидалось {"a": null}, получено {"a": null}; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=13.40 мс

### Проверка — OK

    missing_field_mismatch
    expected={}; FAIL, узел=8003, HTTP=412, ошибка=mismatch, редиректов=0, время=27.36 мс

### Проверка — OK

    missing_field_preserved
    Ожидалось {"a": null}, получено {"a": null}; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=15.17 мс

### Проверка — OK

    missing_field_replace
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=30.16 мс

### Проверка — OK

    missing_field_replacement
    Ожидалось {}, получено {}; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=9.79 мс

### Проверка — OK

    empty_containers_write
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=38.10 мс

### Проверка — OK

    empty_containers_initial
    Ожидалось [], получено []; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=8.10 мс

### Проверка — OK

    empty_containers_mismatch
    expected={}; FAIL, узел=8003, HTTP=412, ошибка=mismatch, редиректов=0, время=30.95 мс

### Проверка — OK

    empty_containers_preserved
    Ожидалось [], получено []; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=9.60 мс

### Проверка — OK

    empty_containers_replace
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=26.50 мс

### Проверка — OK

    empty_containers_replacement
    Ожидалось null, получено null; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=13.41 мс


Метрики не предоставлены.
## Тест 3 — passed

    complex-values

Начало: 2026-12-29T11:15:17.174+00:00; конец: 2026-12-29T11:15:18.609+00:00; длительность: 1.435 с.
### Проверка — OK

    complex_value_roundtrip
    несовпадений: 0; примеры: []

### Проверка — OK

    all_writes_confirmed
    ошибок записи: 0; примеры: []

### Проверка — OK

    all_reads_succeeded
    ошибок чтения: 0; примеры: []

### Проверка — OK

    enough_samples
    успешно проверено пар: 34


Метрики не предоставлены.
## Тест 4 — passed

    large-values

Начало: 2026-12-29T11:15:21.437+00:00; конец: 2026-12-29T11:15:25.402+00:00; длительность: 3.965 с.
### Проверка — OK

    large_value_roundtrip
    успешно 3/3; исходы: [('d2b0800f022c404da4de8cb347b3d6be:large-values:large:0', 'ok'), ('d2b0800f022c404da4de8cb347b3d6be:large-values:large:1', 'ok'), ('d2b0800f022c404da4de8cb347b3d6be:large-values:large:2', 'ok')]

### Проверка — OK

    no_corruption
    искажённых значений: 0


Метрики не предоставлены.
## Тест 5 — passed

    lease-independent-keys

Начало: 2026-12-29T11:15:28.394+00:00; конец: 2026-12-29T11:15:28.771+00:00; длительность: 0.377 с.
### Проверка — OK

    first_acquired
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=28.10 мс

### Проверка — OK

    first_acquired_owner_0
    От начала захвата: 0.015 с; TTL=15 с; остаток=14.985 с. 

### Проверка — OK

    second_while_first_held
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=39.59 мс

### Проверка — OK

    second_while_first_held_owner_0
    От начала захвата: 0.062 с; TTL=15 с; остаток=14.938 с. 

### Проверка — OK

    second_while_first_held_owner_1
    От начала захвата: 0.047 с; TTL=15 с; остаток=14.953 с. 

### Проверка — OK

    first_still_busy
    FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=33.74 мс

### Проверка — OK

    first_still_busy_owner_0
    От начала захвата: 0.094 с; TTL=15 с; остаток=14.906 с. 

### Проверка — OK

    first_still_busy_owner_1
    От начала захвата: 0.079 с; TTL=15 с; остаток=14.921 с. 

### Проверка — OK

    second_busy
    FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=43.42 мс

### Проверка — OK

    second_busy_owner_0
    От начала захвата: 0.140 с; TTL=15 с; остаток=14.860 с. 

### Проверка — OK

    second_busy_owner_1
    От начала захвата: 0.125 с; TTL=15 с; остаток=14.875 с. 

### Проверка — OK

    release_owner_0
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=29.54 мс

### Проверка — OK

    after_first_release_owner_1
    От начала захвата: 0.157 с; TTL=15 с; остаток=14.843 с. 

### Проверка — OK

    release_does_not_free_second
    FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=33.90 мс

### Проверка — OK

    release_does_not_free_second_owner_1
    От начала захвата: 0.188 с; TTL=15 с; остаток=14.812 с. 

### Проверка — OK

    first_reacquired
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=35.07 мс

### Проверка — OK

    first_reacquired_owner_1
    От начала захвата: 0.219 с; TTL=15 с; остаток=14.781 с. 

### Проверка — OK

    first_reacquired_owner_5
    От начала захвата: 0.031 с; TTL=15 с; остаток=14.969 с. 

### Проверка — OK

    reacquire_preserves_second
    FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=37.07 мс

### Проверка — OK

    reacquire_preserves_second_owner_1
    От начала захвата: 0.266 с; TTL=15 с; остаток=14.734 с. 

### Проверка — OK

    reacquire_preserves_second_owner_5
    От начала захвата: 0.078 с; TTL=15 с; остаток=14.922 с. 

### Проверка — OK

    release_owner_1
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=33.10 мс

### Проверка — OK

    release_owner_5
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=41.14 мс


Метрики не предоставлены.
## Тест 6 — passed

    lease-lock

Начало: 2026-12-29T11:15:31.538+00:00; конец: 2026-12-29T11:15:36.965+00:00; длительность: 5.427 с.
### Проверка — OK

    first_acquire
    Ожидалось: OK; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=28.77 мс

### Проверка — OK

    foreign_release_rejected
    Ожидалось: owner_retired; FAIL, узел=8003, HTTP=412, ошибка=owner_retired, редиректов=0, время=30.98 мс

### Проверка — OK

    foreign_probe_started_before_expiry
    Запас клиентского TTL: 1.937 с

### Проверка — OK

    foreign_probe_before_expiry
    Запас клиентского TTL: 1.906 с

### Проверка — OK

    foreign_release_preserves_owner
    Ожидалось: lease_held; FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=29.89 мс

### Проверка — OK

    renew_started_before_expiry
    Запас клиентского TTL: 1.906 с

### Проверка — OK

    same_owner_renews
    Ожидалось: OK; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=31.24 мс

### Проверка — OK

    renew_confirmed_before_expiry
    Запас клиентского TTL: 1.875 с

### Проверка — OK

    contention_checked_within_renewal
    Запас клиентского TTL: 2.969 с

### Проверка — OK

    renewal_blocks_contender
    Ожидалось: lease_held; FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=34.56 мс

### Проверка — OK

    expired_owner_cannot_renew
    Ожидалось: owner_retired; FAIL, узел=8003, HTTP=412, ошибка=owner_retired, редиректов=0, время=30.08 мс

### Проверка — OK

    new_owner_after_expiry
    Ожидалось: OK; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=33.57 мс

### Проверка — OK

    successor_window
    Запас клиентского TTL: 4.954 с

### Проверка — OK

    stale_release_rejected
    Ожидалось: owner_retired; FAIL, узел=8003, HTTP=412, ошибка=owner_retired, редиректов=0, время=34.08 мс

### Проверка — OK

    successor_probe_window
    Запас клиентского TTL: 4.907 с

### Проверка — OK

    stale_release_preserves_successor
    Ожидалось: lease_held; FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=21.69 мс

### Проверка — OK

    current_owner_can_release
    Ожидалось: OK; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=24.22 мс

### Проверка — OK

    released_token_retired
    Ожидалось: owner_retired; FAIL, узел=8003, HTTP=412, ошибка=owner_retired, редиректов=0, время=24.87 мс

### Проверка — OK

    fresh_token_after_release
    Ожидалось: OK; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=26.55 мс

### Проверка — OK

    final_release
    Ожидалось: OK; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=27.17 мс


Метрики не предоставлены.
## Тест 7 — passed

    lease-renewal

Начало: 2026-12-29T11:15:39.761+00:00; конец: 2026-12-29T11:15:50.322+00:00; длительность: 10.561 с.
### Проверка — OK

    initial_acquire
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=36.66 мс

### Проверка — OK

    initial_window
    От начала захвата: 0.031 с; TTL=4 с; остаток=3.969 с. 

### Проверка — OK

    renew_1_start
    От начала захвата: 2.016 с; TTL=4 с; остаток=1.984 с. 

### Проверка — OK

    renew_1
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=39.54 мс

### Проверка — OK

    renew_1_contender
    FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=27.21 мс

### Проверка — OK

    renew_1_before_expiry
    От начала захвата: 2.063 с; TTL=4 с; остаток=1.937 с. 

### Проверка — OK

    renew_1_race_window
    От начала захвата: 0.047 с; TTL=4 с; остаток=3.953 с. 

### Проверка — OK

    renew_1_probe_start
    От начала захвата: 2.125 с; TTL=4 с; остаток=1.875 с. 

### Проверка — OK

    renew_1_probe_window
    От начала захвата: 2.156 с; TTL=4 с; остаток=1.844 с. 

### Проверка — OK

    renew_1_past_old_ttl
    FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=28.72 мс

### Проверка — OK

    renew_2_start
    От начала захвата: 2.156 с; TTL=4 с; остаток=1.844 с. 

### Проверка — OK

    renew_2
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=39.20 мс

### Проверка — OK

    renew_2_contender
    FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=28.33 мс

### Проверка — OK

    renew_2_before_expiry
    От начала захвата: 2.187 с; TTL=4 с; остаток=1.813 с. 

### Проверка — OK

    renew_2_race_window
    От начала захвата: 0.031 с; TTL=4 с; остаток=3.969 с. 

### Проверка — OK

    renew_2_probe_start
    От начала захвата: 1.984 с; TTL=4 с; остаток=2.016 с. 

### Проверка — OK

    renew_2_probe_window
    От начала захвата: 2.016 с; TTL=4 с; остаток=1.984 с. 

### Проверка — OK

    renew_2_past_old_ttl
    FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=32.04 мс

### Проверка — OK

    renew_3_start
    От начала захвата: 2.016 с; TTL=4 с; остаток=1.984 с. 

### Проверка — OK

    renew_3
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=67.39 мс

### Проверка — OK

    renew_3_contender
    FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=72.39 мс

### Проверка — OK

    renew_3_before_expiry
    От начала захвата: 2.094 с; TTL=4 с; остаток=1.906 с. 

### Проверка — OK

    renew_3_race_window
    От начала захвата: 0.078 с; TTL=4 с; остаток=3.922 с. 

### Проверка — OK

    renew_3_probe_start
    От начала захвата: 2.125 с; TTL=4 с; остаток=1.875 с. 

### Проверка — OK

    renew_3_probe_window
    От начала захвата: 2.187 с; TTL=4 с; остаток=1.813 с. 

### Проверка — OK

    renew_3_past_old_ttl
    FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=52.85 мс

### Проверка — OK

    final_probe_start
    От начала захвата: 3.218 с; TTL=4 с; остаток=0.782 с. 

### Проверка — OK

    final_probe_window
    От начала захвата: 3.250 с; TTL=4 с; остаток=0.750 с. 

### Проверка — OK

    final_renewal_still_held
    FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=33.74 мс

### Проверка — OK

    expired_owner_rejected
    FAIL, узел=8003, HTTP=412, ошибка=owner_retired, редиректов=0, время=25.73 мс

### Проверка — OK

    successor_acquired
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=34.26 мс

### Проверка — OK

    successor_window
    От начала захвата: 0.031 с; TTL=4 с; остаток=3.969 с. 

### Проверка — OK

    successor_probe_window
    От начала захвата: 0.062 с; TTL=4 с; остаток=3.938 с. 

### Проверка — OK

    successor_exclusive
    FAIL, узел=8003, HTTP=412, ошибка=lease_held, редиректов=0, время=32.30 мс

### Проверка — OK

    successor_released
    OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=43.01 мс


Метрики не предоставлены.
## Тест 8 — passed

    read-write-basic

Начало: 2026-12-29T11:15:53.106+00:00; конец: 2026-12-29T11:15:53.985+00:00; длительность: 0.879 с.
### Проверка — OK

    all_writes_confirmed
    подтверждено 20/20; примеры: []

### Проверка — OK

    all_reads_succeeded
    неуспешных чтений: 0; примеры: []


Метрики не предоставлены.
## Тест 9 — passed

    read-your-write

Начало: 2026-12-29T11:15:56.991+00:00; конец: 2026-12-29T11:16:01.017+00:00; длительность: 4.026 с.
### Проверка — OK

    read_your_write
    нарушений: 0; примеры: []

### Проверка — OK

    enough_samples
    успешно проверено пар: 30; неопределённых: 0; примеры: []


Метрики не предоставлены.
## Тест 10 — passed

    cas-contention

Начало: 2026-12-29T11:16:08.158+00:00; конец: 2026-12-29T11:16:20.122+00:00; длительность: 11.964 с.
### Проверка — OK

    race_initialized
    OK, узел=8001, HTTP=200, ошибка=None, редиректов=0, время=28.06 мс

### Проверка — OK

    all_cas_rounds_verified
    Раундов с одним победителем, 19 отказами mismatch и подтверждением чтением: 50/50


Метрики не предоставлены.
## Тест 11 — failed

    cas-counter

Начало: 2026-12-29T11:16:22.883+00:00; конец: 2026-12-29T11:16:35.549+00:00; длительность: 12.666 с.
### Проверка — OK

    counter_initialized
    OK, узел=8001, HTTP=200, ошибка=None, редиректов=0, время=25.46 мс

### Проверка — ERROR

    counter_progress
    Успехов по клиентам=[14, 20, 19, 20, 15, 10, 13, 13, 20, 10]; mismatch=660; ошибки=['#6 CAS 154 → 155: INFO (исход неизвестен), узел=8001, HTTP=409, ошибка=entry_lost, редиректов=0, время=1218.19 мс', '#5 CAS 153 → 154: INFO (исход неизвестен), узел=8001, HTTP=409, ошибка=entry_lost, редиректов=0, время=1299.17 мс', '#7 CAS 154 → 155: INFO (исход неизвестен), узел=8001, HTTP=409, ошибка=entry_lost, редиректов=0, время=1264.15 мс']; контрольное чтение='None'; INFO (исход неизвестен), узел=8001, HTTP=503, ошибка=unexpected_status, редиректов=0, время=36.45 мс


Метрики не предоставлены.

Для повторной проверки используйте тот же тест и параметры из снимка. Сопоставьте детали проверок с журналами узлов за указанный интервал UTC.
## Тест 12 — passed

    concurrent-writes-same-key

Начало: 2026-12-29T11:16:39.394+00:00; конец: 2026-12-29T11:16:40.486+00:00; длительность: 1.092 с.
### Проверка — OK

    no_phantom_values
    прочитано значений, которых никто не писал: 0; []

### Проверка — OK

    some_writes_confirmed
    подтверждённых записей: 100

### Проверка — OK

    reads_available
    успешных чтений: 5, неуспешных: 0


Метрики не предоставлены.
## Тест 13 — passed

    concurrent-writes-diff-keys

Начало: 2026-12-29T11:16:43.333+00:00; конец: 2026-12-29T11:16:48.062+00:00; длительность: 4.729 с.
### Проверка — OK

    no_lost_confirmed_writes
    потеряно 0, искажено 0, не прочитано 0 из 150

### Проверка — OK

    writes_confirmed
    подтверждено записей: 150


Метрики не предоставлены.
## Тест 14 — passed

    dining-philosophers

Начало: 2026-12-29T11:16:51.180+00:00; конец: 2026-12-29T11:16:52.663+00:00; длительность: 1.483 с.
### Проверка — OK

    fork_ownership_exclusive
    Пересечений: 0; (вилка, первый, второй): []

### Проверка — OK

    fork_grants_in_time
    Захватов: 38, ответов вне TTL: 0

### Проверка — OK

    neighbors_never_ate_together
    Одновременные соседи: []

### Проверка — OK

    leases_valid_during_meal
    Истечение аренды во время еды: []

### Проверка — OK

    every_philosopher_finished
    Приёмов пищи по участникам: [3, 3, 3, 3, 3]; цель: 3


Метрики не предоставлены.
## Тест 15 — passed

    lease-contention

Начало: 2026-12-29T11:16:56.059+00:00; конец: 2026-12-29T11:17:01.514+00:00; длительность: 5.455 с.
### Проверка — OK

    all_lease_rounds_verified
    Раундов с одним владельцем, 19 отказами lease_held, контрольной пробой и release: 10/10


Метрики не предоставлены.
## Тест 16 — passed

    cas-leader-failover

Начало: 2026-12-29T11:17:04.187+00:00; конец: 2026-12-29T11:17:09.138+00:00; длительность: 4.951 с.
### Проверка — OK

    initial_leader
    Группа=[8001, 8002, 8003], кворум=2; лидер=8002, раундов=3, время=1.265 с

### Проверка — OK

    seed
    Ожидался узел 8002; OK, узел=8002, HTTP=200, ошибка=None, редиректов=0, время=41.99 мс

### Проверка — OK

    original_cas
    Ожидался узел 8002; OK, узел=8002, HTTP=200, ошибка=None, редиректов=0, время=23.13 мс

### Проверка — OK

    original_cas_visible
    Ожидалось 'confirmed' на узле 8002, получено 'confirmed'; OK, узел=8002, HTTP=200, ошибка=None, редиректов=0, время=10.26 мс

### Проверка — OK

    new_leader
    Группа=[8001, 8003], кворум=2; лидер=8003, раундов=6, время=2.094 с

### Проверка — OK

    confirmed_on_majority
    Ожидалось 'confirmed' на узле 8003, получено 'confirmed'; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=16.07 мс

### Проверка — OK

    stale_expected_rejected
    Ожидался узел 8003; FAIL, узел=8003, HTTP=412, ошибка=mismatch, редиректов=0, время=23.46 мс

### Проверка — OK

    mismatch_preserves_value
    Ожидалось 'confirmed' на узле 8003, получено 'confirmed'; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=9.06 мс

### Проверка — OK

    majority_cas
    Ожидался узел 8003; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=22.97 мс

### Проверка — OK

    majority_cas_visible
    Ожидалось 'majority' на узле 8003, получено 'majority'; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=8.58 мс

### Проверка — OK

    recovered_leader
    Группа=[8001, 8002, 8003], кворум=2; лидер=8003, раундов=3, время=1.266 с

### Проверка — OK

    majority_cas_survived
    Ожидалось 'majority' на узле 8003, получено 'majority'; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=12.39 мс

### Проверка — OK

    recovered_cas
    Ожидался узел 8003; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=27.50 мс

### Проверка — OK

    recovered_cas_visible
    Ожидалось 'recovered' на узле 8003, получено 'recovered'; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=9.00 мс

### Проверка — OK

    failover_completed
    Исходный лидер=8002, лидер большинства=8003, после восстановления=8003


Метрики не предоставлены.
## Тест 17 — passed

    lease-leader-failover

Начало: 2026-12-29T11:17:11.926+00:00; конец: 2026-12-29T11:17:45.815+00:00; длительность: 33.889 с.
### Проверка — OK

    initial_leader
    Группа=[8001, 8002, 8003], кворум=2; лидер=8003, раундов=3, время=1.234 с

### Проверка — OK

    original_acquire
    Ожидался узел 8003; OK, узел=8003, HTTP=200, ошибка=None, редиректов=0, время=26.90 мс

### Проверка — OK

    original_window
    От начала захвата: 0.016 с; TTL=30 с; остаток=29.984 с. 

### Проверка — OK

    new_leader
    Группа=[8001, 8002], кворум=2; лидер=8002, раундов=10, время=3.406 с

### Проверка — OK

    majority_blocks_contender_start
    От начала захвата: 3.469 с; TTL=30 с; остаток=26.531 с. 

### Проверка — OK

    majority_blocks_contender_window
    От начала захвата: 3.485 с; TTL=30 с; остаток=26.515 с. 

### Проверка — OK

    majority_blocks_contender
    Ожидался узел 8002; FAIL, узел=8002, HTTP=412, ошибка=lease_held, редиректов=0, время=28.62 мс

### Проверка — OK

    recovered_leader
    Группа=[8001, 8002, 8003], кворум=2; лидер=8002, раундов=3, время=1.281 с

### Проверка — OK

    recovered_blocks_contender_start
    От начала захвата: 4.813 с; TTL=30 с; остаток=25.187 с. 

### Проверка — OK

    recovered_blocks_contender_window
    От начала захвата: 4.844 с; TTL=30 с; остаток=25.156 с. 

### Проверка — OK

    recovered_blocks_contender
    Ожидался узел 8002; FAIL, узел=8002, HTTP=412, ошибка=lease_held, редиректов=0, время=31.05 мс

### Проверка — OK

    successor_acquired
    Ожидался узел 8002; OK, узел=8002, HTTP=200, ошибка=None, редиректов=0, время=28.84 мс

### Проверка — OK

    successor_window
    От начала захвата: 0.031 с; TTL=30 с; остаток=29.969 с. 

### Проверка — OK

    stale_release_rejected
    Ожидался узел 8002; FAIL, узел=8002, HTTP=412, ошибка=owner_retired, редиректов=0, время=25.55 мс

### Проверка — OK

    stale_release_preserves_successor_start
    От начала захвата: 0.047 с; TTL=30 с; остаток=29.953 с. 

### Проверка — OK

    stale_release_preserves_successor_window
    От начала захвата: 0.078 с; TTL=30 с; остаток=29.922 с. 

### Проверка — OK

    stale_release_preserves_successor
    Ожидался узел 8002; FAIL, узел=8002, HTTP=412, ошибка=lease_held, редиректов=0, время=22.88 мс

### Проверка — OK

    successor_released
    Ожидался узел 8002; OK, узел=8002, HTTP=200, ошибка=None, редиректов=0, время=23.29 мс

### Проверка — OK

    failover_completed
    Исходный лидер=8003, лидер большинства=8002, после восстановления=8002


Метрики не предоставлены.
## Тест 18 — failed

    sequential-leader-isolation

Начало: 2026-12-29T11:17:48.642+00:00; конец: 2026-12-29T11:18:06.389+00:00; длительность: 17.747 с.
### Проверка — OK

    stage_1_leader
    Исходное состояние; группа=[8001, 8002, 8003], лидер=8002, стабилизация=2.20 с; {8001: ('307', 8002), 8002: ('200', 8002), 8003: ('307', 8002)}

### Проверка — OK

    stage_1_writes
    лидер=8002, попыток=5, отклонений=0; []

### Проверка — OK

    stage_1_confirmed_values
    проверено=8, отклонений=0; []

### Проверка — ERROR

    stage_1_post_log
    Сверка журнала узлов диагностическим GET /log (вне клиентского API, скрыт из OpenAPI): узлы=[8001, 8002, 8003], подтверждённых POST=8, время=15.00 с, расхождения={8001: 'некорректная запись /log на позиции 3', 8002: 'некорректная запись /log на позиции 3', 8003: 'некорректная запись /log на позиции 3'}; term и commit_index эндпоинт не отдаёт


Метрики не предоставлены.

Для повторной проверки используйте тот же тест и параметры из снимка. Сопоставьте детали проверок с журналами узлов за указанный интервал UTC.
## События сети

    [
      {
        "ts": "2026-12-29T11:15:10.846000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:15:14.391000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:15:18.608000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:15:25.401000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:15:28.768000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:15:36.962000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:15:50.319000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:15:53.985000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:16:01.016000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:16:20.107000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:16:35.547000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:16:40.485000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:16:48.061000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:16:52.655000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:17:01.505000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:17:05.590000Z",
        "kind": "set_active_nodes",
        "params": {
          "active_nodes": [
            8001,
            8003
          ],
          "isolated_nodes": [
            8002
          ]
        },
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "apply"
      },
      {
        "ts": "2026-12-29T11:17:07.807000Z",
        "kind": "set_active_nodes",
        "params": {
          "active_nodes": [
            8001,
            8002,
            8003
          ],
          "isolated_nodes": []
        },
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:17:09.136000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:17:13.234000Z",
        "kind": "set_active_nodes",
        "params": {
          "active_nodes": [
            8001,
            8002
          ],
          "isolated_nodes": [
            8003
          ]
        },
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "apply"
      },
      {
        "ts": "2026-12-29T11:17:16.699000Z",
        "kind": "set_active_nodes",
        "params": {
          "active_nodes": [
            8001,
            8002,
            8003
          ],
          "isolated_nodes": []
        },
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:17:45.812000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      },
      {
        "ts": "2026-12-29T11:18:06.388000Z",
        "kind": "heal_all",
        "params": {},
        "targets": [
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_client_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n2",
          "bench_928b06d44989400a98afd48e277ecd28_n1_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n2_to_n3",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n1",
          "bench_928b06d44989400a98afd48e277ecd28_n3_to_n2"
        ],
        "action": "heal"
      }
    ]

