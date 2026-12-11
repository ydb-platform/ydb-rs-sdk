# R10g: именованные `retry_tx` и `transaction_name`

## Цель и границы

Добавить приложению возможность именовать всю операцию `QueryClient::retry_tx` и связывать с ней вложенные Query Service операции. Имя транзакции не заменяет имя запроса: `transaction_name="transfer"` описывает всю операцию, а `query_name="debit_account"` — отдельный шаг.

Не добавляются параллельные `named_tx`-метрики, новые зависимости или настройки ёмкости. Для совместимости с `metrics_prometheus 0.11.2` все ряды затронутых metric names имеют одинаковый набор label keys: у unnamed-вызовов `transaction_name=""`, у named — каноническое имя. Это решение утверждено после обнаружения ограничения экспортёра на разное число меток у одноимённых рядов.

## Публичный API

Утверждённая сигнатура:

```rust
RetryTxBuilder::with_name(impl Into<Cow<'static, str>>)
```

Она совпадает с представлением `query_name` из R10f: статические строки заимствуются без аллокации, owned `String` поддерживается без утечки. Применяются существующие правила `[a-z0-9_]{1,64}`, канонизация malformed-имён в `__invalid__` и per-client bounded handle cache.

## Архитектура и поток данных

1. `RetryTxBuilder` хранит опциональное `Cow<'static, str>` и передаёт его в `run_retry_tx` при переходе в future.
2. Имя проходит через создание каждой попытки в `TxExecContext`; все попытки одной операции используют одно исходное имя.
3. Терминальный итог, суммарная длительность и фактически начатые ретраи записываются в существующие метрики:
   - `ydb_query_transactions_total` с `result` и `transaction_name`;
   - `ydb_query_transaction_duration_seconds` с `transaction_name`;
   - `ydb_query_transaction_retries_total` с `status_code` и `transaction_name`.
4. Внутренний контекст query labels объединяет независимые `transaction_name` и `query_name` и передаётся в общий путь `record_query_operation` вместо добавления новых positional-параметров.
5. Все вложенные `exec`, `query`, `query_row` и `query_result_set`, включая terminal и stream-пути, получают `transaction_name` из `TxExecContext`. Общие query operations/duration/errors/rows/bytes и named query ряды при наличии `with_name` содержат обе независимые метки.
6. Client/script/explain вне транзакции и unnamed `retry_tx` используют существующие pre-registered handles, у которых `transaction_name=""`. Имена и остальные label keys этих метрик не меняются.

## Кеширование и ошибки

Динамические handles с непустым `transaction_name` кешируются per-client через механизм R10f с FIFO eviction и ёмкостью 1000. Составные query handles учитывают обе метки; глобальный интернер строк не восстанавливается. Eviction не меняет исходное значение метки и не создаёт overflow-корзину.

Malformed transaction name не прерывает запрос и использует `__invalid__`. Существующая обработка commit/rollback/error, статусов ретраев, stream Drop и terminal guards сохраняется. Каждая операция учитывается ровно один раз: добавление меток не создаёт дополнительной эмиссии и не дублирует ретраи.

`transaction_name` добавляется в `RESERVED_METRIC_LABEL_KEYS`. Rustdoc `with_metrics_label`, ожидаемый список интеграционного теста и coverage-тест фактических SDK label keys обновляются согласованно.

## Документация и пример

Обновляются спецификация §6.1/6.2/8.2, будущие циклы 5a/5b, injection anchors, README, PR description и пример метрик. Пример использует транзакцию `transfer` и шаг `debit_account`, а PromQL/Grafana показывают независимую фильтрацию по транзакции и запросу. Документация явно указывает `transaction_name=""` для unnamed-рядов.

## Проверка

MockServer-тесты покрывают:

- именованные `retry_tx` с commit, rollback и error;
- суммарную duration и фактические retries с прежним `status_code`;
- вложенный named query с `transaction_name` и `query_name`;
- unnamed nested query с `transaction_name` и без `query_name` в общих рядах;
- unnamed tx и вызовы вне tx с `transaction_name=""`;
- отсутствие двойного terminal/retry учёта;
- ёмкость, FIFO eviction и повторную регистрацию с исходным label value;
- зарезервированность `transaction_name` и полное покрытие фактических label keys;
- совместимость named и unnamed рядов с `metrics_prometheus` в одном registry.

После реализации выполняются форматирование, Clippy 1.99.1 с `-D warnings`, workspace/no-default/explicit-metrics тесты, сборка benchmark и стресс-проверки затронутых query/transaction сценариев.
