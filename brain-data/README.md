# brain-data

Data plane волны 1 Brain Engine 3.0 — реестр источников данных
(CH-007 `add-data-source-registry`). Первый потребитель контрактов волны 0
(brain-fabric) разом: скоуп (CH-002), аудит (CH-003), провенанс (CH-001),
здоровье источника (CH-006). Зависимость на brain-fabric — uv path source
(`../brain-fabric`), контракты импортируются, не копируются.

## Как зарегистрировать источник

1. **Контекст с границы.** Реестр строится из `BrainContext`
   (`create_root_context(tenant_id=..., actor=...)`) — скоуп арендатора
   выводится из контекста; ни одна операция реестра не работает вне скоупа.
2. **Манифест без секрета.** `SourceManifest(source_id=..., tenant_id=...,
   kind="postgresql", mode="READ_ONLY", credential_ref="orders_ro",
   provenance=BrainProvenance(...))`. Поля секрета в манифесте нет по
   построению — только `credential_ref` (имя в хранилище секретов). Регистрация
   — артефакт: манифест несёт `BrainProvenance`.
3. **Регистрация.** `registry.register(manifest)` сохраняет запись в скоупленном
   хранилище (RLS — эталон, in-memory — референс) и пишет `AuditRecord` в
   append-only аудит. В аудит уходит манифест — секрету неоткуда протечь.
4. **Чтение только зарегистрированного.** `registry.get(source_id)` возвращает
   манифест или отвергает `source.not_registered` (без обращения к источнику);
   `registry.list_sources()` — скоупленный листинг своего арендатора.
5. **Режим доступа.** `registry.authorize_operation(source_id, "cdc_subscribe")`
   отвергает CDC-подписку на `READ_ONLY`/`SNAPSHOT` источник
   (`source.mode_violation`).
6. **Секреты.** Порт `SecretStore.get(credential_ref) -> str`; локальные
   реализации — `EnvSecretStore` (переменные окружения) и `FileSecretStore`
   (файлы каталога). Секрет живёт только в момент использования.

## Коннекторы: check и discovery

Порт `SourceConnector` (application) — граница между реестром и живым
источником: `check(manifest, secret) -> bool` (успех или поднятая ошибка
соединения) и `discover(manifest, secret) -> SchemaArtifact` (таблицы, колонки,
типы, ключи с `BrainProvenance`). Секрет приходит из `SecretStore` в момент
вызова и коннектору передаётся отдельным аргументом — между вызовами не хранится.

1. **Резолв секрета в момент вызова.** `secret = secrets.get(manifest.credential_ref)`
   — значение секрета (для PostgreSQL/MySQL это DSN соединения, для файла —
   путь, для S3 — JSON-конфиг доступа). Отдельного `dsn_ref` в манифесте нет:
   DSN приходит тем же механизмом секретов.
2. **Проверка соединения.** `connector.check(manifest, secret)` — `True` при
   успехе; ошибка соединения не глотается, её интерпретирует health-монитор.
3. **Снятие схемы.** `connector.discover(manifest, secret)` → `SchemaArtifact`
   (`source_id`, кортеж `TableSchema` с `ColumnInfo` и `primary_key`), несёт
   `BrainProvenance` (`source = data-source:<source_id>`, `producer = brain-data`,
   `inputs = (source_id,)`, `created_at` из `Clock`).

Адаптеры (infrastructure): `PostgresConnector` (psycopg, ядро — живые тесты),
`MySQLConnector`, `FileConnector` (CSV/XLSX), `S3Connector`. Тяжёлые драйверы —
optional-extras `mysql` / `files` / `s3` (pyproject): в ядро не тянутся,
импортируются лениво за guard'ом; без extra guard поднимает понятный
`RuntimeError`. PostgreSQL — на ядре (psycopg — core-зависимость).

```bash
uv sync --extra mysql --extra files --extra s3   # драйверы MySQL/XLSX/S3
```

## Здоровье источника (CH-006)

Проверка соединения не молчит — её исход публикуется как capability
`data-source:<source_id>` в `CapabilityHealthRegistry` (brain-fabric, CH-006):

1. **Публикация.** `monitor = SourceHealthMonitor(health_registry)`;
   `monitor.publish(manifest)` регистрирует capability (стартовое `HEALTHY`).
2. **Трансляция check.** `monitor.check(manifest, connector, secret)` — успешный
   check → heartbeat `HEALTHY`; проваленный (коннектор поднял ошибку) → heartbeat
   `UNAVAILABLE`.
3. **События.** Смену состояния порождает сам реестр CH-006; забрать её —
   `health_registry.drain_events()` (доставка — обязанность вызывающего). Тихих
   переходов не существует.

Health-монитор состояния не хранит: точка истины о здоровье — реестр CH-006.

## Enterprise Epoch (CH-008)

Epoch — иммутабельный срез позиций участвующих систем на *окне времени*: без него
нет воспроизводимости и точки-во-времени (INV-DATA-004: историческое вычисление
пинит версию). «Стоп мира» невозможен (мы не владеем источниками клиента),
поэтому позиции снимаются параллельно, а манифест фиксирует окно среза
(`window_start`/`window_end` — моменты первой и последней снятой позиции). Чем уже
окно, тем ближе срез к глобальному; ширина окна — метрика качества epoch.

**Когда создавать.** Перед любым историческим вычислением/материализацией:
материализация (CH-010) и ревекторизация (CH-015) обязаны ссылаться на epoch, а
не на «сейчас». Каждый epoch — артефакт (несёт `BrainProvenance`).

1. **Координатор.** `EpochCoordinator(registry, providers, secrets, store, clock,
   per_source_timeout_seconds=...)`. `providers` — поставщики позиций по типу
   источника (`{"postgresql": PostgresPositionProvider(), "mysql":
   MySQLPositionProvider(), ...}`). Таймаут на источник — константа конструктора
   (рулинг design.md: политика контроллера, не per-source).
2. **Создание.** `coordinator.create_epoch()` собирает позиции всех источников
   скоупа *параллельно* (`ThreadPoolExecutor` — поставщики блокирующие), с
   таймаутом на источник. Скоуп/арендатор epoch выводится из скоупа реестра
   (`registry.scope`) — единый источник истины: аргумента-скоупа нет, позиции
   одного арендатора не могут быть сохранены как epoch другого по построению.
   Секрет каждого источника берётся из `SecretStore` в момент снятия.
   Недоступный/просроченный источник даёт позицию `missing` — **epoch не
   блокируется**. Результат сохраняется в `EpochStore` (иммутабельный: RLS +
   REVOKE UPDATE/DELETE + триггер-страж, паттерн CH-002/CH-003).
3. **Позиции и точность (ADR-0005).** Каждая позиция несёт вид точности: PostgreSQL
   LSN (kind `pg_lsn`, `pg_current_wal_flush_lsn()` живьём) — `lower_bound` (без
   остановки записи снапшот-позиция не точнее нижней границы, семантика DbHook v2);
   MySQL binlog `file:pos` (kind `mysql_binlog`) — `exact`; файл (kind
   `file_version`, значение `mtime_ns:sha256`) и объект S3 (kind `object_etag`,
   значение ETag) — `exact`; недоступный источник — `missing` (без значения).
4. **Классы.** `STRICT` — все позиции `exact` (воспроизводимость гарантирована);
   `BEST_EFFORT` — хотя бы одна `lower_bound`/`missing`. `BEST_EFFORT` epoch
   **явно перечисляет** пропуски: `epoch.imprecise` виден в манифесте без
   дополнительных запросов — молчаливой деградации не существует.

**Как ссылаться.** Историческое вычисление обязано пройти через гейт
`require_epoch(epoch)`: `None` → отказ `epoch.missing` (INV-DATA-004), а не
подстановка «сейчас». Разрешение временного намерения —
`coordinator.resolve_epoch(at)` (в скоупе реестра): возвращает ближайший epoch
с `created_at ≤ at`; момент раньше первого epoch → явное `None` («нет epoch»),
а не подмена ближайшим будущим.

```python
epoch = coordinator.create_epoch()  # срез сейчас, скоуп — из реестра
past = coordinator.resolve_epoch(yesterday_14h)  # ближайший ≤ T или None
computation.run(require_epoch(past))  # без epoch — epoch.missing
```

## Как материализовать датасет (CH-010)

Материализация превращает срез источника в воспроизводимый `DatasetArtifact`,
пиненный на конкретный `EnterpriseEpoch` (INV-DATA-004): датасета без epoch не
существует ни в каком исходе. Реализация — «в момент среза» (вариант 2 design.md):
одна операция читает живой источник и тем же моментом создаёт epoch через
координатор CH-008.

1. **Селектор.** `DatasetSelector(source_id=..., table=..., namespace=...,
   columns=(...), where=...)` — что выбираем. Скоупа в селекторе нет: скоуп
   приходит из реестра при материализации (единый источник истины, паттерн
   координатора CH-008). Канонический `selector.fingerprint()` — ключ
   версионирования.
2. **Материализация.** `materializer.materialize(selector)` разрешает источник по
   реестру (иначе `source.not_registered` без обращения к источнику), читает
   строки, создаёт epoch тем же моментом и пишет артефакт с проверкой счётчика
   строк (несхождение → `dataset.manifest_mismatch`, не тихая правка). Артефакт
   регистрируется в каталоге под RLS с аудитом записи (CH-003). Возвращается
   `DatasetArtifact` с манифестом (источник, epoch id+класс, схема по CH-007,
   счётчик строк, версия) и путём содержимого.
3. **Чтение версии (контрольная сумма).** `artifact.checksum` — sha256 содержимого:
   источник воспроизводимости (INV-DATA-003). Повторное чтение той же версии
   байт-идентично — совпадение контрольных сумм это подтверждает; манифест версии
   иммутабелен (frozen). `catalog.list_datasets()` — скоупленный листинг артефактов
   своего арендатора.
4. **Версии и сравнение.** Версия монотонна в рамках (селектор, арендатор) и
   присваивается каталогом **атомарно** в момент регистрации (`INSERT … SELECT
   MAX(version)+1` одной транзакцией под UNIQUE `(tenant, fingerprint, version)` и
   `(tenant, fingerprint, epoch)`) — гонки монотонности нет. Тот же селектор на
   новом epoch → новая версия; повторная пара (селектор, epoch) отвергается
   `dataset.duplicate`. Сравнение — `catalog.compare_versions(fingerprint, v1, v2)`
   → `VersionDiff` (смена epoch, дельта счётчика строк, added/removed колонки
   схемы) — механически, без семантического диффа данных.
5. **Формат содержимого.** Писатель — Parquet за optional-extra `datasets`
   (pyarrow, ленивый импорт за guard'ом — ядро без pyarrow живёт):
   `uv sync --extra datasets`. Детерминизм байтов — фиксированные параметры записи
   (без сжатия, фиксированный row-group) + детерминированный `ORDER BY` читателя.

**Граница: прошлый epoch → клон CH-009a.** Материализация на *прошлый* epoch
(`materializer.materialize_at(selector, epoch)`) требует чтения прошлого состояния
источника — обычный PostgreSQL/MySQL time-travel не умеет. До подключения
клон-материализатора (CH-009a, разморозка brain-storage: чтение из ZFS-клона
снапшота epoch) операция отвергается честно — `dataset.epoch_not_current` с явным
именем недостающей способности, а не молчаливая подмена «сейчас».

```python
selector = DatasetSelector(
    source_id="orders_pg", table="orders", columns=("order_id", "customer")
)
artifact = materializer.materialize(selector)  # срез сейчас + новый epoch
assert len(artifact.checksum) == 64  # sha256 содержимого
v2 = materializer.materialize(selector)  # новый epoch → версия 2
diff = catalog.compare_versions(selector.fingerprint(), 1, 2)  # смена epoch/строк/схемы
```

## Проекции данных (CH-011)

Проекция — обобщённая производная форма датасета (CH-010): SQL-таблица, вектора,
индекс, feature-набор и т. д. Контракт `DataProjection` (application) строит,
валидирует и обновляет любую производную форму единообразно: `build` (из
`DatasetArtifact` по `ProjectionSpec`), `validate` (проверка результата),
`refresh` (инкрементальное обновление по `DataDelta`). Результат — иммутабельный
`ProjectionArtifact` с `BrainProvenance` (`inputs = (dataset_id,)`) и версией.
Проекция **никогда** не становится каноническим источником (INV-DATA-002): у
`ProjectionArtifact` нет варианта «канонический», провенанс всегда разрешим к
датасету-источнику (принуждается construction-time валидатором:
`dataset_id ∈ provenance.inputs`), а гейт `ensure_canonical_source` отвергает
попытку выдать проекцию за источник чтения — `projection.not_canonical`.

**Реестр типов.** Восемь типов проекций регистрируются в `ProjectionTypeRegistry`
(пары тип → адаптер); `build` по незарегистрированному типу отвергается
`projection.unknown_type` с перечнем зарегистрированных типов. Референс MVP —
`sql` (здесь). Остальные приходят своими changes:

| Тип                | Change  | Форма                                       |
| ------------------ | ------- | ------------------------------------------- |
| `sql`              | CH-011  | таблица PostgreSQL под RLS (реализовано)    |
| `vector`           | CH-012  | векторный индекс (ревекторизация)           |
| `olap`             | CH-051  | OLAP-куб / колоночный агрегат               |
| `lakehouse`        | CH-050  | lakehouse-таблица (Iceberg/Delta)           |
| `search`           | свой    | полнотекстовый индекс                       |
| `graph`            | свой    | граф связей                                 |
| `feature`          | свой    | feature-набор для обучения                  |
| `training_dataset` | свой    | обучающая выборка                           |

**`SqlProjection` (референс, PostgreSQL).** Сигнатуры операций — строго по
порту `DataProjection` (адаптер структурно удовлетворяет Protocol и
регистрируется в реестре как есть): скоуп арендатора, часы и резолвер датасета
(`dataset_id -> DatasetArtifact`, обычно чтение из каталога CH-010) —
зависимости **конструктора**; имя таблицы-проекции всегда равно `projection_id`
артефакта (восстановимо без внешних параметров).

1. **build** — `projection.build(spec, dataset)` читает содержимое датасета
   из его Parquet-артефакта (extra `datasets`/pyarrow, ленивый импорт за guard'ом)
   и материализует таблицу-проекцию под RLS-скоупом арендатора (колонка
   арендатора + FORCE ROW LEVEL SECURITY, роль приложения без BYPASSRLS).
   Иммутабельность строк принуждает **триггер-страж** на UPDATE/DELETE (приём
   CH-003; `REVOKE` — гигиена, не защита: роль-владелец может вернуть права).
   Каждая строка несёт `_source_row_id` — идентификатор исходной записи из ключей
   discovery схемы манифеста (`str`-нормализация значений ключа делает его
   round-trip-стабильным между типизированным Parquet и текстовыми колонками
   проекции). Возвращается `ProjectionArtifact` версии 1 с провенансом на
   `dataset_id`.
2. **validate** — `projection.validate(artifact)` сверяет проекцию с
   датасетом-источником (разрешается резолвером конструктора по
   `artifact.dataset_id`) по трём измерениям: счётчик строк среза версии против
   кумулятивного `artifact.row_count` (для версии 1 равен манифесту датасета по
   построению), идентичность записей (все исходные записи датасета присутствуют
   в проекции по ключам discovery; строки дельт сверх датасета легитимны),
   соответствие схеме. Расхождение хотя бы по одному → отрицательный
   `ValidationResult` с перечнем измерений в `mismatches` (`checked_dimensions`
   перечисляет проверенное); валид помечается явно (не используется молча).
3. **refresh** — `projection.refresh(artifact, delta)` применяет `DataDelta`
   (append-набор строк) и возвращает **новый** `ProjectionArtifact` следующей
   версии. Форма версионирования — **version-колонка** (`_projection_version`) с
   **кумулятивной** семантикой: версия N — срез «все строки с версией ≤ N».
   В таблицу пишутся ТОЛЬКО строки дельты под номером `version + 1` (без полного
   перестроения), а чтение новой версии отдаёт накопительный срез (база + все
   дельты); строки прежних версий не тронуты — срез прежней версии неизменен
   (альтернатива «таблица-на-версию» отклонена как дороже по DDL при той же
   гарантии). Полный CDC-поток дельт — CH-048; здесь дельта поставляется
   вызывающим как значение.

**Идентичность записи.** По `_source_row_id` строки проекции находится исходная
строка артефакта датасета — `resolve_source_row(dataset, source_row_id)` (spec.md
«Идентичность исходной записи»).

```python
spec = ProjectionSpec(
    dataset_id=ds.manifest.dataset_id,
    projection_type="sql",
    parameters={"projection_id": "orders_sql"},
)
projection = SqlProjection(app_dsn, scope, clock.now, dataset_for)
registry = ProjectionTypeRegistry()
registry.register("sql", projection)  # адаптер по порту DataProjection
artifact = registry.build(spec, ds)  # таблица под RLS, версия 1
assert artifact.provenance.inputs == (ds.manifest.dataset_id,)
v2 = projection.refresh(artifact, delta)  # версия 2 = срез база+дельта
result = projection.validate(v2)  # счётчики/идентичность/схема
```

## Векторизация (CH-012)

Векторизация — тип проекции `vector` реестра CH-011 (не отдельный plane):
`VectorProjection` реализует порт `DataProjection` и регистрируется в
`ProjectionTypeRegistry`. Оркестратор — `VectorizationPipeline`: **13 явных
шагов** одного durable `DataRun` (CH-005):

1. Dataset Resolver → 2. **Policy Filter** → 3. **PII Filter** →
4. Schema Analyzer → 5. Semantic Profiler → 6. Projection Planner →
7. Chunking Strategy → 8. Embedding Model Selector →
9. Batch Embedding → 10. Vector Writer → 11. Index Builder →
12. Validation → 13. Lineage Recorder.

Политика/PII (шаги 2–3) — СРАЗУ после Dataset Resolver, ДО Schema Analyzer,
Semantic Profiler и Batch Embedding (INV-DATA-010, ревью v1.5): профилирование —
тоже обработка содержимого, поэтому политика обязана стоять раньше. Любая
обработка содержимого без `PolicyDecision` отвергается
`vector.policy_not_evaluated`; PII-колонка под
запретом не попадает в представление строки (`schema_aware_row_embedding`:
`<column>: <value>` по допущенным колонкам в стабильном порядке схемы).

**Батчи — RunStep-чекпоинты.** Шаги 9–10 нарезаны на шаги `vector_batch_{n}`
(объединённый embed+upsert на батч); определение run строится динамически по
числу батчей. Идемпотентный ключ run детерминирован задачей (датасет + снапшот
+ стратегия + модель + коллекция + режим): упавший прогон при повторном
`run()` возобновляется с первого незавершённого батча — батчи 1..N-1 не
переисполняются (журнал движка), upsert идемпотентен по `vector_id` (повтор
прерванного батча безопасен). Тест 4.6 — падение на батче 40 из 100.

**Провенанс.** `VectorRecord` — provenance-first (INV-DATA-001): конструктивно
несёт source (system/db/table/PK), source_version (snapshot), transformation
(strategy + chunker_version), embedding (model_id/version/dimension). Шаг 13
(Lineage Recorder) пишет `BrainProvenance` задачи (`inputs = dataset_id +
epoch_id`) — он же становится провенансом `VectorProjectionArtifact`. Обратный
путь: `resolve_vector_source_row(dataset, record)` — вектор → исходная строка
артефакта датасета (паттерн `resolve_source_row` CH-011); `source_version.
snapshot_id == manifest.epoch_id` доводит до снапшота (INV-DATA-009).

**Порты.** `EmbeddingModel` (`ref` + `embed(batch)`) и `VectorWriter`
(`upsert`/`build_index`/`count`) — Protocol в application; референсы —
детерминированный `StubEmbeddingModel` (хеш→вектор, без ML-зависимостей) и
`InMemoryVectorWriter`. Реальные энкодеры — за extra `embeddings`
(`sentence-transformers`; только объявление — ядро brain-data не импортирует
ML-бэкенды, INV-ML-001-дух; адаптер придёт по потребности волны 3).

**pgvector-референс.** `PgVectorWriter` — живой адаптер (PostgreSQL 17 +
pgvector 0.8.6): таблица коллекции под RLS-скоупом арендатора (паттерн
эталонов), upsert идемпотентен (`PRIMARY KEY (vector_id)` + `ON CONFLICT DO
UPDATE`), полный `VectorRecord` в jsonb рядом с вектором, индекс — **HNSW
дефолтными параметрами MVP** (не требует обученных центроидов, корректен при
инкрементальных вставках; ivfflat отклонён). Это минимальный порт под CH-012;
полный `VectorBackend` (search/filtered_search/delete/snapshot, три адаптера,
Vector ID Mapper) — CH-013.

```python
pipeline = VectorizationPipeline(
    run_engine=engine,
    policy_runtime=policy,
    pii_classifier=pii,
    strategy_registry=strategies,
    model_registry=models,
    writer=PgVectorWriter(app_dsn, scope),
    audit=audit,
    clock=clock,
)
projection = VectorProjection(
    pipeline=pipeline,
    writer=writer,
    context=ctx,
    model_id="stub-embed",
    dataset_for=dataset_for,
)
registry.register("vector", projection)  # тип vector в реестре CH-011
artifact = registry.build(spec, ds)  # 13 шагов, векторы в pgvector
assert artifact.provenance.inputs == (ds.manifest.dataset_id, ds.manifest.epoch_id)
row = resolve_vector_source_row(ds, record)  # вектор → исходная запись
```

## Векторный бэкенд: контракт, реестр, ID-маппер (CH-013)

`VectorBackend` — **надтип** `VectorWriter` (CH-012): к upsert-части
(`upsert`/`build_index`/`count`) добавляет query- и lifecycle-часть
(`search`/`filtered_search`/`delete`/`snapshot`). Пайплайн векторизации CH-012
продолжает писать через `VectorWriter` без изменений (обратная совместимость), а
CH-014 читает через полный `VectorBackend`. Смена бэкенда НЕ меняет наблюдаемый
контракт — различия только в `BackendCapabilities` (поддержка
`filtered_search`/`snapshot`/`native_tenant_scope`, метрика, тип backend-ID).

- `filtered_search(q, k, allowed_ids)` — **pre-filter** разрешённых ID ДО k-NN
  (не post-filter): запись вне множества не попадает в top-k даже при лучшем
  score (задел под скоупинг прав CH-014, INV-DATA-007).
- **Vector ID Mapper** (`VectorIdMapper`) — canonical entity UUID первичен и НЕ
  подменяется backend-native ID; двунаправленный персистентный маппинг
  `canonical_uuid ↔ backend_id`, реверс `backend_id → canonical_uuid` обязателен
  (INV-DATA-009). Аллокация backend-ID идемпотентна.

Реестр `VectorBackendRegistry` резолвит адаптеры по имени
(`VectorizationRequest.target.backend`); резолв незарегистрированного имени —
`vector_backend.unknown_backend`. Реестр открыт для будущих адаптеров (Milvus,
Elasticsearch).

Три адаптера (единый контракт, живые в тестах и бенчмарке):

| адаптер | extra | режим | tenant-скоуп | snapshot |
|---------|-------|-------|--------------|----------|
| `PgVectorBackend` | — (ядро) | живой pgvector 0.8.6, HNSW | PostgreSQL RLS | да (с БД) |
| `QdrantBackend` | `qdrant` | local mode (`:memory:`/`path=`) | tenant-scoped коллекция `{tenant}__{col}` | нет (MVP) |
| `TurboVecBackend` | `turbovec` | embedded `IdMapIndex` | отдельный индекс на арендатора | нет (MVP) |

Ядро реестра драйверы бэкендов НЕ импортирует — клиенты `qdrant_client`/
`turbovec` подтягиваются лениво за guard'ом внутри адаптеров (INV-ML-001-дух).
Изоляция арендатора на не-PG бэкендах — **вариант (а) рулинга**: tenant-scoped
коллекция/индекс (физическая граница, не post-filter);
`BackendCapabilities.native_tenant_scope` отражает механизм; сценарий изоляции
(5.9) исполняется живьём на Qdrant и TurboVec.

**Бенчмарк и ADR-0006.** Три адаптера прогнаны живьём (research/, паттерн CH-004:
критерии объявлены ДО замеров) — latency p50/p95 upsert/search, recall@10 vs
brute-force-эталон, операционная сложность, лицензия, sovereign. По итогам
**ADR-0006 — Accepted**: default MVP = `pgvector` (0 новых компонентов в
эксплуатации; recall — тюнингуемый параметр HNSW; снапшот бесплатен). TurboVec
(1.0.0/MIT) — полноправный адаптер, но НЕ production-default до второго
мейнтейнера (правило плана v1.4). Числа и оговорка «recall не apples-to-apples»
(Qdrant local mode ищет точно, pgvector — HNSW с дефолтами) — research/results.md.

```python
registry = VectorBackendRegistry()
registry.register("pgvector", lambda: PgVectorBackend(app_dsn, scope), caps_pg)
backend = registry.resolve("pgvector")  # default MVP
hits = backend.search(collection, q, k=10, metric="cosine")
allowed = backend.filtered_search(collection, q, 10, allowed_ids, metric="cosine")
```

## Семантический поиск: SearchService поверх бэкенда (CH-014)

`SearchService` — продуктовое API поиска поверх контракта бэкенда CH-013. Он не
реализует ни ANN, ни векторизацию — собирает пользовательский путь из готовых
стыков волны 1 и добавляет то, чего в них нет: **права на результатах,
провенанс/lineage в ответе, единую видимость версии индекса, lexical fallback
через реестр здоровья и исторический поиск с текущими правами**.

`SearchResult` (application) ≠ `SearchHit` (backend, CH-013): приложение
обогащает хит `score`+`backend_id` до формы с `entity_id` (canonical UUID),
`source_record_ref` (запись+PK), `source_version`, `metadata`, `access_scope`,
`lineage`, `index_version`, `provider` (`vector`|`lexical`) и `degraded`.

Строгий порядок `SearchService.search`:

1. **Видимая версия индекса** — резолв через `PublishedIndexPointer` (единый
   согласованный коммит `(index_version, lineage, model_ref)`; MVP — строка-
   указатель под RLS, рулинг контроллера). Частично опубликованный индекс не
   наблюдаем; исторический запрос (`as_of_epoch`) резолвит отдельную реплей-
   версию эпохи.
2. **Модель запроса** — текст эмбеддится **той же** моделью+версией, что писала
   индекс (из провенанса версии, CH-012); несовпадение → `search.query_model_mismatch`
   (не молча неверный ранкинг). Валидация ПРЕДШЕСТВУЕТ авторизации (рулинг
   validation-first): невалидный запрос отвергается даже при пустом allowed-set.
3. **Pre-filter прав** (не post-filter, INV-DATA-007/010): `PolicyRuntime`
   pre-read (deny → пустой ответ + аудит), `AllowedEntityResolver` → разрешённые
   `entity_id`, `VectorIdMapper` → `allowed_ids` → `filtered_search`. Пустой
   allowed-set → **пустой ответ, не ошибка**.
4. **Исполнитель** — vector-путь при `vector-search` HEALTHY; при `UNAVAILABLE`
   деградация на lexical **через `CapabilityHealthRegistry`** (CH-006,
   fallback-цепочка `vector-search → lexical-search`), а не ad-hoc фолбэк.
   `PgLexicalSearchProvider` — живой `tsvector`/`ts_rank` под теми же
   RLS/tenant/policy-ограничениями; ответ помечен `provider=lexical`,
   `degraded=true`.
5. **Видимость удаления** — `TombstoneRegistry`: tombstone исключает entity
   немедленно; компаратор доминирования (рулинг) — `(epoch_id, source_version)`
   лексикографически, при равенстве tombstone доминирует; поздний/out-of-order
   CDC не воскрешает удалённое, «осиротевшие» chunks не всплывают.
6. **Резолвинг в источник** (INV-DATA-009): каждое попадание разрешается
   `SourceRecordResolver` (реверс `VectorIdMapper` → провенанс CH-012) в исходную
   запись; нереверсируемый хит → `search.result_unresolved` (не полу-заполненный).
7. **Аудит** факта поиска (subject, скоуп, provider, degraded, index_version).

tenant-граница — **отдельный физический слой** (RLS pgvector / scoped-коллекция
не-PG), не заменяемый фильтром прав: ошибка в `allowed_ids` не пробивает границу
арендатора. Исторический поиск применяет **текущие** права: отзыв доступа не
обходится через старый epoch. Новые `FaultType`: `search.query_model_mismatch`,
`search.result_unresolved`, `search.provider_unavailable`, `search.epoch_unresolved`.

Гибрид (vector+lexical слияние), production-lexical-ранкинг и lineage-API как
обходимый граф — вне рамок (CH-016 и позже); здесь lexical строго как fallback,
lineage — поле результата.

## Инкрементальная и историческая ревекторизация (CH-015)

`RevectorizationService` — **процессная** половина ревекторизации поверх готовых
стыков волны 1: он не переписывает пайплайн CH-012 и не меняет контракт бэкенда
CH-013, а собирает §17/§18-процесс `Data_Storage_Fabric` из существующих
контрактов. Вход MVP — **`DataDelta` как значение** (расширена полем `deleted`:
первичные ключи удалённых записей рядом с `rows`, тот же `source_epoch`;
аддитивно — пустой `deleted` = прежний append-путь CH-011/012). **Net-семантика
дельты** (рулинг fix-раунда 1): дельта несёт ИТОГ транзакции источника —
запись, удалённая и перевведённая в одной транзакции, принадлежит `rows`, не
`deleted`; пересечение `rows ∩ deleted` отвергается конструктором
(validation-first). Живой CDC-инжест как поток — CH-048 (волна 1b): он позже
подаёт дельты в тот же вход детектора БЕЗ смены контракта.

- **`SemanticChangeDetector`** (§17 «Needs Revectorization?») — решает по
  СОСТАВУ колонок, входящих в представление `schema_aware_row_embedding` после
  Policy/PII-фильтра CH-012: изменение только несемантических/отфильтрованных
  колонок → **skip** (полная ревекторизация не выполняется без необходимости);
  факт skip с причиной (какие колонки, почему незначимо) — в аудите. Детектор
  консервативен: неизвестная колонка → значима (ложный skip = устаревший
  индекс). **Прежнее состояние записи = состояние ТЕКУЩЕЙ версии проекции, и
  ТОЛЬКО оно** (рулинги fix-раундов 1–2, C1/F1): последнее применённое к записи
  представление ведёт порт `ProjectionRowState` (снимок строки + epoch его
  дельты; фиксируется ПОСЛЕ публикации версии, снимается при удалении; эталон
  `InMemoryProjectionRowState`). Fallback'а на исходный Parquet-датасет в
  детекторном пути НЕТ (рулинг F1): после первого инкремента исходный снапшот
  ненадёжен по построению (для удалённой записи он «воскрешал» прежние значения
  и молча терял легитимный переввод). Правило: **нет снимка → изменение
  ЗНАЧИМО** (консервативная перевекторизация — отсутствие prior state и есть
  неоднозначность); возврат значения (alice→alicia→alice) НЕ скипается. Цена:
  холодный старт/рестарт перевекторизует каждую запись по разу — корректность >
  экономия. **Out-of-order по живой записи** (F2): инкремент/удаление с ключом
  строго СТАРШЕ снимка записи отбрасывается (тот же компаратор CH-014,
  симметрично невоскрешению) — «ancient» не вытесняет «newest». **Порядок
  публикации** (F3): снимки строк фиксируются ПОСЛЕ атомарного `publish` —
  crash до публикации оставляет row_state прежним, и повтор той же дельты
  идемпотентно допубликовывает версию.
- **Реестр триггеров §18 + запись причины** — девять триггеров
  (`source_record_changed`, `chunking_strategy_changed`,
  `embedding_model_changed`, `embedding_model_version_changed`,
  `semantic_schema_changed`, `policy_changed`, `vector_backend_changed`,
  `historical_replay_requested`, `point_in_time_requested`;
  `RevectorizationTriggerRegistry`). Ни одна ревекторизация не стартует без
  `RevectorizationReason`: `RevectorizationRequest` — construction-time gate
  (`revectorization.reason_missing`); причина пишется маркером
  `revectorization:<trigger>[:детали]` в провенанс версии и в `audit-log`
  (CH-003). Триггеры смены модели/чанкера/бэкенда/схемы/политики → полный
  пересчёт (`full`) над текущим снапшотом → новая `index_version` → атомарная
  публикация (`policy_changed` — консервативно full, рулинг 3).
- **Цикл удаления как ЗАПИСЬ** — для каждого ключа `delta.deleted` tombstone
  выписывается **ПЕРВЫМ** (PG — авторитет видимости: CH-014 читает её оттуда,
  рулинг 2; закреплено fault-injection-тестом сбоя `delete`),
  `VectorBackend.delete` — догоняющая чистка; при частичном сбое осиротевший
  chunk уже невидим, повтор чистки идемпотентен. **Идентичность tombstone
  совмещена с читателем CH-014** (рулинг fix-раунда 1, M2): tombstone
  выписывается и на идентичность записи (`revectorization_entity_id`, формат
  `_source_row_id` CH-011 — единая точка формата в domain, авторитет
  доминирования процесса), и на каждый **canonical id chunk'а** (==
  `vector_id` CH-012, деривация пишущего пути; маппер uuid-kind тождественен) —
  живой резолвер CH-014 проверяет видимость по canonical; строки дельт,
  доминируемые tombstone'ом записи, получают tombstone и на свои новые chunks
  (невоскрешение собрано сквозняком — e2e-тест с живым `SearchService`).
  Поздний/повторный/out-of-order CDC не воскрешает запись — компаратор
  доминирования CH-014 `(epoch_id, source_version)` (при равенстве tombstone
  доминирует). Уменьшение числа chunks (N→M<N) не оставляет старых: chunk-diff
  по множеству `vector_id` записи (старый набор минус новый; ключ идентичности
  — детерминированный вывод CH-012, рулинг 1). **Стандартный порт
  `DataProjection.refresh` удаления НЕ обрабатывает и не теряет их молча**
  (рулинг fix-раунда 1, M3): непустой `delta.deleted` на `VectorProjection` /
  `SqlProjection` отвергается `projection.deleted_unsupported` (гейт
  `ensure_no_unhandled_deletes`); путь удалений — только `RevectorizationService`.
- **`PgPublishedIndexPointer`** — продуктовый PG-указатель порта
  `PublishedIndexPointer` CH-014 (закрывает обязательство CH-014): строка
  `index_pointer(_tenant_id, version)` под FORCE RLS (паттерн CH-002),
  публикация — атомарный `INSERT .. ON CONFLICT DO UPDATE`; `publish` — только
  после Validation+Lineage (шаги 12–13 пайплайна), частично записанный индекс
  не наблюдаем. Реплей-версии — `index_replay(_tenant_id, epoch_id, version)`,
  `register_replay` = INSERT (перерегистрация другой версии эпохи →
  `revectorization.publish_conflict`). Работает и для не-PG бэкендов: видимость
  в PG, данные в бэкенде (рулинг CH-014).
- **Живой реплей из прошлого epoch** (§30 п.6–8) — `require_epoch` (CH-008,
  `epoch.missing`; запрос без epoch → `revectorization.replay_epoch_missing`) →
  `DatasetMaterializer.materialize_at` на epoch T (CH-010) → пайплайн `full`
  над снапшотом T **моделью той эпохи** → `register_replay` — ОТДЕЛЬНАЯ
  реплей-версия, отличимая от текущей; видимая версия не затронута (рулинг 4).
  Снимает тупик `search.epoch_unresolved` эталона CH-014 («материализация
  реплея — CH-015»). Права применяет читатель CH-014 (ТЕКУЩИЕ) — отзыв прав
  историей не обходится.

MVP-граница состояния проекции (F4, зафиксировано рулингом):
`ProjectionRowState` — per-process (in-memory эталон); после рестарта снимков
нет, и каждая запись консервативно перевекторизуется по разу (правило F1) —
корректность от долговечности состояния НЕ зависит; durable-адаптер row_state —
follow-up-оптимизация, не MVP.

Новые `FaultType`: `revectorization.reason_missing`,
`revectorization.detector_unresolved`, `revectorization.replay_epoch_missing`,
`revectorization.publish_conflict`, `projection.deleted_unsupported`
(fix-раунд 1, M3). Фоновый шедулер ревекторизации,
near-duplicate-детекция по расстоянию эмбеддингов и per-backend
commit-семантика — вне MVP (Out of Scope proposal).

## Границы (Out of Scope здесь)

Живые тесты MySQL/S3/XLSX — по доступности инфраструктуры (локально её нет:
контрактные тесты на фейках/файлах). CDC как поток (Redpanda) — CH-048.
Хранилище секретов как продукт — волна 5. Материализация на прошлый epoch (клон
из ZFS-снапшота) — CH-009a: здесь только честный отказ и порт-слот. Полный
векторный бэкенд (поиск, три адаптера) — CH-013; реальный энкодер эмбеддингов —
по потребности волны 3 (extra `embeddings` объявлен).

## Гейты

```bash
uv run ruff format --check . && uv run ruff check . && uv run mypy && uv run pytest
uv run pytest -m integration   # живой PostgreSQL 17 (BRAIN_DATA_PG_DSN)
```

Раскладка: `src/brain_data/{domain,application,infrastructure}`, тесты —
`tests/unit` (сценарные тесты 1:1 со Scenario спек-дельт CH-007/CH-008) и
`tests/integration` (живые discovery/LSN/иммутабельность PostgreSQL, метка
`integration`).


## CH-048 — PostgreSQL CDC через snapshot-diff

`CdcIngestor` в `brain_data.application.cdc` захватывает разности согласованных
снимков одной зарегистрированной PostgreSQL CDC-таблицы и публикует
`BrainEvent(data.delta, version=1)` через порт `EventTransport` CH-047.
`decode_cdc_event` возвращает `CdcBatch`: canonical `DataDelta` CH-015,
`source_version`, `CdcTable` и удерживаемый `EnterpriseEpoch`.
`deleted` содержит именованные PK со строковыми значениями, как у CH-015.

Сборка через конструкторные зависимости: текущий `BrainContext`, tenant-scoped
`SourceRegistry`, `SecretStore`, `PostgresSnapshotReader(clock)`,
`PostgresCdcCheckpointStore(secrets, credential_ref, schema=...)` и
`EventTransport`. `register_cdc_events` регистрирует payload schema; реестру
транспорта также нужна `policy.denied` v1 (CH-047). Администратор заранее
вызывает `install_cdc_schema(conn, schema=..., app_role=...)` из
`brain_data.infrastructure.cdc_schema` и устанавливает схему транспорта.
Control schema отдельная; установщик не создаёт роли и не удаляет таблицы.

1. Зарегистрировать активный PostgreSQL источник с режимом `CDC`.
2. Задать `CdcTable(namespace=..., name=..., primary_key=(...))`.
3. Вызвать `ingestor.capture(source_id, table)`: первый непустой снимок даёт
   initial inserts; изменения, epoch, envelope и baseline фиксируются одной
   транзакцией. Неизменившийся снимок возвращает `None`.
4. Вызвать `ingestor.dispatch(source_id, table)`: отправляет сохранённые pending
   события по порядку; возвращает transport sequences. После crash повтор
   использует исходный event id и не добавляет новую позицию.
5. Consumer читает `cdc_topic(tenant_id, source_id)`, декодирует событие,
   применяет canonical delta и подтверждает delivery. Для детектора CH-015
   передаются `delta.rows` и последнее применённое состояние; `deleted`
   обрабатывает путь удаления потребителя. Сам CDC ревекторизацию не запускает.

Обе стадии можно перезапускать независимо. Источник и control защищены
FORCE RLS, роль не SUPERUSER/BYPASSRLS; control runtime не владеет схемой.
Проверка реестра предшествует чтению секрета, credentials разрешаются при
каждом обращении. Отказ источника не продвигает baseline; отказ транспорта
сохраняет pending. Сохранённые события доступны через checkpoint `events`.

Ограничения: один источник — одна таблица с настоящим PK; snapshot-diff не
восстанавливает промежуточные UPDATE или INSERT+DELETE между опросами.
`source_version` — 20-значный capture generation, не WAL LSN; epoch BEST_EFFORT,
LSN имеет принятую в CH-008 маркировку lower_bound, а не точный replay token.
Лимиты по умолчанию 10 000 строк / 10 MB относятся к снимку JSON; одна строка
декодируется до проверки размера, поэтому это не строгий предел RSS.
Retention, автоматический polling, health/queue metrics и HA не реализованы;
оператор должен контролировать накопление snapshot/batch данных. Полный WAL CDC
потребует отдельного адаптера и ревью. Решение snapshot-diff остаётся Proposed.

Проверка CH-048: `tests/integration/test_cdc_ingestion.py` — 10 живых сценариев,
включая два реальных SIGKILL. Полный отчёт:
`openspec/changes/add-cdc-ingestion/CODEX_REPORT.md` в корне репозитория.

## CH-024 — входная дверь документов (document-ingestion)

Первый шаг discovery-цепочки волны 3 (CH-024 → ML-010P → CH-025/026):
неструктурированные документы попадают в платформу только через
зарегистрированный документ-источник и хранятся иммутабельно — с checksum и
полным провенансом. Ключевая догма: **CH-024 не парсит содержимое** (текст,
таблицы, сущности — это ML-010P/ADR-0012); здесь хранятся байты и метаданные.

1. **Документ-источник — вид источника реестра CH-007** (переиспользование, не
   дублирование): `SourceManifest(kind="document", ...)` регистрируется как
   обычно; перед ingest — `authorize_operation('document_ingest')`.
   Незарегистрированный или DISABLED источник отвергается
   `source.not_registered` ДО обращения к содержимому.
2. **Приём.** `DocumentIngestor.ingest(source_id, filename, payload, context)`:
   policy pre_action (CH-003; deny → denied-аудит, payload нигде не
   сохраняется) → детект формата ПО СОДЕРЖИМОМУ (магические байты PDF/PNG/JPEG,
   zip + OOXML-структура DOCX/XLSX, валидный UTF-8 CSV/MD; несоответствие или
   формат вне allowlist → `ingestion.unsupported_format`) → immutable-запись →
   строка каталога → аудит (источник, инициатор, `document_id`, checksum).
3. **Content-addressed иммутабельность.** `document_id` = sha256 байтов =
   `checksum` (construction-time инвариант `DocumentArtifact`). Повторный
   ingest того же содержимого идемпотентен (тот же `document_id`, без дубля);
   то же имя с другим содержимым — новый артефакт; перезапись невыразима.
4. **Выдача.** `fetch(document_id, context)` сверяет checksum при выдаче:
   повреждение/подмена → `ingestion.checksum_mismatch` (битый документ не
   попадает в discovery); чужой/несуществующий документ — «нет строки»
   (`None`).
5. **Хранение.** `FileDocumentStore` — tenant-скоуп layout
   `<root>/<tenant>/documents/<document_id>/` (форма FileArtifactStore
   ML-005); каталог — `PostgresDocumentCatalogStore` под FORCE RLS
   (append-only: роль без UPDATE/DELETE + триггер-страж),
   `InMemoryDocumentCatalogStore` — референс той же формы. Одинаковое
   содержимое в двух тенантах — два независимых артефакта.

Граница с ML-010P: никакого парсинга/извлечения/OCR/preview здесь — discovery
читает документы через `fetch` и строит знания в своём треке. Follow-ups (вне
MVP): коннекторы внешних DMS (SharePoint/Drive/почта) — новые виды источника за
тем же реестром CH-007; retention/квоты — оператор; версионирование документов —
v2 файла живёт НОВЫМ артефактом, связь версий — территория discovery/lineage.

Проверка CH-024: `tests/unit/test_document_*` (сценарии 1:1) и живой RLS-тест
`tests/integration/test_document_catalog_rls_pg.py`.
