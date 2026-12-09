# brain-fabric

Канонические контракты Brain Fabric — волна 0 Brain Engine 3.0
(CH-001 `add-brain-fabric-contracts`). Источник истины схем:
`brain-core/contracts/fabric/*.schema.json` (JSON Schema 2020-12);
модели Pydantic v2 синхронны со схемами по тесту.

## Как новый runtime подключается к fabric

1. **Контекст рождается только на границе.** Вход в систему (webhook, CDC,
   API) создаёт корень: `create_root_context(tenant_id=..., actor=...)`.
   Внутри системы контекст никогда не создаётся с нуля — только
   `derive_context(parent, causation_id=<id предыдущего события>)`.
2. **Говорите одним envelope.** Никаких собственных форматов событий:
   `new_event(context=..., type=..., version=..., subject_type=...,
   subject_id=..., payload=..., provenance=..., occurred_at=..., observed_at=...)`.
   `occurred_at` (факт в мире) и `observed_at` (система увидела) не
   взаимозаменяемы.
3. **Валидируйте вход.** На входной границе runtime стоит
   `BoundaryValidator(registry)`: событие без `tenant_id` или с неизвестной
   версией типа отвергается `FaultError` и не идёт downstream.
4. **Зарегистрируйте типы событий.** `EventTypeRegistry().register(
   "domain.fact_happened", version=1, payload_schema=...)` — до первой
   публикации. Несовместимое изменение payload = новая версия.
5. **Команды — с идемпотентным ключом.** `new_command(..., idempotency_key=...)`;
   исход публикуйте через `event_from_command(command, ...)` — событие
   автоматически получает `causation_id` команды. Тихих исходов нет.
6. **Транспорт.** Через сетевую границу: `context_to_headers(ctx)` →
   `traceparent` (W3C) + `baggage` + `x-brain-context`; на приёмной стороне
   `context_from_headers(headers)` восстанавливает контекст без потерь.
   Envelope на топик: `serialize_envelope(event)` / `deserialize_envelope(wire)`
   (канонический JSON — стабильные байты для дедупликации).
7. **Артефакты — только с провенансом.** Слой записи обязан отвергать артефакт
   без `BrainProvenance` (референс — `InMemoryArtifactStore`); происхождение
   разрешимо к источнику через `resolve_to_source`.

8. **Данные — только через скоуп-слой** (CH-002). Постройте `TenantScope`
   из контекста (`TenantScope.from_context(ctx)`); любая точка доступа к
   данным принимает скоуп первым аргументом и отвергает вызов без него.
   Скоуп сужается (`scope.narrow(environment_id=...)`), но не расширяется;
   смена арендатора невозможна. Эталонное принуждение — PostgreSQL RLS:
   `ScopedPostgres(dsn).connection(scope)` выставляет `app.tenant_id`, роль
   приложения без BYPASSRLS (`verify_role_discipline()` на старте — fail fast).
   Векторный поиск скоупится pre-filter'ом разрешённых ID
   (`InMemoryScopedVectorIndex` — референс семантики для адаптеров CH-013).

9. **Аудит и политика** (CH-003). Политика оценивается **до** операции
   (INV-DATA-010): исполнитель требует `PolicyDecision`, вынесенный до начала
   — `PolicyRuntime(policy_id=...).evaluate("pre_transform", scope, resource,
   columns=...)`; классификация PII (`StubPiiClassifier` за интерфейсом
   `PiiClassifier`) происходит в оценке, запрещённые/PII-колонки перечислены
   в `excluded_columns`. Вход трансформации готовит
   `prepare_transformation(decision, columns)` — без предъявленного
   разрешающего решения запуск отвергается `policy.decision_missing`.
   Отказ не бывает тихим: `denial_outcome(decision, ctx, ...)` возвращает
   запись аудита + событие `policy.denied` v1 — допишите и опубликуйте оба.
   Каждое изменение состояния порождает `AuditRecord` (полный `BrainContext`,
   актор, объект, до/после, результат) в append-only хранилище: референс —
   `InMemoryAuditStore` (мутирующих операций нет по конструкции), эталон —
   `PostgresAuditStore` (`AUDIT_SCHEMA_SQL`: REVOKE UPDATE/DELETE у
   `brain_app` + триггер-страж, который сам пишет запись о попытке нарушения
   и отвергает её `audit.immutable_violation`; чтение скоупится RLS).

10. **Значимые операции — BrainRun** (CH-005). Runtime оборачивает операцию
    в декларативное определение: `RunDefinition(type="DataRun", steps=(
    RunStep(name=..., effect=..., compensate=...), ...))` — тип из
    core-таксономии (12, план v1.3 E.2): `DataRun`, `StorageRun`,
    `CognitiveRun`, `ModelRun`, `InferenceRun`, `PredictionRun`,
    `OptimizationRun`, `DecisionRun`, `ActionRun`, `RecoveryRun`,
    `SimulationRun`, `MetaModelRun`; `AgentRun` — задокументированный optional
    extension вне core (E.15 п.10: agents — не фундамент Cognitive Runtime).
    Шаги — чистые callables, получающие
    `BrainContext` с заполненным `run_id`. Контракт шага жёсткий (граница
    at-least-once движка, бенчмарк CH-004): эффект и его чекпоинт не атомарны,
    прерванный шаг исполняется заново целиком — каждый шаг идемпотентен либо
    имеет явную компенсацию; длинные операции нарезаются на шаги-чекпоинты.
    Исполнение — только через порт `RunEngine`:
    `engine.submit(definition, ctx, idempotency_key=...)` → `run_id`
    (детерминирован из ключа: дубль входного события не даёт двойного
    эффекта), `engine.status(run_id)`; при перманентном отказе шага
    (`PermanentStepError`) компенсации исполняются в обратном порядке и run
    завершается `compensated`. Смена состояния порождает событие
    `run.state_changed` v1 — заберите `engine.drain_events()` и опубликуйте
    (событие несёт `run_id` и `trace_id` в контексте — сшивка с OTel-трейсом).
    Адаптеры: эталонный durable — `DbosRunEngine` (ADR-0001; `dbos` —
    опциональная зависимость `brain-fabric[dbos]`, импорт ленивый; recovery
    прерванных run — автоматически при `launch()`, политика `app_version` —
    в докстринге адаптера), референс — `JournalRunEngine` (in-memory);
    сценарные тесты гоняются на обоих. Метаданные run пишутся в скоупленное
    хранилище `brain_runs` (RLS, паттерн CH-002): `PostgresRunStore` /
    `InMemoryRunStore` — состояние читается по `run_id` только в скоупе
    своего арендатора.

11. **Здоровье capability — реестр** (CH-006). Отказ органа не роняет тело:
    «vector DB DOWN» — это не «Brain Engine DOWN», а «vector capability
    unavailable → fallback → AI informed → recovery». Runtime при старте
    объявляет свои capability и подключает их к реестру:
    `CapabilityHealthRegistry(ctx, clock=..., heartbeat_ttl=...)`, затем на
    каждую capability — `registry.register(BrainCapability(name="vector-search",
    owner="storage-runtime", fallback_chain=("lexical-search", ...)))`. Имя —
    что умеет, `owner` — какой runtime за это отвечает, `fallback_chain` —
    упорядоченные альтернативы (первая живая выигрывает). Регистрация ставит
    стартовое `HEALTHY`. **Жизнь подтверждается heartbeat'ом**:
    `registry.heartbeat("vector-search")` двигает отметку жизни; можно и
    объявить деградацию — `heartbeat(name, health="DEGRADED")`. Просроченный
    heartbeat (старше `heartbeat_ttl`) переводит capability в `UNAVAILABLE`
    **без участия самого runtime** — умерший процесс не отчитается сам, поэтому
    переход по просрочке фиксирует сам реестр в момент чтения (`status` /
    `snapshot` / `resolve`). **Clock — явная зависимость**: решение «просрочен
    ли heartbeat» принимается только через инжектированные часы, не через
    `datetime.now()` в домене; в тестах — управляемый фейк. **Fallback
    объявляется в цепочке, а разрешается резолвером**:
    `registry.resolve("vector-search")` возвращает `ResolvedCapability` —
    живую основную (без пометки, `degraded_from=None`) либо первую живую
    альтернативу из цепочки с пометкой `degraded_from="vector-search"`.
    Недоступность capability, к которой не обращаются (её никто не резолвит),
    ни на что не влияет (изоляция MetaModel). Результат из деградированного
    режима помечается в провенансе: пробросьте `resolved.degraded_from` в
    `BrainProvenance(degraded_capabilities=(...,))` — потребитель видит
    деградацию из провенанса, не из побочных каналов. **Каждый переход
    состояния** (включая восстановление в `HEALTHY` и переход по просрочке)
    порождает событие `capability.status_changed` v1 — тихих переходов нет;
    заберите `registry.drain_events()` и опубликуйте (паттерн доставки как у
    `RunEngine`: буфер + drain, вызывающий обязан опубликовать).

## Гейты

```bash
uv run ruff format --check . && uv run ruff check . && uv run mypy && uv run pytest
```

Раскладка: `src/brain_fabric/{domain,application,infrastructure}`,
тесты — `tests/unit` (сценарные тесты 1:1 со Scenario спек-дельт CH-001 —
CH-006 + контрактные тесты схем).


## CH-047: durable транспорт событий (PostgreSQL, Proposed MVP)

Полный контракт и ограничения: `openspec/changes/add-event-transport/design.md`
в корне репозитория. Решение PostgreSQL вместо Redpanda ожидает ревью ADR-0007.
Экспорт нового API — явными путями модулей, существующие порты не изменены.

```python
from brain_fabric import EventTypeRegistry, PolicyRuntime, TenantScope
from brain_fabric.application.event_transport import EventTransport
from brain_fabric.infrastructure.postgres_event_transport import PostgresEventTransport

registry = EventTypeRegistry()
registry.register("order.placed", version=1)
registry.register("policy.denied", version=1)  # обязательный системный отказ
transport: EventTransport = PostgresEventTransport(
    app_dsn,  # конфигурация доверенного runtime; секрет разрешён при вызове
    registry,
    PolicyRuntime(policy_id="event-publication"),
    schema="brain_event_transport",
)
scope = TenantScope.for_tenant("tenant_a")
sequence = transport.publish(scope, "orders", brain_event)
delivery = transport.receive(scope, "orders", "search-indexer", timeout_seconds=1)
if delivery is not None:
    # Сначала идемпотентный эффект, затем ack. Без эффекта ack пропустит обработку.
    handle_idempotently(delivery.event)
    transport.acknowledge(scope, delivery)
```

Перед стартом оператор с отдельным административным соединением устанавливает
схему (runtime роль уже существует, не владеет schema и не имеет BYPASSRLS):

```python
import psycopg
from brain_fabric.infrastructure.event_transport_schema import install_event_transport

with psycopg.connect(admin_dsn) as connection:
    install_event_transport(
        connection, schema="brain_event_transport", app_role="brain_app"
    )
```

Миграция повторяема, существующие записи сохраняются. Рабочая роль имеет
SELECT/INSERT для outbox, inbox и audit, UPDATE только для счётчика topic и
подписок; FORCE RLS действует по TenantScope. PostgreSQL DSN не выдаётся
пользователям: установка GUC — доверенная граница приложения CH-002.

`BufferedEventPublisher(transport, runtime).flush(scope, topic)` переносит один
batch из `drain_events()`; при ошибке тот же экземпляр удерживает оставшиеся
события и не дренирует следующий batch. После успешного publish outbox переживает
SIGKILL. До commit outbox память runtime/publisher не является durable: для
полной атомарности producer нужна отдельная интеграция бизнес-транзакции.

Для SQL-потребителя `PostgresEventTransport.process_one(scope, delivery, handler)`
выполняет handler(connection, event), consumer inbox и ack в одной транзакции.
Handler использует переданное соединение без commit/rollback и без HTTP/email
или иных внешних эффектов. При исключении/SIGKILL вся SQL-обработка откатывается;
при повторном успешном ack callback не вызывается. Для внешних эффектов нужна
собственная дедупликация по event id и сверка неизвестного исхода.

Порядок — commit внутри tenant/topic; один outstanding event на подписчика.
Lease по умолчанию 30 секунд; истечение разрешает повторную выдачу, token
защищает от старого ack. Другие подписчики имеют независимые курсоры. Повторная
публикация того же tenant/event id требует идентичного envelope и topic.
Политика pre_action оценивается и на повторе. Success audit и outbox коммитятся
вместе. Deny сохраняет denied-аудит и `policy.denied` в `_policy`, затем fault;
исходный payload не публикуется. `read_audit(scope)` возвращает canonical
AuditRecord из отдельного append-only журнала транспорта; агрегатор CH-003
пока не объединяет этот журнал со своей таблицей `audit_records`.

NOTIFY имеет пустой payload; таблицы являются источником доставки. Пропущенный
сигнал не теряет данные: bounded polling перепроверяет outbox и lease.
API синхронный; async приложение явно выносит вызовы в worker thread.
Ожидание сообщений ограничено timeout_seconds (0..300), отдельно действуют
connect 5 s, statement 10 s, lock 5 s. Retention пока без удаления: планируйте
диск и архивирование. HealthRegistry, pooling, broker DLQ, replay seek и HA
не реализованы; новый subscriber может прочитать сохранённую историю с начала.
Rollback: остановить publisher/consumer, сохранить schema для восстановления.

## CH-021: identity и RBAC (deny-by-default)

Каноническая модель полномочий платформы. Экспорт нового API — явными
путями модулей (прецедент CH-047), существующие контракты не изменены.

**Модель identity** (`brain_fabric.domain.identity`, все frozen, tenant-скоуп
в каждой): `Principal` (пользователь; `external_subject` — идентификатор в
IdP), `Team`, `Role` (имя + плоский набор прав; ни иерархий, ни wildcard —
implicit-механизмы расширяют полномочия незаметно для аудита), `RoleBinding`
(роль → принципал напрямую либо команда), `Membership` (роли команды
действуют на участников), `ExternalSubjectMapping` (маппинг IdP-субъекта с
провенансом).

**Права — из явного реестра.** `PermissionRegistry(("orders.approve", ...))`
— право существует, только если зарегистрировано (форма `family.action`).
Создание роли с неизвестным правом и проверка неизвестного права — отказ
`identity.unknown_permission`, не тихий deny: опечатка в имени права видима,
а не становится тихой дырой.

**Проверка прав — всегда на бэкенде** (`brain_fabric.application.identity`):
`RbacPermissionChecker(store, registry).check(ctx, "orders.approve")` →
`Decision` — единственный способ получить решение. Deny-by-default: нет
хранимого назначения (прямая роль либо роль команды участника) — deny.
Входа, которым вызывающий утверждает полномочие, в контракте не существует:
`ctx.permissions` не читается по конструкции — фронтенд только скрывает
недоступное, полномочий не даёт. Кэширования решений нет: каждая проверка
читает хранимое состояние, grant/revoke видны следующей `check` немедленно.

**Мутации — только аудируемые.** `AuditedIdentityDirectory(store, audit,
registry)`: `create_principal/create_team/create_role/grant_role/
revoke_role/add_member/remove_member/map_external_subject` — каждая мутация
порождает `AuditRecord` CH-003 с полным `BrainContext` и `BrainProvenance`
(«тихое» изменение полномочий невыразимо). Ссылка на несуществующую в
скоупе identity-сущность → `identity.unknown_principal`.

**IdP-граница — порт `IdentityResolver`.** MVP —
`LocalIdentityResolver(store)`: локальный справочник маппингов
(`map_external_subject` — аудируемая операция с провенансом); неизвестный
`external_subject` → `identity.unknown_principal` (субъект не становится
принципалом молча — как следствие, deny всех проверок). Живой OIDC/SCIM —
follow-up-адаптер за тем же портом: внешняя система не источник истины о
полномочиях.

**Хранилища** (`brain_fabric.infrastructure`): эталон —
`PostgresIdentityStore` (`postgres_identity.IDENTITY_SCHEMA_SQL`: шесть
таблиц `identity_*` под ENABLE+FORCE RLS по `app.tenant_id`, роль
`brain_app` без BYPASSRLS, DELETE только на bindings/memberships); чужой
арендатор — «нет строки», не «доступ запрещён». Референс той же семантики —
`InMemoryIdentityStore` (`identity_store`).

**Границы (design CH-021).** RBAC ≠ policy ≠ entity-права поиска:
`PermissionChecker` отвечает «есть ли у субъекта полномочие P»;
`PolicyRuntime` CH-003 — «допустимо ли действие в этом контексте»
(pre_action, не подменяется); allowed-реестр CH-014 — «какие сущности
видимы в выдаче» (остаётся как есть). Связка слоёв (действие доступно =
permission ∧ policy ∧ preconditions ∧ state) — территория CH-029
available-actions. Лицензии/entitlements — CH-022.


## Реестр действий (CH-028)

`RegisteredActions` хранит неизменяемые версии определения под PostgreSQL
FORCE RLS с атомарным аудитом. Доступность использует текущие CH-021 права,
policy и backend state; input проверяется по bounded JSON Schema.
Исполнения действий в CH-028 нет. Установка, API, миграция и ограничения:
[руководство CH-028](../openspec/changes/add-action-registry/README.md).

## OperationCase (CH-034)

Durable кейсы, CAS lifecycle, аудит и outbox CH-047 описаны в
[руководстве CH-034](../openspec/changes/add-operation-case/README.md).


## Очередь согласований (CH-035)

`ApprovalQueue` закрепляет действие, ввод, case и цепочку согласующих; проверяет
текущие права, policy, срок и отзыв. Состояние, аудит и outbox атомарны под FORCE
RLS. Исполнение действия остаётся CH-043P. API, миграции, relay и ограничения:
[руководство CH-035](../openspec/changes/add-approval-queue/README.md).
