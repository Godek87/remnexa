# План: публичный API, SDK, документация и демо Remnexa

Рабочее имя — `brain-memory`, коммерческое — **Remnexa**. Цель плана — чтобы внешний
разработчик за 10 минут получил ключ, поставил SDK и сделал первый `remember` / `search`.

## 0. Что уже есть (исходная точка)

| Есть | Где |
|---|---|
| REST `/v1`, 43 эндпоинта, OpenAPI 0.2.0 | `docs/openapi.json`, `docs/API_REFERENCE.md` |
| API-ключи (256 бит, SHA-256, ротация/отзыв), выдаёт оператор | `docs/AUTHENTICATION.md` |
| Namespaces + FORCE RLS + RBAC (read/write/forget) | `src/brain_memory` |
| TypeScript capture SDK (не опубликован) | `web/sdk/index.ts`, `queue.ts` |
| Quickstart для клиента | `docs/CLIENT_QUICKSTART.md` |

**Чего нет:** хостинга, Docker-образа, самостоятельной выдачи ключей, лимитов на ключ,
опубликованных SDK, публичного сайта документации, оплаты, юр. документов.

---

## Фаза 1 — Публичный API v1 «Core» (1–2 недели)

Не открываем все 43 эндпоинта сразу. Публичный контракт — стабильное ядро:

| Группа | Эндпоинты |
|---|---|
| Health | `GET /health/live`, `GET /health/ready` |
| Namespaces | `GET /v1/namespaces` |
| Sources | `PUT/GET/DELETE /v1/namespaces/{ns}/sources/{id}` |
| Memory | `POST …/remember`, `POST …/recall`, `POST …/search`, `POST …/records/{id}/forget` |
| History | `GET …/history`, `GET …/timeline` |
| Messages | `PUT …/content/messages/{id}`, `GET …/revisions/{rev}` |
| Methods | `POST …/methods`, `…/outcomes`, `…/methods/select` |

Остальное (activity, assets, speech, journal, jobs) — пометка `x-stability: beta` в OpenAPI.

Задачи:
- [ ] Разделить `openapi.json` на `stable` и `beta` (тег `x-stability`); CI-проверка, что stable не ломается (`oasdiff`).
- [ ] Единый формат ошибок: `{ "error": { "type", "code", "message", "request_id" } }` + таблица кодов.
- [ ] Заголовки: `X-Request-Id`, `RateLimit-Limit/Remaining/Reset`, `Retry-After` на 429.
- [ ] Идемпотентность: `PUT` по `source_id` уже идемпотентен; для `POST remember/records` — `Idempotency-Key`.
- [ ] Лимиты на ключ: запросов/мин, байт/день, записей в namespace (сейчас 1,000 записей / 8 MB на снимок — указать в доках).
- [ ] Версионирование: `/v1` + заголовок `Remnexa-Version: 2026-12-01` для будущих изменений.

**Готово, когда:** контрактные тесты по stable-OpenAPI зелёные; ошибки и лимиты документированы.

## Фаза 2 — SDK (1–2 недели, параллельно с фазой 1)

Два официальных SDK. Типы генерируются из OpenAPI, удобный слой пишется руками.

**Python — пакет `remnexa`** (httpx, sync + async, Python ≥ 3.10)
```python
from remnexa import Remnexa

rx = Remnexa(api_key=os.environ["REMNEXA_API_KEY"], namespace="project")
rx.sources.put("msg-4471", text="Since Oct 22, Lev owns Project Orion.")
hits = rx.search(
    "Who owns Project Orion?", valid_at="2026-10-22T00:00:00Z", max_items=8
)
for h in hits.items:
    print(h.quote, h.source_id, h.revision)
```

**TypeScript — пакет `@remnexa/sdk`** (без зависимостей, `fetch`, Node 18+/Deno/Bun/edge)
```ts
import { Remnexa } from "@remnexa/sdk";
const rx = new Remnexa({ apiKey: process.env.REMNEXA_API_KEY!, namespace: "project" });
const hits = await rx.search({ text: "Who owns Project Orion?", maxItems: 8 });
```
Существующий capture SDK (`web/sdk`) входит как `@remnexa/sdk/capture` (очередь, outbox).

Общие требования к обоим SDK:
- [ ] Ресурсы: `sources`, `memory` (remember/recall/search/forget), `history`, `messages`, `methods`.
- [ ] Типизированные ошибки (`AuthenticationError`, `RateLimitError`, `NotFoundError`, `ConflictError`…).
- [ ] Ретраи с экспоненциальной задержкой на 429/5xx, уважение `Retry-After`, таймауты.
- [ ] Ключ только из env/конструктора; запрет использования в браузере (предупреждение).
- [ ] Тесты против локального сервера `127.0.0.1:8811` + мок-тесты.
- [ ] Semver, CHANGELOG, `0.x` до стабилизации.
- [ ] Публикация в PyPI и npm — **только после ручного подтверждения владельца**.

**Готово, когда:** `pip install remnexa` / `npm i @remnexa/sdk` + 5 строк кода работают против демо-сервера.

## Фаза 3 — Документация (1–2 недели)

Сайт `docs.remnexa.com` (Mintlify / Docusaurus / Scalar — любой, что читает OpenAPI).

Структура:
1. **Quickstart (5 минут)** — ключ → установка SDK → `put` → `search` → ответ с цитатой.
2. **Concepts** — namespace, source и revision, record, `valid_at` vs `known_at`, quoted evidence,
   methods/outcomes, forget vs delete, лимиты.
3. **Guides**
   - Память для чат-бота (каждое сообщение → source, перед ответом → search).
   - Цикл агента: search → bounded context → модель → проверка политики → outcome.
   - Исправления и «что было правдой на дату X».
   - Удаление данных пользователя (DELETE source, tombstone).
   - Безопасность: ключ только на бэкенде, цитаты не как system prompt.
4. **API Reference** — автогенерация из `openapi.json` (stable + beta отдельно), примеры curl/Python/TS на каждый эндпоинт.
5. **SDK Reference** — Python и TypeScript.
6. **Errors, Rate limits, Versioning, Changelog, Status**.
7. **Что не умеет** — честный список (MCP пока в плане, нет разбора PDF/видео и т.д.).

Источник текстов — уже существующие `docs/*.md`; их перерабатываем, не выдумываем возможности.

## Фаза 4 — Демо (1 неделя)

1. **Демо-сервер** `api.remnexa.com` (или `demo.`) с синтетическими данными
   - отдельный tenant `demo`, ключи с правом только `read` + свой namespace-песочница на 24 ч.
2. **Примеры в репозитории `remnexa-examples`**
   - `chatbot-memory` — простой чат (Next.js или Python), помнит пользователя между сессиями.
   - `agent-loop` — агент выбирает проверенный метод и пишет outcome.
   - `time-travel` — «кто владел проектом на дату X» (valid_at / known_at).
3. **Интерактивная песочница на сайте** — отдельная страница-приложение
   (на текущем лендинге тесты запрещают `fetch`, поэтому песочница — отдельный проект).
4. **Видео 60–90 сек** для лендинга: от `npm i` до ответа с цитатой.

## Фаза 5 — Хостинг закрытой беты (1–2 недели)

- [ ] `Dockerfile` + `docker-compose` (API + PostgreSQL 17) — сейчас в репо их нет.
- [ ] Сервер: 1 регион, managed PostgreSQL 17, TLS (Caddy/Traefik), бэкапы + проверка восстановления.
- [ ] Один tenant на клиента; ключи пока выдаются вручную через существующий операторский CLI.
- [ ] Мониторинг: логи без содержимого памяти, метрики латентности/ошибок, алерты, страница статуса.
- [ ] Юр.: Terms, Privacy Policy, DPA-шаблон, где хранятся данные.
- [ ] 10–20 бета-клиентов бесплатно, обратная связь раз в неделю.

## Фаза 6 — Самообслуживание и оплата (после беты, 3–4 недели)

- Кабинет: регистрация, создание/ротация/отзыв ключей, namespaces, использование.
- Тарифы и оплата (Stripe), квоты по тарифу, счета.
- MCP-сервер (по `docs/MCP_PLAN.md`: сначала read-only stdio).
- Обновить сайт: убрать «Not yet» у managed API, добавить цены.

---

## Порядок и сроки (ориентир)

| Неделя | Что |
|---|---|
| 1 | Фаза 1 (stable-контракт, ошибки, лимиты) + каркас Python SDK |
| 2 | TypeScript SDK, тесты, Dockerfile |
| 3 | Документация: Quickstart, Concepts, API Reference |
| 4 | Демо-сервер, примеры, видео |
| 5–6 | Закрытая бета с ручными ключами |
| 7+ | Кабинет, оплата, MCP |

## Решения, нужные от владельца

1. Домен и хостинг (`api.remnexa.com`, `docs.remnexa.com`; провайдер, регион).
2. Имена пакетов: свободны ли `remnexa` в PyPI и `@remnexa` в npm — зарезервировать.
3. Лицензия SDK (обычно MIT/Apache-2.0) — ядро остаётся закрытым.
4. Инструмент документации (Mintlify платный, Docusaurus/Scalar бесплатные).
5. Кто публикует пакеты и разворачивает сервер.
