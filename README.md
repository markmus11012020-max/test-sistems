# Client Merge Service

Небольшой сервис, который забирает клиентов из двух постраничных источников,
нормализует контакты, убирает невалидные и спам-записи, исключает общие
(служебные) контакты и транзитивно объединяет оставшиеся записи в клиентов.

Зависимостей нет — только стандартная библиотека Python 3.10+.

## Эндпоинты

- `GET /api` — агрегированный JSON:

```json
{
  "clients": [
    {
      "name": "...",
      "phones": ["+79991234567"],
      "emails": ["ivan@x.ru"],
      "amount": 3650,
      "sources": ["crm", "erp"]
    }
  ],
  "stats": {
    "crm_fetched": 0,
    "erp_fetched": 0,
    "records_dropped": 0,
    "duplicates_merged": 0,
    "unique_clients": 0
  }
}
```

- `GET /health` — проверка живости.
- `GET /` — человекочитаемая страница.

## Конфигурация

Переменные окружения (см. `.env.example`):

| Переменная | Назначение |
|---|---|
| `CRM_URL` | базовый URL первого источника |
| `ERP_URL` | базовый URL второго источника |
| `SOURCE_TOKEN` | токен источников |
| `HOST` / `PORT` | адрес прослушивания (по умолчанию `127.0.0.1:8091`) |
| `CACHE_TTL` | время кеша результата в секундах |
| `MIN_AMOUNT` | минимальная итоговая сумма клиента (по умолчанию `200`; меньшие не попадают в `clients[]`) |

Секреты в репозиторий не попадают: локально — `.env` (в `.gitignore`),
на сервере — `EnvironmentFile` systemd.

## Локальный запуск

```bash
python3 -m venv .venv
. .venv/bin/activate
export CRM_URL=... ERP_URL=... SOURCE_TOKEN=...
python server.py
curl -s http://127.0.0.1:8091/api | jq
```

На Windows:

```powershell
$env:CRM_URL="..."; $env:ERP_URL="..."; $env:SOURCE_TOKEN="..."
python server.py
```

## Деплой

- `deploy/sistems.service` — unit для systemd;
- `deploy/nginx-sistems.conf` — location для nginx (проксирует `/sistems/` на `127.0.0.1:8091/`).

Порядок: скопировать `server.py` в `/opt/sistems`, заполнить `/opt/sistems/sistems.env`,
установить unit, добавить location в конфиг nginx, `nginx -t && systemctl reload nginx`.

## Надёжность

- все страницы обоих источников забираются по `total_pages`;
- сетевые запросы повторяются с экспоненциальной паузой;
- результат идемпотентен: сервис ничего не пишет в источники и не хранит состояние,
  повторный запрос возвращает тот же результат;
- ответы не кешируются на клиенте (`Cache-Control: no-store`).
