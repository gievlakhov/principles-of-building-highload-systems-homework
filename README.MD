# HW1. Автоматизация дашбордов Grafana

## Запуск

Нужен Docker Compose. Для тестов вне контейнера — Go 1.27 или новее.

```bash
docker compose up --build -d
```

Приложения, VictoriaMetrics и Grafana запускаются автоматически. После health checks
создаются Service Account и дашборд, затем начинается нагрузка. Сервисы
`secrets-init`, `grafana-bootstrap` и `dashboard-generator` должны завершиться с кодом `0`.
Графики заполнятся примерно за минуту.

Дашборд: [localhost:3000/d/hw1-items](http://localhost:3000/d/hw1-items).
Логин — `admin`, пароль можно получить командой:

```bash
docker compose exec grafana cat /run/admin/password
```

Пароль генерируется при первом запуске. Пароль и Service Account Token хранятся
в отдельных Docker volumes с ограниченными правами; генератор получает только токен.
Повторный запуск сохраняет учётные данные и обновляет существующий дашборд.

## Приложение и метрики

Два экземпляра доступны на `localhost:8081` и `localhost:8082`:
`dc-1 / pod 1` и `dc-2 / pod 2`. Каждый хранит до 10 000 последних объектов в памяти;
при заполнении удаляется самый старый. После перезапуска данные приложения теряются.

Ручки: `POST /items`, `GET /items/{id}`, `PUT /items/{id}`.
Тело создания и обновления — `{"name":"example"}`. Сервисные ручки:
`/healthz`, `/metrics`, `/internal/endpoints`.

`pkg/httpmetrics` оборачивает обработчик при регистрации через `Metrics.Register`
и добавляет ручку в discovery. Генератор получает этот список в рантайме и создаёт
панели через Grafana HTTP API. Дашборд имеет `editable: false`.

- `http_server_requests_total` — счётчик запросов с HTTP-кодом.
- `http_server_request_duration_seconds` — histogram длительности в секундах.

Labels: `deployment`, `datacenter`, `pod`, `handler`, `method`; у счётчика также
`status_code`. Окружение задаётся через `DEPLOYMENT`, `DATACENTER`, `POD`.
ID объектов в labels не попадают, сервисные ручки не учитываются.

VictoriaMetrics скрейпит приложения каждые 5 секунд. RPS считается как `sum(rate(...))`,
перцентили — через `histogram_quantile` после суммирования скоростей buckets по `le`.
Доля ошибок — отношение RPS ответов 4xx/5xx к общему RPS. Селекторы позволяют
выбирать deployment, датацентры и поды, включая несколько значений и `All`.

## Нагрузка

Go-клиент разгоняется с 1 до 30 RPS за минуту и продолжает работать с 16 исполнителями.
Примерно 15% запросов намеренно получают `400`, `404` или `503`.
В Compose включён `DEMO_MODE`: задержка 5–49 мс, у 10% запросов дополнительно 150 мс;
заголовок `X-Demo-Failure: true` возвращает `503`. Вне этого режима задержек и инъекции нет.

```bash
LOAD_RPS=50 LOAD_RAMP=30s LOAD_ERRORS=0.2 docker compose up -d loadgen
docker compose logs -f loadgen
```

Нагрузка общая для двух экземпляров. CLI также поддерживает `-targets`, `-workers`
и `-duration`; при занятых исполнителях лишние запросы пропускаются и учитываются
в `dropped`. Отдельный запуск: `go run ./cmd/loadgen -targets=http://localhost:8081 -duration=1m`.

![Дашборд под нагрузкой](screenshots/dashboard.png)

## Проверка и остановка

```bash
go test -race ./...
go vet ./...
docker compose ps -a
docker compose run --rm --no-deps dashboard-generator
docker compose down
```

VictoriaMetrics доступна на `localhost:8428`. В тестах проверяются учёт метрик,
конкурентное хранилище, HTTP-валидация, discovery, генерация дашборда,
повторное создание токена и ограничение параллелизма нагрузки.
Для полного сброса метрик, Grafana и секретов — `docker compose down -v`.
