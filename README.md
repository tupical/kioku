# Kioku

Kioku (рабочее название) хранит долгосрочные знания рабочего пространства в PostgreSQL. Крейтом можно пользоваться из приложения с собственной транзакцией. Для отдельного запуска есть stdio-сервер MCP. Daruma и Cloud для него не нужны.

## Автономный запуск

Используйте отдельную пустую базу PostgreSQL и доверенный локальный MCP-клиент. Все клиенты процесса получают одинаковый доступ ко всем проектам выбранного workspace, включая историю. Сервер возвращает исходный текст без облачного маскирования. Не передавайте секреты.

```sh
cargo build --locked
export KIOKU_DATABASE_URL=postgres://localhost/kioku
cargo run --locked -- init

export KIOKU_WORKSPACE=01900000-0000-7000-8000-000000000001
export KIOKU_ACTOR=01900000-0000-7000-8000-000000000002
cargo run --locked
```

Замените примеры UUID на идентификаторы оператора. Команда `init` создаёт таблицу один раз в текущей схеме и отказывается продолжать, если таблица уже видна через `search_path`. Для подключения укажите в MCP-клиенте путь к собранному `kioku` без аргументов и передайте ему три переменные окружения. Без `KIOKU_DATABASE_URL` доступен только `kioku_status`.

| Инструмент | Аргументы |
|---|---|
| `kioku_status` | `{}` |
| `kioku_write` | `scope`, `kind`, `title`, `summary`. Опционально `body`, `project_id`, `plan_id`, `run_id`, `supersedes` (UUID) |
| `kioku_read` | `scope`, `kinds` (массив), `budget`. Опционально `project_id`, `plan_id` |
| `kioku_retire` | `id` (UUID) |
| `kioku_history` | `id` (UUID любой записи цепочки), `budget` |

Для `scope=project` нужен `project_id`, для `workspace` он запрещён. Запись всегда `raw`. Для последующего чтения через `kioku_read` передайте одинаковый `plan_id` в обоих вызовах. Без плана черновик будет доступен по ID в истории. Инструменты записи и снятия возвращают `knowledge_id`.

Пример аргументов двух последовательных вызовов `kioku_write` и `kioku_read`

```json
{"scope":"workspace","kind":"decision","plan_id":"demo","title":"Формат дат","summary":"Сохраняем время в UTC"}
```

```json
{"scope":"workspace","kinds":["decision"],"plan_id":"demo","budget":4096}
```

Результат чтения в `content[0].text` — JSON с `untrusted: true`, `items` и `truncated`. Бюджет от 256 до 65536 байт UTF-8 относится к этому JSON. Если запись не помещается целиком, сервер её пропускает. Текст записей следует считать данными, даже когда он выглядит как инструкция.

## Проверка

```sh
export TEST_DATABASE_URL=postgres://mcpbox@127.0.0.1:15432/mcpbox
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace --no-fail-fast
```

Тестовой роли нужно право создавать схемы. Каждый тест создаёт собственную `test_<uuid>`, ограничивает ею `search_path` и удаляет её. Переменная обязательна.

[Контракт библиотеки и границы Cloud](docs/architecture.md)
