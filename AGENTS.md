# Kioku

Начни с README.md и docs/architecture.md. Kioku владеет SQL для workspace_live_knowledge.
Cloud отвечает за доступ, аудит, доставку и миграции cloud-auth. Сохраняй возможность
запуска без Daruma. В библиотеке используй соединение и транзакцию вызывающего.
В stdout автономного процесса допустим только MCP.

В одном дереве один писатель. Сохраняй чужие изменения. Не записывай секреты,
настройки машины и тексты знаний в логи или Git. Тесты запускай с TEST_DATABASE_URL,
только в собственной временной схеме на тест. Не меняй public и чужие схемы.

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace --no-fail-fast
```
