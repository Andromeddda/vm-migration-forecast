# Архив выгрузки Google Cluster 2019

В архиве находятся HTTP-загрузчик, инструменты для совместной загрузки и
историческая документация. Ноутбуки работают с уже скачанными Parquet.

## Открыть инструкции

- [Выгрузить и проверить архив](docs/HTTP_EXTRACTION.md)
- [Продолжить выгрузку на двух машинах](docs/HTTP_PEER.md)
- [Посмотреть проверки основной выгрузки](docs/HTTP_EXTRACTION_VALIDATION.md)
- [Посмотреть проверки совместной выгрузки](docs/HTTP_PEER_VALIDATION.md)

## Запустить архивные проверки

Из корня репозитория после установки архивных зависимостей в `.venv-http`:

```sh
uv pip install --python .venv-http/bin/python pytest==8.3.3
PYTHONPATH="$PWD/research/src" .venv-http/bin/python -m pytest \
  research/archive/google2019-extraction/tests
```

Загрузчик и peer используют собственный список зависимостей. Команда
`prepare` и её проверка используют лабораторный `vmforecast` для записи
старого формата workload. В ноутбуке 02 подготовка выполняется напрямую
из Parquet.
