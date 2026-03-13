# ML Pipeline Testing Solution

## Описание
Комплексное решение для тестирования ML-пайплайна сезонного обновления модели.

## Архитектура

### Компоненты системы

| Компонент | Технология | Назначение |
|-----------|------------|------------|
| **Orchestrator** | Apache Airflow 2.9.0 | Управление ML-пайплайном |
| **База данных** | PostgreSQL 13 | Метаданные Airflow |
| **Inference Service** | FastAPI | Сервис предсказаний |
| **Test Framework** | pytest | Автотесты для API Airflow |
| **Load Testing** | Locust | Нагрузочное тестирование |

### Структура DAG

`Check Window → Load Data → Validate Data → Train Model → Validate Quality → Deploy`

**Бизнес-логика:**
- Обновление модели только **весной** (март-май)
- Запуск пайплайна только в **нечетные часы** (01, 03, 05... 23)
- Прогрузка истории возможна только с 25 февраля

## Быстрый старт

### Предварительные требования
- Docker 20.10+
- Docker Compose 2.0+

### Запуск

```bash

# Запустить все сервисы
docker-compose up -d

# Проверить статус
docker-compose ps

# Посмотреть логи
docker-compose logs -f