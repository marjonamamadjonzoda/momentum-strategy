
# Архитектура Momentum Strategy Service

## 1. Контекстная диаграмма

```mermaid
flowchart TB
    Developer["Разработчик"]
    Platform["Преподавательская платформа"]
    Service["Momentum Strategy Service"]
    Kafka["Kafka Broker"]
    Market["Поток рыночных данных"]

    Developer --> Platform
    Platform <-->|Регистрация и взаимодействие| Service
    Market --> Kafka
    Kafka -->|market.candle.closed| Service
    Service -->|Статус и результаты| Platform
```

## 2. Компонентная диаграмма

```mermaid
flowchart TB
    API["FastAPI Application"]
    Config["Configuration"]
    Registration["Registration Service"]
    Consumer["Kafka Consumer"]
    Models["Message Models"]
    Strategy["Momentum Strategy"]
    Logger["Structured Logging"]
    Health["Health Check"]

    API --> Config
    API --> Registration
    API --> Health
    Consumer --> Models
    Consumer --> Strategy
    Registration --> Logger
    Consumer --> Logger
    Health --> Logger
```

## 3. Основные компоненты

| Компонент | Назначение |
|---|---|
| FastAPI | HTTP API сервиса |
| Configuration | Настройки через переменные окружения |
| Registration Service | Регистрация сервиса на платформе |
| Kafka Consumer | Получение сообщений Kafka |
| Message Models | Проверка структуры сообщений |
| Momentum Strategy | Анализ рыночных данных |
| Structured Logging | Запись событий и ошибок |
| Health Check | Проверка состояния сервиса |
