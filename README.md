# Momentum Strategy Service

Сервис торговой стратегии на основе подхода Momentum.  
Первая версия — архитектурный каркас с HTTP API и проверкой состояния.

 
**Проектный документ:** [docs/project-description.md](docs/project-description.md)  
**Выбранная стратегия:** Momentum (анализ устойчивого движения цены актива)

---

## Требования к окружению

- Python 3.11+
- Docker (для запуска без среды разработки)
- (опционально) VS Code + расширение Python

---

## Сборка и запуск без среды разработки (Docker)

```bash
# 1. Собрать образ
docker build -t momentum-strategy .

# 2. Запустить контейнер
docker run -p 8000:8000 momentum-strategy

# 3. Проверить
curl http://localhost:8000/health