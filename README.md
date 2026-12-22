# Рекомендательная система Яндекс Музыки (часть 1: офлайн-рекомендации)

Проект реализует офлайн-пайплайн персональных рекомендаций: подготовка данных → EDA → расчёт рекомендаций (топ популярных, персональные ALS, похожие i2i) → ранжирование → оценка качества. Всё выполняется в ноутбуке `recommendations.ipynb`.

## Содержимое репозитория

```
recommendations.ipynb   # основной ноутбук (этапы 1–3)
requirements.txt        # зависимости
.env.example            # шаблон переменных окружения для доступа к S3
README.md
```

## 1. Клонирование репозитория

```bash
git clone <ссылка-на-ваш-репозиторий>
cd <название-вашего-проекта>
```

## 2. Виртуальное окружение и зависимости

```bash
python3 -m venv env_recsys_start
source env_recsys_start/bin/activate
pip install -r requirements.txt
```

## 3. Данные

Скачайте три исходных parquet-файла в корень репозитория:

```bash
wget https://storage.yandexcloud.net/mle-data/ym/tracks.parquet
wget https://storage.yandexcloud.net/mle-data/ym/catalog_names.parquet
wget https://storage.yandexcloud.net/mle-data/ym/interactions.parquet
```

## 4. Доступ к S3 (Yandex Object Storage)

Промежуточные и итоговые parquet-файлы сохраняются в персональный S3-бакет по путям `recsys/data/` и `recsys/recommendations/`.

Скопируйте шаблон и заполните ключи доступа:

```bash
cp .env.example .env
# отредактируйте .env: S3_BUCKET, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
```

Ноутбук читает эти переменные через `python-dotenv`. Если доступ к S3 не настроен (переменные не заданы), файлы сохраняются **локально** в каталог `recsys/data/` и `recsys/recommendations/` — удобно для отладки.

## 5. Запуск

```bash
jupyter lab --ip=0.0.0.0 --no-browser
```

Откройте `recommendations.ipynb` и выполните все ячейки сверху вниз (**Kernel → Restart & Run All**).

### Переменные окружения (опционально)

| Переменная | Назначение | По умолчанию |
|---|---|---|
| `RAW_DIR` | каталог с исходными `*.parquet` | `.` |
| `S3_ENDPOINT_URL` | endpoint объектного хранилища | `https://storage.yandexcloud.net` |
| `S3_REGION` | регион S3 | `ru-central1` |
| `LOCAL_ROOT` | каталог для локального сохранения (когда S3 не настроен) | `.` |
| `ALS_FACTORS`, `ALS_ITERS` | параметры ALS | `64`, `10` |
| `MAX_EVAL_USERS` | сколько пользователей оценивать (`0` — все) | `100000` |
| `SAMPLE_ROWGROUPS` | читать только N row-group'ов взаимодействий (быстрая проверка) | все |

## 6. Результаты

После выполнения в S3 (или локально) появляются файлы:

```
recsys/data/items.parquet
recsys/data/events.parquet
recsys/recommendations/top_popular.parquet
recsys/recommendations/personal_als.parquet
recsys/recommendations/similar.parquet
recsys/recommendations/recommendations.parquet
```

В ноутбуке также выводятся метрики `recall@N`, `precision@N`, `coverage`, `novelty` для трёх типов рекомендаций (топ популярных, персональные ALS, итоговые после ранжирования).

## Сервис рекомендаций (часть 2)

Сервис (`recommendations_service.py`) и его тесты (`test_service.py`) относятся к следующему этапу проекта и в этой части не реализуются.
