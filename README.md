# goit-de-hw-06

Домашнє завдання зі Spark Streaming: моніторинг IoT-датчиків. Spark читає показники з
Kafka, рахує середні значення у ковзному вікні та записує алерти у вихідний топік.

## Структура

| Файл | Призначення |
|---|---|
| `configs.py` | адреса Kafka та назви топіків |
| `create_topics.py` | створення вхідного та вихідного топіків |
| `sensor_producer.py` | імітація одного датчика, запис у `building_sensors` |
| `spark_alerts.py` | агрегація, визначення алертів, запис у топік алертів |
| `alerts_conditions.csv` | параметри алертів |
| `alerts_consumer.py` | читання топіку алертів та виведення на екран |
| `docker-compose.yml` | локальний Kafka-брокер (KRaft) |

```
sensor_producer.py → alona_building_sensors → spark_alerts.py → alona_alerts → alerts_consumer.py
                                                    ↑
                                         alerts_conditions.csv
```

## Запуск

Потрібні Python 3, Java 17 (`java -version`) та Docker.
Якщо Java не знаходиться, задайте `JAVA_HOME` — шлях до JDK 17. Наприклад, для JDK,
розпакованого в `.venv/jdk` цього проєкту (macOS), у терміналі зі Spark:

```
export JAVA_HOME="$PWD/.venv/jdk/jdk-17.0.21+9/Contents/Home"
```

```
docker compose up -d
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python create_topics.py
```

Одразу після `docker compose up -d` брокеру потрібно кілька секунд на запуск.

Далі кожен скрипт запускається в окремому терміналі (з активованим `.venv`):

```
python spark_alerts.py       # термінал 1
python alerts_consumer.py    # термінал 2
python sensor_producer.py    # термінал 3 — перший датчик
python sensor_producer.py    # термінал 4 — другий датчик
```

Датчики запускайте після появи рядка `Читаю ...` у терміналі 1: Spark читає лише нові
повідомлення. Під час першого запуску Spark завантажує Kafka-конектор (потрібен інтернет).
Перші алерти з'являються приблизно за хвилину.

Зупинка скриптів — `Ctrl+C`, зупинка Kafka — `docker compose down`.
Префікс топіків змінюється через змінну `MY_NAME`.

## Виконання завдання

1. **Генерація даних.** Кожен запуск `sensor_producer.py` — окремий датчик з постійним
   ID, який кожні 2 секунди надсилає `id`, `temperature`, `humidity`, `timestamp` (UTC).
   Температура (21–49) та вологість (20–80) плавно коливаються з випадковим шумом
   (періоди 4 та 5 хвилин), тому середні значення періодично виходять за межі алертів.
2. **Агрегація.** Sliding window довжиною 1 хвилина з кроком 30 секунд та watermark
   10 секунд; для кожного вікна рахуються середні температура та вологість по всіх
   датчиках. Режим `append`: вікно видається один раз, після його закриття.
3. **Параметри алертів** читаються з `alerts_conditions.csv` під час запуску. Щоб
   змінити критерії, достатньо відредагувати файл і перезапустити Spark.
4. **Визначення алертів.** Cross join середніх значень з умовами та фільтрація:
   середнє має бути в межах `min`–`max` (включно); `-999` означає, що межа не
   використовується.
5. **Запис у Kafka.** Алерти записуються в `alona_alerts` у форматі JSON (ключ — код
   алерту) та дублюються на екран:

```json
{"window":{"start":"2026-11-26T13:04:00.000Z","end":"2026-11-26T13:05:00.000Z"},"t_avg":42.83,"h_avg":36.67,"code":"104","message":"It's too hot","timestamp":"2026-11-26T13:05:11.072Z"}
```

## Скриншоти

### 1. Два датчики, що працюють одночасно

Два запуски `sensor_producer.py` (ID 7827 та 2246) надсилають дані в
`alona_building_sensors`.

![1_sensors_1](screenshots/1_sensors_1.png)

![1_sensors_2](screenshots/1_sensors_2.png)

### 2. Spark: умови алертів, середні значення та відфільтровані алерти

![2_spark_alerts](screenshots/2_spark_alerts.png)

### 3. Алерти, отримані з вихідного топіку `alona_alerts`

![3_alerts_topic](screenshots/3_alerts_topic.png)
