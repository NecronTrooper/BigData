# Инструкция по выполнению Practical Assignment 1

Рабочая инструкция для двоих участников. Подробности задания в PDF, здесь только порядок действий и команды.
Вариант: **3** (Yellow Taxi 2024, янв-дек). Командная работа разрешена преподавателем. Вариант задаётся в `VARIANT` в ноутбуке 01 (уже `3`).

Параметры варианта 3: Q2 = `tip_amount`, Q3 = 13.05-19.05, мелких файлов 8000 (месяц май: в него попадает интервал Q3 13.05-19.05), компактизация до 128 МБ, индивидуальный вопрос: размер и время записи Parquet при уровнях ZSTD 1/3/9 (`parquet.compression.codec.zstd.level`).

## 0. Текущее состояние

| Что | Статус |
|---|---|
| `docker-compose.yaml`, `config` | готовы (по листингам 3-4 из PDF), в compose добавлен проброс `./results` |
| Образы Docker | `minio` скачан; `apache/hadoop:3.4.1` и `pyspark-notebook` нужно докачать (раздел 2) |
| `notebooks/01_prepare_data.ipynb` | написан, **ещё ни разу не запускался** (проверен только синтаксис) |
| `notebooks/02_write_matrix.ipynb` + `notebooks/common.py` | написаны, **не запускались** (логика цикла записи проверена на заглушках, графики на вымышленных данных) |
| `notebooks/04_small_files.ipynb` | написан, **не запускался** (формулы NameNode проверены на примере 10 из PDF, график на вымышленных данных) |
| `notebooks/03` | не написан (часть B) |
| Эксперименты задания 1 (HDFS) | не выполнены |

## 1. Требования к машине

- Docker Desktop (Windows, WSL2), Compose v2.
- RAM 16 ГБ, свободный диск 40 ГБ. Docker Desktop по умолчанию получает около 8 ГБ памяти.
- Для финальных замеров закрыть тяжёлые программы (браузер, Discord и т.д.), иначе компьютер будет зависать и времена исказятся.
- Если контейнеры падают по памяти: создать `%UserProfile%\.wslconfig` с

  ```ini
  [wsl2]
  memory=10GB
  ```

  затем `wsl --shutdown` и перезапустить Docker Desktop. Альтернатива: убрать `datanode3` из compose (разрешено заданием: 2-3 DataNode).

## 2. Образы Docker (нестабильный интернет)

```bash
cd a1-storage
docker compose pull
docker images | grep -E "hadoop|minio|pyspark"     # PowerShell: docker images | Select-String "hadoop|minio|pyspark"
```

Нужны три образа: `apache/hadoop:3.4.1`, `cgr.dev/chainguard/minio:latest`, `quay.io/jupyter/pyspark-notebook:latest` (около 4 ГБ).
Уже скачанные слои сохраняются, поэтому при обрыве просто повторить команду. Скачивать по одному надёжнее, чем всё сразу:

```bash
docker pull apache/hadoop:3.4.1
docker pull quay.io/jupyter/pyspark-notebook:latest
```

Если у одного из вас интернет лучше, передать образы файлом:

```bash
docker save -o pyspark.tar quay.io/jupyter/pyspark-notebook:latest     # где скачано
docker load -i pyspark.tar                                             # где нужно
```

## 3. Запуск окружения

```bash
docker compose up -d
docker compose ps
docker compose exec namenode hdfs dfsadmin -report
```

Токен Jupyter: `docker compose logs spark` и найти строку со ссылкой `...?token=...`
(в PowerShell: `docker compose logs spark | Select-String token`).

| Сервис | Адрес |
|---|---|
| NameNode UI | http://localhost:9870 (вкладка Datanodes: должно быть 3 живых узла) |
| MinIO консоль | http://localhost:9001 (`minioadmin` / `minioadmin123`) |
| Jupyter Lab | http://localhost:8888 |
| Spark UI | http://localhost:4040 (виден, пока выполняется задача) |

Остановка: `docker compose down` (данные сохраняются), `docker compose down -v` (удалить всё).
Любую ошибку запуска и её решение записывать в раздел «Problems and solutions» в README: он оценивается.

## 4. Ноутбук 01: подготовка данных

1. Открыть в Jupyter `work/01_prepare_data.ipynb`.
2. Первая ячейка: проверить `VARIANT`.
3. **Раздел A** (скачивание, схемы, качество данных, `one_month.csv`) нужен только Spark-контейнер. Скачивание докачивается после обрыва, можно запускать повторно.
4. **Раздел B** (запись в HDFS, базовый CSV, бакет MinIO) требует работающих HDFS и MinIO.
5. Результаты: `results/variant_config.json`, `schema.json`, `schema_diff.json`, `veracity.json`, `baseline.json`; в HDFS `/stage/clean` и `/bench/csv_none`; на диске `data/one_month.csv`.
6. Проверить, что базовый CSV попал в диапазон 1-5 ГБ (ноутбук сам напишет предупреждение). Если нет, согласовать с преподавателем.

Первый запуск Spark скачивает jar-файлы `spark-avro` и `hadoop-aws` из Maven, для этого нужен интернет.

## 5. Задание 1: эксперименты с HDFS

Файл `data/one_month.csv` (из ноутбука 01) виден NameNode как `/data-local/one_month.csv`.

### 5.1 Блоки и реплики

```bash
docker compose exec namenode bash
hdfs dfs -mkdir -p /raw
hdfs dfs -put /data-local/one_month.csv /raw/
hdfs fsck /raw/one_month.csv -files -blocks -locations
hdfs dfs -stat "%n size=%b blocksize=%o replication=%r" /raw/one_month.csv
hdfs dfs -D dfs.blocksize=134217728 -put /data-local/one_month.csv /raw/one_month_128m.csv
hdfs fsck /raw/one_month_128m.csv -files -blocks
```

Записать для отчёта: число блоков при 64 и 128 МБ, совпадает ли оно с расчётом `ceil(размер / blocksize)`, на каких DataNode лежат реплики, почему последний блок меньше, почему блок HDFS намного больше блока обычной ФС.

### 5.2 Отказ DataNode

Время обнаружения: `T = 2 * 30 + 10 * 3 = 90 с` (настройки из `config`).

```bash
# внутри namenode: контрольная сумма до отказа
hdfs dfs -cat /raw/one_month.csv | md5sum
# лог состояния каждые 10 с (остановить Ctrl+C):
while true; do date +%T; hdfs dfsadmin -report | grep -E "Live datanodes|Dead datanodes"; \
  hdfs fsck / | grep -iE "under.replicated|over.replicated|missing"; sleep 10; done | tee /data-local/failure_timeline.log
```

В другом терминале на хосте:

```bash
docker compose stop datanode2          # запомнить время
# ждать ~90 с и дальше, пока under-replicated не станет 0
docker compose exec namenode bash -c "hdfs dfs -cat /raw/one_month.csv | md5sum"   # сумма должна совпасть
docker compose start datanode2         # вернуть узел; дальше смотреть over-replicated
```

Отдельно, пока узел остановлен: `hdfs dfs -setrep -w 3 /raw/one_month.csv`. Команда ожидаемо будет ждать и не завершится, потому что при двух живых узлах третью реплику разместить некуда. Прервать Ctrl+C и объяснить в отчёте.

Лог `data/failure_timeline.log` скопировать в `results/` и построить график: узел остановлен, помечен мёртвым, появились under-replicated, репликация завершена, узел вернулся, over-replicated убраны.

## 6. Ноутбуки 02-04

### Ноутбук 02 (готов): матрица формат x кодек

Запускать после раздела B ноутбука 01. Ячейки по порядку:

1. Сессия Spark и запись окружения в `results/environment.json`. Поля `FILL_IN` (модель CPU, RAM и тип диска хозяйской машины, лимит памяти Docker, число DataNode) заполнить вручную: изнутри контейнера их не видно.
2. Матрица. HDFS: 5 форматов x 4 кодека (zstd для CSV и JSON включён специально: неподдерживаемое станет результатом `n/a` с текстом ошибки). S3: сокращённая матрица (CSV none, Parquet snappy/zstd, ORC zstd, Avro snappy).
3. Цикл записи **возобновляемый**: каждый результат сразу сохраняется в `results/results_write.json`, готовые комбинации пропускаются. Если HDFS заполнен, цикл останавливается сам (`STOP`), ничего не записывая как `n/a`. Тогда: измерить запросы в ноутбуке 03, удалить измеренное через `drop(...)` (последняя ячейка), запустить цикл заново.
4. Итоговая таблица `results/matrix_summary.csv` и три графика: `chart_size_hdfs.png`, `chart_ratio_hdfs.png`, `chart_write_hdfs.png`.

Пути результатов (контракт с ноутбуком 03): `hdfs://namenode:8020/bench/<fmt>_<codec>` и `s3a://bench/<fmt>_<codec>`. Базовый `csv/none` берётся из ноутбука 01, повторно не пишется.
Время записи включает чтение очищенного Parquet. Эта постоянная часть измеряется отдельно (`noop`) и показана в таблице как `write_net_s`.

### Ноутбук 04 (готов): мелкие файлы и компактизация

Запускать после ноутбука 01 (нужен `/stage/clean`). Месяц и число файлов берутся из `results/variant_config.json` (вариант 3: май, 8000 файлов, цель 128 МБ). Всё выполняется дважды: HDFS и S3. Каждая стадия сохраняется в `results/small_files_<hdfs|s3>.json`, готовые стадии при перезапуске пропускаются. Запись 8000 объектов в S3 самая медленная часть всего задания.
В конце: таблица `small_files_summary.csv`, график `chart_small_files.png`, расчёт нагрузки на NameNode, сравнение `coalesce` и `repartition`. Скриншоты Spark UI для Q1 до и после компактизации делаются вручную (инструкция в ноутбуке).

### Ноутбук 03 (ещё не написан, часть B)


| Ноутбук | Содержание |
|---|---|
| 03 | Q1-Q3 для всех комбинаций (HDFS и S3), партиции по дате и по месяцу, планы запросов, скриншоты Spark UI |

### Правила замеров (оцениваются, 25% веса)

- 1 прогрев + минимум 3 замера, в отчёт медиана и разброс.
- Перед каждым прогоном `spark.catalog.clearCache()` и пересоздание DataFrame.
- Для CSV и JSON всегда явная схема из `results/schema.json`.
- Записать конфигурацию машины, версии Spark и Hadoop, число ядер. Кэш страниц ОС ускоряет повторные чтения: описать как ограничение.
- Финальные замеры делает один человек на одной машине, в это время никто не запускает другие тяжёлые задачи.

### Место на диске

Каждый байт в HDFS хранится 2 раза. Матрица (особенно JSON и CSV без сжатия) может не поместиться в доступные 40 ГБ. Перед каждой записью проверять `hdfs_free_gb()` (определена в ноутбуке 01) и удалять уже измеренные наборы:
`hdfs dfs -rm -r -skipTrash /bench/<имя>`. Это оценка, а не измерение: реальные размеры станут известны после первого прогона.

## 7. Разделение работы

| | Человек A | Человек B |
|---|---|---|
| Задания | 1, 2, 4 | 3, 5 и индивидуальный вопрос |
| Ноутбуки | 01, 02, 04 | 03 |
| Вопросы для защиты | 1-5, 11, 12, 15, 17 | 6-10, 13, 14, 16 |

B может писать код бенчмарка на образце, пока A делает матрицу.

### Работа с git

- В репозиторий **идёт**: `docker-compose.yaml`, `config`, ноутбуки, `results/` (сырые измерения JSON/CSV/log и PNG-графики), отчёт, README, `AI_DECLARATION.md`.
- В репозиторий **не идёт** (см. `.gitignore`): всё содержимое `data/` (исходные Parquet и CSV), архивы образов `*.tar`, недокачанные `*.part`, `.ipynb_checkpoints/`, служебные папки `.claude/` и `.omc/`.
- Один ноутбук редактирует один человек (01, 02, 04 у A, 03 у B), тогда конфликтов в `.ipynb` не будет.
- Перед коммитом очистить выводы ячеек (Jupyter: Edit, Clear Outputs of All Cells), иначе дифф ноутбука огромный. Можно поставить `pip install nbstripout` и выполнить `nbstripout --install` в репозитории: выводы будут убираться автоматически.
- Перед началом работы `git pull`, после неё сразу `git commit` и `git push`. Файлы `results/*.json` с измерениями коммитить сразу после финального прогона, чтобы второй участник мог строить графики.
- Перевод строк: `.gitattributes` держит `config` и `*.yaml` в LF, иначе значения в `config` на Windows получат лишний `\r` внутри контейнера.

## 8. Что сдавать

- Репозиторий `a1-storage-<фамилия>/`: `docker-compose.yaml`, `config`, 4 ноутбука, `results/` (сырые JSON/CSV и PNG-графики), `report.pdf` (10-15 страниц), `AI_DECLARATION.md`, `README.md` (воспроизведение с нуля).
- В отчёте: таблица формат x кодек для HDFS и S3 (размер, коэффициент сжатия, запись, Q1-Q3), минимум 3 графика, таблица партиционирования с фрагментами планов, таблица до/после для мелких файлов, 5V-анализ с обоснованием схемы хранения.
- Все числа только из реальных измерений. Использование AI раскрыть в `AI_DECLARATION.md`.

## 9. Частые проблемы

| Симптом | Что делать |
|---|---|
| `docker pull` падает с `TLS handshake timeout` или `no such host` | Нестабильная сеть. Повторить, скачивать по одному образу, или передать образ через `docker save` и `docker load` |
| Контейнеры убиваются, компьютер виснет | Недостаточно памяти: закрыть программы, поднять лимит WSL2 (раздел 1) или убрать `datanode3` |
| В NameNode UI меньше 3 DataNode | Подождать 30-60 с, проверить `docker compose ps` и `docker compose logs datanode1` |
| `assert hv == hadoop_aws` в ноутбуке | Версия `hadoop_aws` в ячейке должна совпадать с напечатанной версией Hadoop |
| Нет места в HDFS | Удалить измеренные наборы (раздел 6) |
| `one_month.csv` меньше 300 МБ | Взять другой месяц (`small_files_month` в первой ячейке ноутбука 01) |
