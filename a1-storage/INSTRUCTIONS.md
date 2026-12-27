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
| `notebooks/03_queries_partitioning.ipynb` | написан (B), **на кластере не запускался**: все ячейки прогнаны локально на синтетических данных (Spark 4.0.1, локальные папки вместо HDFS/S3) |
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

Пауза: `docker compose stop` и `docker compose start` (данные HDFS и MinIO сохраняются). **`docker compose down` удаляет контейнеры, а в compose нет volume для данных HDFS и MinIO, поэтому считайте, что данные при этом теряются.** Не делайте `down` между ноутбуками финального прогона.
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

Вывод команд сохраняется в `/data-local` (= `./data` на хосте): из него скрипт строит таблицу блоков (раздел 5.3).

```bash
docker compose exec namenode bash
hdfs dfs -mkdir -p /raw
hdfs dfs -put /data-local/one_month.csv /raw/
hdfs fsck /raw/one_month.csv -files -blocks -locations | tee /data-local/fsck_64m.txt
hdfs dfs -stat "%n size=%b blocksize=%o replication=%r" /raw/one_month.csv
hdfs dfs -D dfs.blocksize=134217728 -put /data-local/one_month.csv /raw/one_month_128m.csv
hdfs fsck /raw/one_month_128m.csv -files -blocks -locations | tee /data-local/fsck_128m.txt
hdfs dfsadmin -report > /data-local/dfsadmin_report.txt      # IP DataNode -> имя узла для таблицы
```

Записать для отчёта: число блоков при 64 и 128 МБ, совпадает ли оно с расчётом `ceil(размер / blocksize)`, на каких DataNode лежат реплики, почему последний блок меньше, почему блок HDFS намного больше блока обычной ФС.

### 5.2 Отказ DataNode

Время обнаружения: `T = 2 * 30 + 10 * 3 = 90 с` (настройки из `config`).
`hdfs fsck /` считает **все** блоки кластера. Если ноутбук 01 уже записал данные, under-replicated будут все блоки, лежавшие на datanode2, и повторная репликация займёт дольше: это нормально, но в отчёте указать, сколько данных было в HDFS (`hdfs dfs -du -s -h /`).

Терминал 1, внутри namenode:

```bash
# контрольная сумма до отказа
hdfs dfs -cat /raw/one_month.csv | md5sum
# лог состояния каждые 10 с (остановить Ctrl+C). Обязательно tee -a: события из терминала 2 дописываются в тот же файл
rm -f /data-local/failure_timeline.log
while true; do date +%T; hdfs dfsadmin -report | grep -E "Live datanodes|Dead datanodes"; \
  hdfs fsck / | grep -iE "under.replicated|over.replicated|missing"; sleep 10; done | tee -a /data-local/failure_timeline.log
```

Терминал 2, на хосте (через минуту после старта лога). Строки `EVENT` пишутся часами контейнера в тот же лог, время запоминать не нужно:

```bash
docker compose stop datanode2
docker compose exec namenode bash -c 'echo "EVENT datanode2 stopped $(date +%T)" >> /data-local/failure_timeline.log'
# ждать: ~90 с до пометки "dead", затем пока under-replicated не станет 0
docker compose exec namenode bash -c "hdfs dfs -cat /raw/one_month.csv | md5sum"   # сумма должна совпасть
docker compose start datanode2
docker compose exec namenode bash -c 'echo "EVENT datanode2 started $(date +%T)" >> /data-local/failure_timeline.log'
# ждать, пока over-replicated не вернётся к 0, затем Ctrl+C в терминале 1
```

**`setrep -w 3`: отдельный опыт, после того как лог остановлен** (если запустить его во время записи лога, фактор 3 исказит under/over-replicated на графике):

```bash
docker compose stop datanode2
# подождать ~90 с, пока узел станет dead (hdfs dfsadmin -report | grep Dead)
docker compose exec namenode hdfs dfs -setrep -w 3 /raw/one_month_128m.csv
# команда ждёт бесконечно: при двух живых узлах третью реплику разместить некуда. Через минуту Ctrl+C, вывод сохранить для отчёта
docker compose exec namenode hdfs dfs -setrep 2 /raw/one_month_128m.csv     # вернуть фактор
docker compose start datanode2
```

### 5.3 Таблица блоков и график отказа

```bash
docker compose exec spark python work/task1_hdfs.py
```

Скрипт (`notebooks/task1_hdfs.py`) читает `data/fsck_64m.txt`, `data/fsck_128m.txt`, `data/dfsadmin_report.txt`, `data/failure_timeline.log` и пишет в `results/`:

| Файл | Что внутри |
|---|---|
| `hdfs_blocks.csv` | каждый блок: длина, число реплик, на каких DataNode |
| `hdfs_blocks_summary.csv` | по файлу: блоков фактически против `ceil(размер / blocksize)`, последний блок, реплик на каждом DataNode |
| `failure_timeline.csv` | каждый замер: секунды от остановки, живые/мёртвые узлы, under/over-replicated |
| `failure_milestones.json` | через сколько секунд узел помечен мёртвым (теория 90 с), появились и исчезли under-replicated, узел вернулся, исчезли over-replicated |
| `chart_failure_timeline.png` | график для отчёта |

Точность моментов около 10 с (шаг лога). Скрипт проверен на тестовых файлах в формате вывода Hadoop 3.x, на настоящем выводе ещё не запускался. Если разбор что-то не найдёт, он об этом напишет; тогда прислать B файл из `data/`. Сами логи (`data/*.txt`, `data/*.log`) в git не идут. Нужное для отчёта уже лежит в `results/`; если нужен сырой лог, скопировать его в `results/`.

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

### Ноутбук 03 (готов, часть B): запросы, партиционирование, уровни ZSTD, числа для 5V

Ноутбук берёт список наборов из `results/results_write.json` (ноутбук 02) и меряет только то, что **сейчас лежит** в HDFS/S3. Он возобновляемый: каждый замер сразу пишется в `results/results_queries.json`, готовое при перезапуске пропускается.

| Раздел | Что делает | Результаты |
|---|---|---|
| 2 | Q1-Q3 для всей матрицы HDFS и сокращённой S3: 1 прогрев + 3 замера, медиана и разброс; объём прочитанного, число задач, файлов и партиций (из REST API Spark UI); проверка, что все форматы дают одинаковые ответы | `results_queries.json` |
| 3-4 | Таблица 7 и графики | `table7.csv`, `table7.md`, `chart_queries_hdfs.png`, `chart_hdfs_vs_s3.png`, `chart_bytes_read_hdfs.png` |
| 5 | Spark UI: CSV против Parquet на Q2/Q3 | `ui_compare.csv`, скриншоты в `results/screens/` |
| 6 | Партиционирование лучшего колоночного формата: без партиций / по дате / по месяцу, в HDFS и S3; плюс «по месяцу, но фильтр только по дате» и «без партиций, отсортировано по времени» (вопрос 16) | `partition_write.json`, `partitioning.csv`, `plans/`, `chart_partitioning.png` |
| 7 | **Индивидуальный вопрос**: Parquet ZSTD уровни 1/3/9, размер, время записи, Q1/Q2 | `zstd_levels.json`, `zstd_levels.csv`, `chart_zstd_levels.png` |
| 8 | Числа для 5V | `fivev_numbers.json` |

Индивидуальный вопрос сделан в 03 (у B), чтобы один ноутбук правил один человек.

**Порядок работы A и B (важно):**

1. A пишет порцию матрицы в 02.
2. B запускает раздел 2 ноутбука 03 (ячейку HDFS, затем S3).
3. Только после этого A удаляет порцию через `drop(...)`. Если набор удалили до замера, 03 выведет его в списке `MISSING`, и его придётся переписать (`REDO` в 02).

**Шаги B на машине финальных замеров:**

1. `git pull`, открыть `work/03_queries_partitioning.ipynb`, запустить раздел 0.
2. Раздел 2: после каждой порции от A, до её удаления.
3. Раздел 5: пока живы `csv_none` и `parquet_zstd`. Открыть http://localhost:4040, сделать скриншоты вкладок SQL / DataFrame и Stages для запросов `UI csv/none Q2` и `UI parquet/zstd Q2` (и Q3), сохранить в `results/screens/`.
4. Разделы 3-4: когда вся матрица измерена.
5. Разделы 6-7: в конце. Им нужно место: примерно 3-4 размера Parquet zstd в HDFS (с репликацией) и 3 в S3. Перед запуском проверить `hdfs_free_gb`, после замеров освободить `drop03('part')` и `drop03('zstd')`.
6. Раздел 8.
7. Очистить выводы ячеек, закоммитить и запушить ноутбук и `results/*`.
8. Если ячейка падает на кластере: сохранить полный текст ошибки и записать проблему и решение в README («Problems and solutions»).

Что увидено в локальном тесте и важно для отчёта:

* В Spark 4.0.1 CSV + zstd не пишется (`CODEC_NOT_AVAILABLE`): это результат N/A.
* ORC не сообщает Spark объём прочитанного (полный скан показал около 0 МБ). Ноутбук это ловит и пишет «not reported», а не ложный ноль.
* При партиционировании по месяцу Q3 обязательно фильтрует и по `pickup_month`, иначе ни одна партиция не отсекается.

**Отчёт и защита (B):** черновики разделов 3, 4 (запросы), 5, 7, 8 лежат в `report_drafts/B_report_sections.md`. Все числа там плейсхолдеры `⟨…⟩` со ссылкой на файл в `results/`: заполнить только реальными замерами, ни одного `⟨…⟩` в итоговом отчёте. Подготовка к вопросам 6-10, 13, 14, 16: `report_drafts/B_defense_ru.md`.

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
