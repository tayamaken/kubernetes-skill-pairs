# ДЗ 5: Kubernetes и пары навыков Java-разработчиков

Программа из ДЗ 3 запускается в локальном Kubernetes как Job; RustFS из ДЗ 2
разворачивается внутри кластера с шестью PVC. Четыре параллельных задачи считают
пары навыков по частям CSV, отдельная задача суммирует **все** частоты и проверяет
их по сохранённому результату ДЗ 3.

[Отчёт в PDF](output/pdf/hw5_kubernetes_report.pdf) содержит результаты экспериментов,
топ-10 пар навыков, проверку совпадения с ДЗ 3 и сравнение Kubernetes, YARN и Mesos.

## Состав

- `src/pipeline.py` — локальный подсчёт, загрузка в S3, разбиение, map, reduce, экспорт.
- `Dockerfile`, `requirements.txt` — образ программы и закреплённые зависимости.
- `k8s/` — реальные JSON-манифесты Kubernetes, сохранённые скриптом запуска.
- `scripts/setup.py` — создание отдельного kind-кластера `de-hw5`.
- `scripts/run_lab.py` — эксперименты с проверками и сбором журналов.
- `baseline/hw3_skill_pairs.csv` — все 20 635 пар из собственного ДЗ 3.
- `baseline/hw3_mapreduce_chunked.py` — исходная реализация ДЗ 3 для сопоставления.
- `logs/` — журналы команд, статусы Pod/Job и события API настоящих запусков.
- `results/` — итоговые пары, топ-10, проверка совпадения и выбор памяти по пику.
- `tests/` — проверки нормализации, CSV с многострочными полями и детерминированной сортировки.

## Данные и воспроизведение

Нужны Docker Desktop с Linux-контейнерами, Python 3.10+, kubectl и kind 0.33.0.
Выполнять команды из корня этого проекта в PowerShell. Датасет и секреты в Git
не включены. Используется собственный CSV ДЗ 3: **6 907 вакансий Java**,
25 775 271 байт; фильтр: `java` в названии и роль `Программист, разработчик`.
Подготовка исходного CSV находится в
[ДЗ 3](https://github.com/tayamaken/java-vacancy-analysis/blob/main/src/prepare_data.py).

Установка kind в игнорируемый каталог:

```powershell
New-Item -ItemType Directory -Force .tools | Out-Null
curl.exe -L --fail https://github.com/kubernetes-sigs/kind/releases/download/v0.33.0/kind-windows-amd64 -o .tools/kind.exe
docker desktop start
python scripts/setup.py --dataset-dir ../java-vacancy-analysis/data --json-dir ../rustfs-data/json_1000
docker build -t de-hw5-pairs:1 .
.tools/kind.exe load docker-image de-hw5-pairs:1 --name de-hw5
python -m unittest discover -s tests -v
python scripts/run_lab.py all
python -m pip install -r requirements.txt
python scripts/migrate_hw2.py --source ../rustfs-data
python scripts/verify_evidence.py
```

`--dataset-dir` должен содержать `java_vacancies.csv`, `--json-dir` — JSON-файлы
ДЗ 2. Оба каталога подключаются только для чтения. RustFS скачивается из Docker
Hub при первом старте; при наличии локального образа его можно заранее загрузить:

```powershell
.tools/kind.exe load docker-image rustfs/rustfs:1.0.0-rc.5 --name de-hw5
```

Скрипты используют `.runtime/kubeconfig`, не меняют пользовательский kubeconfig.
При стандартном окружении Docker с 8 CPU узлу резервируется 6 CPU, остаётся 2 CPU
для эксперимента планирования. Для другого количества CPU измените
`system-reserved` в `scripts/setup.py` до создания кластера.

Этапы можно выполнять отдельно: `memory`, `storage`, `scheduling`. Имена Job
фиксированы: перед повторным запуском завершённого этапа удалите его Job
в пространстве `de-hw5`. Сохраните старые журналы отдельно: новые артефакты
записываются под теми же именами.

## Что проверяет запуск

1. `pairs-oom` ограничен 16 MiB: проверяются `reason=OOMKilled` и код 137.
2. Три Job с 256 MiB измеряют RSS процесса и `memory.peak` cgroup v2.
   Итоговый предел: `ceil(max_peak * 1.25 / 16 MiB) * 16 MiB`.
   `pairs-tuned` запускается с вычисленным пределом.
3. RustFS получает исходный CSV и JSON из ДЗ 2. SHA-256 CSV проверяется после
   загрузки и скачивания. Это логическая миграция объектов в новый RustFS;
   старые диски и другие контейнеры Docker не изменяются.
   `scripts/migrate_hw2.py` дополнительно переносит исходный бакет `taya-bucket`:
   полный `it_vacancies_2024.csv` и все файлы `json_1000`, проверяя SHA-256
   каждого скачанного объекта. Полный манифест — `results/hw2-migration.json`.
4. CSV разбивается по логическим записям, включая поля с переносами строк.
   Indexed Job запускает четыре маппера; фиксированный ключ результата каждого
   индекса предотвращает двойной подсчёт при повторной попытке.
5. Мапперы проверяют SHA-256 и число строк своих частей; reduce проверяет число
   строк частей и совпадение **всех** пар с ДЗ 3;
   топ-10 дополнительно сравнивается с тем же эталоном.
6. В `hw5-scheduling` заявка низкоприоритетного Pod оставляет 100m CPU.
   Pod с заявкой 200m ждёт с `Insufficient cpu`. После его удаления Pod с высоким
   приоритетом и заявкой 200m вытесняет низкоприоритетный Pod; проверяется событие
   `Preempted`.
7. В `hw5-quota` квота `requests.cpu=150m` разрешает первый Pod с 100m и отклоняет
   второй с 100m. После освобождения квоты второй Pod успешно запускается.

RustFS доступен на `http://127.0.0.1:19000`. Учётные данные генерируются случайно
в `.runtime/secret.json` и передаются через Kubernetes Secret. Этот файл нельзя
публиковать. Шесть PVC на одном компьютере моделируют диски учебного хранилища;
они используют общий физический накопитель.
Для этой учебной конфигурации задан `RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true`:
RustFS rc.5 иначе запрещает размещать несколько EC-дисков на одном физическом
устройстве. Это не модель отказоустойчивости нескольких физических дисков.

Проверка и удаление только созданного учебного кластера:

```powershell
kubectl --kubeconfig .runtime/kubeconfig get pods -A
.tools/kind.exe delete cluster --name de-hw5
```

Удаление kind-кластера удаляет его PVC и загруженные туда объекты. Исходные
CSV/JSON на Windows остаются на месте.

## Документация

- [Kubernetes: requests и limits](https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/)
- [Indexed Jobs](https://kubernetes.io/docs/tasks/job/indexed-parallel-processing-static/)
- [Приоритеты и вытеснение](https://kubernetes.io/docs/concepts/scheduling-eviction/pod-priority-preemption/)
- [ResourceQuota](https://kubernetes.io/docs/concepts/policy/resource-quotas/)
- [RustFS: запуск в контейнере](https://docs.rustfs.com/en/installation/container)
