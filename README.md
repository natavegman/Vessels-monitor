# Vessel Monitor

Скрипт собирает суда по фильтрам [Datalastic](https://datalastic.com/), обогащает данные через **Equasis CLI**, сохраняет отчёты в JSON/CSV и синхронизирует записи с базой судов в **Notion** (с привязкой к базе компаний).

## Требования

- **Python** 3.10+ (рекомендуется актуальная ветка 3.12/3.13).
- **Equasis** — в скрипте ожидается внешняя команда `equasis batch …` (как у внутреннего или коммерческого CLI). **Официального сайта equasis.org с публичной установкой такой утилиты нет** (база открывается через веб; массовая выгрузка может ограничиваться правилами сервиса). Если бинарника нет, поставьте **`equasis.enabled: false`** в `config.yaml` — тогда шаг обогащения подставит заглушки, и Notion всё равно получит список IMO. Путь к CLI: **`equasis.cli_path`** / **`EQUASIS_CLI`**.
- Аккаунт и API-ключ Datalastic.
- Опционально: интеграция Notion (токен и ID баз).

## Установка

```bash
cd "/path/to/Vessels monitor"
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

## Переменные окружения

| Переменная | Обязательность | Описание |
|------------|----------------|----------|
| `DATALASTIC_API_KEY` | Да | Ключ API Datalastic. |
| `NOTION_TOKEN` | Нет | Интеграционный токен Notion. |
| `NOTION_VESSEL_DB_ID` | Нет | ID базы судов. |
| `NOTION_COMPANIES_DB_ID` | Нет | ID базы компаний (для связей и создания компаний). |
| `VESSEL_MONITOR_CONFIG` | Нет | Путь к `config.yaml` (по умолчанию — файл рядом со скриптом). |

### Файл `.env` (рекомендуется)

Скрипт при старте подгружает переменные из **`.env`** в каталоге проекта (рядом с `vessel_monitor.py`). Шаблон — **`.env.example`**:

```bash
cp .env.example .env
# отредактируйте .env и вставьте ключи
```

Файл `.env` перечислен в `.gitignore` и не попадает в репозиторий. Значения из **экспорта в shell** по-прежнему имеют приоритет над `.env`, если вы их задали в той же сессии.

Пример без `.env` (только на время сессии терминала):

```bash
export DATALASTIC_API_KEY="..."
export NOTION_TOKEN="secret_..."
export NOTION_VESSEL_DB_ID="..."
export NOTION_COMPANIES_DB_ID="..."
# export VESSEL_MONITOR_CONFIG="/path/to/config.yaml"
```

## Файл `config.yaml`

Параметры пайплайна (фильтры Datalastic, ключевые слова назначения, таймауты, имена полей Notion, имена выходных файлов) задаются в **`config.yaml`** в корне проекта. Пути к логу и JSON/CSV в конфиге **относительные** — они разрешаются относительно каталога, где лежит сам `config.yaml`.

Секреты (API-ключи, токены Notion) в YAML **не хранятся** — только в переменных окружения.

**Datalastic:** для списка судов по типу нужен эндпоинт **Vessel Finder** — в конфиге по умолчанию `.../api/v0/vessel_find`. Эндпоинт **`/vessel`** предназначен только для одного судна по `imo`, `mmsi` или `uuid`, из‑за неверных параметров он отвечает **400**. Значения `type` и `type_specific` должны совпадать со [списком типов Datalastic](https://datalastic.com/api-reference/) (регистр и пробелы, например `Bulk Carrier`, а не `bulk_carrier`).

Ответ **402** с текстом `Rate Limit` означает ограничение со стороны Datalastic (частота запросов и/или исчерпание месячных кредитов). В `config.yaml` можно увеличить **`sleep_between_filter_requests_seconds`** и параметры **`rate_limit_*`**; если лимит по тарифу — нужен другой план или ожидание обновления квоты.

## Маршруты (Африка → Мед / Суэц): что реально даёт скрипт

Полная логика «судно заходило в Уолфиш-Бей или Кейптаун, затем шло в Лас-Пальмас / Танжер / Альхесирас, либо **не** обходило Африку и шло в Суэц» — это **цепочка портовых заходов во времени**. Один снимок AIS **не доказывает** такую цепочку: нужны **история движения** (`vessel_history`), регулярный опрос или внешние сервисы маршрутов.

Что можно сделать в рамках этого проекта и Datalastic:

1. **`vessel_inradius`** (`datalastic.inradius`) — суда, которые **сейчас** в радиусе порта (UN/LOCODE + радиус в морских милях). Удобно собрать кандидатов у Walvis Bay, Cape Town, Las Palmas, Gibraltar / Tanger Med, Suez. Кредиты списываются **по числу найденных судов**.
2. **`vessel_find`** — широкий список по типу судна (справочник).
3. **`filter_by_destination_keywords` + `use_live_vessel_for_destination`** — после того как есть список IMO, для каждого запрос **`/vessel`** и проверка строки назначения на ключевые слова (Лас-Пальмас, Танжер, Альхесирас, Суэц и т.д.). Это **текущее/заявленное** направление, не гарантия прошлого трека.
4. **Equasis / Notion** — как и раньше: владелец, ISM, инспекции «под лупу» уже **после** сужения списка IMO.

Практическая стратегия: включить **`inradius`** для нужных портов (или по очереди), объединить с **`vessel_find`**, при необходимости включить **live-фильтр по назначению**, затем гонять Equasis. Точную «сначала Африка, потом Мед» без истории AIS скрипт **не восстанавливает** — это отдельная задача (история, BI, ручной отбор).

### Как проверить UN/LOCODE через `port_find` в Datalastic

Это обычный **GET** к API (списывается кредит по числу найденных портов в ответе). Ключ — тот же, что в **`DATALASTIC_API_KEY`** (`.env`).

**1. Уже знаете код из конфига** — проверить, что порт в базе Datalastic совпадает:

```bash
cd "/path/to/Vessels monitor"
set -a && source .env && set +a   # подставит DATALASTIC_API_KEY из .env
curl -sS "https://api.datalastic.com/api/v0/port_find?api-key=${DATALASTIC_API_KEY}&unlocode=NAWVB" | python3 -m json.tool
```

В JSON в **`data`** смотрите поля вроде **`unlocode`**, название порта, координаты — так убеждаетесь, что **NAWVB** — это действительно Walvis Bay, а не другой объект.

**2. Кода нет** — поиск по имени (часто с опечатками и дубликатами, удобно с `fuzzy=1`):

```bash
curl -sS "https://api.datalastic.com/api/v0/port_find?api-key=${DATALASTIC_API_KEY}&name=walvis&fuzzy=1" | python3 -m json.tool
```

Выберите из списка нужный порт и скопируйте его **`unlocode`** в `config.yaml` → `inradius.queries[].port_unlocode`.

**3. Радиус `radius` в `vessel_inradius`** — это **морские мили** от центра, который Datalastic ставит по порту (UN/LOCODE). Меньше радиус — меньше «лишних» судов в зоне, больше — шире охват якорных стоянок и подходов. Подбирайте вручную (например 25–40 NM для крупного порта) и смотрите на количество судов в логе и расход кредитов.

**Документация:** [Datalastic API](https://datalastic.com/api-reference/) — разделы Port Finder и Vessel in radius.

## Запуск

```bash
python3 vessel_monitor.py
```

Логи пишутся в файл из `config.yaml` (по умолчанию **`vessel_monitor.log`**) и дублируются в консоль.

Результаты (имена по умолчанию из `config.yaml`):

- **`vessels_enriched.json`** — метаданные запуска и словарь обогащённых судов.
- **`vessels_enriched.csv`** — выгрузка основных полей (корректное экранирование полей для Excel и т.п.).

## Логика работы

1. **Datalastic** — при **`vessel_find_enabled`** для каждого `vessel_filters` вызывается `vessel_find`; при **`inradius.enabled`** — по списку портов **`vessel_inradius`**. Списки IMO **объединяются** (без дубликатов). Дальше см. раздел «Маршруты» и комментарии в `config.yaml` про `filter_by_destination_keywords` / live `/vessel`.
2. **Equasis** — для списка IMO выполняется `equasis batch /file … /format json`; ответ парсится построчно как JSON.
3. **Файлы** — сохранение JSON и CSV.
4. **Notion** — для каждого судна ищется страница по полю IMO; при отсутствии создаётся новая. Компании (технический/коммерческий менеджер, владелец) ищутся по названию в базе компаний или создаются; в рамках одного запуска имена кэшируются, чтобы снизить число запросов к API.

## Схема Notion

Имена колонок в базе судов задаются в секции **`notion_properties`** в `config.yaml` — они должны совпадать с полями в Notion (в т.ч. опечатка **`Descriprion`** в `description`, если так названо свойство в базе).

**Equasis → Notion:** ответ CLI целиком попадает в объект судна в **`vessels_enriched.json`**. В Notion имя, IMO, тип, год, флаг и связи с компаниями заполняются из типовых полей; **все остальные поля Equasis** (вложенные объекты и списки — в JSON-виде) выводятся в свойство **`Descriprion`** текстовым дампом по алфавиту ключей. Отключить дамп: **`notion.equasis_full_dump_in_description: false`**. Лимит длины: **`notion.description_max_chars`**.

База компаний: имя свойства **title** для поиска/создания компаний задаётся в **`notion.company_name_property`** (по умолчанию `Company Name`).

## Настройка под себя

Редактируйте **`config.yaml`**: фильтры судов, ключевые слова назначения, таймауты, `notion.sleep_seconds`, пути к файлам.

Справочник типов Datalastic: в **`config.yaml`** перечислен блок **`vessel_type_values_reference`** (все значения поля `type`), полный список пар **`type` + `type_specific`** — в файле **`datalastic_vessel_types_catalog.yaml`** (скопируйте нужные строки в **`vessel_filters`**). Каждый элемент **`vessel_filters`** — отдельный запрос к API.

## Git

В репозитории есть **`.gitignore`**: виртуальное окружение, кэш Python, логи, `vessels_enriched.json` / `vessels_enriched.csv`, локальные `.env`.

## Планировщик (cron)

Пример ежедневного запуска в 6:00 (подставьте путь к интерпретатору и каталогу):

```cron
0 6 * * * cd "/path/to/Vessels monitor" && /path/to/.venv/bin/python vessel_monitor.py >> run.log 2>&1
```

## Устранение неполадок

- **`DATALASTIC_API_KEY не задан`** — экспортируйте переменную или заполните `.env`.
- **Ключ засветился** (лог, скрин, URL с `api-key=`) — перевыпустите ключ в кабинете Datalastic и обновите `.env`.
- **`Equasis CLI не найден` / `No such file or directory: 'equasis'`** — установите CLI или укажите полный путь: **`equasis.cli_path`** в `config.yaml` или **`EQUASIS_CLI`** в `.env`. Таймаут: `equasis.batch_timeout_seconds`.
- **Ошибка загрузки конфигурации** — проверьте синтаксис YAML и наличие всех секций в `config.yaml`.
- **Notion** — у интеграции должны быть права на чтение/запись соответствующих баз; при отсутствии `NOTION_COMPANIES_DB_ID` связи с компаниями не заработают.
