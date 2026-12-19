# OmniStock

[English](../README.md) | [Русский](README.ru.md) | **Қазақша**

Бір тауарды бір мезгілде Kaspi-де, өз сайтында және офлайн кассада (POS) сататын дүкенге арналған тапсырыстар мен қойма қалдықтары жүйесі.

Басты ереже: **қоймада бардан артық ешқашан сатпау**. Барлық арналардан тапсырыстар бірден келсе де, сервистер құласа да, хабарламалар қайталанса немесе ретсіз келсе де, бұл ереже бұзылмайды.

Жоба нақты өнім ретінде жасалған, одан бірнеше арнамен сататын дүкендерге арналған SaaS өсіп шығуы мүмкін. Сонымен қатар ол Data-Intensive Applications курсының барлық тақырыбын іс жүзінде көрсетеді.

![architecture](architecture.png)

## Мазмұны

- [Жылдам бастау](#жылдам-бастау)
- [Веб-консоль](#веб-консоль)
- [Істен шығу сценарийлері](#істен-шығу-сценарийлері)
- [Жүктеме тесттері](#жүктеме-тесттері)
- [Сервистер](#сервистер)
- [Курс тақырыптары кодта](#курс-тақырыптары-кодта)
- [Өлшенген нәтижелер](#өлшенген-нәтижелер)
- [Репозиторий құрылымы](#репозиторий-құрылымы)
- [Архитектуралық шешімдер](#архитектуралық-шешімдер)
- [Басқа құжаттар](#басқа-құжаттар)

## Жылдам бастау

Тек Docker Desktop (Docker-ге кемінде 6 GB RAM) және ОЖ-да бар қабықша керек. Go 1.27 тек тесттер үшін қажет.

|  | Windows: cmd / PowerShell 5 | macOS (zsh) / Linux (bash) |
|---|---|---|
| Құрастыру, іске қосу, 14 тауар толтыру, консольді ашу | `start.cmd` | `./start.sh` |
| Қадамдық демо (`-NoPause`, `-From 5`) | `scripts\run.cmd demo` | `./scripts/run.sh demo` |
| Ақау сценарийі (тізім: `scripts\run.cmd` аргументсіз) | `scripts\run.cmd chaos\leader-failover` | `./scripts/run.sh chaos/leader-failover` |

PowerShell-де `.\start.cmd` деп жазыңыз. Алғашқы құрастыру 3-5 мин (24 контейнер). Консоль: **http://localhost:8090**. `scripts/run.sh` сол PowerShell скрипттерін шағын контейнерде іске қосады, басқа ештеңе орнатудың қажеті жоқ.

| Команда | Не істейді |
|---|---|
| `docker compose logs -f order-service` | сага логтары: `[PRODUCED]`, `[CONSUMED]`, `[SAGA]` |
| `docker compose --profile tools up -d kafka-ui` | қосымша Kafka UI :8080-де (әдепкіде іске қосылмайды, бұл ауыр JVM) |
| `docker compose down -v` | тоқтатып, барлық деректі өшіру |

Бос тұрғанда стек шамамен 0.25 CPU ядросын және 2 GB-тан аз RAM алады (баптауға дейін: 2 ядро, 2.9 GB): health checks тек контейнер іске қосылғанда жиі жүреді, Kafka жеңіл JVM-де жұмыс істейді, outbox relay үнемі сұраудың орнына PostgreSQL `NOTIFY` арқылы оянады.

## Веб-консоль

http://localhost:8090, `console` сервисі. Сыртқы тәуелділігі жоқ, интернетсіз жұмыс істейді. Интерфейс ағылшын, орыс және қазақ тілдерінде (`?lang=ru`, `?lang=kk`), жарық және қараңғы тақырып бар. 1, 2, 3 пернелері беттерді ауыстырады.

| Бет | Не көрінеді |
|---|---|
| **Тірі ағын** | Сервистер мен Kafka топиктері. Әр нақты оқиға сызба бойымен жылжиды. Сценарий батырмалары: тапсырыс, картадан бас тарту, Kaspi вебхугі 5 рет, жаппай сату, қойманы толықтыру, Kaspi істен шығуы және DLQ. Соңғы тапсырыс үшін: нақты уақыты бар қадамдық тізбек сызбасы (сатып алушы тек бірінші жауапты күтеді, қалғаны Kafka арқылы жүреді), мәртебе тарихы, PostgreSQL, MongoDB және Kaspi-дегі қалдық. Сервисті басса, оның API-і ашылады. |
| **API** | 37 эндпоинттің OpenAPI 3 анықтамасы ([`openapi.json`](../services/console/web/static/openapi.json)). Әрқайсысы үшін: ішінде не болады, қандай оқиғалар жарияланады, сұраныс формасы, тақырыптары бар жауап, сұраныстан кейінгі Kafka оқиғалары және дайын `curl`. |
| **Кластер** | Партиция көшбасшылары мен ISR бар Kafka брокерлері, inventory көшбасшысы және fencing token (тоқтату батырмасы), PostgreSQL репликациясы, MongoDB replica set, circuit breakers, төлем бас тарту баптаулары, қалдықтар мен көшірмелері, шард картасы, ROLLUP статистикасы. |

Тікелей сілтемелер: `http://localhost:8090/#api`, `#cluster`.

## Істен шығу сценарийлері

Әр скрипт өз бетінше жұмыс істейді, шамамен бір минут жүреді. Іске қосу: `scripts\run.cmd chaos\<атауы>` (Windows) немесе `./scripts/run.sh chaos/<атауы>` (macOS, Linux).

| Скрипт | Нені көрсетеді |
|---|---|
| `scripts/chaos/kafka-broker-down.ps1` | 1 брокер құлады: жазу жалғасады. 2 құлады: Kafka жазудан бас тартады, оқиғалар outbox-та күтіп, қалпына келгенде жетеді. |
| `scripts/chaos/leader-failover.ps1` | etcd жаңа көшбасшыны шамамен 3 c ішінде сайлайды. Тоқтап қалған ескі көшбасшыны дерекқор қабылдамайды (fencing token). |
| `scripts/chaos/mongo-failover.ps1` | MongoDB primary-ді `docker kill`: жаңа primary шамамен 10 c ішінде, каталог жұмысын жалғастырады. |
| `scripts/chaos/replica-lag.ps1` | реплика 5 c кешігеді: eventual оқу тапсырысты көрмейді, read-your-writes (WAL LSN бойынша) көреді. |
| `scripts/chaos/sync-replication.ps1` | синхронды репликация: реплика құлады, COMMIT бұғатталады (CAP іс жүзінде). |
| `scripts/chaos/marketplace-outage.ps1` | Kaspi қолжетімсіз: jitter-мен retry, breaker OPEN, DLQ, қайта жіберу. |
| `scripts/chaos/late-payment.ps1` | payment-service жұмыс істемейді, бронь мерзімі өтеді, тапсырыс болдырылмайды, кеш келген төлем қайтарылады. |
| `scripts/chaos/consumer-down.ps1` | consumer тоқтатылды, Kafka lag өседі, қосылғаннан кейін оқып бітіреді, ештеңе жоғалмайды. |

## Жүктеме тесттері

k6 Docker ішінде іске қосылады, ештеңе орнатудың қажеті жоқ.

```powershell
make race MODE=naive    # жаңартулар жоғалатын касса жарысы
make race MODE=atomic   # сол жарыс, артық сату жоқ
make flash              # 1000 сатып алушы, 50 дана, бүкіл сага арқылы
```

## Сервистер

| Сервис | Міндеті | Сақтау орны | Хост порты |
|---|---|---|---|
| **order-service** | барлық арналардан тапсырыс қабылдайды, сагамен басқарады, идемпотенттілік | PostgreSQL primary `:5441` + реплика `:5446` | 8081 |
| **inventory-service ×2** | тауарлар мен қалдықтар, брондар, gRPC, брон мерзімін өткізу (тек көшбасшы) | PostgreSQL, 2 шард `:5443`, `:5444` | 8082, 8083 (gRPC 9191, 9192) |
| **payment-service** | төлем провайдерінің имитациясы, қос жазбалы ledger, қайтарулар | PostgreSQL `:5445` | 8084 |
| **catalog-service** | оқуға арналған CQRS моделі: іздеу, сүзгілер, фасеттер | MongoDB replica set ×3 `:27021-27023` | 8085 |
| **channel-sync-service** | қалдықты маркетплейстерге таратады, Kaspi вебхуктерін қабылдайды | күйсіз | 8086 |
| **marketplace-mock** | Kaspi мен сайттың орнындағы үлгі: ұсыныстар API, істен шығу, қайталанған вебхуктар | жадта | 8087 |
| **console** | веб-консоль: Kafka тірі ағыны (SSE), OpenAPI, кластер күйі | жоқ | 8090 |
| Kafka ×3 (KRaft) | оқиғалар шинасы | лог | 29092-29094 |
| etcd ×3 | консенсус: көшбасшы сайлау, fencing | Raft логы | 2379 |
| Kafka UI (қосымша, `--profile tools`) | топиктер, партициялар, consumer lag | жоқ | 8080 |

Әр сервис — өз `go.mod`, `Dockerfile`, `.dockerignore` және `.gitignore` файлдары бар жеке Go модулі. Сервистер арасында ортақ код жоқ: әр сервис өз көшірмесін `internal/` ішінде сақтайды. Келісімшарттар `contracts/` ішінде орналасқан, ал `make proto` генерацияланған кодты әр сервиске жазады. Баптаулар `services/<атауы>/.env.example` файлында; өзгерту үшін сол кілттерді қасындағы `.env` файлына жазыңыз.

## Курс тақырыптары кодта

| Тақырып (балл) | Қалай жасалған | Қайдан қарау керек |
|---|---|---|
| **Архитектура** (10) | әр сервистің өз дерекқоры; синхронды REST пен gRPC, асинхронды Kafka; сенімділік, масштабталу, сүйемелдеу | `docker-compose.yml`, `services/*/main.go` |
| **Деректер модельдері, сұраныстар, сақтау** (15) | JSONB атрибуттары бар реляциялық модель; MongoDB құжаттары; B-tree, GIN, partial, text, wildcard индекстері; keyset беттеу, `GROUP BY ROLLUP`, `$facet`; API арқылы `EXPLAIN ANALYZE` | `services/*/internal/**/schema.sql`, `services/catalog-service/internal/catalog/catalog.go` |
| **Кодтау** (5) | оқиғалар мен gRPC үшін Protobuf, REST-те JSON; `oneof` бар envelope; схема эволюциясы; `buf breaking` | `contracts/proto/`, `contracts/encbench`, `contracts/encbench/compat_test.go` |
| **Репликация және бөлу** (10) | PG ағынды репликациясы (асинхронды және синхронды), MongoDB replica set, Kafka RF 3; 16 бакет арқылы хэш-шардинг; айлық RANGE партициялары; кілт бойынша Kafka партициялары | `deploy/postgres/*`, `services/inventory-service/internal/shard/router.go` |
| **Транзакциялар мен келісімділік** (15) | outbox бар ACID; атомарлы шартты UPDATE; `FOR UPDATE`; write skew-ке қарсы SERIALIZABLE; 2PC орнына сага; Idempotency-Key, inbox; LSN бойынша read-your-writes | `services/inventory-service/internal/store/store.go`, `services/payment-service/internal/ledger/ledger.go`, `services/order-service/internal/saga/saga.go` |
| **Үлестірілген жүйелер** (10) | таймауттар, backoff пен jitter бар retry, circuit breaker, DLQ, graceful shutdown, health checks, зомби-көшбасшы және fencing, сағат орнына нұсқалар | `services/channel-sync-service/internal/retry`, `services/channel-sync-service/internal/breaker`, `services/channel-sync-service`, `scripts/chaos/*` |
| **Келісімділік және консенсус** | fencing бар etcd (Raft) көшбасшы сайлауы; Kafka KRaft; MongoDB сайлауы; қалдықтың күшті келісімділігі мен каталогтың eventual келісімділігі | `services/inventory-service/internal/election/election.go`, `services/inventory-service/main.go` ішіндегі `runExpirer` |
| **Оқиғаға негізделген архитектура** (15) | 4 топиктегі оркестрленген сага, идемпотентті consumers бар at-least-once, кілт бойынша рет, compacted топиктер, DLQ, consumer groups | `services/order-service/internal/kafkax`, `services/order-service/internal/outbox`, `services/order-service/internal/inbox`, `services/*/internal/messaging` |

## Өлшенген нәтижелер

Docker Desktop-тағы жергілікті іске қосу.

| Тәжірибе | Нәтиже |
|---|---|
| Касса: 300 параллель сату, қалдық 50, `naive` read-modify-write | **300** сатылды (250 артық сату, шамамен 285 жоғалған жаңарту) |
| Сол `atomic`, `for_update`, `serializable` режимдерімен | дәл **50** сатылды |
| Ledger: 1000-нан 100-ден 20 параллель шешу | READ COMMITTED: баланс **-900** (write skew); SERIALIZABLE: баланс 0 |
| Жаппай сату: сага арқылы 1000 тапсырыс, қалдық 50 | шамамен 950 қабылданды, **дәл 50 CONFIRMED**, `available = 0` |
| Сага басынан аяғына дейін | шамамен 0.3 c |
| inventory көшбасшысы құлады (lease TTL 5 c) | жаңа көшбасшы шамамен 3 c кейін |
| MongoDB primary-ді `docker kill` | жаңа primary шамамен 10 c кейін |
| OrderCreated: JSON мен Protobuf | 379 B мен 185 B, шамамен 2 есе жылдам |

## Репозиторий құрылымы

```
contracts/              .proto келісімшарттары, buf конфигі, buf breaking үшін baseline
  encbench/             JSON мен Protobuf, схема эволюциясы
services/               әр сервис — жеке жоба
  order-service/        internal/{saga,service,store,api,messaging,invclient}
  inventory-service/    internal/{shard,store,service,api,messaging}
  payment-service/      internal/{ledger,api}
  catalog-service/      internal/catalog
  channel-sync-service/ internal/sync
  marketplace-mock/
  console/              internal/live (Kafka оқу, SSE), web/static (HTML, JS, i18n, openapi.json)
deploy/                 postgres репликациясы, mongo rs.initiate, kafka топиктері
scripts/                run.cmd, run.sh, demo.ps1, seed.ps1, chaos/*.ps1, products/
  loadtest/             k6: pos-race.js, flash-sale.js
docs/                   архитектура, келісімшарттар, қорғауға арналған жазбалар
```

Дерекқор схемалары: order, inventory және payment ішіндегі `schema.sql`; ортақ кестелер `services/order-service/internal/outbox/outbox.go` және `services/order-service/internal/inbox/inbox.go` ішінде; MongoDB индекстері `services/catalog-service/internal/catalog/catalog.go` файлының `ensureIndexes` функциясында.

## Архитектуралық шешімдер

| Шешім | Не үшін | Бағасы |
|---|---|---|
| Әр сервистің өз дерекқоры | сервистер бір-біріне тәуелсіз орнатылады, масштабталады және құлайды | сервистер арасында JOIN мен транзакция жоқ, сондықтан сага керек |
| Қалдық бойынша шындықтың жалғыз көзі inventory | order ішіндегі gRPC тексеру тек жылдам сүзгі; шешетін бір атомарлы `UPDATE ... WHERE available >= qty` | жаппай сатуда API расталатыннан көп тапсырыс қабылдайды |
| Transactional outbox | өзгеріс пен оқиға бір транзакциямен сақталады; Kafka құласа, оқиғалар күтеді; relay COMMIT кезінде `NOTIFY` арқылы оянады | бөлек relay және қосымша кесте |
| At-least-once және идемпотенттілік | көшірмелерді `inbox`, бастапқы кілттер, нұсқалар және Idempotency-Key сөндіреді | әр consumer-ді мұқият жазу керек |
| 2PC емес, оркестрленген сага | сервистер арасында блоктау жоқ, қатып қалған үйлестіруші жоқ | аралық күйлер көрінеді, өтемақы әрекеттері керек |
| Виртуалды бакеттер арқылы хэш-шардинг | біркелкі бөлу; жаңа шард бүтін бакеттерді алады | артикул бойынша емес сұраныстар барлық шардқа барады |
| fencing бар etcd көшбасшысы | брондарды дәл бір дана алып тастайды; дерекқор зомби-көшбасшыны қабылдамайды | тағы бір кластерді басқару керек |
| MongoDB-дағы CQRS каталог | жазу нормаланған және шардталған, оқуда толық мәтінді іздеу мен фасеттер | оқу eventually consistent |

## Басқа құжаттар

| Құжат | English | Русский | Қазақша |
|---|---|---|---|
| Қалай жұмыс істейді, барлық эндпоинттер | | [HOW_IT_WORKS.ru.md](HOW_IT_WORKS.ru.md) | |
| Оқиғалар мен API келісімшарттары | [CONTRACTS.md](CONTRACTS.md) | [CONTRACTS.ru.md](CONTRACTS.ru.md) | [CONTRACTS.kk.md](CONTRACTS.kk.md) |
| Қорғауға арналған жазбалар | [DEFENSE.md](DEFENSE.md) | [DEFENSE.ru.md](DEFENSE.ru.md) | [DEFENSE.kk.md](DEFENSE.kk.md) |
| Архитектура сызбасы | [architecture.svg](architecture.svg) | | |
