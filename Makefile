SHELL := /bin/bash
.SHELLFLAGS := -o pipefail -c

NAMESPACE ?= auction-lab

# У этого стенда minikube поднят под именем профиля auction-cluster, а не
# дефолтным "minikube" — отсюда контекст kubectl тоже называется
# auction-cluster. `minikube image load` без -p ищет профиль "minikube" и
# падает с "cluster does not exist", даже когда кластер реально работает.
MINIKUBE_PROFILE ?= auction-cluster
K ?= 16000
RMAX ?= 16
# c_max: lot_ranges режется на RMAX·C слотов (решение 27). Меньше 24 — у
# арма с c = 24 не найдётся строк для старших слотов, воркер упадёт при старте.
C ?= 24

PG_EXEC = kubectl exec -i -n $(NAMESPACE) postgres-0 -- psql -U postgres -v ON_ERROR_STOP=1

AUCTION_PW  = $(shell kubectl get secret postgres-secret -n $(NAMESPACE) -o jsonpath='{.data.auction-user-password}' | base64 -d)
OBSERVER_PW = $(shell kubectl get secret postgres-secret -n $(NAMESPACE) -o jsonpath='{.data.observer-password}' | base64 -d)

# Секрет самого воркера — отдельный от postgres-secret (тот с bootstrap-ролями
# выше), это тот, что реально смонтирован в StatefulSet/worker.
WORKER_PW = $(shell kubectl get secret -n $(NAMESPACE) auction-db-secret -o jsonpath='{.data.auction_user_password}' | base64 -d)

# secretGenerator вешает hash-суффикс, поэтому имя ищется по префиксу.
# Пароль лежит внутри userlist.txt: строка вида "pgb_stats" "statspassword".
PGB_SECRET   = $(shell kubectl get secret -n $(NAMESPACE) -o name 2>/dev/null | grep -m1 pgbouncer-userlist | cut -d/ -f2)
PGB_STATS_PW = $(shell kubectl get secret -n $(NAMESPACE) $(PGB_SECRET) -o go-template='{{index .data "userlist.txt"}}' 2>/dev/null | base64 -d | awk -F'"' '/^"pgb_stats"/ {print $$4}')

BROKER = auction-cluster-dual-role-0
KDIR   = deploy/manifests/kafka
PBDIR  = deploy/manifests/pgbouncer
WDIR   = deploy/manifests/worker

WORKER_LABEL = app.kubernetes.io/name=worker

# --dirty= пустой: грязное дерево даёт тот же sha, что и чистое, и образ
# становится неотличим от коммита, которым он не является.
GIT_SHA       = $(shell git rev-parse --short=12 HEAD 2>/dev/null)
BUILDER_IMAGE ?= golang:1.27.0-bookworm

PHONY: check check-runtime check-versions verify-pg-settings check-pgbouncer-config \
       check-kafka-config check-kafka-metrics db-bootstrap db-seed db-reset db-reset-stats \
       worker-image worker-test worker-dump-config worker-pin-config \
       check-worker-image check-worker-config check-worker

check: check-versions verify-pg-settings check-pgbouncer-config check-kafka-config check-kafka-metrics
check-runtime: check-worker-image check-worker-config

# --- И-17: versions.lock против кластера -----------------------------------
# Сверка идёт с тем digest'ом, которым разрешается пулл: манифест пинит лист,
# значит и kubelet вернёт лист. _DIGEST_AMD64 — справочная строка, не критерий.

check-versions:
	@source deploy/versions.lock; \
	got=$$(kubectl get pod -n $(NAMESPACE) $(BROKER) \
	       -o jsonpath='{.status.containerStatuses[0].imageID}' | sed 's|docker-pullable://||'); \
	[ -n "$$got" ] || { echo "ОСТАНОВ: под $(BROKER) недоступен"; exit 1; }; \
	[ "$$got" = "$$KAFKA_IMAGE_DIGEST_LIST" ] \
	  || { echo "ОСТАНОВ: И-17, Kafka: кластер $$got ≠ lock $$KAFKA_IMAGE_DIGEST_LIST"; exit 1; }; \
	op=$$(kubectl get pod -n $(NAMESPACE) -l strimzi.io/kind=cluster-operator \
	      -o jsonpath='{.items[0].status.containerStatuses[0].imageID}' | sed 's|docker-pullable://||'); \
	[ -n "$$op" ] || { echo "ОСТАНОВ: под strimzi-cluster-operator недоступен"; exit 1; }; \
	[ "$$op" = "$$STRIMZI_OPERATOR_DIGEST_LIST" ] \
	  || { echo "ОСТАНОВ: И-17, Strimzi: кластер $$op ≠ lock $$STRIMZI_OPERATOR_DIGEST_LIST"; exit 1; }; \
	charts=$$(helm list -n $(NAMESPACE) -o json); \
	for pair in "strimzi-kafka-operator:strimzi-kafka-operator-$$STRIMZI_CHART_VERSION" \
	            "keda:keda-$$KEDA_CHART_VERSION" \
	            "prometheus-stack:kube-prometheus-stack-$$PROMETHEUS_CHART_VERSION"; do \
	  rel=$${pair%%:*}; want=$${pair#*:}; \
	  got=$$(echo "$$charts" | jq -r --arg r "$$rel" '.[]|select(.name==$$r).chart'); \
	  [ "$$got" = "$$want" ] \
	    || { echo "ОСТАНОВ: И-17, чарт $$rel: кластер '$$got' ≠ lock '$$want'"; exit 1; }; \
	done; \
	echo "И-17: ok"

# --- И-18: эффективная конфигурация ---------------------------------------
# Всюду один порядок: сначала снять дамп, проверить что он вообще снялся,
# и только потом сравнивать. Иначе отказ доступа читается как дрейф конфига.

verify-pg-settings:
	@out=$$($(PG_EXEC) -d auction -tAq -f - < deploy/pg-settings-expected.sql) \
	  || { echo "ОСТАНОВ: не удалось опросить PostgreSQL"; exit 1; }; \
	if [ -n "$$out" ]; then echo "ОСТАНОВ: И-18, GUC разошлись с postgresql.conf:"; echo "$$out"; exit 1; fi; \
	echo "И-18 (PostgreSQL): ok"

check-pgbouncer-config:
	@kubectl exec -n $(NAMESPACE) deploy/pgbouncer -- env PGPASSWORD="$(PGB_STATS_PW)" \
    psql -h /tmp -p 6432 -U pgb_stats -d pgbouncer -c "SHOW CONFIG;" > /tmp/pgb-actual.txt \
	  || { echo "ОСТАНОВ: не удалось снять SHOW CONFIG с PgBouncer"; exit 1; }
	@[ -s /tmp/pgb-actual.txt ] || { echo "ОСТАНОВ: дамп PgBouncer пуст"; exit 1; }
	@diff -u $(PBDIR)/pgbouncer-config-expected.txt /tmp/pgb-actual.txt \
	  || { echo "ОСТАНОВ: И-18, PgBouncer config drift!"; exit 1; }
	@echo "И-18 (PgBouncer): ok"

check-kafka-config:
	@kubectl exec -n $(NAMESPACE) $(BROKER) -c kafka -- \
	  bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type brokers --entity-name 0 --describe --all \
	  > /tmp/kafka-broker-actual.txt \
	  || { echo "ОСТАНОВ: не удалось снять конфиг брокера"; exit 1; }
	@[ -s /tmp/kafka-broker-actual.txt ] || { echo "ОСТАНОВ: дамп брокера пуст"; exit 1; }
	@diff -u $(KDIR)/kafka-broker-config-expected.txt /tmp/kafka-broker-actual.txt \
	  || { echo "ОСТАНОВ: И-18, Kafka broker config drift!"; exit 1; }
	@kubectl exec -n $(NAMESPACE) $(BROKER) -c kafka -- \
	  bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type topics --entity-name bids --describe --all \
	  > /tmp/kafka-topic-actual.txt \
	  || { echo "ОСТАНОВ: не удалось снять конфиг топика"; exit 1; }
	@[ -s /tmp/kafka-topic-actual.txt ] || { echo "ОСТАНОВ: дамп топика пуст"; exit 1; }
	@diff -u $(KDIR)/kafka-topic-config-expected.txt /tmp/kafka-topic-actual.txt \
	  || { echo "ОСТАНОВ: И-18, Kafka topic config drift!"; exit 1; }
	@# TopicId вырезается сознательно: он меняется при пересоздании топика,
	@# а пересоздание — событие Ф0, не дрейф конфигурации.
	@kubectl exec -n $(NAMESPACE) $(BROKER) -c kafka -- \
	  bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic bids \
	  | sed -E 's/TopicId: [^ ]+//' > /tmp/kafka-describe-actual.txt \
	  || { echo "ОСТАНОВ: не удалось снять описание топика"; exit 1; }
	@[ -s /tmp/kafka-describe-actual.txt ] || { echo "ОСТАНОВ: описание топика пусто"; exit 1; }
	@sed -E 's/TopicId: [^ ]+//' $(KDIR)/kafka-topic-describe-expected.txt > /tmp/kafka-describe-expected.txt
	@diff -u /tmp/kafka-describe-expected.txt /tmp/kafka-describe-actual.txt \
	  || { echo "ОСТАНОВ: И-18, Kafka topic topology drift!"; exit 1; }
	@echo "И-18 (Kafka): ok"

# --- И-18: метрики. Дамп конфига сюда не достаёт: три ключа
# --- prometheus.metrics.reporter.* идут с sensitive=true и печатаются как null.

check-kafka-metrics:
	@kubectl exec -n $(NAMESPACE) $(BROKER) -c kafka -- \
	  curl -sf localhost:9404/metrics > /tmp/kafka-metrics.txt \
	  || { echo "ОСТАНОВ: эндпоинт метрик Kafka 9404 не отвечает"; exit 1; }
	@bad=$$(grep -v '^#' /tmp/kafka-metrics.txt | cut -d'{' -f1 | cut -d' ' -f1 | sort -u \
	  | grep -vE '^(jvm_|process_|kafka_server_replicamanager_|kafka_server_brokertopicmetrics_(bytes|messages)inpersec|kafka_network_requestmetrics_totaltimems_(count|sum)|kafka_log_log_log(start|end)offset|kafka_log_log_size)' || true); \
	if [ -n "$$bad" ]; then echo "ОСТАНОВ: И-18, метрики вне allowList:"; echo "$$bad"; exit 1; fi
	@n=$$(grep -vc '^#' /tmp/kafka-metrics.txt); \
	if [ "$$n" -lt 100 ]; then echo "ОСТАНОВ: И-18, allowList отфильтровал почти всё: $$n рядов"; exit 1; fi; \
	echo "И-18 (Kafka metrics): ok, $$n рядов"

# --- БД -------------------------------------------------------------------

db-bootstrap:
	$(PG_EXEC) -d auction -v auction_pw="$(AUCTION_PW)" -v obs_pw="$(OBSERVER_PW)" -f - < db/000_roles.sql
	$(PG_EXEC) -d auction -f - < db/001_extensions.sql
	$(PG_EXEC) -d auction -f - < db/002_schema_auction.sql
	$(PG_EXEC) -d auction -f - < db/003a_create_db.sql
	$(PG_EXEC) -d lab -f - < db/003b_schema_lab.sql
	$(PG_EXEC) -d lab -f - < db/003c_lab_keff_snapshots.sql
	$(PG_EXEC) -d auction -f - < db/007_grants.sql

db-seed:
	sed -e 's/{{.K}}/$(K)/g' -e 's/{{.RMax}}/$(RMAX)/g' -e 's/{{.C}}/$(C)/g' db/004_seed.sql.tmpl | $(PG_EXEC) -d auction
	$(MAKE) db-reset-stats

db-reset:
	$(PG_EXEC) -d auction -f - < db/005_reset.sql

db-reset-stats:
	$(PG_EXEC) -d auction -f - < db/006_reset_stats.sql
# --- воркер (§4.6) ----------------------------------------------------------

# Волатильные ключи дампа: GIT_SHA меняется каждой сборкой, ARM_* — каждым
# армом. В пине им не место. Прежний пин содержал оба набора, поэтому падал
# после любого легального изменения, а единственным выходом был перепин —
# который стирает весь смысл пина. Теперь каждый из трёх наборов сверяется
# со своим настоящим источником: дефолты библиотек — с пином, ARM_* — с
# отрендеренным arm.env, GIT_SHA — с тегом в манифесте.
CFG_VOLATILE = ^(GIT_SHA|ARM_|POD_)

# Ключи, отсутствие которых означает обрезанный ротацией лог, а не совпадение
# конфигураций. Без гарда пустой хвост лога читается как дрейф, и ты будешь
# искать дрейф там, где просто уехало начало.
WORKER_CFG_REQUIRED = \
  GIT_SHA GO_VERSION GOMAXPROCS GOGC GOMEMLIMIT \
  ARM_ID ARM_M ARM_KEFF ARM_THETA ARM_R_MAX ARM_COMMIT_MODE ARM_KEY_MODE ARM_C \
  ARM_SOURCE ARM_K ARM_ZIPF_S ARM_T1_MS ARM_T2_MS ARM_T1_JITTER ARM_SEED POD_NAME POD_ORDINAL \
  DATABASE_DSN SARAMA_MODULE PGX_MODULE \
  SARAMA_VERSION SARAMA_GROUP_STRATEGIES SARAMA_INITIAL_OFFSET \
  SARAMA_AUTOCOMMIT_INTERVAL SARAMA_CHANNEL_BUFFER_SIZE SARAMA_FETCH_MAX \
  PGX_EXEC_MODE PGX_MAX_CONNS PGX_MIN_CONNS PGX_HEALTH_CHECK_PERIOD \
  WORKER_CONCURRENCY WORKER_QUEUE_CAP WORKER_DEDUP_CAP SHUTDOWN_DRAIN_TIMEOUT_MS

## Собрать образ воркера с тегом g<git-sha>, загрузить в minikube,
## записать пару тег+Id в deploy/versions.lock.
worker-image:
	@test -n "$(GIT_SHA)" || { echo "ОСТАНОВ: не git-репозиторий — sha брать неоткуда"; exit 1; }
	@# Из проверки чистоты исключены два файла, которые эта же цель и правит:
	@# иначе повторная сборка того же коммита невозможна, а служебный коммит
	@# «bump newTag» получает sha, не равный тегу собранного образа.
	@git diff --quiet -- . ':(exclude)deploy/versions.lock' ':(exclude)$(WDIR)/kustomization.yaml' \
	  && git diff --cached --quiet -- . ':(exclude)deploy/versions.lock' ':(exclude)$(WDIR)/kustomization.yaml' \
	  || { echo "ОСТАНОВ: рабочее дерево грязное — образ получит sha коммита, которым не является"; exit 1; }
	docker build -f services/worker/Dockerfile \
	  --build-arg GIT_SHA=$(GIT_SHA) --build-arg BUILDER_IMAGE=$(BUILDER_IMAGE) \
	  -t worker:g$(GIT_SHA) .
	minikube image load worker:g$(GIT_SHA) -p $(MINIKUBE_PROFILE) \
	  || { echo "ОСТАНОВ: не удалось загрузить образ в minikube (профиль $(MINIKUBE_PROFILE) запущен? minikube status -p $(MINIKUBE_PROFILE))"; exit 1; }
	@sed -i.bak 's|^\( *newTag: \).*|\1g$(GIT_SHA)|' $(WDIR)/kustomization.yaml \
	  && rm -f $(WDIR)/kustomization.yaml.bak
	@id=$$(docker image inspect --format '{{.Id}}' worker:g$(GIT_SHA)); \
	sed -i.bak -e '/^WORKER_IMAGE_TAG=/d' -e '/^WORKER_IMAGE_ID=/d' deploy/versions.lock; \
	rm -f deploy/versions.lock.bak; \
	printf 'WORKER_IMAGE_TAG="g%s"\nWORKER_IMAGE_ID="%s"\n' "$(GIT_SHA)" "$$id" >> deploy/versions.lock; \
	echo "OK: worker:g$(GIT_SHA) = $$id записан в deploy/versions.lock"

## Интеграционный тест ядра транзакции. Требует порт-форвард:
##   kubectl port-forward -n $(NAMESPACE) svc/postgres 5432:5432
## Внимание: тест пишет в lots напрямую, мимо PgBouncer. После него база
## непригодна для измеряемого арма без make db-seed.
worker-test:
	cd services/worker && \
	  WORKER_TEST_DSN="postgres://auction_user:$(WORKER_PW)@127.0.0.1:5432/auction?sslmode=disable" go vet ./... && \
	  WORKER_TEST_DSN="postgres://auction_user:$(WORKER_PW)@127.0.0.1:5432/auction?sslmode=disable" go test -count=1 -v ./...

# --- И-17: образ воркера ----------------------------------------------------
# Сверяем три вещи, каждую в её собственной схеме адресации:
#   1. тег в манифесте == тег в versions.lock == тег, на котором бежит под;
#   2. Id образа под этим тегом в хостовом docker == WORKER_IMAGE_ID из lock
#      (одна схема адресации, сравнение корректно);
#   3. все Running-поды бегут на одном и том же imageID рантайма.
# Чего НЕ сверяем: docker .Id против imageID пода. После minikube image load
# это две разные схемы (docker vs CRI, digest пересчитан при импорте), они не
# обязаны совпасть строка-в-строку даже для идентичного содержимого.
# Межарменное постоянство образа — забота env.json и runner.py (§4.10),
# поэтому runtime-id здесь печатается, а не пинится: пин превратил бы
# легальную пересборку в тот же тупик, что был у конфигурационного пина.

check-worker-image:
	@source deploy/versions.lock; \
	tag=$$(sed -n 's/^ *newTag: *//p' $(WDIR)/kustomization.yaml); \
	[ -n "$$tag" ] || { echo "ОСТАНОВ: в $(WDIR)/kustomization.yaml нет newTag"; exit 1; }; \
	[ "$$tag" != "gPLACEHOLDER" ] || { echo "ОСТАНОВ: newTag = gPLACEHOLDER — сначала make worker-image"; exit 1; }; \
	[ "$$tag" = "$$WORKER_IMAGE_TAG" ] \
	  || { echo "ОСТАНОВ: И-17: манифест просит $$tag, versions.lock описывает $$WORKER_IMAGE_TAG"; exit 1; }; \
	got=$$(docker image inspect --format '{{.Id}}' "worker:$$tag" 2>/dev/null); \
	[ -n "$$got" ] || { echo "ОСТАНОВ: И-17: образа worker:$$tag нет в хостовом docker — пересобрать"; exit 1; }; \
	[ "$$got" = "$$WORKER_IMAGE_ID" ] \
	  || { echo "ОСТАНОВ: И-17: под тегом $$tag лежит $$got, lock ждёт $$WORKER_IMAGE_ID"; exit 1; }; \
	pods=$$(kubectl get pod -n $(NAMESPACE) -l $(WORKER_LABEL) --field-selector=status.phase=Running \
	        -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.containers[0].image}{" "}{.status.containerStatuses[0].imageID}{" "}{.status.containerStatuses[0].ready}{"\n"}{end}' 2>/dev/null); \
	[ -n "$$pods" ] || { echo "ОСТАНОВ: нет Running-подов воркера (replicas: 0?)"; exit 1; }; \
	rid=""; \
	while read -r name img iid ready; do \
	  [ -n "$$name" ] || continue; \
	  [ "$$img" = "worker:$$tag" ] \
	    || { echo "ОСТАНОВ: И-17: под $$name бежит на $$img, манифест просит worker:$$tag — не переприменяли"; exit 1; }; \
	  [ "$$ready" = "true" ] \
	    || { echo "ОСТАНОВ: И-17: под $$name не ready ($$ready) — ErrImageNeverPull или CrashLoop"; exit 1; }; \
	  if [ -z "$$rid" ]; then rid="$$iid"; fi; \
	  [ "$$iid" = "$$rid" ] \
	    || { echo "ОСТАНОВ: И-17: поды воркера бегут на разном содержимом: $$iid ≠ $$rid"; exit 1; }; \
	done <<< "$$pods"; \
	echo "И-17 (worker): ok · тег $$tag · docker $$WORKER_IMAGE_ID"; \
	echo "WORKER_RUNTIME_IMAGE_ID=\"$$rid\"    # ← эту строку в env.json прогона"

# --- эффективная конфигурация воркера ---------------------------------------

worker-dump-config:
	@pod=$$(kubectl get pod -n $(NAMESPACE) -l $(WORKER_LABEL) --field-selector=status.phase=Running \
	        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null); \
	[ -n "$$pod" ] || { echo "ОСТАНОВ: нет Running-подов воркера (replicas: 0?)"; exit 1; }; \
	kubectl logs -n $(NAMESPACE) "$$pod" \
	  | sed -n 's/.*\[INIT\] cfg \(.*\)$$/\1/p' | LC_ALL=C sort -u > /tmp/worker-cfg-actual.txt; \
	[ -s /tmp/worker-cfg-actual.txt ] || { echo "ОСТАНОВ: дамп конфигурации воркера пуст"; exit 1; }; \
	miss=""; \
	for k in $(WORKER_CFG_REQUIRED); do \
	  grep -q "^$$k=" /tmp/worker-cfg-actual.txt || miss="$$miss $$k"; \
	done; \
	[ -z "$$miss" ] \
	  || { echo "ОСТАНОВ: дамп неполон — лог обрезан ротацией или воркер не дошёл до инициализации Kafka:$$miss"; exit 1; }; \
	echo "дамп снят с пода $$pod: $$(wc -l < /tmp/worker-cfg-actual.txt) строк"

check-worker-config: worker-dump-config
	@grep -Ev '$(CFG_VOLATILE)' /tmp/worker-cfg-actual.txt > /tmp/worker-cfg-stable.txt; \
	diff -u $(WDIR)/worker-config-expected.txt /tmp/worker-cfg-stable.txt \
	  || { echo "ОСТАНОВ: дефолты библиотек разошлись с запиненными — смотри колонку (default)"; exit 1; }
	@sed -n 's/^\(ARM_[A-Z_]*\)=\(.*\)$$/\1=\2 (env)/p' $(WDIR)/arm.env | LC_ALL=C sort > /tmp/worker-arm-want.txt; \
	grep -E '^ARM_' /tmp/worker-cfg-actual.txt | grep -v '^ARM_C=' > /tmp/worker-arm-got.txt; \
	diff -u /tmp/worker-arm-want.txt /tmp/worker-arm-got.txt \
	  || { echo "ОСТАНОВ: арм в поде ≠ отрендеренному arm.env — под старый или ConfigMap не переприменяли"; exit 1; }
	@want=$$(sed -n 's/^ *newTag: *g//p' $(WDIR)/kustomization.yaml); \
	grep -q "^GIT_SHA=$$want (build)$$" /tmp/worker-cfg-actual.txt \
	  || { echo "ОСТАНОВ: GIT_SHA в поде ≠ newTag $$want — бежит другой образ"; exit 1; }
	@echo "worker config: дефолты = пину, ARM_* = arm.env, GIT_SHA = тегу"

## Запинить дефолты библиотек. Один раз за жизнь проекта: волатильные ключи
## из пина исключены, поэтому ни новая сборка, ни новый арм перепина не требуют.
worker-pin-config: worker-dump-config
	@grep -Ev '$(CFG_VOLATILE)' /tmp/worker-cfg-actual.txt > $(WDIR)/worker-config-expected.txt; \
	echo "OK: запинено $$(wc -l < $(WDIR)/worker-config-expected.txt) строк без GIT_SHA и ARM_*"

check-worker: check-worker-image check-worker-config