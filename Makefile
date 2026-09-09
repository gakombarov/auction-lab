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

PG_EXEC = kubectl exec -i -n $(NAMESPACE) postgres-0 -- psql -U postgres -v ON_ERROR_STOP=1

AUCTION_PW  = $(shell kubectl get secret postgres-secret -n $(NAMESPACE) -o jsonpath='{.data.auction-user-password}' | base64 -d)
OBSERVER_PW = $(shell kubectl get secret postgres-secret -n $(NAMESPACE) -o jsonpath='{.data.observer-password}' | base64 -d)

# Секрет самого воркера — отдельный от postgres-secret (тот с bootstrap-ролями
# выше), это тот, что реально смонтирован в Deployment/worker.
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

.PHONY: check check-versions verify-pg-settings check-pgbouncer-config \
        check-kafka-config check-kafka-metrics db-bootstrap db-seed db-reset db-reset-stats \
        worker-image worker-test worker-pin-config check-worker-image check-worker-config check-worker

check: check-versions verify-pg-settings check-pgbouncer-config check-kafka-config check-kafka-metrics \
       check-worker-image check-worker-config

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
	@kubectl exec -n $(NAMESPACE) deploy/pgbouncer -- env PGPASSWORD="statspassword" \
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
	sed -e 's/{{.K}}/$(K)/g' -e 's/{{.RMax}}/$(RMAX)/g' db/004_seed.sql.tmpl | $(PG_EXEC) -d auction
	$(MAKE) db-reset-stats

db-reset:
	$(PG_EXEC) -d auction -f - < db/005_reset.sql

db-reset-stats:
	$(PG_EXEC) -d auction -f - < db/006_reset_stats.sql

# --- воркер (§4.6) ----------------------------------------------------------

## Собрать образ воркера с тегом g<git-sha>, загрузить его в minikube
## и записать Id в deploy/versions.lock. eval $(minikube docker-env) не
## нужен — образ собирается в обычном Docker и сам копируется в minikube.
worker-image:
	@test -n "$(GIT_SHA)" || { echo "ОСТАНОВ: не git-репозиторий — sha брать неоткуда"; exit 1; }
	@git diff --quiet && git diff --cached --quiet \
	  || { echo "ОСТАНОВ: рабочее дерево грязное — образ получит sha коммита, которым не является"; exit 1; }
	docker build -f services/worker/Dockerfile \
	  --build-arg GIT_SHA=$(GIT_SHA) --build-arg BUILDER_IMAGE=$(BUILDER_IMAGE) \
	  -t worker:g$(GIT_SHA) .
	@# imagePullPolicy: Never в deployment.yaml требует, чтобы образ лежал
	@# именно в рантайме minikube. minikube image load копирует его туда
	@# из вашего обычного Docker сам — eval $$(minikube docker-env) больше
	@# не нужен, и не важно, какой у minikube драйвер (docker/containerd/podman).
	minikube image load worker:g$(GIT_SHA) -p $(MINIKUBE_PROFILE) \
	  || { echo "ОСТАНОВ: не удалось загрузить образ в minikube (профиль $(MINIKUBE_PROFILE) запущен? minikube status -p $(MINIKUBE_PROFILE))"; exit 1; }
	@sed -i.bak 's|^\( *newTag: \).*|\1g$(GIT_SHA)|' $(WDIR)/kustomization.yaml \
	  && rm -f $(WDIR)/kustomization.yaml.bak
	@id=$$(docker image inspect --format '{{.Id}}' worker:g$(GIT_SHA)); \
	if grep -q '^WORKER_IMAGE_ID=' deploy/versions.lock 2>/dev/null; then \
	  sed -i.bak "s|^WORKER_IMAGE_ID=.*|WORKER_IMAGE_ID=\"$$id\"|" deploy/versions.lock && rm -f deploy/versions.lock.bak; \
	else \
	  printf '\n%s\n' "WORKER_IMAGE_ID=\"$$id\"" >> deploy/versions.lock; \
	fi; \
	echo "OK: worker:g$(GIT_SHA) = $$id записан в deploy/versions.lock"

## Интеграционный тест ядра транзакции. Требует отдельно поднятый порт-форвард:
##   kubectl port-forward -n $(NAMESPACE) svc/postgres 5432:5432
worker-test:
	cd services/worker && \
	  WORKER_TEST_DSN="postgres://auction_user:$(WORKER_PW)@127.0.0.1:5432/auction?sslmode=disable" go vet ./... && \
	  WORKER_TEST_DSN="postgres://auction_user:$(WORKER_PW)@127.0.0.1:5432/auction?sslmode=disable" go test -count=1 -v ./...

# --- И-17: образ воркера в кластере ------------------------------------------
# В отличие от Kafka/Strimzi/экспортёров, у worker нет внешнего реестра и нет
# плавающего тега: каждая сборка получает уникальный g<git-sha>, а сборка на
# грязном дереве запрещена (см. worker-image). Подменить содержимое под тем же
# тегом неоткуда, поэтому сверять байтовый digest тут не с чем и незачем —
# `docker image inspect .Id` (адресация Docker) и `imageID` пода после
# `minikube image load` (адресация containerd/CRI, пересчитанная заново при
# импорте) — две разные схемы, они не совпадут строка-в-строку даже для
# идентичного содержимого. Проверяем то, что реально может разъехаться:
# тег в манифесте == тег у пода (не забыли kubectl apply) и под реально
# поднялся на этом теге (образ физически долетел до рантайма).

check-worker-image:
	@tag=$$(sed -n 's/^ *newTag: *//p' $(WDIR)/kustomization.yaml); \
	[ -n "$$tag" ] || { echo "ОСТАНОВ: в $(WDIR)/kustomization.yaml нет newTag"; exit 1; }; \
	[ "$$tag" != "gPLACEHOLDER" ] || { echo "ОСТАНОВ: newTag = gPLACEHOLDER — образ ни разу не собирали, сначала make worker-image"; exit 1; }; \
	img=$$(kubectl get pod -n $(NAMESPACE) -l $(WORKER_LABEL) -o jsonpath='{.items[0].spec.containers[0].image}' 2>/dev/null); \
	[ -n "$$img" ] || { echo "ОСТАНОВ: под воркера недоступен (replicas: 0?)"; exit 1; }; \
	[ "$$img" = "worker:$$tag" ] \
	  || { echo "ОСТАНОВ: И-17, worker: под бежит на $$img, а $(WDIR)/kustomization.yaml просит worker:$$tag — манифест не переприменяли"; exit 1; }; \
	ready=$$(kubectl get pod -n $(NAMESPACE) -l $(WORKER_LABEL) -o jsonpath='{.items[0].status.containerStatuses[0].ready}' 2>/dev/null); \
	[ "$$ready" = "true" ] \
	  || { echo "ОСТАНОВ: И-17, worker: контейнер не ready (ready=$$ready) — вероятно ErrImageNeverPull или CrashLoop"; exit 1; }; \
	echo "И-17 (worker): ok ($$img)"

# --- И-18: эффективная конфигурация воркера ---------------------------------
# Тот же порядок, что у остальных check-*: снять дамп, проверить что он вообще
# снялся, только потом сравнивать. `[INIT] cfg KEY=value (source)` — источник
# в скобках это и есть механизм, которым это ловится: ключ из ConfigMap,
# который код не читает, здесь просто не появится, а дефолт библиотеки
# появится с source=default вместо ожидаемого env.

check-worker-config:
	@pod=$$(kubectl get pod -n $(NAMESPACE) -l $(WORKER_LABEL) -o jsonpath='{.items[0].metadata.name}' 2>/dev/null); \
	[ -n "$$pod" ] || { echo "ОСТАНОВ: под воркера недоступен (replicas: 0?)"; exit 1; }; \
	kubectl logs -n $(NAMESPACE) "$$pod" | sed -n 's/.*\[INIT\] cfg \(.*\)$$/\1/p' | sort -u > /tmp/worker-config-actual.txt; \
	[ -s /tmp/worker-config-actual.txt ] || { echo "ОСТАНОВ: дамп конфигурации воркера пуст"; exit 1; }
	@diff -u $(WDIR)/worker-config-expected.txt /tmp/worker-config-actual.txt \
	  || { echo "ОСТАНОВ: И-18, worker config drift!"; exit 1; }
	@echo "И-18 (worker): ok"

## Запинить эффективную конфигурацию воркера — разово, на контрольном арме.
worker-pin-config:
	@pod=$$(kubectl get pod -n $(NAMESPACE) -l $(WORKER_LABEL) -o jsonpath='{.items[0].metadata.name}' 2>/dev/null); \
	[ -n "$$pod" ] || { echo "ОСТАНОВ: под воркера недоступен"; exit 1; }; \
	kubectl logs -n $(NAMESPACE) "$$pod" | sed -n 's/.*\[INIT\] cfg \(.*\)$$/\1/p' | sort -u > $(WDIR)/worker-config-expected.txt; \
	echo "OK: запинено $$(wc -l < $(WDIR)/worker-config-expected.txt) строк в $(WDIR)/worker-config-expected.txt"

## Оба чек-а воркера одной командой, без остального check.
check-worker: check-worker-image check-worker-config