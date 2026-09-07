# TODO · 4.1 Инфраструктура кластера

Источник: PROJECT_STATE.md §4.1; ARCHITECTURE.md §1
Предпосылки: Отсутствуют (Шаг 1).
Модуль готов, когда закрыты все пункты ниже и пройдена приёмка.

| ID | Что сделать | Файл | Критерий готовности | Доказательство |
|---|---|---|---|---|
| 4.1.1 | Скрипт запуска minikube | deploy/minikube-up.sh | `minikube status` показывает Running, выделено 16 vCPU и 26 GiB RAM | КОД |
| 4.1.2 | Манифест неймспейса и квоты | deploy/manifests/namespace.yaml | Манифест содержит ResourceQuota, покрывающую бюджет с запасом | КОД |
| 4.1.3 | Проверка квоты | - | `kubectl describe quota` отображает hard limits 14 CPU / 15Gi | ВЫВОД |

## Приёмка модуля
Команды:
```bash
./deploy/minikube-up.sh
minikube -p auction-cluster kubectl -- apply -f deploy/manifests/namespace.yaml
minikube -p auction-cluster kubectl -- describe quota lab-quota -n auction-lab