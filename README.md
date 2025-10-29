# Laboratório Kubernetes: Microserviços Orders & Inventory

Este repositório monta um ambiente de estudo em Kubernetes usando **kind**, **Kafka** e **MongoDB**. Dois microserviços Node.js/TypeScript conversam assíncronamente via Kafka enquanto persistem dados em um replica set do Mongo.

## Visão Geral da Arquitetura
- **orders-service** – expõe `POST /orders`, grava o pedido no Mongo e publica um evento Kafka (`orders.created`).
- **inventory-service** – consome o tópico Kafka e decrementa o estoque no Mongo; disponibiliza `GET /inventory/:sku`.
- **Kafka (Apache 3.7.0 em modo KRaft)** – único broker no cluster.
- **MongoDB 6.0** – StatefulSet com 1 primário + 2 secundários.
- **Ingress NGINX** – expõe os serviços localmente através dos domínios `orders.localtest.me` e `inventory.localtest.me`.

## Estrutura do Repositório
```
services/
  orders-service/         # API Express + produtor Kafka
  inventory-service/      # API Express + consumidor Kafka
infra/
  k8s/
    kind-config.yaml      # cluster kind (2 control-plane + 3 workers)
    base.yaml             # Namespace, ConfigMap e Secret
    mongodb/              # Service + StatefulSet do Mongo
    kafka/                # Service + StatefulSet do Kafka (KRaft)
    services/             # Deployments + Services dos microserviços
    ingress/              # Regras de ingress

README.md                 # Guia rápido (este arquivo)
```

## Pré-requisitos
- Docker Desktop (reserve pelo menos 4 CPUs e 8 GB de RAM).
- Node.js 20+ (para build local das imagens).
- `kubectl` e `kind` instalados.
- `/etc/hosts` contendo:
  ```
  127.0.0.1 orders.localtest.me inventory.localtest.me
  ```

## Passo a Passo Rápido
1. **Build das imagens**
   ```bash
   docker build -t orders-service:local services/orders-service
   docker build -t inventory-service:local services/inventory-service
   ```

2. **Criar o cluster kind**
   ```bash
   kind create cluster --name study-lab --config infra/k8s/kind-config.yaml
   kubectl apply -f https://raw.githubusercontent.com/kubernetes/ingress-nginx/controller-v1.10.0/deploy/static/provider/kind/deploy.yaml
   # Após a instalação, garanta que o Service do ingress seja NodePort:
   kubectl patch svc ingress-nginx-controller -n ingress-nginx \
     --type='json' \
     -p='[
       {"op":"replace","path":"/spec/type","value":"NodePort"},
       {"op":"replace","path":"/spec/ports/0/nodePort","value":30080},
       {"op":"replace","path":"/spec/ports/1/nodePort","value":30443}
     ]'
   ```

3. **Carregar as imagens no kind**
   ```bash
   kind load docker-image orders-service:local --name study-lab
   kind load docker-image inventory-service:local --name study-lab
   ```

4. **Aplicar os manifests**
   ```bash
   kubectl apply -f infra/k8s/base.yaml
   kubectl apply -f infra/k8s/mongodb/mongodb.yaml

   # inicializar o replica set do Mongo
   kubectl exec -n study-lab mongo-0 -- \
     mongosh --quiet --eval 'rs.initiate({
       _id: "rs0",
       members: [
         {_id: 0, host: "mongo-0.mongo.study-lab.svc.cluster.local:27017"},
         {_id: 1, host: "mongo-1.mongo.study-lab.svc.cluster.local:27017"},
         {_id: 2, host: "mongo-2.mongo.study-lab.svc.cluster.local:27017"}
       ]
     })'

   kubectl apply -f infra/k8s/kafka/kafka.yaml
   kubectl apply -f infra/k8s/services
   kubectl apply -f infra/k8s/ingress
   ```

5. **Verificar pods**
   ```bash
   kubectl get pods -n study-lab
   ```
   Deve listar Mongo, Kafka e os microserviços em estado `Running`.

## Testes Funcionais
- **Criar um pedido (dentro do cluster):**
  ```bash
  kubectl run curl --rm -i --image=curlimages/curl -n study-lab -- \
    curl -s http://orders-service/orders \
      -H 'Content-Type: application/json' \
      -d '{"sku":"ABC123","quantity":2}'
  ```

- **Consumir o tópico Kafka:**
  ```bash
  kubectl exec -n study-lab kafka-0 -- \
    /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server localhost:9092 \
      --topic orders.created \
      --from-beginning --timeout-ms 1000
  ```

- **Consultar o estoque via ingress:**
  ```bash
  curl http://inventory.localtest.me:8080/inventory/ABC123
  ```

## Observabilidade e Debug
- Logs:
  ```bash
  kubectl logs -f -l app=orders-service -n study-lab
  kubectl logs -f -l app=inventory-service -n study-lab
  ```
- Tópicos Kafka:
  ```bash
  kubectl exec -n study-lab kafka-0 -- \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
  ```
- Mongo:
  ```bash
  kubectl exec -n study-lab mongo-0 -- \
    bash -lc "printf 'use orders\n db.orders.countDocuments()\n' | mongosh --quiet"
  ```

## Limpeza
```bash
kind delete cluster --name study-lab
```

## Próximos Passos
Explore adaptações: ajustar réplicas, habilitar HPA, simular falhas nas réplicas, adicionar métricas ou tracing. O README cobre o essencial; use-o como base para ampliar seus experimentos em Kubernetes.
