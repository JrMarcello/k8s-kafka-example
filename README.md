# Kubernetes Lab: Orders & Inventory Microservices

This repository provisions a study environment for Kubernetes using **kind**, **Kafka**, and **MongoDB**. Two Node.js/TypeScript microservices communicate asynchronously through Kafka while persisting state in a Mongo replica set.

## Architecture
- **orders-service** – Receives `POST /orders`, stores the order, and publishes an event to Kafka (`orders.created`).
- **inventory-service** – Consumes the Kafka topic and decrements stock in Mongo; exposes `GET /inventory/:sku`.
- **Kafka (Apache 3.7.0, KRaft)** – Single broker inside the cluster.
- **MongoDB 6.0** – StatefulSet with 1 primary + 2 secondaries.
- **Ingress NGINX** – Exposes the services locally through `orders.localtest.me` and `inventory.localtest.me`.

## Repository Layout
```
services/
  orders-service/         # Express API + Kafka producer
  inventory-service/      # Express API + Kafka consumer
infra/
  k8s/
    kind-config.yaml      # kind cluster definition (2 control-plane, 3 workers)
    base.yaml             # Namespace, ConfigMap, Secret
    mongodb/              # Mongo Service + StatefulSet
    kafka/                # Kafka Service + StatefulSet (KRaft)
    services/             # Deployments & Services for both microservices
    ingress/              # Ingress rules for the HTTP endpoints
STUDY_GUIDE.md            # Step-by-step study guide (detailed)
README.md                 # Quick start (this file)
```

## Prerequisites
- Docker Desktop (with ≥4 CPUs, ≥8GB RAM allocated).
- Node.js 20+ (for local builds).
- `kubectl` (matching your cluster version).
- `kind` v0.23+.
- Optional: `kubectl` plugins (`k9s`, `stern`) and `mkcert` if you want local TLS.

Ensure `/etc/hosts` includes:
```
127.0.0.1 orders.localtest.me inventory.localtest.me
```

## Quick Start
1. **Build microservice images**  
   ```bash
   docker build -t orders-service:local services/orders-service
   docker build -t inventory-service:local services/inventory-service
   ```

2. **Create the kind cluster**  
   ```bash
   kind create cluster --name study-lab --config infra/k8s/kind-config.yaml
   kubectl apply -f https://raw.githubusercontent.com/kubernetes/ingress-nginx/controller-v1.10.0/deploy/static/provider/kind/deploy.yaml
   # Convert ingress service to NodePort if needed:
   kubectl patch svc ingress-nginx-controller -n ingress-nginx \
     --type='json' \
     -p='[
       {"op":"replace","path":"/spec/type","value":"NodePort"},
       {"op":"replace","path":"/spec/ports/0/nodePort","value":30080},
       {"op":"replace","path":"/spec/ports/1/nodePort","value":30443}
     ]'
   ```

3. **Push images into kind**  
   ```bash
   kind load docker-image orders-service:local --name study-lab
   kind load docker-image inventory-service:local --name study-lab
   ```

4. **Bootstrap Kubernetes manifests**  
   ```bash
   kubectl apply -f infra/k8s/base.yaml
   kubectl apply -f infra/k8s/mongodb/mongodb.yaml
   # wait for pods, then initialise replica set
   kubectl exec -n study-lab mongo-0 -- \
     mongosh --quiet --eval 'rs.initiate({
       _id: "rs0",
       members: [
         {_id:0, host:"mongo-0.mongo.study-lab.svc.cluster.local:27017"},
         {_id:1, host:"mongo-1.mongo.study-lab.svc.cluster.local:27017"},
         {_id:2, host:"mongo-2.mongo.study-lab.svc.cluster.local:27017"}
       ]
     })'

   kubectl apply -f infra/k8s/kafka/kafka.yaml
   kubectl apply -f infra/k8s/services
   kubectl apply -f infra/k8s/ingress
   ```

5. **Verify pods**  
   ```bash
   kubectl get pods -n study-lab
   ```
   All microservices plus Kafka/Mongo should show `Running`.

## Functional Test
Produce a sample order (inside the cluster):
```bash
kubectl run curl --rm -i --image=curlimages/curl -n study-lab -- \
  curl -s http://orders-service/orders \
    -H 'Content-Type: application/json' \
    -d '{"sku":"ABC123","quantity":2}'
```

Consume the Kafka topic (from the broker pod):
```bash
kubectl exec -n study-lab kafka-0 -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic orders.created \
    --from-beginning --timeout-ms 1000
```

Query inventory through the ingress:
```bash
curl http://inventory.localtest.me:8080/inventory/ABC123
```

## Observability Tips
- `kubectl logs -f -l app=orders-service -n study-lab`
- `kubectl logs -f -l app=inventory-service -n study-lab`
- `kubectl exec -n study-lab kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list`
- Mongo inspection:
  ```bash
  kubectl exec -n study-lab mongo-0 -- \
    bash -lc "printf 'use orders\n db.orders.countDocuments()\n' | mongosh --quiet"
  ```

## Cleanup
```bash
kind delete cluster --name study-lab
```

Refer to `STUDY_GUIDE.md` for a more detailed, step-by-step exploration that includes HPA experiments, chaos scenarios, and observability extensions.
