# Guia de Estudo: Kubernetes com Kind

## Objetivo
Construir um ambiente de estudo com dois microserviços Node.js/TypeScript, MongoDB replicado (1 primário + 2 secundários) e Kafka para comunicação assíncrona, executando tudo em um cluster Kind.

---

## 1. Preparação do Ambiente
- **Instale** Node.js 20+, Docker Desktop, `kubectl`, `kind`, `k9s` (opcional) e `mkcert` (para ingress HTTPS local).
- **Valide** cada instalação: `node --version`, `docker --version`, `kubectl version --client`, `kind --version`, `k9s version`, `mkcert --version`.
- **Ajuste recursos**: no Docker Desktop (ou engine que estiver usando), reserve pelo menos 4 CPUs e 8 GB de RAM para comportar os 5 nós Kind.
- **Crie o workspace**:
  ```bash
  mkdir -p ~/Workspace/k8s-study
  cd ~/Workspace/k8s-study
  git init
  ```
- **Estruture o projeto**:
  ```
  services/orders-service
  services/inventory-service
  infra/k8s/kafka
  infra/k8s/mongodb
  infra/k8s/services
  infra/k8s/ingress
  scripts
  ```
- **Configure o cluster Kind** (5 nós enxutos: 2 control-plane + 3 workers) e salve `infra/k8s/kind-config.yaml`.
  ```yaml
  kind: Cluster
  apiVersion: kind.x-k8s.io/v1alpha4
  nodes:
    - role: control-plane
      extraPortMappings:
        - containerPort: 30080
          hostPort: 8080
          protocol: TCP
    - role: control-plane
    - role: worker
    - role: worker
    - role: worker
  ```

---

## 2. Serviços Node.js/TypeScript
### Orders Service
- Na pasta `services/orders-service`, crie `package.json`, `tsconfig.json` e `src/`.
- Exemplo de `package.json`:
  ```json
  {
    "name": "orders-service",
    "version": "1.0.0",
    "scripts": {
      "dev": "ts-node-dev --respawn --transpile-only src/index.ts",
      "build": "tsc -p tsconfig.json",
      "start": "node dist/index.js"
    },
    "dependencies": {
      "dotenv": "^16.4.0",
      "express": "^4.18.2",
      "kafkajs": "^2.2.4",
      "mongoose": "^7.6.3",
      "pino": "^8.15.0"
    },
    "devDependencies": {
      "@types/express": "^4.17.21",
      "@types/node": "^20.11.17",
      "ts-node-dev": "^2.0.0",
      "typescript": "^5.3.3"
    }
  }
  ```
- `tsconfig.json`:
  ```json
  {
    "compilerOptions": {
      "target": "ES2020",
      "module": "CommonJS",
      "outDir": "dist",
      "rootDir": "src",
      "strict": true,
      "esModuleInterop": true,
      "skipLibCheck": true
    },
    "include": ["src"]
  }
  ```
- Código principal:
  ```ts
  // src/index.ts
  import 'dotenv/config';
  import express from 'express';
  import pino from 'pino';
  import { connectMongo } from './mongo';
  import { buildKafkaProducer } from './kafka';
  import { Order } from './models/order';

  const log = pino({ name: 'orders-service' });
  const app = express();
  app.use(express.json());

  const kafkaTopic = process.env.KAFKA_TOPIC ?? 'orders.created';
  const port = Number(process.env.PORT ?? 3000);

  async function main() {
    const mongo = await connectMongo();
    const producer = await buildKafkaProducer();

    app.post('/orders', async (req, res) => {
      try {
        const { sku, quantity } = req.body;
        const order = await Order.create({ sku, quantity });
        await producer.send({
          topic: kafkaTopic,
          messages: [{ value: JSON.stringify({ orderId: order.id, sku, quantity }) }]
        });
        res.status(201).json(order);
      } catch (err) {
        log.error({ err }, 'failed to process order');
        res.status(500).json({ message: 'internal error' });
      }
    });

    app.get('/health', (_req, res) => res.json({ status: 'ok' }));

    app.listen(port, () => log.info({ port }, 'orders-service ready'));

    process.on('SIGTERM', async () => {
      log.info('shutting down');
      await producer.disconnect();
      await mongo.disconnect();
      process.exit(0);
    });
  }

  main().catch((err) => {
    log.error({ err }, 'startup failure');
    process.exit(1);
  });
  ```
- Conexão Mongo (`src/mongo.ts`):
  ```ts
  import mongoose from 'mongoose';

  export async function connectMongo() {
    const uri = process.env.MONGO_URI ?? 'mongodb://mongo-0.mongo:27017/orders?replicaSet=rs0';
    await mongoose.connect(uri, {
      serverSelectionTimeoutMS: 5000,
      retryWrites: true,
      maxPoolSize: 10
    });
    return mongoose;
  }
  ```
- Kafka producer (`src/kafka.ts`):
  ```ts
  import { Kafka, logLevel } from 'kafkajs';

  export async function buildKafkaProducer() {
    const brokers = (process.env.KAFKA_BROKERS ?? 'kafka.study-lab.svc.cluster.local:9092').split(',');
    const kafka = new Kafka({ brokers, clientId: 'orders-service', logLevel: logLevel.INFO });
    const producer = kafka.producer();
    await producer.connect();
    return producer;
  }
  ```
- Modelo (`src/models/order.ts`):
  ```ts
  import { Schema, model } from 'mongoose';

  const orderSchema = new Schema(
    {
      sku: { type: String, required: true },
      quantity: { type: Number, required: true }
    },
    { timestamps: true }
  );

  export const Order = model('Order', orderSchema);
  ```

### Inventory Service
- Estrutura similar em `services/inventory-service`.
- Código principal:
  ```ts
  import 'dotenv/config';
  import express from 'express';
  import pino from 'pino';
  import { connectMongo } from './mongo';
  import { buildKafkaConsumer } from './kafka';
  import { Inventory } from './models/inventory';

  const log = pino({ name: 'inventory-service' });
  const app = express();
  const kafkaTopic = process.env.KAFKA_TOPIC ?? 'orders.created';
  const port = Number(process.env.PORT ?? 3001);

  async function main() {
    await connectMongo();
    const consumer = await buildKafkaConsumer(kafkaTopic);

    app.get('/inventory/:sku', async (req, res) => {
      const doc = await Inventory.findOne({ sku: req.params.sku });
      res.json({ sku: req.params.sku, quantity: doc?.quantity ?? 0 });
    });

    app.get('/health', (_req, res) => res.json({ status: 'ok' }));

    app.listen(port, () => log.info({ port }, 'inventory-service ready'));

    process.on('SIGTERM', async () => {
      log.info('shutting down');
      await consumer.disconnect();
      process.exit(0);
    });
  }

  main().catch((err) => {
    log.error({ err }, 'startup failure');
    process.exit(1);
  });
  ```
- Kafka consumer (`src/kafka.ts`):
  ```ts
  import { Kafka, logLevel } from 'kafkajs';
  import { Inventory } from './models/inventory';

  export async function buildKafkaConsumer(topic: string) {
    const brokers = (process.env.KAFKA_BROKERS ?? 'kafka.study-lab.svc.cluster.local:9092').split(',');
    const kafka = new Kafka({ brokers, clientId: 'inventory-service', logLevel: logLevel.INFO });
    const consumer = kafka.consumer({ groupId: 'inventory-service' });

    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: false });

    await consumer.run({
      eachMessage: async ({ message }) => {
        if (!message.value) return;
        const payload = JSON.parse(message.value.toString());
        await Inventory.updateOne(
          { sku: payload.sku },
          { $inc: { quantity: -payload.quantity } },
          { upsert: true }
        );
      }
    });

    return consumer;
  }
  ```
- Modelo (`src/models/inventory.ts`):
  ```ts
  import { Schema, model } from 'mongoose';

  const inventorySchema = new Schema(
    {
      sku: { type: String, required: true, unique: true },
      quantity: { type: Number, required: true, default: 0 }
    },
    { timestamps: true }
  );

  export const Inventory = model('Inventory', inventorySchema);
  ```

---

## 3. Dockerização
- Crie `Dockerfile` idênticos para ambos os serviços:
  ```dockerfile
  FROM node:20-alpine AS deps
  WORKDIR /app
  COPY package.json package-lock.json* tsconfig.json ./
  RUN npm ci

  FROM node:20-alpine
  WORKDIR /app
  COPY --from=deps /app/node_modules ./node_modules
  COPY package.json tsconfig.json ./
  COPY src ./src
  RUN npm run build && npm prune --production
  EXPOSE 3000
  CMD ["node", "dist/index.js"]
  ```
- Configure `.dockerignore` (para ambos):
  ```
  node_modules
  dist
  npm-debug.log
  ```

---

## 4. Manifestos Kubernetes
### Namespace, Secrets e ConfigMaps
```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: study-lab
---
apiVersion: v1
kind: Secret
metadata:
  name: mongo-secret
  namespace: study-lab
type: Opaque
stringData:
  mongo-uri: mongodb://mongo-0.mongo.study-lab.svc.cluster.local:27017,mongo-1.mongo.study-lab.svc.cluster.local:27017,mongo-2.mongo.study-lab.svc.cluster.local:27017/orders?replicaSet=rs0
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: services-config
  namespace: study-lab
data:
  kafka-brokers: kafka.study-lab.svc.cluster.local:9092
  kafka-topic: orders.created
```

### MongoDB Replica Set
```yaml
apiVersion: v1
kind: Service
metadata:
  name: mongo
  namespace: study-lab
spec:
  clusterIP: None
  selector:
    app: mongo
  ports:
    - port: 27017
      name: mongo
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: mongo
  namespace: study-lab
spec:
  serviceName: mongo
  replicas: 3
  selector:
    matchLabels:
      app: mongo
  template:
    metadata:
      labels:
        app: mongo
    spec:
      containers:
        - name: mongo
          image: mongo:6.0
          args: ["--replSet", "rs0", "--bind_ip_all"]
          ports:
            - containerPort: 27017
          readinessProbe:
            exec:
              command: ["mongosh", "--quiet", "--eval", "db.adminCommand('ping')"]
            initialDelaySeconds: 5
            periodSeconds: 10
          volumeMounts:
            - name: mongo-data
              mountPath: /data/db
  volumeClaimTemplates:
    - metadata:
        name: mongo-data
      spec:
        accessModes: ["ReadWriteOnce"]
        resources:
          requests:
            storage: 1Gi
```

### Kafka com KRaft
```yaml
apiVersion: v1
kind: Service
metadata:
  name: kafka
  namespace: study-lab
spec:
  selector:
    app: kafka
  ports:
    - name: kafka
      port: 9092
      targetPort: 9092
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: kafka
  namespace: study-lab
spec:
  serviceName: kafka
  replicas: 1
  selector:
    matchLabels:
      app: kafka
  template:
    metadata:
      labels:
        app: kafka
    spec:
      containers:
        - name: kafka
          image: bitnami/kafka:3.6
          ports:
            - containerPort: 9092
            - containerPort: 9093
          env:
            - name: KAFKA_CFG_PROCESS_ROLES
              value: broker,controller
            - name: KAFKA_CFG_NODE_ID
              value: "0"
            - name: KAFKA_CFG_CONTROLLER_QUORUM_VOTERS
              value: "0@kafka-0.kafka.study-lab.svc.cluster.local:9093"
            - name: KAFKA_CFG_CONTROLLER_LISTENER_NAMES
              value: CONTROLLER
            - name: KAFKA_CFG_LISTENERS
              value: PLAINTEXT://:9092,CONTROLLER://:9093
            - name: KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP
              value: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
            - name: KAFKA_CFG_ADVERTISED_LISTENERS
              value: PLAINTEXT://kafka.study-lab.svc.cluster.local:9092
            - name: KAFKA_ENABLE_KRAFT
              value: "yes"
          volumeMounts:
            - name: data
              mountPath: /bitnami/kafka
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: ["ReadWriteOnce"]
        resources:
          requests:
            storage: 1Gi
```

### Deployments e Services
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: orders-service
  namespace: study-lab
spec:
  replicas: 1
  selector:
    matchLabels:
      app: orders-service
  template:
    metadata:
      labels:
        app: orders-service
    spec:
      containers:
        - name: orders-service
          image: orders-service:local
          imagePullPolicy: IfNotPresent
          env:
            - name: PORT
              value: "3000"
            - name: KAFKA_TOPIC
              valueFrom:
                configMapKeyRef:
                  name: services-config
                  key: kafka-topic
            - name: KAFKA_BROKERS
              valueFrom:
                configMapKeyRef:
                  name: services-config
                  key: kafka-brokers
            - name: MONGO_URI
              valueFrom:
                secretKeyRef:
                  name: mongo-secret
                  key: mongo-uri
          ports:
            - containerPort: 3000
          readinessProbe:
            httpGet:
              path: /health
              port: 3000
            initialDelaySeconds: 5
            periodSeconds: 10
---
apiVersion: v1
kind: Service
metadata:
  name: orders-service
  namespace: study-lab
spec:
  selector:
    app: orders-service
  ports:
    - port: 80
      targetPort: 3000
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: inventory-service
  namespace: study-lab
spec:
  replicas: 1
  selector:
    matchLabels:
      app: inventory-service
  template:
    metadata:
      labels:
        app: inventory-service
    spec:
      containers:
        - name: inventory-service
          image: inventory-service:local
          imagePullPolicy: IfNotPresent
          env:
            - name: PORT
              value: "3001"
            - name: KAFKA_TOPIC
              valueFrom:
                configMapKeyRef:
                  name: services-config
                  key: kafka-topic
            - name: KAFKA_BROKERS
              valueFrom:
                configMapKeyRef:
                  name: services-config
                  key: kafka-brokers
            - name: MONGO_URI
              valueFrom:
                secretKeyRef:
                  name: mongo-secret
                  key: mongo-uri
          ports:
            - containerPort: 3001
          readinessProbe:
            httpGet:
              path: /health
              port: 3001
            initialDelaySeconds: 5
            periodSeconds: 10
---
apiVersion: v1
kind: Service
metadata:
  name: inventory-service
  namespace: study-lab
spec:
  selector:
    app: inventory-service
  ports:
    - port: 80
      targetPort: 3001
```

### Ingress NGINX
```yaml
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: services-ingress
  namespace: study-lab
  annotations:
    nginx.ingress.kubernetes.io/rewrite-target: /$1
spec:
  ingressClassName: nginx
  rules:
    - host: orders.localtest.me
      http:
        paths:
          - path: /(.*)
            pathType: Prefix
            backend:
              service:
                name: orders-service
                port:
                  number: 80
    - host: inventory.localtest.me
      http:
        paths:
          - path: /(.*)
            pathType: Prefix
            backend:
              service:
                name: inventory-service
                port:
                  number: 80
```

---

## 5. Deploy no Kind
1. **Crie o cluster**:
   ```bash
   kind create cluster --name study-lab --config infra/k8s/kind-config.yaml
   ```
2. **Instale ingress controller**:
   ```bash
   kubectl apply -f https://raw.githubusercontent.com/kubernetes/ingress-nginx/controller-v1.10.0/deploy/static/provider/kind/deploy.yaml
   ```
3. **Namespace/Config**:
   ```bash
   kubectl apply -f infra/k8s/base.yaml
   ```
4. **Build imagens**:
   ```bash
   docker build -t orders-service:local services/orders-service
   docker build -t inventory-service:local services/inventory-service
   kind load docker-image orders-service:local --name study-lab
   kind load docker-image inventory-service:local --name study-lab
   ```
5. **MongoDB**:
   ```bash
   kubectl apply -f infra/k8s/mongodb/mongodb.yaml
   kubectl wait --for=condition=ready pod/mongo-0 -n study-lab --timeout=180s
   kubectl exec -n study-lab mongo-0 -- mongo --eval 'rs.initiate({ _id: "rs0", members: [{ _id: 0, host: "mongo-0.mongo:27017" }, { _id: 1, host: "mongo-1.mongo:27017" }, { _id: 2, host: "mongo-2.mongo:27017" }] })'
   kubectl exec -n study-lab mongo-0 -- mongosh --eval 'use orders; db.inventories.createIndex({ sku: 1 }, { unique: true })'
   ```
6. **Kafka**:
   ```bash
   kubectl apply -f infra/k8s/kafka/kafka.yaml
   kubectl wait --for=condition=ready pod/kafka-0 -n study-lab --timeout=180s
   ```
7. **Deploy serviços + ingress**:
   ```bash
   kubectl apply -f infra/k8s/services
   kubectl apply -f infra/k8s/ingress
   kubectl get pods -n study-lab
   kubectl logs deployment/orders-service -n study-lab
   kubectl logs deployment/inventory-service -n study-lab
   ```
8. **Hosts locais**: adicione em `/etc/hosts`:
   ```
   127.0.0.1 orders.localtest.me inventory.localtest.me
   ```

---

## 6. Validação
- **Criar pedido**:
  ```bash
  curl -X POST http://orders.localtest.me/orders \
    -H 'Content-Type: application/json' \
    -d '{"sku":"ABC123","quantity":2}'
  ```
- **Checar estoque**:
  ```bash
  curl http://inventory.localtest.me/inventory/ABC123
  ```
- **Monitorar**: use `k9s` ou `kubectl describe` para ver eventos e readiness.
- **Falha controlada**:
  ```bash
  kubectl scale statefulset mongo --replicas=2 -n study-lab
  kubectl get pods -n study-lab
  ```
  Observe a eleição de novo primário e depois restaure para 3 réplicas.

---

## 7. Explorações Avançadas
1. **Autoscaling**:
   ```bash
   kubectl autoscale deployment orders-service --cpu-percent=50 --min=1 --max=3 -n study-lab
   kubectl run hey --image=peterevans/hey -n study-lab -- \
     /hey -n 1000 -c 20 -m POST -H 'Content-Type: application/json' \
     -d '{"sku":"SKU","quantity":1}' \
     http://orders-service.study-lab.svc.cluster.local/orders
   ```
2. **Testes automatizados**: adicione `npm test`, configure Jest/Vitest e execute em pipeline.
3. **Schema registry**: integre Redpanda Console ou Confluent Schema Registry para contratos de mensagens.
4. **Helm/Kustomize**: parametrize ambientes (dev/staging/prod) com sobreposições.
5. **Observabilidade**: inclua Prometheus+Grafana+Loki para métricas, dashboards e logs centralizados.
6. **RabbitMQ** (alternativa): substitua Kafka e compare fluxo/eventualidades.

---

## Próximos Passos Recomendados
1. Versione todos os manifests/scripts e documente resultados no repositório (README, diagramas, anotações).
2. Registre dúvidas e descobertas em issues para revisar posteriormente.
3. Explore upgrades: autenticação entre serviços, policies de segurança, e pipelines GitHub Actions para build/deploy automático.
