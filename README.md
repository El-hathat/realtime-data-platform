# Real-Time Data Platform

A hands-on data engineering project that simulates a real-time video-streaming event pipeline. Python generates user activity events, Kafka transports them, a Python consumer processes them, and PostgreSQL stores the resulting records for querying and analysis.

The repository also contains the first Kubernetes learning manifests and a Kind cluster configuration. The current Kubernetes files are introductory resources; the Docker Compose pipeline is the main application architecture at this stage.

## Architecture

![Real-Time Data Platform architecture](docs/architecture.svg)

### Event flow

1. **Python Producer** generates events such as `video_started`, `video_paused`, `video_completed`, `video_liked`, and `user_registered`.
2. **Apache Kafka** receives the events in the `video-events` topic.
3. **Python Consumer** reads events from Kafka and writes them to PostgreSQL.
4. **PostgreSQL** stores the event records in the `video_events` table for later querying and analytics.

The Docker Compose setup runs the application components as containers and provides a local development environment.

## Technology stack

| Component | Technology | Responsibility |
|---|---|---|
| Event producer | Python | Generates streaming events |
| Message broker | Apache Kafka | Buffers and distributes events |
| Event consumer | Python, kafka-python | Consumes Kafka messages and persists them |
| Database | PostgreSQL | Stores processed events |
| Containerization | Docker | Packages the producer and consumer |
| Local orchestration | Docker Compose | Runs the application services together |
| Kubernetes lab | Kind, kubectl, Kubernetes YAML | Provides a local cluster for learning Kubernetes |

## Repository structure

```text
realtime-data-platform/
├── consumer/
│   ├── consumer.py
│   ├── Dockerfile
│   └── requirements.txt
├── database/
│   └── init.sql
├── k8s/
│   ├── 00-namespace.yaml
│   ├── 01-test-pod.yaml
│   ├── 02-nginx-deployment.yaml
│   └── kind-config.yaml
├── producer/
│   ├── producer.py
│   ├── Dockerfile
│   └── requirements.txt
├── scripts/
│   └── kafka-test.sh
├── .env
├── .gitignore
└── docker-compose.yml
```

## Prerequisites

- Docker Engine
- Docker Compose plugin (`docker compose`)
- Python 3 (only needed if running the Python applications outside containers)
- Optional for the Kubernetes exercises: `kubectl` and Kind

## Run with Docker Compose

1. Clone the repository and move into the project directory:

   ```bash
   git clone https://github.com/El-hathat/realtime-data-platform.git
   cd realtime-data-platform
   ```

2. Review the environment variables in `.env`. The values in a local development file should not be reused in production.

3. Build and start the services:

   ```bash
   docker compose up --build -d
   ```

4. Check the running containers:

   ```bash
   docker compose ps
   ```

5. Follow the producer and consumer logs:

   ```bash
   docker compose logs -f producer consumer
   ```

6. Inspect the database (adjust credentials if your `.env` differs):

   ```bash
   docker compose exec postgres psql -U admin -d analytics
   ```

   Then query the events:

   ```sql
   SELECT event_type, COUNT(*)
   FROM video_events
   GROUP BY event_type
   ORDER BY COUNT(*) DESC;
   ```

Stop the stack:

```bash
docker compose down
```

Stop the stack and remove its named volumes (this deletes persisted local data):

```bash
docker compose down -v
```

## Kubernetes learning environment

The `k8s/` directory currently contains a Kind cluster configuration, a namespace manifest, a test Pod manifest, and an Nginx Deployment manifest.

Create the local cluster using the configuration:

```bash
kind create cluster --config k8s/kind-config.yaml
```

Apply the namespace and introductory workloads:

```bash
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/01-test-pod.yaml
kubectl apply -f k8s/02-nginx-deployment.yaml
```

Inspect the resources:

```bash
kubectl get nodes
kubectl get all -n data-platform
```

> The namespace name used by the commands above is `data-platform`, matching the learning setup. If you change the namespace in `00-namespace.yaml`, update the commands accordingly.

## Useful Docker commands

```bash
# View service status
docker compose ps

# Follow all service logs
docker compose logs -f

# Rebuild and restart services
docker compose up --build -d

# Stop containers and network (keep named volumes)
docker compose down
```

## Development notes

- The event pipeline is intended for local development and learning, not production deployment as-is.
- Keep real credentials out of version control. Use secure secret management for deployed environments.
- Kafka and PostgreSQL persistence, replication, backups, monitoring, and failure recovery should be designed before production use.
- The current Kubernetes manifests are introductory exercises. They do not yet deploy the complete Kafka–consumer–PostgreSQL application to Kubernetes.

## Roadmap

Potential next steps for the project:

- Deploy Kafka and the application workloads to Kubernetes.
- Add Kubernetes Services, ConfigMaps, and Secrets.
- Add persistent storage and StatefulSets for stateful components.
- Configure readiness and liveness probes.
- Add Horizontal Pod Autoscaling (HPA) and metrics.
- Explore KEDA for event-driven scaling of Kafka consumers.
- Add monitoring and dashboards with Prometheus and Grafana.

## License

Mohamed El Hathat © 2026 .