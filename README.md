# FluxPipe

FluxPipe is an MVP CDC pipeline: MySQL → Debezium/Kafka → Go Worker → MySQL.
It uses at-least-once delivery. The worker writes to MySQL in a local
transaction and commits the Kafka offset only after the target write succeeds.
The target projection is idempotent by the Kafka event key.

## Prerequisites

- Linux x86-64
- Go 1.26 or newer (the VM currently has Go 1.26.8)
- Docker Engine and Docker Compose v2
- Internet access to pull container images and Go modules

Docker Engine and the Compose plugin are installed on the target VM. Use `sudo docker` because the `user` account is not in the root-equivalent `docker` group.

## Start the local stack

~~~
cp .env.example .env
sudo docker compose up --build -d
sudo docker compose ps
~~~

The stack exposes:

- FluxPipe API: http://localhost:18080
- Debezium Connect: http://localhost:8083
- Source MySQL: localhost:3307, database fluxpipe_source
- Target MySQL: localhost:3308, database fluxpipe_target
- Kafka: localhost:9092
- PostgreSQL metadata: localhost:5432

After services are up, register the MySQL CDC connector:

~~~
curl -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  --data-binary @deploy/debezium/mysql-connector.json
curl http://localhost:8083/connectors/fluxpipe-mysql-source/status
~~~

The CDC account needs `REPLICATION SLAVE`, `REPLICATION CLIENT`, and `RELOAD` privileges. `deploy/mysql/source.sql` grants these when the source database is initialized for the first time. If the volume already exists, apply the `GRANT RELOAD ON *.* TO 'fluxpipe'@'%';` statement once as MySQL root.

## Create and run a task

Create a task for the Debezium topic:

~~~
curl -X POST http://localhost:18080/api/v1/tasks \
  -H 'Content-Type: application/json' \
  -d '{"name":"mysql-events-to-mysql","topic":"fluxpipe.fluxpipe_source.events"}'
~~~

Copy the returned task ID and start the task:

~~~
curl -X POST http://localhost:18080/api/v1/tasks/<task-id>/actions/start
sudo env FLUXPIPE_TASK_ID=<task-id> docker compose --profile worker run --rm worker
~~~

The worker checks task state from PostgreSQL. Start the task before starting
its worker process. Run one worker process per task in this MVP.

Pause, resume, or stop a running worker:

~~~
curl -X POST http://localhost:18080/api/v1/tasks/<task-id>/actions/pause
curl -X POST http://localhost:18080/api/v1/tasks/<task-id>/actions/resume
curl -X POST http://localhost:18080/api/v1/tasks/<task-id>/actions/stop
~~~

Debezium continues writing to Kafka while a worker is paused. Kafka retention
and MySQL binlog retention are finite; set both to exceed the supported pause
window in any production deployment.

Insert a source event:

~~~
sudo docker compose exec mysql-source mysql -ufluxpipe -pfluxpipe_dev fluxpipe_source \
  -e "INSERT INTO events(payload) VALUES ('{\"message\":\"from source\"}')"
~~~

Inspect the target projection:

~~~
sudo docker compose exec mysql-target mysql -ufluxpipe -pfluxpipe_dev fluxpipe_target \
  -e 'SELECT event_key, payload, deleted, updated_at FROM fluxpipe_records'
~~~

## API

| Method | Route | Purpose |
|---|---|---|
| GET | /healthz | Liveness check |
| POST | /api/v1/tasks | Create task with name and Kafka topic |
| GET | /api/v1/tasks | List tasks |
| GET | /api/v1/tasks/{id} | Get one task |
| POST | /api/v1/tasks/{id}/actions/start | Start consumption |
| POST | /api/v1/tasks/{id}/actions/pause | Pause consumption |
| POST | /api/v1/tasks/{id}/actions/resume | Resume consumption |
| POST | /api/v1/tasks/{id}/actions/stop | Stop worker |

## Current limits

- One MySQL source connector and one MySQL target adapter.
- One worker process per task; CP does not yet create or scale worker processes.
- The MySQL sink writes a generic event-key/payload projection.
- Failed records are published to a topic suffixed with .dlq after bounded
  retries. DLQ replay tooling is not included yet.
- No authentication, authorization, TLS, ClickHouse adapter, Kubernetes
  controller, production high availability, or automatic scaling.
- Development credentials in Compose are for local use only.

The next implementation steps are task-worker reconciliation, configuration
versioning, metrics, authentication, production secret management, and
failure-injection/load validation.
