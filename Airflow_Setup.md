# Airflow Setup and Lakehouse Pipeline

This guide describes the Airflow stack in `airflow_setup/`, what each setup file does, and how the DAG submits this application's Spark jobs. The Compose project also starts the supporting lakehouse, streaming, and analytics services.

## Files and their purpose

| File | Purpose |
| --- | --- |
| `airflow_setup/docker-compose.yml` | Defines the services and shared Docker network: Airflow and its PostgreSQL metadata DB, Spark master/worker, Polaris, MinIO, Kafka and Kafka UI, Trino, and Superset. It also declares the host volume mounts used for DAGs, logs, plugins, and JARs. |
| `airflow_setup/Dockerfile` | Builds the custom Airflow image on Airflow 2.10.2. It installs Java 17, the Apache Spark Airflow provider, and PySpark 3.5.2, then copies and runs the JAR download script to prepare dependencies. |
| `airflow_setup/airflow/dag.py` | Defines `spark_lakehouse_lean_pipeline`: checks connectivity/authentication, then submits the batch and streaming Spark applications to the Spark master. |
| `airflow_setup/airflow/jars.conf` | A pipe-delimited inventory of third-party Java JAR filenames and Maven download URLs. It is the input manifest for `download_jars.sh`; it does not list/build the two application JARs. |
| `airflow_setup/airflow/download_jar.sh` | Creates `/opt/airflow/lib`, reads `jars.conf`, and downloads any dependency JARs that are not already present. The Dockerfile and Airflow startup command both run it; existing files are skipped. Despite its filename, it downloads multiple JARs. |
| `airflow_setup/superset-config/superset-config.py` | Holds optional Superset settings, including its secret key, session cookie name, feature flags, and SQL Lab timeouts. Compose mounts a host directory for Superset configuration; verify the mount and filename/path if these settings need to be loaded. |
| `BatchLakehouse/src/main/resources/batch.conf` | Runtime settings for the batch Spark application, including MinIO and Polaris endpoints/credentials and Iceberg/Polaris settings. The DAG passes it to the batch driver's JVM using `-Dconfig.file`. |
| `StreamingLakehouse/src/main/resources/streaming.conf` | Runtime settings for the streaming application. It contains Kafka topic, broker and offset settings as well as MinIO, Polaris, and Iceberg settings; the DAG passes it to the streaming driver's JVM using `-Dconfig.file`. |

The `batch.conf` and `streaming.conf` files live in the application source trees, not under `airflow_setup/`. The DAG expects both at `/opt/airflow/lib`, so copy them into the host directory mounted as `/opt/airflow/lib` (along with the application JARs).

## Architecture

All containers join `local-iceberg-lakehouse` and use Compose service names for internal communication. Airflow submits work to Spark (`spark-master:7077`); Spark uses Polaris as its Iceberg REST catalog and MinIO for object storage. The streaming job also reads from Kafka (`kafka-broker:29092`).

| Service | Host address |
| --- | --- |
| Airflow UI | <http://localhost:8085> |
| Spark master UI / RPC | <http://localhost:8080> / `spark-master:7077` |
| Polaris | API: <http://localhost:8181>; health/management port: `8182` |
| MinIO | API: <http://localhost:9000>; console: <http://localhost:9001> |
| Kafka broker / Kafka UI | `localhost:9092` / <http://localhost:9090> |
| Trino | <http://localhost:8082> |
| Superset | <http://localhost:8088> |

## Prerequisites and host files

- Docker Engine and the Docker Compose plugin.
- The current Compose file uses absolute `/mnt/e/docker/airflow/...` paths (for example, in WSL). Create these directories or change the volume paths for your host.
- Compose mounts host directories for Airflow's `dags`, `logs`, `plugins`, and `lib`. It does **not** mount the repository's `airflow_setup/airflow/` directory as the DAG directory. For the configured WSL paths, prepare the DAG and runtime files like this:

  ```bash
  mkdir -p /mnt/e/docker/airflow/{dags,logs,plugins,lib,superset_config}
  cp airflow_setup/airflow/dag.py /mnt/e/docker/airflow/dags/dag.py
  cp BatchLakehouse/src/main/resources/batch.conf /mnt/e/docker/airflow/lib/batch.conf
  cp StreamingLakehouse/src/main/resources/streaming.conf /mnt/e/docker/airflow/lib/streaming.conf
  ```

- Build or otherwise provide these application JARs in `/mnt/e/docker/airflow/lib/` using the exact names referenced in the DAG:
  - `batchlakehouse_2.12-0.1.jar`
  - `sparkstructuredstreaming_2.12-0.1.jar`

  `download_jar.sh` retrieves only the supporting dependencies listed in `jars.conf`; it does not produce these application JARs. The same `lib` directory is mounted into Airflow and the Spark containers.
- Trino mounts `./trino/catalog` relative to the Compose project directory. Supply a Trino catalog configuration there if you plan to use Trino; Trino is not required for the Airflow DAG's Spark submissions.

## Start the stack

From the repository root:

```bash
docker compose -f airflow_setup/docker-compose.yml up --build -d
docker compose -f airflow_setup/docker-compose.yml ps
```

The Airflow container waits for the metadata database health check and Spark master startup. Its startup command downloads any missing supporting JARs, migrates the Airflow database, creates/resets the local admin user, registers the `spark_default` Spark connection, then starts the scheduler and webserver. Open <http://localhost:8085>; the configured local login is `admin` / `password`.

> **Development credentials only:** the Compose file and application configs contain fixed example credentials for local Airflow, PostgreSQL, Polaris, MinIO, and Superset. Do not expose this stack to untrusted networks or reuse these credentials outside local development.

## What the DAG does

The DAG is named `spark_lakehouse_lean_pipeline`, scheduled `@daily` from 2025-01-01, with `catchup=False` (missed daily runs are not backfilled).

1. `pre_flight_check` checks TCP connectivity to Polaris, MinIO, and the Spark master, then requests a Polaris client-credentials token. Failure prevents the Spark tasks from running.
2. After the check passes, two tasks run in parallel:
   - `execute_lakehouse_batch` submits `batchlakehouse_2.12-0.1.jar` with main class `com.spark.app.NycTaxiDataAnalysis`. It passes a NYC TLC data URL, input-file arguments, and a boolean-like `true` argument.
   - `execute_lakehouse_streaming` submits `sparkstructuredstreaming_2.12-0.1.jar` with main class `com.spark.appStreaming.StreamingTransactions`, plus the Kafka Spark package and Hadoop AWS package.

Both target `spark://spark-master:7077`. The DAG resolves the Airflow container's IP for Spark's driver callback and binds the driver to `0.0.0.0`; its fallback IP, `172.18.0.1`, may need changing on a different Docker network. Spark application settings are loaded from the mounted `batch.conf` and `streaming.conf` files described above.

## Monitor and stop

```bash
docker compose -f airflow_setup/docker-compose.yml logs -f airflow
docker compose -f airflow_setup/docker-compose.yml logs -f spark-master spark-worker
docker compose -f airflow_setup/docker-compose.yml down
```

Use the Airflow UI to inspect DAG runs, task status, and task logs. `down` removes containers and the network; host-mounted DAGs, logs, configs, and JARs remain on the host. Compose also declares a named Spark Ivy cache volume.

## Configuration notes

- Use Compose service names for container-to-container URLs; `localhost` inside a container refers to that container, not another service.
- The Superset config directory is mounted from a separate absolute host path in the current Compose file. The repository config filename uses a hyphen (`superset-config.py`); confirm the expected filename and Superset config path before relying on those settings.
- Several service images use the `latest` tag. Pin versions for repeatable environments.
