# Databricks data quality refresh E2E

The DAG uses Airflow 3.3.0, Postgres, LocalExecutor and a triggerer. Compose mounts the Databricks provider from the Airflow checkout under test. The UI listens on localhost port 8096.

## Run the DAG

1. Prepare a fresh managed Delta table with one integer column named `importe` and two rows, 10 and 20. Create a snapshot monitor for the table in the same workspace, with its output schema set to the schema of the monitored table. Wait for the monitor to become active.
2. Put the three-level table name in `DQ_TABLE`, the SQL warehouse ID in `DATABRICKS_WAREHOUSE_ID`, the absolute Airflow checkout path in `AIRFLOW_SOURCE_DIR`, and a random secret in `AIRFLOW_JWT_SECRET`. Put `DATABRICKS_CONNECTIONS_FILE` in the same private env file pointing to a container-readable connection JSON with a `databricks_default` connection to the workspace. Keep credentials outside the repository.
3. From the root of this worktree run the commands below. The first command builds the same base image used by the warehouse E2E and is only needed if that image is missing.

```sh
docker build -t airflow-databricks-agent-e2e:latest -f airflow/Dockerfile.data-quality airflow
docker compose --env-file /path/to/runtime.env -f airflow/docker-compose.data-quality.yml up -d
```

4. In the UI, unpause and trigger `databricks_data_quality_e2e`. The first refresh waits on a worker. A SQL assertion checks that the latest profile mean is 15. The next task inserts 60, the second refresh defers to the triggerer, and a second SQL assertion checks that the mean is 30.
5. The final task deliberately raises an exception on try 1 immediately after the mixin has persisted the real refresh identity. On try 2 the task reconnects. Compare the saved refresh ID, XCom, and Databricks refresh history. Monitor creation can itself start an initial refresh.
6. After collecting evidence, delete the test monitor and its dedicated resources, restore the warehouse to its original state, and stop the local stack with the same Compose project. Prepare fresh starting data before rerunning.
