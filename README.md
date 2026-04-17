# Order Intelligence CDC Package

This package gives you a runnable local project:

Postgres -> Debezium -> Kafka -> Python consumer -> DuckDB -> dbt -> Jupyter checks

## What you need first

1. Install Docker Desktop.
2. Install Python 3.10 or newer.
3. Open a terminal in this folder.

## Step 1: Install Python packages

Run:

```bash
pip install -r requirements.txt
```

## Step 2: Start the containers

Run:

```bash
docker compose up -d
```

Then check:

```bash
docker ps
```

You should see:
- oi_kafka
- oi_postgres
- oi_connect

## Step 3: Start Jupyter

Run:

```bash
jupyter lab
```

Open this notebook and run all cells from top to bottom:

```text
notebooks/01_order_intelligence_cdc.ipynb
```

That notebook does these things:
- connects to Postgres
- drops old tables if they exist
- creates customers, orders, payments
- inserts fake data
- shows quick checks

## Step 4: Register the Debezium connector

In a new terminal, run:

```bash
python connector/register_connector.py
```

Then check connector status:

```bash
curl http://localhost:8083/connectors/orders-postgres-connector/status
```

You want `RUNNING`.

## Step 5: Start the CDC consumer

In a new terminal, run:

```bash
python consumer/consumer.py
```

Leave that terminal open.

The consumer will:
- read CDC events from Kafka
- save raw events into DuckDB
- maintain current-state tables in DuckDB

## Step 6: Trigger more changes

Go back to the notebook and run the later cells that:
- insert a new order
- update an order
- insert a payment

Watch the consumer terminal. You should see processed events.

## Step 7: Check DuckDB tables

In the notebook, run the DuckDB check cells.

You should see these tables in DuckDB:
- raw_customers_cdc
- raw_orders_cdc
- raw_payments_cdc
- customers_current
- orders_current
- payments_current

## Step 8: Run dbt

In a new terminal, run:

```bash
cd dbt/order_intelligence
dbt debug --profiles-dir .
dbt run --profiles-dir .
dbt test --profiles-dir .
```

## Step 9: Verify dbt output

Back in the notebook, run the last cell that checks:
- orders_summary
- top_customers

## How to start everything again later

Terminal 1:

```bash
docker compose up -d
```

Terminal 2:

```bash
jupyter lab
```

Terminal 3:

```bash
python connector/register_connector.py
```

Terminal 4:

```bash
python consumer/consumer.py
```

Terminal 5:

```bash
cd dbt/order_intelligence
dbt run --profiles-dir .
dbt test --profiles-dir .
```

## How to stop containers

```bash
docker compose down
```

## Common fixes

### Kafka Connect not reachable
Make sure Docker is running and the connect container exists:

```bash
docker ps
```

### Connector status is not RUNNING
Run:

```bash
python connector/register_connector.py
curl http://localhost:8083/connectors/orders-postgres-connector/status
```

### Consumer shows no events
This usually means one of these:
- connector is not running
- you did not insert or update rows after the connector was created
- consumer is not running

### dbt cannot find the DuckDB file
Run dbt from this exact folder:

```bash
cd dbt/order_intelligence
```

Then use:

```bash
dbt debug --profiles-dir .
```
