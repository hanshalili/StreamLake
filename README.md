# StreamLake

Watches a shop live. Every order, payment, shipment and return lands in a table within half a
minute, and the sales per minute add themselves up.

This is a learning project about streaming with [Kafka](https://kafka.apache.org),
[Flink](https://flink.apache.org) and [Iceberg](https://iceberg.apache.org). Only the shop is made up.

```mermaid
flowchart LR
    shop[Made-up shop] --> kafka[(Kafka)] --> flink[Flink]
    flink --> bronze[("Bronze<br>every message")] --> report[Report]
    flink --> silver[("Silver<br>valid events")] --> report
    flink --> gold[("Gold<br>totals per minute")] --> report
```

## Try it

You need [Docker](https://docs.docker.com/get-started/get-docker/) with about 4 GB of memory.

```sh
git clone https://github.com/hanshalili/StreamLake.git
cd StreamLake
docker compose up --build --detach
```

After two minutes, ask for a report. This is how it begins:

```sh
docker compose run --rm report
```

```text
1,627 messages, 1,613 of them valid

Sales by region
┌────────────────────────┬────────┬───────────────┬───────────────┐
│         region         │ orders │     sales     │ average_order │
│        varchar         │ int128 │ decimal(38,2) │    double     │
├────────────────────────┼────────┼───────────────┼───────────────┤
│ Europe                 │     84 │      15839.11 │        188.56 │
│ Americas               │     90 │      15357.49 │        170.64 │
│ Middle East and Africa │    100 │      12443.68 │        124.44 │
│ Asia Pacific           │     88 │      11946.88 │        135.76 │
└────────────────────────┴────────┴───────────────┴───────────────┘

Payments that failed, by method
┌────────────────┬──────────┬────────┬────────────────┐
│ payment_method │ payments │ failed │ percent_failed │
│    varchar     │  int128  │ int128 │     double     │
├────────────────┼──────────┼────────┼────────────────┤
│ card           │      123 │      8 │            6.5 │
│ bank transfer  │      103 │      6 │            5.8 │
│ paypal         │      112 │      3 │            2.7 │
└────────────────┴──────────┴────────┴────────────────┘
```

Flink's own dashboard is at <http://localhost:8081>. `docker compose down` stops everything, and the
next `up` carries on where it stopped. Add `--volumes` to delete the tables as well.

## How it works

[`shop.py`](streamlake/shop.py) invents five orders a second. Each one is followed by a payment, a
shipment and sometimes a return. One message in a hundred is broken on purpose.

[`pipeline.sql`](flink/pipeline.sql) is the whole pipeline: one Flink job, written in SQL, that reads
each message once and keeps four tables up to date.

| Table | What is in it |
| --- | --- |
| `bronze.messages` | Every message exactly as it arrived, also the broken ones |
| `silver.events` | The valid events, with a typed column for each field |
| `gold.sales_per_minute` | Orders and their value, by region and category |
| `gold.payments_per_minute` | Payments, failures and money received, by method |

**Nothing is lost or counted twice.** Every 20 seconds Flink saves how far it has read and publishes
the new rows with it. After a crash it goes back to the last save. Crash it yourself, give it a
minute, then compare the tables with each other:

```sh
docker compose kill taskmanager
docker compose up --detach
docker compose run --rm report --check
```

```text
1,627 messages, 1,613 of them valid

ok      Every message from Kafka is in bronze exactly once
ok      Every valid message is in silver exactly once, and nothing else is
ok      The sales per minute add up to the orders in silver
ok      The payments per minute add up to the payments in silver
ok      Every message is in bronze and silver within half a minute
```

**Late events.** Flink waits 10 seconds for stragglers before it adds up a minute. An event that
arrives after that is in silver but not in gold.

## On AWS

The tables can also live in S3, where [Athena](https://aws.amazon.com/athena/) can query them. AWS
bills by use.

1. Run `terraform init` and `terraform apply` in [`infra/`](infra/main.tf). This makes a bucket, three
   databases and an Athena workgroup.
2. Copy `.env.example` to `.env` and fill in your keys.
3. Run `docker compose down --volumes` to start with empty tables, then start as above.
4. Run the queries from [`queries/`](queries) in Athena.

`terraform destroy` removes all of it, the data included.

## Tests

`uv run pytest` tests the shop, the report and that `--check` notices damaged tables. On every change
GitHub also runs the real thing: it starts everything, kills Flink's worker, stops and restarts all of
it, and checks the tables each time.

Two things are missing. The AWS version has only run against [moto](https://github.com/getmoto/moto), a
stand-in for S3 and Glue, never on a real account. And nothing merges the many small files that a
stream leaves behind, which a pipeline that runs for weeks would need.

## License

[MIT](LICENSE)
