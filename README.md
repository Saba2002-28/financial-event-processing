# Real-Time Financial Event Processing with Apache Kafka on Kubernetes

An event-driven financial transaction processing system built with **Apache Kafka, Python, PostgreSQL, Docker, and Kubernetes (Minikube)**.

The system generates financial transaction events and distributes them through Kafka to independent consumer services for financial analytics and fraud detection. It demonstrates distributed messaging concepts, parallel processing, partition-based ordering, consumer recovery, offset management, idempotent processing, and dead-letter queue handling.

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Core Components](#core-components)
- [Event Schema](#event-schema)
- [Kafka Design](#kafka-design)
- [Reliability and Fault Handling](#reliability-and-fault-handling)
- [Kubernetes Deployment](#kubernetes-deployment)
- [Experiments and Verification](#experiments-and-verification)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Running the Project](#running-the-project)
- [Limitations](#limitations)

## Overview

This project implements a simplified real-time financial event-processing platform using an event-driven architecture.

A transaction Producer generates synthetic financial transactions and publishes them to an Apache Kafka topic. Two independent consumer services subscribe to the same topic through separate Kafka Consumer Groups:

- **Financial Analytics Consumer:** Validates transactions and calculates the balance change associated with each event.
- **Fraud Detection Consumer:** Evaluates transactions using a rule-based fraud detection mechanism.

Both services process events independently and persist their results in PostgreSQL.

The system is deployed on Kubernetes using Minikube, with Kafka running as a stateful workload and the application services running as Deployments.

## Architecture

The main event-processing workflow is:

```text
                 Transaction Producer
                         |
                         v
                Apache Kafka
             financial-transactions
                  (3 partitions)
                         |
                +--------+--------+
                |                 |
                v                 v
       Analytics Consumer   Fraud Detection
        analytics-group       fraud-group
                |                 |
                v                 v
          PostgreSQL          PostgreSQL
          Analytics           Fraud Results
           Results
```

Both consumer services independently receive the events published to Kafka. Each service maintains its own Consumer Group and offsets.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Producer and Consumer applications |
| Apache Kafka | Distributed event messaging |
| PostgreSQL | Persistent storage of processing results |
| Docker | Application containerization |
| Kubernetes | Container orchestration |
| Minikube | Local Kubernetes environment |
| YAML | Kubernetes resource configuration |
| Git | Version control |

## Core Components

### 1. Transaction Producer

The Producer generates synthetic financial transaction events and publishes them to the `financial-transactions` Kafka topic.

Its main characteristics include:

- Generates a transaction event every five seconds.
- Supports `DEPOSIT` and `WITHDRAWAL` transaction types.
- Uses USD as the transaction currency.
- Generates events for five predefined accounts.
- Assigns `COMPLETED` as the transaction status.
- Uses `account_id` as the Kafka message key.
- Publishes events using Kafka producer acknowledgements.

### 2. Financial Analytics Consumer

The Analytics Consumer subscribes to `financial-transactions` through the `analytics-group` Consumer Group.

It:

- Validates incoming transaction events.
- Calculates the positive or negative balance change for each individual event.
- Stores processing results in PostgreSQL.
- Detects previously processed events to prevent duplicate results.
- Manages Kafka offsets after successful processing.

### 3. Fraud Detection Consumer

The Fraud Detection Consumer independently subscribes to the same Kafka topic through the `fraud-group` Consumer Group.

It:

- Validates incoming transaction events.
- Applies a rule-based fraud detection mechanism.
- Flags transactions with amounts greater than **800 USD** as suspicious.
- Stores fraud detection results in PostgreSQL.
- Prevents duplicate processing through database-level idempotency.

## Event Schema

The Producer publishes transaction events in JSON format.

Example:

```json
{
  "event_id": "EVT001",
  "transaction_id": "TRX001",
  "account_id": "A0001",
  "transaction_type": "DEPOSIT",
  "amount": "500.00",
  "currency": "USD",
  "timestamp": "2026-12-22T10:30:00Z",
  "status": "COMPLETED"
}
```

| Field | Description |
|---|---|
| `event_id` | Unique identifier of the event |
| `transaction_id` | Financial transaction identifier |
| `account_id` | Account associated with the transaction |
| `transaction_type` | Transaction type: `DEPOSIT` or `WITHDRAWAL` |
| `amount` | Transaction amount |
| `currency` | Transaction currency |
| `timestamp` | Event creation timestamp |
| `status` | Transaction status |

## Kafka Design

### Topic and Partitions

The main Kafka topic is:

`financial-transactions`

The topic is configured with **three partitions**, allowing parallel message consumption.

### Message Key

The Producer uses `account_id` as the message key.

This ensures that events associated with the same account are routed to the same partition, preserving their order within that partition as long as the partitioning configuration remains unchanged.

### Consumer Groups

| Consumer Service | Consumer Group |
|---|---|
| Financial Analytics | `analytics-group` |
| Fraud Detection | `fraud-group` |

Separate Consumer Groups allow both services to receive and process the same events independently.

### Dead Letter Queue

Invalid or permanently unprocessable events are published to:

`financial-transactions-dlq`

The DLQ records include the original event and relevant failure metadata, such as the source topic, partition, offset, consumer group, error message, retry count, and failure timestamp.

## Reliability and Fault Handling

### Idempotent Processing

The system uses a PostgreSQL table named `processed_events` to track processed events.

A composite primary key consisting of:

`(consumer_group, event_id)`

prevents the same event from being processed more than once by the same Consumer Group.

This design also allows independent consumer groups to process the same event without interfering with one another.

### Offset Management

Consumers use manual Kafka offset commits.

Offsets are committed after successful database processing or after an event has been successfully published to the DLQ.

This supports at-least-once message delivery while database idempotency prevents duplicate processing results.

### Retry Handling

Transient processing failures are retried up to three times, with a two-second delay between attempts.

Events that cannot be processed successfully are directed to the DLQ.

### Consumer Recovery

Kubernetes Deployments maintain the desired number of application replicas.

When a Consumer Pod fails, Kubernetes creates a replacement Pod. Kafka then rebalances partition assignments among the active consumers in the corresponding Consumer Group.

## Kubernetes Deployment

The system runs inside a Minikube Kubernetes cluster.

The deployment includes:

- Kafka StatefulSet with persistent storage.
- Kafka in-cluster Service.
- PostgreSQL with persistent storage.
- Producer Deployment.
- Analytics Consumer Deployment.
- Fraud Detection Consumer Deployment.
- ConfigMaps and Secrets for application configuration.

The main Kubernetes namespace is:

`financial-processing`

An optional three-broker Kafka configuration is also included for the broker replication extension. The core experiments described below focus on the main deployment.

## Experiments and Verification

Six experiments were conducted to verify the behavior and reliability of the system.

| # | Experiment | Verification |
|---|---|---|
| 1 | Parallel Consumer Processing | Verified partition assignment and parallel processing across two Analytics Consumer replicas. |
| 2 | Consumer Pod Failure | Deleted a Consumer Pod and verified Kubernetes recovery, Kafka rebalancing, and continued processing. |
| 3 | Repeated Event / Replay | Published the same event twice and verified that database idempotency prevented duplicate results. |
| 4 | Partition Key and Ordering | Verified that events belonging to the same account were assigned to the same partition and retained their order. |
| 5 | Invalid Event and DLQ | Published an invalid transaction and verified validation failure, DLQ publication, and source offset commits. |
| 6 | Offset Restart | Reset a committed offset, replayed an existing event, and verified duplicate detection and successful offset recommit. |

Verification was performed using Kafka topic and Consumer Group information, application logs, Kubernetes resources, and PostgreSQL queries.

## Project Structure

The repository is organized into application source code, database resources, Kubernetes manifests, scripts, and documentation.

```text
financial-event-processing/
│
├── producer/
│
├── consumers/
│   ├── analytics/
│   │   ├── consumer.py
│   │   ├── processor.py
│   │   ├── Dockerfile
│   │   └── requirements.txt
│   │
│   ├── common/
│   │   ├── __init__.py
│   │   ├── dlq.py
│   │   └── validator.py
│   │
│   └── fraud_detection/
│       ├── consumer.py
│       ├── processor.py
│       ├── Dockerfile
│       └── requirements.txt
│   
├── producer/
│   ├── producer.py
│   ├── requirments.txt
│   └── Dockerfile
|
├── database/
│   ├── database.py
│   └── schema.sql
│
├── kubernetes/
│   ├── kafka/
│   │   └── kafka.yaml
│   │
│   ├── database/
│   │   ├── postgres.yaml
│   │   └── postgres.yaml (not completely provided)
│   │
│   ├── producer/
│   │   ├── producer-deployment.yaml
│   │   └── producer-job.yaml
│   │
│   ├── analytics/
│   │   └── analytics-deployment.yaml
│   │
│   ├── fraud_detection/
│   │   └── fraud-deployment.yaml
│   │
│   ├── config/
│   │   └── app-config.yaml
│   │
│   └── kafka-bonus/
│       ├── bonus-producer.yaml
│       └── kafka-bonus.yaml
│
├── scripts/
│   ├── create_bonus_topic.sh
│   ├── create_topic.sh
│   ├── run_experiments.sh
│   ├── produce_events.py
│   └── verify.py
│
├── docs/
│   ├── experiment_results/
│   │   ├── experiment1/
│   │   │   ├── analythins-consumer-1.txt
│   │   │   ├── analythins-consumer-2.txt
│   │   │   ├── consumer-group.txt
│   │   │   ├── deployment.txt
│   │   │   ├── pods.txt
│   │   │   ├── topic-partitions.txt
│   │   │   └── experiment1_guide.md
│   │   │
│   │   ├── experiment2/
│   │   │   ├── before-failure.txt
│   │   │   ├── after-failure.txt
│   │   │   ├── pods-after-failure.txt
│   │   │   ├── replacement-consumer.txt
│   │   │   ├── surviving-consumer.txt
│   │   │   └── experiment2_guide.md
│   │   │
│   │   ├── experiment3/
│   │   │   ├── before-reply.txt
│   │   │   ├── after-reply.txt
│   │   │   ├── analytics-consumer.txt
│   │   │   ├── fraud-consumer.txt
│   │   │   └── experiment3_guide.md
│   │   │
│   │   ├── experiment4/
│   │   │   ├── analythins-consumer.txt
│   │   │   ├── analythins-database.txt
│   │   │   ├── fraud-consumer.txt
│   │   │   ├── fraud-database.txt
│   │   │   ├── offsets-before.txt
│   │   │   ├── partitions-0-records.txt
│   │   │   ├── partitions-2-records.txt
│   │   │   ├── topic-partitions.txt
│   │   │   └── experiment4_guide.md
│   │   │
│   │   ├── experiment5/
│   │   │   ├── analythins-before.txt
│   │   │   ├── fraud-before.txt
│   │   │   ├── dlq-before.txt
│   │   │   ├── dlq-before.txt
│   │   │   ├── database-before.txt
│   │   │   ├── invalid-event-database-check.txt
│   │   │   ├── processed-event-check.txt
│   │   │   └── experiment5_guide.md
│   │   │
│   │   ├── experiment6/
│   │   │   ├── analytics-replay.txt
│   │   │   ├── database-after-replay.txt
│   │   │   ├── database-baseline.txt
│   │   │   ├── database-before-replay.txt
│   │   │   ├── offsets-reset.txt
│   │   │   ├── offset-after-replay.txt
│   │   │   ├── offset-before-reset.txt
│   │   │   ├── selected-message.txt
│   │   │   └── experiment6_guide.md
│   │   │
│   │   └── bonus/
│   │       ├── after-recovery-offsets.txt
│   │       ├── after-recovery-pods.txt
│   │       ├── after-recovery-quorum.txt
│   │       ├── after-recovery-topic.txt
│   │       ├── before-failure-offsets.txt
│   │       ├── before-recovery-quorum.txt
│   │       ├── before-recovery-topic.txt
│   │       ├── producer_final_logs.txt
│   │       ├── topic_initial_state.txt
│   │       └── broker_failutre_recovery.md
│   │
│   └── architecture.md
│
├── .gitignore
├── .dockerignore
└── README.md
```

## Prerequisites

To run the project locally, the following tools are required:

- Docker Desktop
- Minikube
- kubectl
- Git

The Python applications are deployed as Docker containers, so a separate local Python installation is not required for the Kubernetes deployment.

## Running the Project

### 1. Start Minikube

```bash
minikube start --driver=docker
```

### 2. Create the project namespace

```bash
kubectl create namespace financial-processing
```

### 3. Deploy the infrastructure

Apply the Kubernetes manifests for Kafka and PostgreSQL.

```bash
kubectl apply -f kubernetes/
```

*If your manifests are organized into separate directories, apply the relevant directories in the required deployment order.*

### 4. Verify Kubernetes resources

```bash
kubectl get pods -n financial-processing
kubectl get services -n financial-processing
kubectl get pvc -n financial-processing
```

### 5. Deploy the applications

Apply the Producer and Consumer Deployment manifests and verify that the application Pods are running.

### 6. Inspect application logs

```bash
kubectl logs deployment/financial-producer -n financial-processing

kubectl logs deployment/analytics-consumer -n financial-processing

kubectl logs deployment/fraud-detection-consumer -n financial-processing
```

The exact resource names and manifest paths should match the files in the repository.

## Limitations

The current implementation uses a simplified financial transaction model:

- Only `DEPOSIT` and `WITHDRAWAL` operations are supported.
- Transactions use USD and five predefined accounts.
- The Producer generates synthetic transactions at five-second intervals.
- All generated transactions have the `COMPLETED` status.
- Financial Analytics calculates balance changes per event but does not maintain cumulative account balances or transaction history.
- Fraud Detection uses a fixed threshold rather than advanced behavioral analysis or machine learning.
- The core Kafka deployment uses a single broker, so it does not provide broker-level high availability.
- PostgreSQL runs as a single replica and does not provide database high availability.
- The default deployment uses one replica per Consumer service; additional replicas can be configured for parallel processing.
- Failed events sent to the DLQ require manual inspection and recovery.

