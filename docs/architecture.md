

\# Financial Event Processing — System Architecture



\## 1. Project Overview



This project implements a real-time financial event processing platform

using Python, Apache Kafka, PostgreSQL, Docker, and Kubernetes.



The system receives financial transaction events, distributes them

through Kafka, and processes them independently using two consumer

services: Financial Analytics and Fraud Detection.



\## 2. System Components



\- \*\*Transaction Producer:\*\* Generates transaction events in JSON format.

\- \*\*Apache Kafka:\*\* Receives and distributes events through the

&#x20; `financial-transactions` topic.

\- \*\*Kafka Topic:\*\* Uses three partitions to support parallel processing.

\- \*\*Financial Analytics Consumer:\*\* Calculates transaction statistics.

&#x20; Consumer Group: `analytics-group`.

\- \*\*Fraud Detection Consumer:\*\* Applies rules to identify suspicious

&#x20; transactions. Consumer Group: `fraud-group`.

\- \*\*PostgreSQL:\*\* Stores processed events and the results produced by

&#x20; the consumer services.

\- \*\*Docker:\*\* Packages the applications into containers.

\- \*\*Kubernetes (Minikube):\*\* Orchestrates the application components.



\## 3. Event Processing Flow



1\. The Producer generates a financial transaction event.

2\. The Producer serializes the event as JSON.

3\. The event is sent to the Kafka topic `financial-transactions`.

4\. The Kafka message key is `account\_id`.

5\. Kafka distributes events across three partitions.

6\. The Financial Analytics Consumer reads events using

&#x20;  `analytics-group`.

7\. The Fraud Detection Consumer independently reads the same events

&#x20;  using `fraud-group`.

8\. Both consumers process the events and store their results in

&#x20;  PostgreSQL.



\## 4. Architecture Diagram



```mermaid

flowchart TD

&#x20;   A\[Transaction Producer - Python]

&#x20;   B\[Apache Kafka]

&#x20;   C\[financial-transactions Topic]

&#x20;   D\[Partition 0]

&#x20;   E\[Partition 1]

&#x20;   F\[Partition 2]

&#x20;   G\[Financial Analytics Consumer]

&#x20;   H\[Fraud Detection Consumer]

&#x20;   I\[(PostgreSQL - financial\_db)]



&#x20;   A --> B

&#x20;   B --> C

&#x20;   C --> D

&#x20;   C --> E

&#x20;   C --> F

&#x20;   D --> G

&#x20;   E --> G

&#x20;   F --> G

&#x20;   D --> H

&#x20;   E --> H

&#x20;   F --> H

&#x20;   G --> I

&#x20;   H --> I

```



\## 5. Technology Stack



| Component | Technology |

|---|---|

| Programming Language | Python |

| Message Broker | Apache Kafka |

| Database | PostgreSQL |

| Containerization | Docker |

| Orchestration | Kubernetes / Minikube |

| Source Control | GitHub |



\## 6. Kafka Configuration



\- Topic: `financial-transactions`

\- Number of partitions: 3

\- Message key: `account\_id`

\- Analytics Consumer Group: `analytics-group`

\- Fraud Detection Consumer Group: `fraud-group`



\## 7. Database Design



The PostgreSQL database will store:



\- Processed transaction events.

\- Financial analytics results.

\- Fraud detection results.



The `event\_id` field will be used to identify duplicate events and

support idempotent processing.



\## 8. Deployment Architecture



Kafka and the application services will be deployed inside Kubernetes

using Minikube.



Kafka will use a StatefulSet and persistent storage. The Producer and

Consumer services will use Kubernetes Deployments. PostgreSQL will

also be deployed with persistent storage.



Sensitive configuration, such as database credentials, will be stored

using Kubernetes Secrets.



