# Bonus Experiment: Kafka Broker Failure and Recovery

## 1. Objective

Demonstrate that a three-broker Kafka cluster can continue processing
financial events when one broker becomes unavailable, and that the
replica can recover after the broker returns.

## 2. Configuration

- Kafka brokers: 3
- Topic: financial-transactions-bonus
- Partitions: 3
- Replication factor: 3
- Minimum in-sync replicas: 2
- Producer acknowledgement: acks=all
- Producer retries: 5
- Maximum in-flight requests per connection: 1
- Event production interval: 2 seconds

Each partition had three replicas, and all three replicas were initially
in the ISR.

## 3. Failure Simulation

The producer was running continuously while the Kafka StatefulSet was
scaled from three replicas to two:

kubectl scale statefulset kafka-bonus --replicas=2 -n financial-processing

This caused kafka-bonus-2 to become unavailable.

The other two brokers remained operational. The producer continued
successfully sending events to all three topic partitions.

## 4. Behavior During the Failure

The topic description showed:

- Partition 0: Leader 1, ISR 1,2
- Partition 1: Leader 2, ISR 2,1
- Partition 2: Leader 1, ISR 1,2

Each partition retained two in-sync replicas, satisfying
min.insync.replicas=2.

Partition 2 changed its leader from Broker 3 to Broker 1.

The producer continued receiving successful acknowledgements.
A console consumer also successfully read records from partition 2
at offsets 35 through 38 while Broker 3 was unavailable.

An offset snapshot during the outage showed:

- Partition 0: offset 126
- Partition 1: offset 41
- Partition 2: offset 39

These offsets demonstrate that records were being appended during
the failure.

The metadata quorum also reported a controller leader during the
outage. However, its follower-lag metrics were elevated, so the
metadata quorum should not be described as fully caught up throughout
the failure.

## 5. Broker Recovery

The StatefulSet was scaled back to three replicas:

kubectl scale statefulset kafka-bonus --replicas=3 -n financial-processing

Broker 3 returned and transitioned to the RUNNING state.

After recovery, the topic description showed:

- Partition 0: Leader 1, ISR 1,2,3
- Partition 1: Leader 2, ISR 2,1,3
- Partition 2: Leader 1, ISR 3,1,2

All three replicas had rejoined the ISR for every partition.

The subsequent metadata quorum check reported:

- Leader ID: 2
- High watermark: 3195
- Maximum follower lag: 2
- Maximum follower lag time: 1358 ms
- Three configured voters

This indicates that the metadata quorum had also recovered.

## 6. Conclusion

The experiment demonstrated single-broker failure tolerance with
replication factor 3 and minimum ISR 2.

While one broker was unavailable, the remaining brokers continued
accepting writes because each partition retained at least two
in-sync replicas. The producer used acks=all, so successful
acknowledgements required the configured in-sync replica condition.

Records remained readable during the outage, and the returning broker
successfully rejoined the ISR for all three partitions.

The experiment therefore demonstrated continued data processing
during a single-broker failure and replica recovery after the broker
returned.

## 7. Evidence Files

- topic_initial_state.txt
- before_failure_topic.txt
- before_failure_offsets.txt
- before_failure_quorum.txt
- after_recovery_topic.txt
- after_recovery_offsets.txt
- after_recovery_quorum.txt
- after_recovery_pods.txt
- producer_final_logs.txt
