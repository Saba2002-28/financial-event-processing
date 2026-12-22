1. **Verify the Kafka topic partitions**

kubectl exec -n financial-processing kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic financial-transactions



**2. Record the starting offsets**

kubectl exec -n financial-processing kafka-0 -- /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic financial-transactions --time -1



**3. Generating ordered transactions**

run a command like this with different even ids, timestamps

EXAMPLE EVENT ID: EVT-ORDER-A0001-001



printf '%s\\n' \\

'A0001:{"event\_id":"EVT-ORDER-A0001-001","transaction\_id":"TRX-ORDER-A0001-001","account\_id":"A0001","transaction\_type":"DEPOSIT","amount":"100.00","currency":"USD","timestamp":"2026-12-16T14:00:00Z","status":"COMPLETED"}' \\

'A0003:{"event\_id":"EVT-ORDER-A0003-001","transaction\_id":"TRX-ORDER-A0003-001","account\_id":"A0003","transaction\_type":"DEPOSIT","amount":"200.00","currency":"USD","timestamp":"2026-12-16T14:01:00Z","status":"COMPLETED"}' \\

'A0001:{"event\_id":"EVT-ORDER-A0001-002","transaction\_id":"TRX-ORDER-A0001-002","account\_id":"A0001","transaction\_type":"WITHDRAWAL","amount":"25.00","currency":"USD","timestamp":"2026-12-16T14:02:00Z","status":"COMPLETED"}' \\

'A0003:{"event\_id":"EVT-ORDER-A0003-002","transaction\_id":"TRX-ORDER-A0003-002","account\_id":"A0003","transaction\_type":"WITHDRAWAL","amount":"40.00","currency":"USD","timestamp":"2026-12-16T14:03:00Z","status":"COMPLETED"}' \\

'A0001:{"event\_id":"EVT-ORDER-A0001-003","transaction\_id":"TRX-ORDER-A0001-003","account\_id":"A0001","transaction\_type":"DEPOSIT","amount":"50.00","currency":"USD","timestamp":"2026-12-16T14:04:00Z","status":"COMPLETED"}' \\

'A0003:{"event\_id":"EVT-ORDER-A0003-003","transaction\_id":"TRX-ORDER-A0003-003","account\_id":"A0003","transaction\_type":"DEPOSIT","amount":"75.00","currency":"USD","timestamp":"2026-12-16T14:05:00Z","status":"COMPLETED"}' \\

| kubectl exec -i -n financial-processing kafka-0 -- /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic financial-transactions --property parse.key=true --property key.separator=:



**4. Read the events**

kubectl exec -n financial-processing kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic financial-transactions --partition 0 --offset <starting offset> --max-messages 3 --property print.key=true --property print.partition=true --property print.offset=true



kubectl exec -n financial-processing kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic financial-transactions --partition 2 --offset <starting offset> --max-messages 3 --property print.key=true --property print.partition=true --property print.offset=true



**5. Verify consumer processing**

kubectl logs deployment/analytics-consumer -n financial-processing --since=15m | grep '<event id>'

kubectl logs deployment/fraud-consumer -n financial-processing --since=15m | grep '<event id>'



**6. Verify PostgreSQL records**

kubectl exec -n financial-processing financial-postgres-0 -- psql -U financial\_user -d financial\_db -c "SELECT event\_id, account\_id, transaction\_type, amount, balance\_change FROM analytics\_results WHERE event\_id LIKE '<event id>%' ORDER BY account\_id, event\_id;"

kubectl exec -n financial-processing financial-postgres-0 -- psql -U financial\_user -d financial\_db -c "SELECT event\_id, account\_id, transaction\_type, amount, is\_suspicious FROM fraud\_results WHERE event\_id LIKE '<event id>%' ORDER BY account\_id, event\_id;"



**7.**  

