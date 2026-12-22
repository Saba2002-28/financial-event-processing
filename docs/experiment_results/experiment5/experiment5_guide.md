1. **Recording the state of system before experiment**



kubectl exec kafka-0 -n financial-processing -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group analytics-group

kubectl exec kafka-0 -n financial-processing -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group fraud-group

kubectl exec kafka-0 -n financial-processing -- /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic financial-transactions-dlq --time -1

kubectl exec financial-postgres-0 -n financial-processing -- psql -U financial\_user -d financial\_db -c "SELECT (SELECT COUNT(\*) FROM analytics\_results) AS analytics\_count, (SELECT COUNT(\*) FROM fraud\_results) AS fraud\_count, (SELECT COUNT(\*) FROM processed\_events) AS processed\_events\_count;"



**2. Publish an invalid transaction**

printf '%s\\n' 'A0001:{"event\_id":"EVT-INVALID-AMOUNT-001","transaction\_id":"TRX-INVALID-AMOUNT-001","account\_id":"A0001","transaction\_type":"DEPOSIT","amount":"-150.00","currency":"USD","timestamp":"2026-12-16T19:00:00Z","status":"COMPLETED"}' | kubectl exec -i kafka-0 -n financial-processing -- /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic financial-transactions --property parse.key=true --property key.separator=:



EXAMPLE EVENT ID: EVT-INVALID-AMOUNT-001



**3. Check how both Consumers handled the event**

kubectl logs deployment/analytics-consumer -n financial-processing --since=5m

kubectl logs deployment/fraud-consumer -n financial-processing --since=5m



kubectl exec kafka-0 -n financial-processing -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic financial-transactions-dlq --partition 0 --offset <enter offset> --max-messages 2 --timeout-ms 10000 --property print.key=true --property key.separator=:



**4. Verify database isolation**

kubectl exec financial-postgres-0 -n financial-processing -- psql -U financial\_user -d financial\_db -c "SELECT 'analytics' AS result\_type, COUNT(\*) FROM analytics\_results WHERE event\_id = '<new event id>' UNION ALL SELECT 'fraud', COUNT(\*) FROM fraud\_results WHERE event\_id = '<new event id>';"



kubectl exec financial-postgres-0 -n financial-processing -- psql -U financial\_user -d financial\_db -c "SELECT consumer\_group, event\_id FROM processed\_events WHERE event\_id = '<new event id>';"   ----> should show 0





