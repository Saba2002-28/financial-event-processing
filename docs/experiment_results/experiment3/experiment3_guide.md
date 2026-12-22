1. **Publishing Transaction once**

printf '%s\\n' 'A0001:{"event\_id":"<enter an event id>","transaction\_id":"TRX-REPLAY-DAY9-001","account\_id":"A0001","transaction\_type":"DEPOSIT","amount":"125.00","currency":"USD","timestamp":"2026-12-16T10:00:00Z","status":"COMPLETED"}' | kubectl exec -i -n financial-processing kafka-0 -- /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic financial-transactions --property parse.key=true --property key.separator=:





EXAMPLE OF EVENT ID: EVT-REPLAY-DAY9-001





**2. Verify the first delivery in PostgreSQL**

kubectl exec -n financial-processing financial-postgres-0 -- psql -U financial\_user -d financial\_db -c "SELECT 'analytics\_results' AS table\_name, COUNT(\*) FROM analytics\_results WHERE event\_id = '<enter the same event id>' UNION ALL SELECT 'fraud\_results', COUNT(\*) FROM fraud\_results WHERE event\_id = '<enter the same event id>' UNION ALL SELECT 'processed\_events', COUNT(\*) FROM processed\_events WHERE event\_id = '<enter the same event id>';"



**3. Replay the exact same event**

printf '%s\\n' 'A0001:{"event\_id":"<enter the same event id>","transaction\_id":"TRX-REPLAY-DAY9-001","account\_id":"A0001","transaction\_type":"DEPOSIT","amount":"125.00","currency":"USD","timestamp":"2026-12-16T10:00:00Z","status":"COMPLETED"}' | kubectl exec -i -n financial-processing kafka-0 -- /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic financial-transactions --property parse.key=true --property key.separator=:



kubectl logs deployment/analytics-consumer -n financial-processing --since=5m | grep '<enter the same event id>'

kubectl logs deployment/fraud-consumer -n financial-processing --since=5m | grep '<enter the same event id>'



\------------------> should show Duplicate event skipped: <your event id>



kubectl exec -n financial-processing financial-postgres-0 -- psql -U financial\_user -d financial\_db -c "SELECT 'analytics\_results' AS table\_name, COUNT(\*) FROM analytics\_results WHERE event\_id = '<enter the same event id>' UNION ALL SELECT 'fraud\_results', COUNT(\*) FROM fraud\_results WHERE event\_id = '<enter the same event id>' UNION ALL SELECT 'processed\_events', COUNT(\*) FROM processed\_events WHERE event\_id = '<enter the same event id>';"





