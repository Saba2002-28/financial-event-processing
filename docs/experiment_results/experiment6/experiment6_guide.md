1. **system state before experiment and current offset**

kubectl get deployments,pods -n financial-processing

kubectl exec kafka-0 -n financial-processing -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group analytics-group



kubectl exec kafka-0 -n financial-processing -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic financial-transactions --partition 1 --offset <current offset> --max-messages 1 --timeout-ms 10000 --property print.key=true --property print.partition=true --property print.offset=true



**2. Check the existing database records**

kubectl exec financial-postgres-0 -n financial-processing -- psql -U financial\_user -d financial\_db -c "SELECT 'analytics\_results' AS result\_type, COUNT(\*) FROM analytics\_results WHERE event\_id = '<new event id>' UNION ALL SELECT 'processed\_events', COUNT(\*) FROM processed\_events WHERE event\_id = '<new event id>';"



**3. Verify both consumers' existing results**

kubectl exec financial-postgres-0 -n financial-processing -- psql -U financial\_user -d financial\_db -c "SELECT 'analytics\_results' AS result\_type, event\_id FROM analytics\_results WHERE event\_id = 'EVT-8255f8e66e3840699b47bcf0ce5c762f' UNION ALL SELECT 'fraud\_results', event\_id FROM fraud\_results WHERE event\_id = '<new event id>' UNION ALL SELECT consumer\_group, event\_id FROM processed\_events WHERE event\_id = 'EVT-8255f8e66e3840699b47bcf0ce5c762f' ORDER BY 1;"



kubectl scale deployment analytics-consumer --replicas=0 -n financial-processing

kubectl get pods -n financial-processing



kubectl exec kafka-0 -n financial-processing -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group analytics-group

kubectl exec kafka-0 -n financial-processing -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group analytics-group --topic financial-transactions:1 --reset-offsets --to-offset <the previous offset of the last experiment> --execute



kubectl scale deployment analytics-consumer --replicas=1 -n financial-processing

kubectl rollout status deployment/analytics-consumer -n financial-processing



kubectl get pods -n financial-processing



kubectl logs deployment/analytics-consumer -n financial-processing --since=10m



kubectl exec kafka-0 -n financial-processing -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group analytics-group

kubectl exec financial-postgres-0 -n financial-processing -- psql -U financial\_user -d financial\_db -c "SELECT 'analytics\_results' AS result\_type, COUNT(\*) FROM analytics\_results WHERE event\_id = 'EVT-8255f8e66e3840699b47bcf0ce5c762f' UNION ALL SELECT 'processed\_events', COUNT(\*) FROM processed\_events WHERE event\_id = 'EVT-8255f8e66e3840699b47bcf0ce5c762f';"







