1. **Scaling consumer up to demonstrate pod failure**

kubectl scale deployment analytics-consumer --replicas=2 -n financial-processing

kubectl rollout status deployment analytics-consumer -n financial-processing --timeout=120s

kubectl get pods -n financial-processing -o wide



kubectl exec kafka-0 -n financial-processing -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group analytics-group



**2. Starting producer**

kubectl scale deployment financial-producer --replicas=1 -n financial-processing

kubectl rollout status deployment financial-producer -n financial-processing --timeout=120s

kubectl logs deployment/financial-producer -n financial-processing --tail=15



**3. Deleting a pod to demonstrate pod failure**

kubectl delete pod <consumer analytic pod name> -n financial-processing

kubectl get pods -n financial-processing -o wide

kubectl exec kafka-0 -n financial-processing -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group analytics-group

kubectl logs analytics-consumer-76c68c6494-lwr9k -n financial-processing --since=5m



**4. Verifing the replacement consumer**

kubectl logs analytics-consumer-76c68c6494-px5vx -n financial-processing --since=5m

kubectl exec kafka-0 -n financial-processing -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group analytics-group



**5. Stopping the producer**

kubectl scale deployment financial-producer --replicas=0 -n financial-processing

kubectl get deployments -n financial-processing



**6. Scaling consumer to one pod**

kubectl scale deployment analytics-consumer --replicas=1 -n financial-processing

kubectl get deployments -n financial-processing

