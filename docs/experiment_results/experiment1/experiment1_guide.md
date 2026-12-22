**1)Creating 2 analytics-consumer to demonstrate Parallel Consumer Processing**

kubectl scale deployment analytics-consumer --replicas=2 -n financial-processing

kubectl rollout status deployment/analytics-consumer -n financial-processing

kubectl rollout status deployment/analytics-consumer -n financial-processing



**2) Inspect Kafka partition assignments**

kubectl exec -n financial-processing kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group analytics-group



**3) Bringing producer up**

kubectl scale deployment financial-producer --replicas=1 -n financial-processing

kubectl rollout status deployment/financial-producer -n financial-processing

kubectl logs deployment/financial-producer -n financial-processing --since=2m





**4) Check Analytics Consumer logs**

kubectl logs <name of first analytic consumer> -n financial-processing

kubectl logs <name of second analytic consumer> -n financial-processing





**5) Stopping the Producer**

kubectl scale deployment financial-producer --replicas=0 -n financial-processing

kubectl get deployment financial-producer -n financial-processing



**6) Show the Analytics Deployment has two replicas \& Show the Kafka topic and its three partitions** 

kubectl get deployment analytics-consumer -n financial-processing

kubectl get pods -n financial-processing -o wide

kubectl exec -n financial-processing kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic financial-transactions

kubectl exec -n financial-processing kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group analytics-group



**7) Show actual processing by the first and second consumer**

kubectl logs <name of first analytic consumer> -n financial-processing

kubectl logs <name of second analytic consumer> -n financial-processing



**8) Scale Analytics back to one replica**

kubectl scale deployment analytics-consumer --replicas=1 -n financial-processing

kubectl rollout status deployment/analytics-consumer -n financial-processing

kubectl get deployment analytics-consumer -n financial-processing



