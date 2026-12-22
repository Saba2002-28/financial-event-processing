
apiVersion: apps/v1
kind: Deployment
metadata:
  name: analytics-consumer
  namespace: financial-processing
spec:
  replicas: 1
  selector:
    matchLabels:
      app: analytics-consumer
  template:
    metadata:
      labels:
        app: analytics-consumer
    spec:
      containers:
        - name: analytics-consumer
          image: financial-analytics:1.3
          imagePullPolicy: IfNotPresent
          envFrom:
            - configMapRef:
                name: financial-app-config
          env:
            - name: DB_HOST
              value: "financial-postgres"
            - name: DB_PORT
              value: "5432"
            - name: DB_NAME
              valueFrom:
                secretKeyRef:
                  name: financial-db-secret
                  key: POSTGRES_DB
            - name: DB_USER
              valueFrom:
                secretKeyRef:
                  name: financial-db-secret
                  key: POSTGRES_USER
            - name: DB_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: financial-db-secret
                  key: POSTGRES_PASSWORD
          resources:
            requests:
              cpu: "100m"
              memory: "128Mi"
            limits:
              cpu: "500m"
              memory: "512Mi"
