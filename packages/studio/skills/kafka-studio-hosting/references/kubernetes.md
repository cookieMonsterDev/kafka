# Kubernetes deployment for Kafka Studio

Use `GET /healthz` for liveness and readiness probes, mount the session token from a Kubernetes
Secret via `KAFKA_STUDIO_TOKEN_FILE`, and set `KAFKA_STUDIO_PUBLIC_URL` to the Ingress HTTPS URL.

## Secret

Generate a high-entropy token outside the manifest:

```sh
kubectl create secret generic kafka-studio-token \
  --from-literal=token="$(openssl rand -hex 32)"
```

## Deployment and Service

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka-studio
spec:
  replicas: 1
  selector:
    matchLabels:
      app: kafka-studio
  template:
    metadata:
      labels:
        app: kafka-studio
    spec:
      containers:
        - name: studio
          image: node:24-slim
          # Pin the version (or bake it into an image) so pods do not fetch floating versions on start.
          command: ['npx', '--yes', '@cookiemonsterdev/kafka-studio@1.5.1', '--no-browser']
          ports:
            - containerPort: 5757
              name: http
          env:
            - name: KAFKA_BROKERS
              value: kafka-bootstrap.kafka.svc:9092
            - name: KAFKA_STUDIO_HOST
              value: 0.0.0.0
            - name: KAFKA_STUDIO_PORT
              value: '5757'
            - name: KAFKA_STUDIO_PUBLIC_URL
              value: https://kafka.example.com
            - name: KAFKA_STUDIO_READ_ONLY
              value: 'true'
            - name: KAFKA_STUDIO_TOKEN_FILE
              value: /var/run/secrets/kafka-studio/token
          volumeMounts:
            - name: studio-token
              mountPath: /var/run/secrets/kafka-studio
              readOnly: true
          livenessProbe:
            httpGet:
              path: /healthz
              port: http
            initialDelaySeconds: 5
            periodSeconds: 15
          readinessProbe:
            httpGet:
              path: /healthz
              port: http
            initialDelaySeconds: 3
            periodSeconds: 10
      volumes:
        - name: studio-token
          secret:
            secretName: kafka-studio-token
---
apiVersion: v1
kind: Service
metadata:
  name: kafka-studio
spec:
  selector:
    app: kafka-studio
  ports:
    - name: http
      port: 80
      targetPort: http
```

## Ingress notes

- Preserve `Host` and `Origin`; do not rewrite `Origin`.
- Disable proxy buffering for SSE routes (for ingress-nginx:
  `nginx.ingress.kubernetes.io/proxy-buffering: "off"` and
  `nginx.ingress.kubernetes.io/proxy-read-timeout: "3600"`).
- When serving under a subpath such as `/kafka/`, set
  `KAFKA_STUDIO_PUBLIC_URL=https://tools.example.com/kafka/` and `KAFKA_STUDIO_BASE_PATH=/kafka/`
  without stripping `/kafka` in the Ingress. `GET /healthz` continues to work at the pod root.
- For `kubectl port-forward deploy/kafka-studio 8080:5757`, include `http://localhost:8080` in
  `KAFKA_STUDIO_PUBLIC_URL` (comma-separated).
