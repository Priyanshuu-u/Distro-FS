# Deployment

## Docker Compose
```bash
docker compose -f docker/docker-compose.yml up --build
```

## Kubernetes
```bash
kubectl apply -f kubernetes/namespace.yaml
kubectl apply -f kubernetes/master/
kubectl apply -f kubernetes/worker/
```
