# StreamStore – Correct Commands Only (Run + Troubleshoot)

> Assumptions:
> - Kafka container name: `kafka`
> - Kafka broker exposed on: `localhost:9092`

---

## Docker

### List running containers
```bash
docker ps
```

### Other “list” commands
```bash
docker container ls
docker image ls
docker volume ls
```

---

## Python

### Install Confluent Kafka Python client
```bash
pip3 install confluent-kafka
```

---

## Kafka CLI (run inside the Kafka container)

### General template
```bash
docker exec -it kafka <command> <args...>
```

### List topics
```bash
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Describe a topic
```bash
docker exec -it kafka kafka-topics --describe --topic orders --bootstrap-server localhost:9092
```

---

## Consume messages (console)

### Help
```bash
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --help
```

### Read from beginning (replay)
```bash
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic orders --from-beginning
```

---

## Consumer groups (offsets & lag)

### Describe committed offsets + lag for your app group
```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group order-tracker
```
