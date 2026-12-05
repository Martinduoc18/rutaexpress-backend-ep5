# infra_rutaexpress

Archivos Docker Compose del proyecto RutaExpress.

| Archivo | Qué levanta | Accesos |
|---|---|---|
| `docker-compose.rabbitmq.yml` | Clúster RabbitMQ de 2 nodos | AMQP `5672` / `5673`, paneles `15672` / `15673` (guest/guest) |
| `docker-compose.kafka.yml` | Zookeeper + 3 brokers Kafka + `kafka-init` (crea los 4 tópicos) | `localhost:9092,9093,9094` |
| `docker-compose.kafka-ui.yml` | Kafka-UI | http://localhost:8090 |
| `docker-compose.rabbitmq-single.yml` | RabbitMQ de un solo nodo (el de la EP3) | `5672`, `15672` |

Orden: primero `docker-compose.kafka.yml`, después `docker-compose.kafka-ui.yml` (usa su red).

## Tópicos declarados

`kafka-init` (en `docker-compose.kafka.yml`) crea al levantar:
`rutaexpress.shipments.events`, `rutaexpress.catalog.events` y sus dos `.DLT`.
Ver el resultado: `docker logs rutaexpress-kafka-init` o la pantalla **Kafka** del frontend.
El microservicio `kafkaadmin` usa la misma definición (`app.admin.topics`) y no modifica un tópico que ya existe.
