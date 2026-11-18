# ms-digitalfix-kafka-admin (puerto 8088)

[![CI](https://github.com/DigitalFix-Grupo12/ms-digitalfix-kafka-admin/actions/workflows/ci.yml/badge.svg)](https://github.com/DigitalFix-Grupo12/ms-digitalfix-kafka-admin/actions/workflows/ci.yml)

Microservicio administrador de la plataforma de streaming (Kafka 3.x, 3 brokers). Expone por API REST
la gestión de **tópicos, configuraciones, particiones y consumer groups**. El frontend lo usa a través del
BFF (`/api/kafka/**`, solo rol **Admin**) y el API Gateway.

```
controller (REST, DTO validados)  ->  KafkaAdminService (reglas)  ->  AdminClient (Kafka)
                                            |
                                     ApiExceptionHandler (RFC 7807: 400 / 404 / 409 / 503)
```

## Endpoints

| Método | Ruta | Descripción |
|---|---|---|
| GET | /api/kafka/cluster | Id del clúster, controlador y brokers |
| GET | /api/kafka/topics?includeInternal=false | Tópicos: particiones, RF, mensajes, particiones sub-replicadas |
| GET | /api/kafka/topics/{name} | Líder, réplicas, ISR y offsets por partición + configuraciones |
| POST | /api/kafka/topics | Crea `{"name","partitions","replicationFactor","configs":{}}` → 201 |
| PATCH | /api/kafka/topics/{name}/configs | Cambia configs `{"set":{"retention.ms":"86400000"},"delete":["segment.ms"]}` |
| POST | /api/kafka/topics/{name}/partitions | Aumenta particiones `{"totalPartitions":6}` (Kafka no permite reducir) |
| DELETE | /api/kafka/topics/{name} | Elimina → 204 |
| GET | /api/kafka/consumer-groups | Grupos con estado, miembros, tópicos y **lag total** |
| GET | /api/kafka/consumer-groups/{id} | Miembros, asignación de particiones, offset confirmado, fin del log y **lag por partición** |
| POST | /api/kafka/consumer-groups/{id}/reset-offsets | `{"strategy":"EARLIEST\|LATEST\|TIMESTAMP","topic":"...","timestamp":"..."}` |
| DELETE | /api/kafka/consumer-groups/{id} | Elimina un grupo sin consumidores → 204 |

## Reglas

- **Tópicos protegidos** (`workorders.events`, `audit.timeline`, `*.DLT`, internos `__*`): no se eliminan ni se
  reparticionan desde la API (cambiar particiones altera el reparto por clave y el orden por orden de trabajo).
  Sí se pueden ajustar sus configuraciones (retención, limpieza, `min.insync.replicas`).
- **Configuraciones en lista blanca** (`digitalfix.kafka-admin.allowed-configs`): `retention.ms`, `retention.bytes`,
  `cleanup.policy` (delete | compact | compact,delete), `min.insync.replicas` (1..RF), `segment.bytes`, `segment.ms`,
  `min.compaction.lag.ms`, `delete.retention.ms`, `max.message.bytes`, `compression.type`.
- **Límites**: 1–12 particiones, RF 1–3 (y no más que los brokers vivos).
- **Mover offsets** solo con el grupo detenido (estado `EMPTY`): si tiene consumidores → 409.
  `EARLIEST` reprocesa todo lo retenido, `LATEST` salta el atraso, `TIMESTAMP` vuelve a una fecha.
- Cada escritura queda en el log con el usuario (`X-User-Name`, lo propaga el BFF); además el BFF la publica
  en `audit.timeline`.

## Ejecutar y probar

```
mvn clean package
java -jar target/ms-digitalfix-kafka-admin-0.0.1-SNAPSHOT.jar
```

Variable: `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092,localhost:9093,localhost:9094`, el clúster de
`digitalfix-infra/kafka`). Los tests levantan un clúster Kafka **embebido de 3 brokers** (no requieren Docker).

```bash
curl localhost:8088/api/kafka/consumer-groups/report-kpis
curl -X PATCH localhost:8088/api/kafka/topics/workorders.events/configs \
  -H "Content-Type: application/json" -d '{"set":{"retention.ms":"259200000"}}'
```
