# ms-vidasalud-report

Reportería de VidaSalud (puerto 8083). Los indicadores **no se simulan**: se calculan consumiendo Kafka de forma asíncrona, sin consultar a appointments.

## Consumidores Kafka

| Tópico | Consumer group | Concurrencia | Qué hace |
|---|---|---|---|
| `vidasalud.atenciones.eventos` | `report-kpis` | 3 | KPIs: cerradas en la última hora, espera promedio, en espera / en atención, demanda por prestación |
| `vidasalud.boxes.estado` (compactado) | `report-ocupacion` | 3 | Ocupación actual de cada box |
| `*.DLT` | `report-dlt-monitor` | 1 | Registra en el log los mensajes fallidos y los cuenta |

Los listeners solo reciben, validan (`ValidadorEventos`) y delegan en `IndicadoresService`.

## Manejo de errores (`KafkaConsumidorConfig`)

- Error recuperable: 3 reintentos con backoff exponencial (1 s, 2 s, 4 s); cada intento queda en el log con tópico, partición y offset.
- Error no recuperable (JSON mal formado, validación): directo al DLT, sin reintentos.
- `DeadLetterPublishingRecoverer` publica en `<tópico>.DLT`, misma partición, con headers del error. El offset avanza: un mensaje malo no bloquea la partición.
- Prueba de reintentos: crear una atención con prestación `PRUEBA_REINTENTO`.

## Endpoints

| Método | Ruta |
|---|---|
| GET | `/api/report/kpis?range=last24h` |
| GET | `/api/report/top-services?range=last7d` |
| GET | `/api/report/boxes` |
| GET | `/api/report/kafka/dlt` |

Al reiniciar, cada partición se relee desde el inicio para reconstruir los indicadores (`app.kafka.reconstruir-al-iniciar`); los eventos repetidos se descartan por `eventoId`.

Variables: `AZURE_TENANT_ID`, `KAFKA_BOOTSTRAP_SERVERS`.
