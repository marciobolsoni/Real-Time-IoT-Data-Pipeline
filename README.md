# 🌡️ Real-Time IoT Data Pipeline

![Kinesis](https://img.shields.io/badge/AWS-Kinesis-orange?logo=amazonaws)
![Lambda](https://img.shields.io/badge/AWS-Lambda-orange?logo=awslambda)
![DynamoDB](https://img.shields.io/badge/Database-DynamoDB-blue)
![License](https://img.shields.io/badge/License-MIT-green)

Pipeline de ingestão e processamento de dados IoT em tempo real na AWS. Simula uma fábrica industrial com 100 sensores enviando dados de temperatura, umidade e pressão a cada segundo.

---

## 🏗️ Arquitetura

```
  ┌─────────────────────────────────────────────────────────────────────────┐
  │                         AWS Cloud                                        │
  │                                                                          │
  │  [Industrial Sensors — 100 devices, 1 reading/second]                   │
  │              │                                                           │
  │              ▼                                                           │
  │  ┌────────────────────────────────────┐                                 │
  │  │   Kinesis Data Stream              │                                 │
  │  │   2 Shards × 1 MB/s = 2 MB/s      │                                 │
  │  │   Retention: 24 hours              │                                 │
  │  └───────────────┬────────────────────┘                                 │
  │                  │                                                       │
  │         ┌────────┴────────┐                                             │
  │         ▼                 ▼                                             │
  │  ┌─────────────┐  ┌──────────────────────────────┐                     │
  │  │  Lambda     │  │  Kinesis Data Firehose        │                     │
  │  │  Consumer   │  │  (buffered delivery to S3)    │                     │
  │  │  (real-time │  │  Lambda transformation        │                     │
  │  │  processing)│  │  Parquet format               │                     │
  │  └──────┬──────┘  └──────────────┬───────────────┘                     │
  │         │                        │                                       │
  │    ┌────┴────┐              ┌────▼────────────────┐                     │
  │    │         │              │  S3 Bucket          │                     │
  │    ▼         ▼              │  Historical Data     │                     │
  │  ┌──────┐ ┌──────┐         │  dt=YYYY-MM-DD/      │                     │
  │  │Dynamo│ │ SNS  │         │  sensor_data.parquet │                     │
  │  │  DB  │ │Alert │         └─────────────────────┘                     │
  │  │(hot  │ │(temp │                                                       │
  │  │ data)│ │>80°C)│         ┌──────────────────────┐                     │
  │  └──────┘ └──────┘         │  CloudWatch          │                     │
  │                            │  Dashboard           │                     │
  │  ┌─────────────────────┐   │  - Temperature avg   │                     │
  │  │  Athena (SQL on S3) │   │  - Anomaly count     │                     │
  │  │  Query history data │   │  - Throughput MB/s   │                     │
  │  └─────────────────────┘   └──────────────────────┘                     │
  └─────────────────────────────────────────────────────────────────────────┘
```

---

## 📊 Throughput e Capacidade

| Métrica               | Valor                              |
|-----------------------|------------------------------------|
| Sensores simulados    | 10 (escala para 100 facilmente)    |
| Frequência de envio   | 1 leitura/segundo por sensor       |
| Shards Kinesis        | 2 shards                           |
| Capacidade ingestão   | 2 MB/s / 2.000 records/s           |
| Retenção Kinesis      | 24 horas                           |
| TTL DynamoDB          | 7 dias (dados quentes)             |
| Retenção S3           | Indefinida (dados históricos)      |
| Latência processamento| < 1 segundo                        |

---

## 🏭 Caso de Uso — Fábrica Industrial

**Cenário**: Planta de manufatura com sensores em equipamentos críticos:
- **Temperatura**: detectar superaquecimento antes de falha (alerta > 80°C)
- **Umidade**: controlar condições de armazenamento (alerta > 85%)
- **Pressão**: monitorar linhas hidráulicas (alerta > 1.080 bar)

**Fluxo**:
1. Sensores enviam JSON para Kinesis a cada 1 segundo
2. Lambda consome em batch (até 100 records/invocação)
3. Dados normais → gravados no DynamoDB (TTL 7 dias)
4. Anomalias → publicadas no SNS → Email/SMS para engenheiros
5. Firehose acumula dados → S3 em Parquet a cada 5 minutos
6. Athena permite SQL histórico sem servidor (pagamento por query)

---

## ⚡ Como Simular Sensores

```bash
# Instalar dependências
pip install boto3

# Configurar credenciais AWS
aws configure

# Executar simulador (10 sensores por 60 segundos)
python simulator/iot_producer.py \
  --sensors 10 \
  --duration 60 \
  --stream-name iot-sensor-stream

# Simular anomalia de temperatura
python simulator/iot_producer.py \
  --sensors 5 \
  --anomaly-rate 0.3 \
  --duration 30

# Simular carga máxima (100 sensores)
python simulator/iot_producer.py \
  --sensors 100 \
  --duration 120
```

---

## 📈 Dashboard CloudWatch

O template cria automaticamente um dashboard com 6 widgets:

| Widget                  | Métrica                                    |
|-------------------------|--------------------------------------------|
| Ingestão Kinesis        | IncomingRecords, IncomingBytes/s           |
| Processamento Lambda    | Invocations, Duration, Errors              |
| Anomalias por hora      | Custom metric: IoT/AnomalyCount            |
| Temperatura média       | Custom metric: IoT/AverageTemperature      |
| DynamoDB WCU            | ConsumedWriteCapacityUnits                 |
| SQS DLQ (falhas)        | ApproximateNumberOfMessagesVisible         |

---

## 🚨 Alertas Configurados

| Alerta                    | Condição                        | Destino    |
|---------------------------|---------------------------------|------------|
| Alta temperatura          | temperatura > 80°C              | SNS → Email|
| Falha no processamento    | Lambda errors > 5 em 5min       | SNS → Email|
| Latência Kinesis alta     | IteratorAgeMilliseconds > 60s   | SNS → Email|
| DLQ com mensagens         | DLQ messages > 0                | SNS → Email|

---

## 🚀 Deploy

```bash
# Deploy com SAM
sam build && sam deploy \
  --stack-name iot-pipeline \
  --parameter-overrides \
    Environment=dev \
    AlertEmail=seu@email.com \
  --capabilities CAPABILITY_IAM

# Verificar recursos criados
aws cloudformation describe-stack-resources \
  --stack-name iot-pipeline \
  --query 'StackResources[].{Type:ResourceType,Name:LogicalResourceId}'
```

---

## 💰 Custo Estimado

> Baseado em 10 sensores × 1 leitura/s × 30 dias = ~26M events/mês

| Serviço          | Uso                        | Custo/mês   |
|------------------|----------------------------|-------------|
| Kinesis          | 2 shards × 730h            | $21.90      |
| Lambda           | ~26M invocações            | $5.20       |
| DynamoDB         | Pay-per-request            | ~$3.00      |
| Kinesis Firehose | ~67 GB transferido         | ~$1.00      |
| S3               | ~20 GB armazenamento       | ~$0.46      |
| SNS              | ~1.000 alertas/mês         | $0.00       |
| CloudWatch       | Métricas custom + logs     | ~$2.00      |
| **Total**        |                            | **~$33/mês**|

---

## 🔍 Consultando Dados Históricos com Athena

```sql
-- Temperatura média por sensor no último dia
SELECT
    deviceId,
    AVG(temperature) as avg_temp,
    MAX(temperature) as max_temp,
    COUNT(*) as readings
FROM "iot_database"."sensor_data"
WHERE dt = DATE_FORMAT(NOW() - INTERVAL 1 DAY, '%Y-%m-%d')
GROUP BY deviceId
ORDER BY avg_temp DESC;

-- Todas as anomalias da última semana
SELECT *
FROM "iot_database"."sensor_data"
WHERE status = 'ANOMALY'
  AND dt >= DATE_FORMAT(NOW() - INTERVAL 7 DAY, '%Y-%m-%d')
ORDER BY timestamp DESC
LIMIT 100;
```
