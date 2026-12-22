# Pipeline de detecção de fraude em tempo real

Pipeline de streaming que simula transações financeiras e detecta padrões de fraude em tempo real com Kafka e Spark Structured Streaming.

## Arquitetura

```
┌──────────────┐     ┌───────────────┐     ┌─────────────────────┐     ┌────────────┐
│   Producer   │────▶│     Kafka     │────▶│  Spark Structured   │────▶│ PostgreSQL │
│  (Python +   │     │  (tópico:     │     │     Streaming       │     │            │
│   Faker)     │     │ transactions) │     │  + Regras fraude    │     │ transactions│
└──────────────┘     └───────────────┘     └─────────────────────┘     │ fraud_alerts│
                                                                         └────────────┘
```

## Regras de detecção de fraude

| Regra | Descrição | Pontuação de risco |
|------|-------------|-----------|
| HIGH_AMOUNT | Transação > US$ 2.000 | +40 |
| HIGH_RISK_COUNTRY | De NG, RU, CN, VE, KP, IR | +30 |
| HIGH_VELOCITY | > 10 transações em 1 minuto | +25 |
| LARGE_INTERNATIONAL | > US$ 500 + internacional | +20 |
| UNUSUAL_STREAMING | Estabelecimento de streaming > US$ 100 | +10 |

## Stack

| Componente | Tecnologia |
|-----------|-----------|
| Geração de eventos | Python + Faker |
| Message broker | Apache Kafka 7.5 |
| Processamento de stream | Spark Structured Streaming 3.5 |
| Destino | PostgreSQL 15 |
| Monitoramento | Kafka UI |
| Infra | Docker Compose |

## Pré-requisitos

- Docker e Docker Compose
- Pelo menos 4 GB de RAM disponíveis

## Primeiros passos

### 1. Clonar

```bash
git clone https://github.com/joaofiorentin1/realtime-fraud-detection-pipeline
cd realtime-fraud-detection-pipeline
cp .env.example .env
```

### 2. Subir a stack

```bash
docker compose up -d
```

Serviços:
- Kafka UI: http://localhost:8080
- Interface do Spark Master: http://localhost:8081
- PostgreSQL: localhost:5432 (fraud/fraud123)

### 3. Submeter o job Spark

```bash
docker exec -it <spark-master-container> spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.0 \
  /opt/bitnami/spark/streaming/fraud_detector.py
```

### 4. Monitorar

```bash
# Acompanha os alertas de fraude em tempo real
docker exec -it <postgres-container> psql -U fraud fraud_detection \
  -c "SELECT fraud_rule, count(*), avg(risk_score) FROM fraud_alerts GROUP BY fraud_rule;"
```

## Estrutura do projeto

```
├── producer/
│   ├── producer.py       # Gerador de transações
│   ├── schemas.py        # Modelos Pydantic
│   └── Dockerfile
├── streaming/
│   ├── fraud_detector.py # Job Spark Structured Streaming
│   └── rules.py          # Regras de detecção de fraude (expressões SQL)
└── sink/
    └── init.sql          # Schema + views do PostgreSQL
```

## Views do banco

- `v_fraud_summary`: alertas agregados por tipo de regra
- `v_high_risk_users`: usuários com 3+ alertas de fraude
