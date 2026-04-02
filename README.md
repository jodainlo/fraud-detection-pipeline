# 🏦 Real-Time Banking Fraud Detection Pipeline

Pipeline de detección de fraude bancario en tiempo real. Genera transacciones bancarias sintéticas, las transporta por Apache Kafka (Confluent Cloud), aplica un motor de detección con 6 reglas de negocio reales usadas por bancos y fintechs, almacena los resultados en PostgreSQL y los visualiza en un dashboard de Grafana actualizado en tiempo real.

---

![Arquitectura del Pipeline](images/diagrama.png)

---

## 🏗️ Arquitectura

```
Transaction Generator (Python + Faker)
         │
         ▼
Confluent Cloud — Apache Kafka
   Topic: raw-transactions
   Topic: fraud-alerts
         │
         ▼
Fraud Detection Engine (Python)
   Regla 1: Monto inusualmente alto (>$5,000 / >$10,000)
   Regla 2: País de alto riesgo (FATF blacklist)
   Regla 3: Comercio de alto riesgo (casino, crypto, joyería)
   Regla 4: Horario inusual (2am - 5am)
   Regla 5: Velocidad inusual (>3 transacciones en 60 segundos)
   Regla 6: Structuring — montos fraccionados cerca de $1,000 / $10,000
         │
         ▼
PostgreSQL (Docker)
   transactions · fraud_alerts · fraud_rules_log
         │
         ▼
Grafana Dashboard (Docker)
   Métricas en tiempo real · Alertas · Top reglas · Serie de tiempo
```

---

## 🛠️ Tech Stack

|          Capa            |             Tecnología               |
|--------------------------|--------------------------------------|
| Lenguaje                 |             Python 3.x               |
| Generación de datos      |           Faker · random             |
| Streaming                |    Apache Kafka · Confluent Cloud    |
| Detección de fraude      | Python — reglas de negocio bancarias |
| Almacenamiento           |            PostgreSQL 15             |
| Visualización            |              Grafana 10              |
| Contenedores             |        Docker · Docker Compose       |
| Variables de entorno     |            python-dotenv             |
| Control de versiones     |             Git · GitHub             |

---

## 📁 Estructura del Proyecto

```
fraud_detection_pipeline/
│
├── src/
│   ├── producer.py              # Genera y publica transacciones en Kafka
│   ├── consumer.py              # Consume transacciones y detecta fraude
│   ├── transaction_generator.py # Genera datos sintéticos realistas
│   ├── fraud_detector.py        # Motor de detección con 6 reglas
│   └── database.py              # Operaciones con PostgreSQL
│
├── config/
│   └── init.sql                 # Schema de la base de datos
│
├── assets/
│   └── architecture.png
│
├── docker-compose.yml           # PostgreSQL + Grafana
├── requirements.txt
├── .env                         # Variables de entorno (no incluido)
├── .gitignore
└── README.md
```

---

## ⚙️ Instalación y Configuración

### Pre-requisitos
- Python 3.8+
- Docker Desktop
- Cuenta en Confluent Cloud (capa gratuita)

### 1. Clonar el repositorio
```bash
git clone https://github.com/tu-usuario/fraud-detection-pipeline.git
cd fraud-detection-pipeline
```

### 2. Instalar dependencias
```bash
pip install -r requirements.txt
```

### 3. Configurar Confluent Cloud
1. Crear cuenta en [confluent.io](https://confluent.io)
2. Crear un cluster **Basic**
3. Crear dos topics: `raw-transactions` y `fraud-alerts`
4. Generar API Key y Secret
5. Copiar el Bootstrap Server

### 4. Configurar variables de entorno
Crear el archivo `.env` en la raíz:
```env
# Confluent Cloud
KAFKA_BOOTSTRAP_SERVERS=tu-bootstrap-server:9092
KAFKA_API_KEY=tu-api-key
KAFKA_API_SECRET=tu-api-secret
KAFKA_TOPIC_TRANSACTIONS=raw-transactions
KAFKA_TOPIC_ALERTS=fraud-alerts

# PostgreSQL
POSTGRES_HOST=localhost
POSTGRES_PORT=5434
POSTGRES_DB=fraud_detection
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres123

# Pipeline
TRANSACTIONS_PER_SECOND=10
FRAUD_RATE=0.023
```

### 5. Levantar los contenedores
```bash
docker-compose up -d
```

### 6. Ejecutar el pipeline
En dos terminales separadas:

```bash
# Terminal 1 — Producer
cd src
python producer.py

# Terminal 2 — Consumer
cd src
python consumer.py
```

### 7. Ver el dashboard
Abrir **http://localhost:3000** — usuario: `admin` / contraseña: `admin123`

---

## 🔍 Motor de Detección de Fraude

El motor aplica 6 reglas de negocio reales usadas por bancos y fintechs:

|             Regla              |                   Descripción                   | Score |
|--------------------------------|-------------------------------------------------|-------|
|    `HIGH_AMOUNT_CRITICAL`      | Monto > $10,000 (umbral CTR — Bank Secrecy Act) |  +40  |
|    `HIGH_AMOUNT_SUSPICIOUS`    |                  Monto > $5,000                 |  +25  |
|     `CRITICAL_RISK_COUNTRY`    |       País en lista negra crítica del FATF      |  +50  |
|       `HIGH_RISK_COUNTRY`      |          País de alto riesgo según FATF         |  +30  |
|   `HIGH_RISK_MERCHANT_CRYPTO`  |            Exchange de criptomonedas            |  +35  |
|   `HIGH_RISK_MERCHANT_CASINO`  |                      Casino                     |  +30  |
|         `UNUSUAL_HOUR`         |           Transacción entre 2am y 5am           |  +20  |
|       `VELOCITY_CRITICAL`      |      Más de 5 transacciones en 60 segundos      |  +40  |
|         `VELOCITY_HIGH`        |       Más de 3 transacciones en 60 segundos     |  +25  |
|      `STRUCTURING_PATTERN`     |        Monto fraccionado cerca de $1,000        |  +30  |
|   `MULTIPLE_RULES_TRIGGERED`   |        3+ reglas activas simultáneamente        |  x1.3 |

**Niveles de severidad:**
- 🟢 **LOW** (40-59): Monitorear
- 🟡 **MEDIUM** (60-74): Revisión manual
- 🟠 **HIGH** (75-89): Bloquear y notificar
- 🔴 **CRITICAL** (90-100): Bloquear, notificar y escalar

---

## 📊 Dashboard de Grafana

El dashboard muestra en tiempo real:

- **Total de transacciones** procesadas
- **Total de alertas** de fraude generadas
- **Tasa de fraude** en porcentaje
- **Transacciones por minuto** — serie de tiempo
- **Top reglas activadas** — gráfico de barras
- **Alertas por severidad** — pie chart
- **Últimas 10 alertas** — tabla con ciudad, país, monto y severidad

---

## 🌍 Países Monitoreados

El generador simula transacciones desde 12 países con diferentes niveles de riesgo, incluyendo países en las listas del FATF (Financial Action Task Force).

---

## 🔮 Mejoras Futuras

- [ ] Migrar a AWS MSK (Managed Kafka) o Google Pub/Sub
- [ ] Implementar procesamiento con Apache Flink
- [ ] Desplegar en Kubernetes (Amazon EKS o GKE)
- [ ] Agregar modelo de ML para detección de anomalías
- [ ] Implementar alertas por email/Slack cuando severity = CRITICAL
- [ ] Agregar tests unitarios con pytest

---

## 👤 Autor

**Jorge Intriago**
[LinkedIn](https://www.linkedin.com/in/jorge-intriago-data/) · [GitHub](https://github.com/jodainlo)
