# =======================================================
# CONSUMIDOR DE KAFKA — MOTOR DE DETECCIÓN EN TIEMPO REAL
# =======================================================
# Este módulo consume transacciones del topic Kafka,
# las analiza con el motor de detección de fraude y
# almacena los resultados en PostgreSQL.
#
# En un banco real, este rol lo cumple un servicio
# dedicado que corre 24/7 procesando millones de
# transacciones diarias en tiempo real.
# =======================================================

import json
import time
import logging
import os
import signal
from datetime import datetime
from dotenv import load_dotenv
from confluent_kafka import Consumer, KafkaError
from fraud_detector import analyze_transaction
from database import insert_transaction, insert_fraud_alert, insert_rules_log, get_stats

load_dotenv()

# Configurar logging con formato detallado
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger(__name__)

# -------------------------------------------------------
# CONFIGURACIÓN DEL CONSUMIDOR DE KAFKA
# El consumer group permite escalar horizontalmente —
# múltiples consumers pueden procesar en paralelo
# -------------------------------------------------------
KAFKA_CONFIG = {
    # Servidor de Confluent Cloud
    "bootstrap.servers":  os.getenv("KAFKA_BOOTSTRAP_SERVERS"),

    # Autenticación SASL/SSL
    "security.protocol":  "SASL_SSL",
    "sasl.mechanisms":    "PLAIN",
    "sasl.username":      os.getenv("KAFKA_API_KEY"),
    "sasl.password":      os.getenv("KAFKA_API_SECRET"),

    # Consumer group — identifica este servicio en Kafka
    # Todos los consumers del mismo grupo comparten la carga
    "group.id":           "fraud-detection-group-v2",

    # Desde dónde leer si no hay offset guardado
    # "latest" = desde el principio del topic
    "auto.offset.reset":  "latest",

    # Confirmar offsets automáticamente cada 5 segundos
    "enable.auto.commit": True,
    "auto.commit.interval.ms": 5000,
}

# Topics a consumir
TOPIC_TRANSACTIONS = os.getenv("KAFKA_TOPIC_TRANSACTIONS", "raw-transactions")
TOPIC_ALERTS       = os.getenv("KAFKA_TOPIC_ALERTS", "fraud-alerts")

# Control de ejecución
running = True


def signal_handler(sig, frame):
    """
    Maneja Ctrl+C para detener el consumer limpiamente.
    Permite que el consumer termine de procesar el mensaje
    actual antes de cerrar la conexión con Kafka.
    """
    global running
    logger.info("Deteniendo el consumer...")
    running = False


def process_message(message_value: str) -> dict | None:
    """
    Deserializa y valida un mensaje recibido de Kafka.
    Limpia todos los campos de texto para evitar errores
    de codificación al insertar en PostgreSQL.
    """
    try:
        # Decodificar bytes a string limpiando caracteres no ASCII
        if isinstance(message_value, bytes):
            message_value = message_value.decode("utf-8", errors="ignore")

        transaction = json.loads(message_value)

        # Validar campos mínimos requeridos
        required_fields = [
            "transaction_id", "account_id", "amount",
            "country", "merchant_category", "timestamp"
        ]
        for field in required_fields:
            if field not in transaction:
                logger.warning(f"Mensaje inválido — falta campo: {field}")
                return None

        # Limpiar todos los campos de texto para evitar
        # errores de codificación UTF-8 en PostgreSQL
        text_fields = [
            "account_holder", "merchant_name",
            "city", "country", "channel",
            "merchant_category", "currency"
        ]
        for field in text_fields:
            if field in transaction and transaction[field]:
                transaction[field] = transaction[field].encode(
                    "ascii", errors="ignore"
                ).decode("ascii")

        return transaction

    except json.JSONDecodeError as e:
        logger.error(f"Error deserializando mensaje JSON: {e}")
        return None


def handle_fraud_alert(transaction: dict):
    """
    Procesa una transacción detectada como fraudulenta.
    Inserta la alerta en PostgreSQL y publica en el
    topic de alertas de Kafka para otros sistemas.

    Parámetros:
        transaction: dict con la transacción analizada
                     (ya incluye fraud_score y severity)
    """
    severity = transaction.get("severity", "LOW")
    amount   = transaction.get("amount", 0)
    account  = transaction.get("account_id", "")
    rules    = transaction.get("rules_triggered", "")
    score    = transaction.get("fraud_score", 0)

    # Mostrar alerta en consola con formato visual claro
    if severity == "CRITICAL":
        logger.warning(f"CRÍTICO  | Cuenta: {account} | ${amount:,.2f} | Score: {score} | {rules}")
    elif severity == "HIGH":
        logger.warning(f"ALTO     | Cuenta: {account} | ${amount:,.2f} | Score: {score} | {rules}")
    elif severity == "MEDIUM":
        logger.warning(f"MEDIO    | Cuenta: {account} | ${amount:,.2f} | Score: {score} | {rules}")
    else:
        logger.info(f"BAJO     | Cuenta: {account} | ${amount:,.2f} | Score: {score} | {rules}")

    # Guardar alerta en PostgreSQL
    insert_fraud_alert(transaction)

    # Guardar log detallado de reglas activadas
    insert_rules_log(transaction)


def run_consumer():
    """
    Función principal del consumer.
    Escucha el topic de Kafka continuamente y procesa
    cada transacción con el motor de detección de fraude.
    """
    # Registrar manejador de señal para Ctrl+C
    signal.signal(signal.SIGINT, signal_handler)

    # Crear instancia del consumer de Kafka
    consumer = Consumer(KAFKA_CONFIG)

    # Suscribirse al topic de transacciones
    consumer.subscribe([TOPIC_TRANSACTIONS])

    logger.info("Consumer iniciado — conectando a Confluent Cloud...")
    logger.info(f"Servidor: {os.getenv('KAFKA_BOOTSTRAP_SERVERS')}")
    logger.info(f"Topic origen: {TOPIC_TRANSACTIONS}")
    logger.info(f"Consumer group: fraud-detection-group")
    logger.info("─" * 60)
    logger.info("Esperando transacciones...")

    # Contadores para estadísticas
    total_processed = 0
    total_fraud     = 0
    total_errors    = 0
    start_time      = datetime.now()
    last_stats_time = datetime.now()

    while running:
        try:
            # Esperar hasta 1 segundo por un mensaje nuevo
            msg = consumer.poll(timeout=1.0)

            # Si no hay mensajes nuevos, continuar esperando
            if msg is None:
                continue

            # Verificar si hubo error al leer el mensaje
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # Llegamos al final de la partición — es normal
                    logger.debug("Fin de partición alcanzado")
                else:
                    logger.error(f"Error de Kafka: {msg.error()}")
                    total_errors += 1
                continue

            # -----------------------------------------------
            # PROCESAMIENTO PRINCIPAL DE CADA TRANSACCIÓN
            # -----------------------------------------------

            # 1. Deserializar el mensaje JSON
            transaction = process_message(msg.value().decode("utf-8"))
            if transaction is None:
                continue

            # 2. Analizar con el motor de detección de fraude
            analyzed = analyze_transaction(transaction)

            # 3. Guardar transacción en PostgreSQL
            insert_transaction(analyzed)

            # 4. Si es fraude, generar alerta
            if analyzed.get("is_fraud"):
                handle_fraud_alert(analyzed)
                total_fraud += 1

            total_processed += 1

            # Mostrar estadísticas cada 10 segundos
            now = datetime.now()
            elapsed_log = (now - last_stats_time).total_seconds()
            if elapsed_log >= 10:
                elapsed_total = (now - start_time).total_seconds()
                fraud_rate    = (total_fraud / total_processed * 100) if total_processed > 0 else 0
                tps           = total_processed / elapsed_total if elapsed_total > 0 else 0

                logger.info("─" * 60)
                logger.info(f"ESTADÍSTICAS DEL PIPELINE")
                logger.info(f"   Transacciones procesadas : {total_processed:,}")
                logger.info(f"   Fraudes detectados       : {total_fraud:,}")
                logger.info(f"   Tasa de fraude           : {fraud_rate:.2f}%")
                logger.info(f"   Velocidad promedio       : {tps:.1f} tx/seg")
                logger.info(f"   Errores                  : {total_errors}")
                logger.info("─" * 60)

                last_stats_time = now

        except Exception as e:
            logger.error(f"Error procesando mensaje: {e}")
            total_errors += 1
            time.sleep(0.5)

    # -------------------------------------------------------
    # CIERRE LIMPIO DEL CONSUMER
    # close() confirma los offsets pendientes y libera
    # las particiones asignadas al consumer group
    # -------------------------------------------------------
    logger.info("Cerrando consumer...")
    consumer.close()

    # Mostrar estadísticas finales
    logger.info("=" * 60)
    logger.info("ESTADÍSTICAS FINALES")
    logger.info(f"   Total procesadas : {total_processed:,}")
    logger.info(f"   Fraudes detectados: {total_fraud:,}")
    logger.info(f"   Errores          : {total_errors}")
    logger.info("=" * 60)


if __name__ == "__main__":
    run_consumer()