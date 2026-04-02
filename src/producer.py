# =======================================================
# PRODUCTOR DE KAFKA — GENERADOR DE TRANSACCIONES
# =======================================================
# Este módulo es el punto de entrada del pipeline.
# Genera transacciones bancarias sintéticas en tiempo real
# y las publica en el topic de Kafka 'raw-transactions'.
#
# En un banco real, este rol lo cumple el sistema core
# bancario (Temenos, Finacle, etc.) que emite eventos
# por cada transacción que ocurre en la institución.
# =======================================================

import json
import time
import logging
import os
import signal
import sys
from datetime import datetime
from dotenv import load_dotenv
from confluent_kafka import Producer
from transaction_generator import generate_transaction

load_dotenv()

# Configurar logging con formato detallado
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger(__name__)

# -------------------------------------------------------
# CONFIGURACIÓN DEL PRODUCTOR DE KAFKA
# Usamos SASL/SSL para conectarnos de forma segura
# a Confluent Cloud desde nuestra aplicación local
# -------------------------------------------------------
KAFKA_CONFIG = {
    # Servidor de Confluent Cloud
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS"),

    # Autenticación SASL/SSL (estándar para Kafka en la nube)
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms":   "PLAIN",
    "sasl.username":     os.getenv("KAFKA_API_KEY"),
    "sasl.password":     os.getenv("KAFKA_API_SECRET"),

    # Configuración de rendimiento y confiabilidad
    "acks":              "all",     # Esperar confirmación de todos los brokers
    "retries":           3,         # Reintentar 3 veces si falla el envío
    "linger.ms":         10,        # Agrupar mensajes cada 10ms para eficiencia
}

# Topics de Kafka
TOPIC_TRANSACTIONS = os.getenv("KAFKA_TOPIC_TRANSACTIONS", "raw-transactions")

# Velocidad de generación: transacciones por segundo
TPS = int(os.getenv("TRANSACTIONS_PER_SECOND", 10))

# Control de ejecución — permite parar con Ctrl+C limpiamente
running = True


def delivery_callback(err, msg):
    """
    Callback que se ejecuta cuando Kafka confirma (o rechaza)
    la entrega de un mensaje al broker.

    En producción real, un error aquí dispararía una alerta
    al equipo de operaciones del banco.

    Parámetros:
        err: Error de entrega (None si fue exitoso)
        msg: Mensaje que se intentó entregar
    """
    if err:
        logger.error(f"Error entregando mensaje: {err}")
    else:
        # Log detallado solo en modo debug para no saturar la consola
        logger.debug(
            f"Mensaje entregado | "
            f"Topic: {msg.topic()} | "
            f"Partición: {msg.partition()} | "
            f"Offset: {msg.offset()}"
        )


def signal_handler(sig, frame):
    """
    Maneja la señal de interrupción (Ctrl+C) de forma limpia.
    Permite que el producer termine correctamente sin perder
    mensajes que estén en el buffer de envío.
    """
    global running
    logger.info("Deteniendo el producer... (esperando mensajes pendientes)")
    running = False


def run_producer():
    """
    Función principal del producer.
    Genera transacciones continuamente y las publica en Kafka.

    El producer corre indefinidamente hasta que se interrumpe
    con Ctrl+C. Genera TPS transacciones por segundo.
    """
    # Registrar manejador de señal para Ctrl+C
    signal.signal(signal.SIGINT, signal_handler)

    # Crear instancia del producer de Kafka
    producer = Producer(KAFKA_CONFIG)
    logger.info("Producer iniciado — conectando a Confluent Cloud...")
    logger.info(f"Servidor: {os.getenv('KAFKA_BOOTSTRAP_SERVERS')}")
    logger.info(f"Velocidad: {TPS} transacciones/segundo")
    logger.info(f"Topic destino: {TOPIC_TRANSACTIONS}")
    logger.info("─" * 60)

    # Contadores para estadísticas en consola
    total_sent    = 0
    total_fraud   = 0
    start_time    = datetime.now()
    last_log_time = datetime.now()

    while running:
        try:
            # Generar una nueva transacción sintética
            transaction = generate_transaction()

            # Serializar a JSON para enviar por Kafka
            # Kafka transporta bytes, no objetos Python
            message = json.dumps(transaction, default=str)

            # Publicar en el topic de Kafka
            # La key es el account_id para garantizar que
            # transacciones de la misma cuenta vayan a la
            # misma partición (order guarantee por cuenta)
            producer.produce(
                topic=TOPIC_TRANSACTIONS,
                key=transaction["account_id"],
                value=message,
                callback=delivery_callback
            )

            # Llamar a poll() para procesar callbacks de entrega
            producer.poll(0)

            # Actualizar contadores
            total_sent += 1
            if transaction.get("is_fraud"):
                total_fraud += 1

            # Mostrar estadísticas cada 5 segundos
            now = datetime.now()
            elapsed_log = (now - last_log_time).total_seconds()
            if elapsed_log >= 5:
                elapsed_total = (now - start_time).total_seconds()
                fraud_rate    = (total_fraud / total_sent * 100) if total_sent > 0 else 0
                actual_tps    = total_sent / elapsed_total if elapsed_total > 0 else 0

                logger.info(
                    f"Stats | "
                    f"Enviadas: {total_sent:,} | "
                    f"Fraudes: {total_fraud:,} | "
                    f"Tasa fraude: {fraud_rate:.1f}% | "
                    f"TPS real: {actual_tps:.1f}"
                )
                last_log_time = now

            # Controlar la velocidad de generación
            time.sleep(1.0 / TPS)

        except BufferError:
            # El buffer interno de Kafka está lleno
            # Esperamos un momento para que se vacíe
            logger.warning("Buffer de Kafka lleno, esperando...")
            producer.poll(1)

        except Exception as e:
            logger.error(f"Error en el producer: {e}")
            time.sleep(1)

    # -------------------------------------------------------
    # CIERRE LIMPIO DEL PRODUCER
    # flush() espera a que todos los mensajes en buffer
    # sean entregados antes de cerrar la conexión
    # -------------------------------------------------------
    logger.info("Vaciando buffer de mensajes pendientes...")
    producer.flush(timeout=30)
    logger.info(f"Producer detenido | Total enviadas: {total_sent:,} | Fraudes: {total_fraud:,}")


if __name__ == "__main__":
    run_producer()