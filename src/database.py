# =======================================================
# MÓDULO DE CONEXIÓN Y OPERACIONES CON POSTGRESQL
# =======================================================
# Este módulo maneja toda la comunicación con PostgreSQL.
# Centralizar las operaciones de base de datos en un solo
# módulo es una buena práctica — facilita mantenimiento
# y evitar duplicación de código en producer/consumer.
# =======================================================


import psycopg
import logging
import os
from datetime import datetime, timezone
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)


def get_connection():
    """Crea y retorna una conexión a PostgreSQL usando psycopg3."""
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", 5434)),
        dbname=os.getenv("POSTGRES_DB", "fraud_detection"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "postgres123")
    )


def insert_transaction(transaction: dict) -> bool:
    """Inserta una transacción bancaria en la tabla transactions."""
    conn = None
    try:
        conn = get_connection()
        cursor = conn.cursor()

        query = """
            INSERT INTO transactions (
                transaction_id, timestamp, account_id, account_holder,
                amount, currency, merchant_name, merchant_category,
                country, city, channel, is_fraud, fraud_score
            )
            VALUES (
                %(transaction_id)s, %(timestamp)s, %(account_id)s,
                %(account_holder)s, %(amount)s, %(currency)s,
                %(merchant_name)s, %(merchant_category)s, %(country)s,
                %(city)s, %(channel)s, %(is_fraud)s, %(fraud_score)s
            )
            ON CONFLICT (transaction_id) DO NOTHING;
        """
        cursor.execute(query, transaction)
        conn.commit()
        cursor.close()
        return True

    except Exception as e:
        logger.error(f"Error insertando transacción {transaction.get('transaction_id', '')}: {e}")
        if conn:
            conn.rollback()
        return False

    finally:
        if conn:
            conn.close()


def insert_fraud_alert(transaction: dict) -> bool:
    """Inserta una alerta de fraude en la tabla fraud_alerts."""
    conn = None
    try:
        conn = get_connection()
        cursor = conn.cursor()

        query = """
            INSERT INTO fraud_alerts (
                transaction_id, alert_timestamp, account_id,
                city, amount, country, merchant_category,
                fraud_score, rules_triggered, severity
            )
            VALUES (
                %(transaction_id)s, %(alert_timestamp)s, %(account_id)s,
                %(city)s, %(amount)s, %(country)s, %(merchant_category)s,
                %(fraud_score)s, %(rules_triggered)s, %(severity)s
            );
        """

        alert_data = {
            "transaction_id":    transaction["transaction_id"],
            "alert_timestamp":   datetime.now(timezone.utc).replace(tzinfo=None),
            "account_id":        transaction["account_id"],
            "city":              transaction.get("city", "Unknown"),
            "amount":            transaction["amount"],
            "country":           transaction["country"],
            "merchant_category": transaction["merchant_category"],
            "fraud_score":       transaction["fraud_score"],
            "rules_triggered":   transaction.get("rules_triggered", ""),
            "severity":          transaction.get("severity", "LOW"),
        }

        cursor.execute(query, alert_data)
        conn.commit()
        cursor.close()
        return True

    except Exception as e:
        logger.error(f"Error insertando alerta de fraude: {e}")
        if conn:
            conn.rollback()
        return False

    finally:
        if conn:
            conn.close()


def insert_rules_log(transaction: dict) -> bool:
    """Registra cada regla de fraude activada para una transacción."""
    conn = None
    try:
        conn = get_connection()
        cursor = conn.cursor()

        rule_descriptions = {
            "HIGH_AMOUNT_CRITICAL":      "Monto mayor a $10,000 (umbral CTR)",
            "HIGH_AMOUNT_SUSPICIOUS":    "Monto mayor a $5,000",
            "HIGH_AMOUNT_ELEVATED":      "Monto mayor a $2,000",
            "CRITICAL_RISK_COUNTRY":     "País en lista negra crítica (FATF)",
            "HIGH_RISK_COUNTRY":         "País de alto riesgo (FATF)",
            "HIGH_RISK_MERCHANT_CRYPTO": "Transacción en exchange de criptomonedas",
            "HIGH_RISK_MERCHANT_CASINO": "Transacción en casino",
            "HIGH_RISK_MERCHANT":        "Comercio de categoría de alto riesgo",
            "UNUSUAL_HOUR":              "Transacción entre 2am y 5am",
            "VELOCITY_CRITICAL":         "Más de 5 transacciones en 60 segundos",
            "VELOCITY_HIGH":             "Más de 3 transacciones en 60 segundos",
            "STRUCTURING_PATTERN":       "Monto fraccionado cerca de $1,000",
            "STRUCTURING_PATTERN_10K":   "Monto fraccionado cerca de $10,000",
            "MULTIPLE_RULES_TRIGGERED":  "Múltiples reglas activadas simultáneamente",
        }

        rules = transaction.get("rules_triggered", "").split(", ")
        for rule in rules:
            if rule.strip():
                query = """
                    INSERT INTO fraud_rules_log (
                        transaction_id, rule_name, rule_description
                    )
                    VALUES (%s, %s, %s);
                """
                cursor.execute(query, (
                    transaction["transaction_id"],
                    rule.strip(),
                    rule_descriptions.get(rule.strip(), "Regla personalizada")
                ))

        conn.commit()
        cursor.close()
        return True

    except Exception as e:
        logger.error(f"Error insertando log de reglas: {e}")
        if conn:
            conn.rollback()
        return False

    finally:
        if conn:
            conn.close()


def get_stats() -> dict:
    """Obtiene estadísticas generales del pipeline en tiempo real."""
    conn = None
    try:
        conn = get_connection()
        cursor = conn.cursor()

        cursor.execute("SELECT COUNT(*) FROM transactions;")
        total_transactions = cursor.fetchone()[0]

        cursor.execute("SELECT COUNT(*) FROM fraud_alerts;")
        total_alerts = cursor.fetchone()[0]

        fraud_rate = (total_alerts / total_transactions * 100) if total_transactions > 0 else 0

        cursor.execute("SELECT MAX(timestamp) FROM transactions;")
        last_transaction = cursor.fetchone()[0]

        cursor.close()

        return {
            "total_transactions": total_transactions,
            "total_alerts":       total_alerts,
            "fraud_rate":         round(fraud_rate, 2),
            "last_transaction":   last_transaction,
        }

    except Exception as e:
        logger.error(f"Error obteniendo estadísticas: {e}")
        return {}

    finally:
        if conn:
            conn.close()