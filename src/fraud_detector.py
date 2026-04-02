# =======================================================
# MOTOR DE DETECCIÓN DE FRAUDE EN TIEMPO REAL
# =======================================================
# Este módulo implementa 6 reglas de negocio reales
# usadas por bancos y fintechs para detectar fraude.
# Cada regla asigna un puntaje de riesgo (0-100).
# Si el puntaje total supera el umbral, se genera alerta.
#
# Reglas implementadas:
#   1. Monto inusualmente alto vs historial del cliente
#   2. País de alto riesgo
#   3. Comercio de alto riesgo (casino, crypto, joyería)
#   4. Horario inusual (2am - 5am)
#   5. Múltiples transacciones en poco tiempo (velocidad)
#   6. Patrón de montos fraccionados (structuring)
# =======================================================

from datetime import datetime, timezone
import logging

# Configurar logging para registrar actividad del detector
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# -------------------------------------------------------
# CONFIGURACIÓN DE REGLAS Y UMBRALES
# Estos valores están basados en estándares reales
# de la industria bancaria (PCI-DSS, FATF guidelines)
# -------------------------------------------------------

# Países considerados de alto riesgo según FATF
HIGH_RISK_COUNTRIES = [
    "Russia", "Nigeria", "North Korea",
    "Romania", "China", "Iran", "Myanmar"
]

# Países considerados críticos (fraude casi seguro)
CRITICAL_RISK_COUNTRIES = ["North Korea", "Iran"]

# Categorías de comercios de alto riesgo
HIGH_RISK_MERCHANTS = [
    "casino", "crypto_exchange", "jewelry", "online_gaming"
]

# Umbral de puntaje para generar alerta de fraude
# Transacciones con score >= 40 se consideran sospechosas
FRAUD_SCORE_THRESHOLD = 40.0

# Historial de transacciones recientes por cuenta
# Se usa para detectar velocidad inusual de transacciones
# En producción real esto estaría en Redis o similar
recent_transactions: dict = {}


def calculate_fraud_score(transaction: dict) -> tuple[float, list[str]]:
    """
    Analiza una transacción y calcula su puntaje de riesgo de fraude.

    Aplica 6 reglas de negocio en secuencia y acumula el puntaje.
    Cada regla puede sumar entre 10 y 50 puntos al puntaje total.

    Parámetros:
        transaction: dict con los datos de la transacción bancaria

    Retorna:
        tuple con:
            - fraud_score: float entre 0.0 y 100.0
            - rules_triggered: lista de nombres de reglas activadas
    """
    # Puntaje acumulado de riesgo (inicia en 0)
    fraud_score = 0.0

    # Lista de reglas que se activaron para esta transacción
    rules_triggered = []

    # Extraer campos relevantes de la transacción
    amount           = float(transaction.get("amount", 0))
    country          = transaction.get("country", "")
    category         = transaction.get("merchant_category", "")
    channel          = transaction.get("channel", "")
    account_id       = transaction.get("account_id", "")
    transaction_id   = transaction.get("transaction_id", "")

    # Parsear el timestamp de la transacción
    try:
        timestamp = datetime.fromisoformat(transaction.get("timestamp", ""))
        hour = timestamp.hour
    except Exception:
        hour = 12  # Hora por defecto si hay error de parseo

    # -------------------------------------------------------
    # REGLA 1: MONTO INUSUALMENTE ALTO
    # Si el monto supera $5,000 es sospechoso.
    # Si supera $10,000 es el umbral de reporte obligatorio
    # (Bank Secrecy Act en USA — CTR report)
    # -------------------------------------------------------
    if amount > 10000:
        fraud_score += 40
        rules_triggered.append("HIGH_AMOUNT_CRITICAL")
        logger.debug(f"Regla 1 activada (crítico): ${amount:.2f}")
    elif amount > 5000:
        fraud_score += 25
        rules_triggered.append("HIGH_AMOUNT_SUSPICIOUS")
        logger.debug(f"Regla 1 activada (sospechoso): ${amount:.2f}")
    elif amount > 2000:
        fraud_score += 10
        rules_triggered.append("HIGH_AMOUNT_ELEVATED")

    # -------------------------------------------------------
    # REGLA 2: PAÍS DE ALTO RIESGO
    # Transacciones desde países en listas negras del FATF
    # tienen probabilidad mucho mayor de ser fraudulentas
    # -------------------------------------------------------
    if country in CRITICAL_RISK_COUNTRIES:
        fraud_score += 50
        rules_triggered.append("CRITICAL_RISK_COUNTRY")
        logger.debug(f"Regla 2 activada (crítico): {country}")
    elif country in HIGH_RISK_COUNTRIES:
        fraud_score += 30
        rules_triggered.append("HIGH_RISK_COUNTRY")
        logger.debug(f"Regla 2 activada: {country}")

    # -------------------------------------------------------
    # REGLA 3: COMERCIO DE ALTO RIESGO
    # Casinos, crypto exchanges y joyerías son los comercios
    # más usados para lavado de dinero y fraude
    # -------------------------------------------------------
    if category == "crypto_exchange":
        fraud_score += 35
        rules_triggered.append("HIGH_RISK_MERCHANT_CRYPTO")
        logger.debug(f"Regla 3 activada (crypto): {category}")
    elif category == "casino":
        fraud_score += 30
        rules_triggered.append("HIGH_RISK_MERCHANT_CASINO")
        logger.debug(f"Regla 3 activada (casino): {category}")
    elif category in HIGH_RISK_MERCHANTS:
        fraud_score += 20
        rules_triggered.append("HIGH_RISK_MERCHANT")
        logger.debug(f"Regla 3 activada: {category}")

    # -------------------------------------------------------
    # REGLA 4: HORARIO INUSUAL
    # Las transacciones entre 2am y 5am son estadísticamente
    # más propensas a ser fraudulentas. Los defraudadores
    # operan de madrugada para evitar detección inmediata.
    # -------------------------------------------------------
    if 2 <= hour <= 5:
        fraud_score += 20
        rules_triggered.append("UNUSUAL_HOUR")
        logger.debug(f"Regla 4 activada: hora {hour}:00")

    # -------------------------------------------------------
    # REGLA 5: VELOCIDAD INUSUAL DE TRANSACCIONES
    # Si una cuenta hace más de 3 transacciones en menos
    # de 60 segundos, es una señal clara de fraude automatizado
    # (card testing attack o account takeover)
    # -------------------------------------------------------
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    if account_id not in recent_transactions:
        recent_transactions[account_id] = []

    # Limpiar transacciones con más de 60 segundos de antigüedad
    recent_transactions[account_id] = [
        t for t in recent_transactions[account_id]
        if (now - t).total_seconds() < 60
    ]

    # Registrar esta transacción en el historial reciente
    recent_transactions[account_id].append(now)
    tx_count = len(recent_transactions[account_id])

    if tx_count > 5:
        fraud_score += 40
        rules_triggered.append("VELOCITY_CRITICAL")
        logger.debug(f"Regla 5 activada (crítico): {tx_count} tx en 60s")
    elif tx_count > 3:
        fraud_score += 25
        rules_triggered.append("VELOCITY_HIGH")
        logger.debug(f"Regla 5 activada: {tx_count} tx en 60s")

    # -------------------------------------------------------
    # REGLA 6: PATRÓN DE MONTOS FRACCIONADOS (STRUCTURING)
    # Dividir transacciones grandes en montos menores para
    # evitar el umbral de reporte de $10,000 es ilegal.
    # Montos entre $900 y $999 son la señal más común.
    # Esta práctica se llama "structuring" o "smurfing".
    # -------------------------------------------------------
    if 900 <= amount <= 999:
        fraud_score += 30
        rules_triggered.append("STRUCTURING_PATTERN")
        logger.debug(f"Regla 6 activada (structuring): ${amount:.2f}")
    elif 9000 <= amount <= 9999:
        fraud_score += 35
        rules_triggered.append("STRUCTURING_PATTERN_10K")
        logger.debug(f"Regla 6 activada (structuring 10k): ${amount:.2f}")

    # -------------------------------------------------------
    # BONUS: COMBINACIÓN DE FACTORES DE RIESGO
    # Si se activan múltiples reglas simultáneamente,
    # el riesgo se amplifica (efecto multiplicador)
    # -------------------------------------------------------
    if len(rules_triggered) >= 3:
        fraud_score *= 1.3  # +30% si hay 3 o más reglas activas
        rules_triggered.append("MULTIPLE_RULES_TRIGGERED")

    # Limitar el puntaje máximo a 100
    fraud_score = min(fraud_score, 100.0)

    return round(fraud_score, 2), rules_triggered


def classify_severity(fraud_score: float) -> str:
    """
    Clasifica la severidad de una alerta de fraude
    basándose en el puntaje de riesgo calculado.

    Niveles de severidad usados en la industria bancaria:
        LOW:      Score 40-59  — Monitorear, no bloquear
        MEDIUM:   Score 60-74  — Requiere revisión manual
        HIGH:     Score 75-89  — Bloquear y notificar al cliente
        CRITICAL: Score 90-100 — Bloquear, notificar y escalar
    """
    if fraud_score >= 90:
        return "CRITICAL"
    elif fraud_score >= 75:
        return "HIGH"
    elif fraud_score >= 60:
        return "MEDIUM"
    else:
        return "LOW"


def analyze_transaction(transaction: dict) -> dict:
    """
    Función principal del motor de detección.
    Analiza una transacción completa y retorna el resultado.

    Parámetros:
        transaction: dict con los datos de la transacción

    Retorna:
        dict con la transacción enriquecida con:
            - fraud_score: puntaje de riesgo calculado
            - is_fraud_detected: si supera el umbral
            - severity: nivel de severidad de la alerta
            - rules_triggered: reglas que se activaron
    """
    # Calcular puntaje de fraude aplicando las 6 reglas
    fraud_score, rules_triggered = calculate_fraud_score(transaction)

    # Determinar si supera el umbral para generar alerta
    is_fraud_detected = fraud_score >= FRAUD_SCORE_THRESHOLD

    # Clasificar severidad de la alerta
    severity = classify_severity(fraud_score) if is_fraud_detected else "NONE"

    # Enriquecer la transacción con los resultados del análisis
    transaction["fraud_score"]      = fraud_score
    transaction["is_fraud"]         = is_fraud_detected
    transaction["severity"]         = severity
    transaction["rules_triggered"]  = ", ".join(rules_triggered)

    # Log de alerta si se detectó fraude
    if is_fraud_detected:
        logger.warning(
            f"🚨 FRAUDE DETECTADO | "
            f"ID: {transaction['transaction_id'][:8]}... | "
            f"Cuenta: {transaction['account_id']} | "
            f"Monto: ${transaction['amount']:.2f} | "
            f"Score: {fraud_score} | "
            f"Severidad: {severity} | "
            f"Reglas: {', '.join(rules_triggered)}"
        )

    return transaction