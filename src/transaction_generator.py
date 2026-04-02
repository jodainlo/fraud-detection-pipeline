# =======================================================
# GENERADOR DE TRANSACCIONES BANCARIAS SINTÉTICAS
# =======================================================
# Este módulo simula el comportamiento real de un banco,
# generando transacciones con patrones estadísticos reales.
# El 2.3% de las transacciones serán fraudulentas,
# igual que el promedio de la industria financiera.
# =======================================================

import random
import uuid
from datetime import datetime, timedelta, timezone
from faker import Faker
from dotenv import load_dotenv
import os

load_dotenv()

fake = Faker()

# -------------------------------------------------------
# CONFIGURACIÓN DE DATOS MAESTROS
# Estos datos simulan la base de clientes y comercios
# de un banco mediano con presencia internacional
# -------------------------------------------------------

# Lista de países con su probabilidad de aparición
# Los países más probables son donde opera el banco
COUNTRIES = {
    "United States": 0.45,   # 45% de transacciones son locales
    "Mexico":        0.10,
    "Colombia":      0.08,
    "Brazil":        0.08,
    "Spain":         0.07,
    "Germany":       0.05,
    "United Kingdom":0.05,
    "China":         0.04,   # País inusual = señal de fraude
    "Russia":        0.03,   # País de alto riesgo
    "Nigeria":       0.02,   # País de alto riesgo
    "North Korea":   0.01,   # País crítico = fraude casi seguro
    "Romania":       0.02,
}

# Categorías de comercios con nivel de riesgo asociado
# Los casinos, crypto y joyerías son categorías de alto riesgo
MERCHANT_CATEGORIES = {
    "grocery":          {"risk": 0.1,  "max_amount": 500},
    "restaurant":       {"risk": 0.1,  "max_amount": 300},
    "gas_station":      {"risk": 0.15, "max_amount": 200},
    "pharmacy":         {"risk": 0.1,  "max_amount": 400},
    "electronics":      {"risk": 0.3,  "max_amount": 3000},
    "clothing":         {"risk": 0.2,  "max_amount": 1000},
    "travel":           {"risk": 0.25, "max_amount": 5000},
    "casino":           {"risk": 0.8,  "max_amount": 10000},  # Alto riesgo
    "crypto_exchange":  {"risk": 0.85, "max_amount": 50000}, # Alto riesgo
    "jewelry":          {"risk": 0.6,  "max_amount": 20000}, # Alto riesgo
    "online_gaming":    {"risk": 0.5,  "max_amount": 2000},
    "atm_withdrawal":   {"risk": 0.3,  "max_amount": 1000},
}

# Canales de transacción disponibles
CHANNELS = ["mobile_app", "web", "ATM", "POS", "phone"]

# Monedas soportadas
CURRENCIES = ["USD", "EUR", "GBP", "MXN", "BRL", "COP"]

# Pool de cuentas simuladas (representa la base de clientes del banco)
# En producción real, esto vendría de la base de datos del banco
ACCOUNT_POOL = [
    {
        "account_id":     f"ACC{str(i).zfill(6)}",
        "holder":         f"Client {str(i).zfill(6)}",  # Nombre simple sin Faker
        "home_country": random.choice(list(COUNTRIES.keys())),
        "typical_amount": random.uniform(20, 500),  # Monto típico de este cliente
    }
    for i in range(1, 501)  # Simulamos 500 clientes
]


def generate_transaction(force_fraud: bool = False) -> dict:
    """
    Genera una transacción bancaria sintética realista.
    
    Parámetros:
        force_fraud: Si es True, genera una transacción fraudulenta.
                     Útil para probar el motor de detección.
    
    Retorna:
        dict con todos los campos de una transacción bancaria real.
    """
    # Seleccionar una cuenta aleatoria del pool de clientes
    account = random.choice(ACCOUNT_POOL)

    # Seleccionar categoría y país de la transacción
    category = random.choice(list(MERCHANT_CATEGORIES.keys()))
    category_info = MERCHANT_CATEGORIES[category]

    # Decidir si esta transacción será fraudulenta
    # La tasa base es 2.3% (promedio real de la industria)
    fraud_rate = float(os.getenv("FRAUD_RATE", 0.023))
    is_fraud = force_fraud or (random.random() < fraud_rate)

    if is_fraud:
        # -----------------------------------------------
        # PATRÓN DE TRANSACCIÓN FRAUDULENTA
        # Las transacciones fraudulentas tienen patrones
        # específicos que el detector debe identificar
        # -----------------------------------------------
        country = random.choice([
            "Russia", "Nigeria", "North Korea", "Romania", "China"
        ])
        # Los fraudulentos hacen transacciones de montos inusuales
        amount = round(random.uniform(
            account["typical_amount"] * 5,   # 5x el monto típico
            account["typical_amount"] * 50   # hasta 50x el monto típico
        ), 2)
        # Hora inusual: entre 2am y 5am
        hour = random.randint(2, 5)
        channel = random.choice(["web", "mobile_app"])  # Canales digitales
        category = random.choice(["casino", "crypto_exchange", "jewelry"])
    else:
        # -----------------------------------------------
        # PATRÓN DE TRANSACCIÓN LEGÍTIMA
        # Las transacciones normales siguen patrones
        # predecibles del comportamiento del cliente
        # -----------------------------------------------
        # País: 80% del país de origen del cliente
        if random.random() < 0.80:
            country = account["home_country"]
        else:
            country = random.choices(
                list(COUNTRIES.keys()),
                weights=list(COUNTRIES.values())
            )[0]

        # Monto: cerca del monto típico del cliente con variación normal
        amount = round(random.gauss(
            account["typical_amount"],
            account["typical_amount"] * 0.3
        ), 2)
        amount = max(1.0, min(amount, category_info["max_amount"]))

        # Hora normal: distribución realista (más actividad de día)
        hour = random.choices(
            range(24),
            weights=[1,1,1,1,1,2,3,5,7,8,9,10,10,9,8,8,8,9,8,7,6,5,3,2]
        )[0]
        channel = random.choice(CHANNELS)

    # Construir el timestamp completo de la transacción
    # Usamos timezone-aware datetime para evitar ambigüedad de zona horaria
    now = datetime.now(datetime.timezone.utc) if hasattr(datetime, 'timezone') else datetime.utcnow()
    transaction_time = now.replace(
        hour=hour,
        minute=random.randint(0, 59),
        second=random.randint(0, 59),
        tzinfo=None  # Guardamos sin timezone para compatibilidad con PostgreSQL
    )

    # Construir y retornar el diccionario de la transacción
    return {
        "transaction_id":    str(uuid.uuid4()),
        "timestamp":         transaction_time.isoformat(),
        "account_id":        account["account_id"],
        "account_holder":    account["holder"],  # ← limpieza
        "amount":            amount,
        "currency":          random.choice(CURRENCIES),
        "merchant_name": fake.company(),     # ← limpieza
        "merchant_category": category,
        "country":           country,
        "city":          fake.city(),        # ← limpieza
        "channel":           channel,
        "is_fraud":          is_fraud,
        "fraud_score":       0.0,
    }