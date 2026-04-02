-- =====================================================
-- FRAUD DETECTION PIPELINE — Esquema de Base de Datos
-- =====================================================

-- Tabla principal de transacciones bancarias
CREATE TABLE IF NOT EXISTS transactions (
    id                  SERIAL PRIMARY KEY,           -- Identificador único autoincremental
    transaction_id      VARCHAR(50) UNIQUE NOT NULL,  -- ID único de la transacción
    timestamp           TIMESTAMP NOT NULL,            -- Fecha y hora exacta de la transacción
    account_id          VARCHAR(20) NOT NULL,          -- Número de cuenta del cliente
    account_holder      VARCHAR(100),                  -- Nombre del titular de la cuenta
    amount              DECIMAL(12,2) NOT NULL,        -- Monto de la transacción en USD
    currency            VARCHAR(3) DEFAULT 'USD',      -- Moneda de la transacción
    merchant_name       VARCHAR(100),                  -- Nombre del comercio
    merchant_category   VARCHAR(50),                   -- Categoría del comercio (ej: casino, farmacia)
    country             VARCHAR(50),                   -- País donde ocurrió la transacción
    city                VARCHAR(50),                   -- Ciudad donde ocurrió la transacción
    channel             VARCHAR(20),                   -- Canal: app, web, ATM, POS
    is_fraud            BOOLEAN DEFAULT FALSE,         -- ¿Fue marcada como fraude?
    fraud_score         DECIMAL(5,2) DEFAULT 0.0,     -- Puntaje de riesgo (0.0 a 100.0)
    created_at          TIMESTAMP DEFAULT NOW()        -- Fecha de inserción en la base de datos
);

-- Tabla de alertas de fraude detectadas en tiempo real
CREATE TABLE IF NOT EXISTS fraud_alerts (
    id                  SERIAL PRIMARY KEY,            -- Identificador único de la alerta
    transaction_id      VARCHAR(50) NOT NULL,          -- ID de la transacción sospechosa
    alert_timestamp     TIMESTAMP DEFAULT NOW(),       -- Momento en que se generó la alerta
    account_id          VARCHAR(20),
    city                VARCHAR(50),                   -- Ciudad donde ocurrió la alerta                   -- Cuenta involucrada en el fraude
    amount              DECIMAL(12,2),                 -- Monto de la transacción sospechosa
    country             VARCHAR(50),                   -- País de origen de la transacción
    merchant_category   VARCHAR(50),                   -- Categoría del comercio sospechoso
    fraud_score         DECIMAL(5,2),                  -- Puntaje de riesgo calculado
    rules_triggered     TEXT,                          -- Reglas de fraude que se activaron
    severity            VARCHAR(20)                    -- Severidad: LOW, MEDIUM, HIGH, CRITICAL
);

-- Tabla de registro detallado de reglas activadas por transacción
CREATE TABLE IF NOT EXISTS fraud_rules_log (
    id                  SERIAL PRIMARY KEY,            -- Identificador único del registro
    transaction_id      VARCHAR(50) NOT NULL,          -- ID de la transacción analizada
    rule_name           VARCHAR(100),                  -- Nombre de la regla activada
    rule_description    TEXT,                          -- Descripción detallada de la regla
    triggered_at        TIMESTAMP DEFAULT NOW()        -- Momento en que se activó la regla
);

-- =====================================================
-- Índices para mejorar performance de queries en Grafana
-- =====================================================

-- Índice por timestamp para queries de series de tiempo
CREATE INDEX IF NOT EXISTS idx_transactions_timestamp 
    ON transactions(timestamp);

-- Índice por cuenta para buscar historial de un cliente
CREATE INDEX IF NOT EXISTS idx_transactions_account 
    ON transactions(account_id);

-- Índice por timestamp de alertas para el dashboard en tiempo real
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_timestamp 
    ON fraud_alerts(alert_timestamp);