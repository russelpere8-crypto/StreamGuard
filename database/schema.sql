
-- ============================================
-- TABLE 1 : Transactions bancaires
-- ============================================

CREATE TABLE IF NOT EXISTS transactions (
    transaction_id VARCHAR(50) PRIMARY KEY,
    client_id VARCHAR(20) NOT NULL,
    montant NUMERIC(12, 2) NOT NULL,
    ville VARCHAR(150),
    pays VARCHAR(100),
    date_transaction TIMESTAMPTZ NOT NULL,
    fraude_simulee BOOLEAN,
    date_reception TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- ============================================
-- TABLE 2 : Détections de fraude par Spark
-- ============================================

CREATE TABLE IF NOT EXISTS fraud_detections (
    detection_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id VARCHAR(50) NOT NULL
        REFERENCES transactions(transaction_id),
    fraude_detectee BOOLEAN NOT NULL,
    motif VARCHAR(255),
    date_detection TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- ============================================
-- INDEX POUR ACCELERER LES ANALYSES
-- ============================================

CREATE INDEX IF NOT EXISTS idx_transactions_client
ON transactions(client_id);

CREATE INDEX IF NOT EXISTS idx_transactions_date
ON transactions(date_transaction);

CREATE INDEX IF NOT EXISTS idx_fraud_detectee
ON fraud_detections(fraude_detectee);

CREATE INDEX IF NOT EXISTS idx_fraud_transaction
ON fraud_detections(transaction_id);
