-- Dashboard 5: Payment Analytics
-- Payment Method Breakdown
SELECT
    payment_type,
    COUNT(*) AS transaction_count,
    ROUND(SUM(payment_value), 2) AS total_payment_value,
    ROUND(AVG(payment_value), 2) AS avg_payment_value,
    ROUND(AVG(payment_installments), 2) AS avg_installments
FROM gold.fact_payments
GROUP BY payment_type
ORDER BY total_payment_value DESC;

-- Installment Distribution (Credit Card)
SELECT
    payment_installments,
    COUNT(*) AS transaction_count,
    ROUND(SUM(payment_value), 2) AS total_value,
    ROUND(AVG(payment_value), 2) AS avg_ticket_value
FROM gold.fact_payments
WHERE payment_type = 'credit_card'
GROUP BY payment_installments
ORDER BY payment_installments;
