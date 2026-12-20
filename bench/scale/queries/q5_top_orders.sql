-- Top 100 orders by amount (top-k sort over every row).
SELECT order_id, customer_id, order_date, amount, country
FROM orders ORDER BY amount DESC, order_id LIMIT 100
