-- Full scan: orders and revenue per country and month.
SELECT country, order_month, count(*) AS orders, sum(amount) AS revenue
FROM orders GROUP BY country, order_month ORDER BY country, order_month
