-- Join with a small dimension table, then aggregate.
WITH countries(code, region) AS (
  VALUES ('TN', 'Maghreb'), ('MA', 'Maghreb'), ('DZ', 'Maghreb'), ('FR', 'Europe'),
         ('DE', 'Europe'), ('SN', 'West Africa'), ('CI', 'West Africa'), ('EG', 'Egypt'))
SELECT c.region, o.status, count(*) AS orders, sum(o.amount) AS revenue
FROM orders o JOIN countries c ON o.country = c.code
GROUP BY c.region, o.status ORDER BY c.region, o.status
