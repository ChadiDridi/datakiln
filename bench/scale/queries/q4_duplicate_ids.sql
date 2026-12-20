-- Group by a key with about one billion values (spills to disk under the memory limit):
-- how many order ids appear more than once.
SELECT count(*) AS repeated_ids, sum(n) AS rows_with_repeated_ids
FROM (SELECT order_id, count(*) AS n FROM orders GROUP BY order_id HAVING count(*) > 1)
