SELECT
  c.segment,
  COUNT(*) AS orders,
  SUM(CAST(o.amount AS DOUBLE)) AS revenue
FROM {{ source('raw', 'orders') }} o
LEFT JOIN {{ source('raw', 'customers') }} c
  ON o.customer_id = c.customer_id
GROUP BY c.segment
