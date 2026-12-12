SELECT
    user_id,
    sum(amount) AS purchase_amount
FROM analytics.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY purchase_amount DESC, user_id
LIMIT 10;
