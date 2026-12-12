SELECT
    count() AS rows,
    min(event_time) AS first_event,
    max(event_time) AS last_event,
    uniqExact(toYYYYMM(event_time)) AS months,
    min(user_id) AS min_user,
    max(user_id) AS max_user,
    countIf(event_type IN ('view', 'click') AND amount != 0) AS invalid_zero_amounts,
    throwIf(rows != 10000000 OR months != 3 OR min_user < 1 OR max_user > 100000 OR invalid_zero_amounts != 0) AS assertion
FROM analytics.events;

SELECT
    event_type,
    count() AS events,
    round(100.0 * count() / 10000000, 2) AS percentage,
    min(amount),
    max(amount)
FROM analytics.events
GROUP BY event_type
ORDER BY events DESC;

SELECT partition, sum(rows) AS rows
FROM system.parts
WHERE database = 'analytics' AND table = 'events' AND active
GROUP BY partition
ORDER BY partition;
