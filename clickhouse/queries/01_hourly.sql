SELECT
    event_type,
    toStartOfHour(event_time) AS event_hour,
    count() AS event_count
FROM analytics.events
GROUP BY event_type, event_hour
ORDER BY event_hour, event_type;
