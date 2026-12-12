INSERT INTO analytics.events
SELECT
    toDateTime('2026-01-01 00:00:00', 'UTC')
        + toIntervalSecond(event_second) AS event_time,
    multiIf(
        type_bucket < 50, 'view',
        type_bucket < 75, 'click',
        type_bucket < 90, 'add_to_cart',
        type_bucket < 98, 'purchase',
        'refund'
    ) AS event_type,
    toUInt64(user_bucket + 1) AS user_id,
    ['RU', 'US', 'DE', 'CN', 'IN', 'BR'][country_bucket + 1] AS country,
    if(
        event_type IN ('view', 'click'),
        toDecimal64(0, 2),
        toDecimal64(round(exp(amount_bucket / 1000.0), 2), 2)
    ) AS amount
FROM
(
    SELECT
        rand(1) % (90 * 24 * 3600) AS event_second,
        rand(2) % 100 AS type_bucket,
        rand(3) % 100000 AS user_bucket,
        rand(4) % 6 AS country_bucket,
        rand(5) % 10000 AS amount_bucket
    FROM numbers(10000000)
)
WHERE (SELECT count() FROM analytics.events) = 0
SETTINGS max_threads = 2, max_insert_threads = 1;
