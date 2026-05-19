SELECT
    event_type,
    COUNT(*) AS total_events
FROM {{ ref('silver') }}
GROUP BY event_type