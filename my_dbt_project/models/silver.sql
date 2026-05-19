SELECT
    event_id,
    UPPER(event_type) AS event_type,
    event_time
FROM {{ ref('bronze') }}