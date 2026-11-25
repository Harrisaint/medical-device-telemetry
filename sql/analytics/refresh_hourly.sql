DELETE FROM hourly_device_metrics WHERE hour_start >= %(start)s AND hour_start < %(end)s;
INSERT INTO hourly_device_metrics
SELECT date_trunc('hour', event_at, 'UTC'), device_id, count(*),
       avg(temperature_c), max(temperature_c), avg(vibration_mm_s), max(vibration_mm_s),
       avg(motor_current_a), max(motor_current_a)
FROM telemetry_events
WHERE event_at >= %(start)s AND event_at < %(end)s
GROUP BY 1, 2;

DELETE FROM hourly_quarantine_counts WHERE hour_start >= %(start)s AND hour_start < %(end)s;
INSERT INTO hourly_quarantine_counts
SELECT date_trunc('hour', quarantined_at, 'UTC'), count(*)
FROM quarantined_events
WHERE quarantined_at >= %(start)s AND quarantined_at < %(end)s
GROUP BY 1;
