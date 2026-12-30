-- An old rollup could omit a lowercase request without leaving a dirty
-- marker, or retain a lowercase aggregate after its request was deleted.
INSERT INTO usage_hourly_dirty (hour)
SELECT UPPER(SUBSTR(created_at, 1, 13)) || ':00:00Z'
FROM requests WHERE SUBSTR(created_at, 11, 1) = 't'
UNION
SELECT REPLACE(hour, 't', 'T') FROM usage_hourly
WHERE dimension = 'total' AND SUBSTR(hour, 11, 1) = 't'
ON CONFLICT (hour) DO NOTHING;
