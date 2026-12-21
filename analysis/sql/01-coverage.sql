-- Show all twelve windows, including windows with no accepted records.
-- 'done' with zero differs from 'invalid' with zero. Not a market ranking.
SELECT day AS source_day, stream AS endpoint_and_business,
       status AS collector_status, expected AS expected_source_rows,
       observed AS retained_rows, reason
FROM local_windows
ORDER BY day, stream;
