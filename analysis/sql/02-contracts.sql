-- Two complete contract windows only. Rows are observations.
-- An identifier is not automatically a timeless economic contract.
SELECT w.day AS source_day, COUNT(*) AS source_rows,
       COUNT(DISTINCT s.src) AS normalized_source_ids,
       COUNT(DISTINCT NULLIF(TRIM(s.unified_no), '')) AS distinct_unified_numbers,
       COUNT(DISTINCT NULLIF(TRIM(s.notice_no), '')) AS distinct_nonblank_notice_numbers
FROM standards AS s
JOIN local_source_observations AS o ON o.src = s.src
JOIN local_windows AS w ON w.id = o.window_id
WHERE s.stream_kind = 'std_contract' AND w.status = 'done'
GROUP BY w.day ORDER BY w.day;
