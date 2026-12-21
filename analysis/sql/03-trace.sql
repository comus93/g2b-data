-- Datasette prompts for src_id; supply the src from one standards record.
-- No source row is embedded here. Offsets and lengths are bytes in local JSONL.
SELECT s.src, s.stream_kind, w.day AS source_day, w.status AS window_status,
       p.path AS raw_partition, p.page AS source_page, o.ordinal AS ordinal_in_page,
       o.line_offset, o.line_bytes, o.original_sha256
FROM standards AS s
JOIN local_source_observations AS o ON s.src = o.src
JOIN local_windows AS w ON w.id = o.window_id
JOIN local_raw_pages AS p ON p.id = o.receipt
WHERE s.src = :src_id;
