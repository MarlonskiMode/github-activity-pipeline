COPY INTO bronze.raw_pull_requests (source_file, raw_data)
FROM (
    SELECT METADATA$FILENAME, $1
    FROM @bronze.github_activity_stage/pull_requests/
)
FILE_FORMAT = (TYPE = 'JSON', STRIP_OUTER_ARRAY = TRUE)
ON_ERROR = 'CONTINUE';
