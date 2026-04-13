COPY INTO bronze.raw_commits (source_file, raw_data)
FROM (
    SELECT METADATA$FILENAME, $1
    FROM @bronze.github_activity_stage/commits/
)
FILE_FORMAT = (TYPE = 'JSON', STRIP_OUTER_ARRAY = TRUE)
ON_ERROR = 'CONTINUE';
