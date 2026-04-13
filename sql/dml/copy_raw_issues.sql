COPY INTO bronze.raw_issues (source_file, raw_data)
FROM (
    SELECT METADATA$FILENAME, $1
    FROM @bronze.github_activity_stage/issues/
)
FILE_FORMAT = (TYPE = 'JSON', STRIP_OUTER_ARRAY = TRUE)
ON_ERROR = 'CONTINUE';
