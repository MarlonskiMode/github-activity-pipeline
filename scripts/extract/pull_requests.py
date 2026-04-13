import os
import json
import boto3
import requests
from datetime import datetime, timezone


S3_BUCKET = "github-activity-pipeline-mk"
S3_PREFIX = "raw"
OWNER = "microsoft"
REPO = "vscode"


def extract_pull_requests(since: str) -> int:
    """Extract PRs updated since last run, write raw JSON to S3.

    Args:
        since: ISO 8601 timestamp string, e.g. '2026-04-01T00:00:00Z'

    Returns:
        Number of records written to S3.
    """
    url = f"https://api.github.com/repos/{OWNER}/{REPO}/pulls"
    headers = {
        "Authorization": f"Bearer {os.environ['GITHUB_PAT']}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    params = {
        "state": "all",
        "sort": "updated",
        "direction": "desc",
        "per_page": 100,
    }

    all_records = []
    page = 1

    while True:
        params["page"] = page
        response = requests.get(url, headers=headers, params=params)
        response.raise_for_status()

        remaining = int(response.headers.get("X-RateLimit-Remaining", 1))
        if remaining < 100:
            reset_time = int(response.headers.get("X-RateLimit-Reset", 0))
            print(f"WARNING: Rate limit low — {remaining} requests remaining. Resets at {reset_time}.")

        data = response.json()
        if not data:
            break

        oldest_updated = data[-1].get("updated_at", "")
        if oldest_updated < since:
            filtered = [r for r in data if r.get("updated_at", "") >= since]
            all_records.extend(filtered)
            break

        all_records.extend(data)
        page += 1

    if all_records:
        s3 = boto3.client("s3", region_name="ca-central-1")
        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d/%H-%M-%S")
        key = f"{S3_PREFIX}/pull_requests/{timestamp}.json"
        s3.put_object(
            Bucket=S3_BUCKET,
            Key=key,
            Body=json.dumps(all_records),
            ContentType="application/json",
        )
        print(f"Wrote {len(all_records)} records to s3://{S3_BUCKET}/{key}")

    return len(all_records)


if __name__ == "__main__":
    since = os.environ.get("LAST_RUN_TIMESTAMP", "2026-04-01T00:00:00Z")
    count = extract_pull_requests(since)
    print(f"Done. Total records extracted: {count}")
