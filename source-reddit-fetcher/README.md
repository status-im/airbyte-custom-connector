# Reddit Source

Reads posts and comments from one or more subreddits. It does not use the Reddit Data API.

Reddit closed self-serve app creation in November 2025, stopped taking new API requests on 31 October 2026, and is removing the remaining public API through March 2027. Unauthenticated `.json` listings and RSS feeds are already shut. This connector reads the [Arctic Shift](https://github.com/ArthurHeitmann/arctic_shift) public archive instead, which needs no app and no key.

Arctic Shift is a volunteer service with no uptime guarantee. Each sync asks only for the configured lookback window, and requests are paced at under two per second.

## Usage

### Configuration

- `subreddits` — subreddit names, without the `r/` prefix
- `keywords` — optional words or phrases matched against post titles and bodies
- `lookback_days` — how many days to read on each sync (default 1, maximum 31)

Older configs that still contain `client_id`, `client_secret`, and `username` keep working. Those fields are ignored.

Each sync re-reads the whole lookback window. That covers posts and comments the archive ingests a little after they are created. Deduplicate on `id` downstream if the destination appends.

Scores, upvote ratio, and comment counts are whatever the archive stored. On new posts those values are often still 0 or 1. `html_text` is empty: asking the archive to render HTML makes the query time out.

#### Configuration example

```json
{
    "subreddits": ["statusim"],
    "keywords": ["wallet"],
    "lookback_days": 1
}
```

### Output

* **subreddit** — about page for each configured subreddit ([schema](./source_reddit_fetcher/schemas/subreddit.json))
* **posts** — posts created during the lookback window ([schema](./source_reddit_fetcher/schemas/posts.json))
* **comments** — comments created during the lookback window, including replies ([schema](./source_reddit_fetcher/schemas/comments.json))
* **search_posts** — posts from that window whose title or body matches a keyword, one row per keyword ([schema](./source_reddit_fetcher/schemas/search_posts.json))

A single word matches on word boundaries (`wallet` does not match `walletsomething`). A phrase, or a keyword that contains punctuation, is matched as a case-insensitive substring.

## Local development

### Prerequisites

From this connector directory:

```
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install -e .
```

`requirements.txt` only lists pandas. The Airbyte CDK is installed from `setup.py`.

### Locally running the connector

```
python main.py spec
python main.py check --config sample_files/config-example.json
python main.py discover --config sample_files/config-example.json
python main.py read --config sample_files/config-example.json --catalog sample_files/configured_catalog.json
```

### Locally running the connector docker image

```bash
docker build -t harbor.status.im/bi/airbyte/source-reddit-fetcher:dev .
docker run harbor.status.im/bi/airbyte/source-reddit-fetcher:dev spec
```

#### Linux / MAC OS

```
docker run --rm harbor.status.im/bi/airbyte/source-reddit-fetcher:dev spec
docker run --rm -v $(pwd)/sample_files:/sample_files harbor.status.im/bi/airbyte/source-reddit-fetcher:dev check --config /sample_files/config-example.json
docker run --rm -v $(pwd)/sample_files:/sample_files harbor.status.im/bi/airbyte/source-reddit-fetcher:dev discover --config /sample_files/config-example.json
docker run --rm -v $(pwd)/sample_files:/sample_files harbor.status.im/bi/airbyte/source-reddit-fetcher:dev read --config /sample_files/config-example.json --catalog /sample_files/configured_catalog.json
```

### Windows

```
docker run --rm harbor.status.im/bi/airbyte/source-reddit-fetcher:dev spec
docker run --rm -v "$PWD\sample_files:/sample_files" harbor.status.im/bi/airbyte/source-reddit-fetcher:dev check --config /sample_files/config-example.json
docker run --rm -v "$PWD\sample_files:/sample_files" harbor.status.im/bi/airbyte/source-reddit-fetcher:dev discover --config /sample_files/config-example.json
docker run --rm -v "$PWD\sample_files:/sample_files" harbor.status.im/bi/airbyte/source-reddit-fetcher:dev read --config /sample_files/config-example.json --catalog /sample_files/configured_catalog.json
```
