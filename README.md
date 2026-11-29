# Reddit Event Streaming with Kafka

A local Kafka setup in Docker, with Python producers that stream Reddit posts and comments as JSON events, plus a console producer and consumer pair for testing the broker.

**Context:** Personal project, 2026 · **Stack:** Python, Apache Kafka (Confluent 7.4 images), ZooKeeper, Docker Compose, kafka-python-ng, PRAW

## Summary
- Real-time analytics needs a steady stream of events and a broker to carry them.
- Stand up Kafka locally and feed it live, structured events from a public source.
- Wrote a Docker Compose file for ZooKeeper and a single Kafka broker. Added a PRAW-based poller that turns new Reddit posts and comments into JSON events and publishes them to Kafka. Added a stdin producer and a consumer to check round trips through the broker.
- A running pipeline that polls r/programming, r/technology and r/cscareerquestions and publishes structured events to the `raw_events` topic.

## How it works
```
Reddit API (PRAW) -> reddit_producer.py -> Kafka topic raw_events
stdin -> producer.py -> Kafka topic test1 -> consumer.py -> stdout
```
- **Polling:** Each cycle reads the 10 newest posts and 20 newest comments per subreddit, then sleeps 5 seconds.
- **Deduplication:** A set of seen IDs keeps each post or comment from being sent twice.
- **Event fields:** `event_id`, `source`, `subreddit`, `event_type`, `created_utc`, `ingested_at`, `title`, `text`, `author`, `author_karma`, `score`, `num_comments`, `url` and `permalink`.
- **Connection retries:** The test producer and consumer retry the connection up to 10 times while the broker starts.

## Layout
```
docker-compose.yml   ZooKeeper + Kafka broker (localhost:9092)
reddit_producer.py   Reddit poller -> raw_events
producer.py          Reads lines from stdin -> test1
consumer.py          Prints messages from test1
requirements.txt     kafka-python-ng, praw, python-dotenv
```

## Run it
Create a `.env` file with Reddit API app credentials:
```
REDDIT_CLIENT_ID=<client-id>
REDDIT_CLIENT_SECRET=<client-secret>
REDDIT_USER_AGENT=<app-name/version>
KAFKA_BOOTSTRAP_SERVERS=localhost:9092   # optional, this is the default
```
```bash
docker compose up -d
pip install -r requirements.txt
python reddit_producer.py
# broker smoke test, in two terminals:
python consumer.py
python producer.py
```
