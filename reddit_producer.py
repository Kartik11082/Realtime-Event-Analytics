import json
import time
import uuid
from datetime import datetime, timezone
import os

import praw
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()

# ---------- Reddit Client ----------
reddit = praw.Reddit(
    client_id=os.getenv("REDDIT_CLIENT_ID"),
    client_secret=os.getenv("REDDIT_CLIENT_SECRET"),
    user_agent=os.getenv("REDDIT_USER_AGENT"),
)

# ---------- Kafka Producer ----------
try:
    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
except Exception as e:
    print(f"Warning: Could not connect to Kafka: {e}")
    producer = None

TOPIC = "raw_events"
SUBREDDITS = ["programming", "technology", "cscareerquestions"]

seen_ids = set()


def build_event(item, event_type, subreddit):
    return {
        "event_id": str(uuid.uuid4()),
        "source": "reddit",
        "subreddit": subreddit,
        "event_type": event_type,
        "created_utc": datetime.fromtimestamp(
            item.created_utc, tz=timezone.utc
        ).isoformat(),
        "ingested_at": datetime.now(timezone.utc).isoformat(),
        "title": getattr(item, "title", None),
        "text": item.selftext if event_type == "post" else item.body,
        "author": str(item.author) if item.author else "deleted",
        "author_karma": getattr(item.author, "link_karma", None),
        "score": item.score,
        "num_comments": getattr(item, "num_comments", None),
        "url": item.url,
        "permalink": item.permalink,
    }


def stream():
    if producer is None:
        print("Kafka producer not initialized. Exiting.")
        return

    print(f"Starting Reddit polling for: {SUBREDDITS}")
    while True:
        try:
            for sub in SUBREDDITS:
                subreddit = reddit.subreddit(sub)

                # New posts
                for submission in subreddit.new(limit=10):
                    if submission.id in seen_ids:
                        continue
                    seen_ids.add(submission.id)
                    event = build_event(submission, "post", sub)
                    producer.send(TOPIC, value=event)
                    print(f"Sent post: {event['title'][:50]}...")

                # New comments
                for comment in subreddit.comments(limit=20):
                    if comment.id in seen_ids:
                        continue
                    seen_ids.add(comment.id)
                    event = build_event(comment, "comment", sub)
                    producer.send(TOPIC, value=event)
                    # print(f"Sent comment from {event['author']}")

            producer.flush()
            # Basic sleep to respect rate limits roughly / avoid tight loop
            time.sleep(5)
        except Exception as e:
            print(f"Error in poll loop: {e}")
            time.sleep(10)


if __name__ == "__main__":
    stream()
