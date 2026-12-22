"""Show the source totals without printing individual tweets or user details."""
import csv
from collections import Counter, defaultdict
from pathlib import Path

path = Path(__file__).resolve().parents[1] / "local-only" / "Tweets.csv"
if not path.is_file():
    raise SystemExit("Place Tweets.csv in local-only/ before running this script.")

by_airline = defaultdict(Counter)
with path.open(encoding="utf-8-sig", newline="") as source:
    for row in csv.DictReader(source):
        by_airline[row["airline"]][row["airline_sentiment"]] += 1


def negative_share(counts):
    return counts["negative"] / sum(counts.values())


print("Airline           Total  Negative  Neutral  Positive   Negative share")
for airline, counts in sorted(by_airline.items(), key=lambda pair: negative_share(pair[1]), reverse=True):
    print(f"{airline:16} {sum(counts.values()):6} {counts['negative']:9} "
          f"{counts['neutral']:8} {counts['positive']:9} {negative_share(counts):16.2%}")
