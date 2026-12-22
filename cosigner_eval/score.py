#!/usr/bin/env python3
"""
Run count_cosigners.py on the hand-coded comments and compare with the human counts.

    python cosigner_eval/score.py

Comment text comes from each regulation's local full_run.parquet, which is not in the repository.
Results are written to cosigner_eval/results.csv.
"""

import csv
import os
import sys
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
from dotenv import load_dotenv

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)
import count_cosigners as cc  # noqa: E402


def as_count(value) -> int:
    """A single author is coded 0 or 1 depending on the source; compare them as the same."""
    return 0 if int(value) <= 1 else int(value)


def main() -> None:
    load_dotenv(os.path.join(REPO, ".env"))
    with open(os.path.join(HERE, "human_coding.csv"), encoding="utf-8-sig", newline="") as handle:
        coded = list(csv.DictReader(handle))

    texts = {}
    for regulation in sorted({row["comment_id"].rsplit("-", 1)[0] for row in coded}):
        path = os.path.join(REPO, "regulations", regulation, "full_run.parquet")
        frame = pd.read_parquet(path, columns=["id", "text"])
        texts.update(zip(frame["id"], frame["text"]))

    with ThreadPoolExecutor(6) as pool:
        runs = list(pool.map(lambda row: cc.find_signers(texts[row["comment_id"]]), coded))

    results = []
    for row, (count, signers) in zip(coded, runs):
        human = as_count(row["your_count"])
        results.append({
            "comment_id": row["comment_id"],
            "human_count": row["your_count"],
            "script_count": count,
            "match": count == human,
            "first_script_count": row["new_count"],
            "old_pipeline_count": row["old_count"],
            "names_listed": "\n".join(s.name for s in signers),
        })

    with open(os.path.join(HERE, "results.csv"), "w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(results[0]))
        writer.writeheader()
        writer.writerows(results)

    for result in results:
        if not result["match"]:
            print(f"{result['comment_id']}: human {result['human_count']}, script {result['script_count']}")
    for label, column in [("script", "script_count"), ("first script", "first_script_count"),
                          ("old pipeline", "old_pipeline_count")]:
        exact = sum(as_count(r[column]) == as_count(r["human_count"]) for r in results)
        print(f"{label}: {exact} of {len(results)} exact")


if __name__ == "__main__":
    main()
