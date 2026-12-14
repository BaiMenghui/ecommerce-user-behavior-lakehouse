import csv, hashlib, json, sys
from pathlib import Path

counts = {}
n = 0
with open("input.csv", "w") as out:
    for file in sorted(Path(sys.argv[1]).glob("dt=*/user_behavior.csv")):
        day = file.parent.name[3:]
        counts[day] = 0
        with file.open(encoding="utf-8-sig") as stream:
            for row in csv.DictReader(stream):
                assert row["dt"] == day and day.startswith("2017-")
                assert row["behavior_type"] in ("pv","fav","cart","buy")
                n += 1
                counts[day] += 1
                print(n, int(row["user_id"]), int(row["item_id"]), int(row["category_id"]),
                      row["behavior_type"], int(row["timestamp"]), 0, day, sep=",", file=out)
assert n == 1048560 and len(counts) == 24 and counts["2017-12-03"] >= 1000
digest = hashlib.sha256(Path("input.csv").read_bytes()).hexdigest()
Path("results/input.json").write_text(json.dumps(dict(rows=n, partitions=counts, sha256=digest), indent=2)+"\n")
print(n, digest)
