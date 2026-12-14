"""Run with cleaned, stage5 CSV, stage6 JSON and output directories."""
import csv, json, sys
from collections import Counter
from pathlib import Path

source, ads, dashboard, out = map(Path, sys.argv[1:])
daily = {}
for f in sorted(source.glob("dt=*/user_behavior.csv")):
    dt = f.parent.name[3:]
    users, buyers, actions = set(), set(), Counter()
    with f.open(encoding="utf-8-sig") as stream:
        for rec in csv.DictReader(stream):
            assert rec["dt"] == dt
            users.add(rec["user_id"])
            actions[rec["behavior_type"]] += 1
            if rec["behavior_type"] == "buy":
                buyers.add(rec["user_id"])
    daily[dt] = dict(dau=len(users), paying_user_cnt=len(buyers), order_cnt=actions["buy"],
                     action_cnt=sum(actions.values()), **{k+"_cnt":actions[k] for k in ("pv","cart","fav","buy")})
assert len(daily)==24 and sum(v["action_cnt"] for v in daily.values())==1048560
sizes = {}
for name, size in zip(("dau_trend","funnel","hour_heatmap","category_share","item_topn"), (24,24,284,32317,154)):
    with (ads/("ads_"+name+".csv")).open(encoding="utf-8-sig") as stream:
        rows=list(csv.DictReader(stream))
    sizes[name]=len(rows)
    assert len(rows)==size and {r["dt"] for r in rows}==set(daily),name
    if name=="dau_trend":
        for r in rows:
            for k,v in daily[r["dt"]].items():
                assert int(r[k])==v,(k,r["dt"],v,r[k])
            daily[r["dt"]]["gmv"]=float(r["gmv"])
files = sorted(dashboard.glob("*_dt*.json"))
assert len(files)==16
for f in files:
    obj=json.loads(f.read_text(encoding="utf-8-sig"))
    assert obj["code"]==0 and obj["data"] is not None, f
for day in ("2017-11-25","2017-12-03"):
    data=json.loads((dashboard/("kpi-summary_dt"+day+".json")).read_text(encoding="utf-8-sig"))["data"]
    assert data["dt"]==day
    for k in ("dau","paying_user_cnt","order_cnt","gmv"):
        assert data[k]==daily[day][k],(day,k)
out.mkdir(exist_ok=True)
(out/"functional.json").write_text(json.dumps(dict(ads=sizes,json_files=len(files),daily=daily),indent=2)+"\n")
print("PASS",sizes,len(files))
