import csv, json, statistics, sys
from pathlib import Path

out = Path(sys.argv[1])
runs = list(csv.DictReader((out/"runs.tsv").open(), delimiter="\t"))
tasks = ["Q1", "Q2", "Q3", "update"]
engines = ["hive","cow","mor"]
day = json.loads((out/"input.json").read_text())["partitions"]["2017-12-03"]
assert len(runs)==57
values = {}
for t in tasks+["check"]:
    group = [x for x in runs if x["task"]==t]
    rounds = [-1,0,3] if t=="check" else range(4)
    assert sorted((int(x["round"]),x["engine"]) for x in group)==[(r,e) for r in rounds for e in sorted(engines)]
    assert len({x["result"] for x in group})==1
    assert all(int(x["rows"])=={"update":1000,"Q3":day}.get(t,1048560) for x in group)
    if t=="check":
        assert all(x["result"]=="PASS" for x in group)
        continue
    for e in engines:
        ms=[float(x["ms"]) for x in group if x["engine"]==e and x["round"]!="0"]
        assert min(ms)>0
        avg=statistics.mean(ms)
        values[t,e]=avg
        print(t,e,round(avg,2),round((1-avg/values[t,"hive"])*100,2))
with (out/"summary.tsv").open("w") as f:
    print("task","engine","mean_ms","reduction_pct_vs_hive","logical_rows_s","sequential_ops_s",sep="\t",file=f)
    for (t,e),v in values.items():
        n={"update":1000,"Q3":day}.get(t,1048560)
        print(t,e,f"{v:.3f}",f"{100*(1-v/values[t,'hive']):.2f}",f"{1000*n/v:.1f}",f"{1000/v:.3f}",sep="\t",file=f)

svg=['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 900 760" width="900" height="760">',
     '<rect width="900" height="760" fill="#f4f7fb"/>']
def label(x,y,txt,size=16,bold=400):
    svg.append(f'<text x="{x}" y="{y}" fill="#142E4A" font-family="Microsoft YaHei,sans-serif" font-weight="{bold}" font-size="{size}">{txt}</text>')
label(32,43,"三种存储方式的平均耗时",26,700)
label(32,74,"单位为毫秒，越短越快。每组独立刻度，预热后取三次均值。",16)
for i,(t,name) in enumerate(zip(tasks,["行为统计与去重","购买次数前 20 的商品","单日行为统计","更新同一分区内的 1,000 条记录"])):
    y=115+155*i
    label(32,y,name,19,700)
    scale=600/max(values[t,e] for e in engines)
    for j,e in enumerate(engines):
        v=values[t,e]
        yy=y+31+j*32
        color=["#64748b","#1365bc","#008678"][j]
        label(36,yy,["Hive","Hudi COW","Hudi MOR"][j])
        svg.append(f'<rect x="147" y="{yy-15}" width="{v*scale}" height="18" rx="4" fill="{color}"/>')
        label(160+v*scale,yy,f"{v:,.2f}")
label(32,732,"Spark local[2]   /   1,048,560 条行为   /   24 个分区   /   MOR 快照包含更新日志",15)
(out/"latency.svg").write_text("\n".join(svg+["</svg>"])+"\n")

full = list(csv.DictReader((out/"full.tsv").open(), delimiter="\t"))
assert [x["round"] for x in full]==list("0123")
assert all((x["rows"],x["updates"],x["dates"])==("1048560","1000","24") for x in full)
avg=statistics.mean(float(x["ms"]) for x in full[1:])
with (out/"summary.tsv").open("a") as f:
    print("full_rewrite","hive",f"{avg:.3f}","NA",f"{1e6/avg:.1f}",f"{1000/avg:.3f}",sep="\t",file=f)
