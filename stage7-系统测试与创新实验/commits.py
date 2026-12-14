"""Run in the isolated Spark working directory after benchmark completion."""
import json
from pathlib import Path

with open("results/commits.tsv","w") as f:
    print("engine","round","instant","files","updates","writes","bytes",sep="\t",file=f)
    for t,ext in [("cow","commit"),("mor","deltacommit")]:
        commits=sorted(Path(t,".hoodie").glob("*."+ext))
        assert len(commits)==5
        for r,path in enumerate(commits[1:]):
            parts=json.loads(path.read_text())["partitionToWriteStats"]
            assert list(parts)==["dt=2017-12-03"]
            stats=parts["dt=2017-12-03"]
            def total(k):
                return sum(x[k] for x in stats)
            assert total("numUpdateWrites")==1000 and total("totalWriteErrors")==0
            assert all((".log." in x["path"])==(t=="mor") for x in stats)
            print(t,r,path.stem,len(stats),1000,total("numWrites"),total("totalWriteBytes"),sep="\t",file=f)
