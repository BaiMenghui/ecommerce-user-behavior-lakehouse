import java.io.*;
import org.apache.spark.sql.*;
import static org.apache.spark.sql.functions.*;

public class FullRewrite {
    public static void main(String[] args) throws Exception {
        SparkSession s=SparkSession.builder().appName("FullRewrite").enableHiveSupport().getOrCreate();
        s.sparkContext().setLogLevel("WARN");
        s.sql("set hive.exec.dynamic.partition.mode=nonstrict");
        s.sql("create table full_copy like baseline");
        s.sql("insert overwrite table full_copy partition(dt) select id,uid,item,cat,action,ts,0,dt from baseline");
        PrintWriter out=new PrintWriter("results/full.tsv");
        out.println("round\tms\trows\tupdates\tdates");
        for(int r=0;r<=3;r++){
            Dataset<Row> patch=s.table("baseline").filter("id>1047560").withColumn("rev",lit(r+1)).cache();
            if(patch.count()!=1000) throw new IllegalStateException();
            patch.createOrReplaceTempView("patch");
            long start=System.nanoTime();
            Dataset<Row> copy=s.sql("select b.id,b.uid,b.item,b.cat,b.action,b.ts,coalesce(p.rev,b.rev) rev,b.dt "+
                "from full_copy b left join patch p on b.id=p.id").localCheckpoint(true);
            copy.createOrReplaceTempView("merged");
            s.sql("insert overwrite table full_copy partition(dt) select * from merged");
            copy.unpersist();
            double ms=(System.nanoTime()-start)/1e6;
            Row x=s.sql("select count(*),sum(rev),count(distinct dt),sum(if(id>1047560 and rev="+(r+1)+",1,0)) from full_copy").first();
            if(x.getLong(0)!=1048560 || x.getLong(1)!=1000*(r+1) || x.getLong(2)!=24 || x.getLong(3)!=1000)
                throw new IllegalStateException(x.toString());
            out.println(r+"\t"+ms+"\t1048560\t1000\t24");
            patch.unpersist();
        }
        s.sql("select * from full_copy").createOrReplaceTempView("full_result");
        Bench.s=s;
        Bench.log=new PrintWriter(System.out,true);
        Bench.verify(s.table("full_result"),3);
        out.close();
        s.stop();
    }
}
