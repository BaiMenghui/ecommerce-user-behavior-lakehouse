import java.io.*;
import java.util.*;
import java.security.MessageDigest;
import org.apache.spark.sql.*;
import static org.apache.spark.sql.functions.*;

public class Bench {
    static SparkSession s;
    static PrintWriter log;
    static String[] engines={"hive","cow","mor"};
    static String cols="id,uid,item,cat,action,ts,rev,dt";
    static String date="'2017-12-03'";
    static String[] queries={
        "select action,count(*),count(distinct uid) from events group by action order by action",
        "select item,count(*) as sales from events where action='buy' group by item order by sales desc,item limit 20",
        "select action,count(*),count(distinct uid),sum(rev) from events where dt="+date+" group by action order by action"
    };
    static Dataset<Row> read(String t){
        return t.equals("hive") ? s.table("baseline") : s.read().format("hudi").load(new File(t).getAbsolutePath()).selectExpr(cols.split(","));
    }
    static void write(String t, Dataset<Row> df, boolean init){
        if(t.equals("hive")){
            if(init){
                df.createOrReplaceTempView("source_rows");
                s.sql("insert overwrite table baseline partition(dt) select * from source_rows");
            }else{
                df.createOrReplaceTempView("patch");
                Dataset<Row> part=s.sql("select b.id,b.uid,b.item,b.cat,b.action,b.ts,coalesce(p.rev,b.rev) rev "+
                    "from baseline b left join patch p on b.id=p.id where b.dt="+date).localCheckpoint(true);
                part.createOrReplaceTempView("merged");
                s.sql("insert overwrite table baseline partition(dt="+date+") select * from merged");
                part.unpersist();
            }
            return;
        }
        df.write().format("hudi").option("hoodie.table.name",t)
          .option("hoodie.datasource.write.table.type",t.equals("mor")?"MERGE_ON_READ":"COPY_ON_WRITE")
          .option("hoodie.datasource.write.operation",init?"insert":"upsert")
          .option("hoodie.datasource.write.recordkey.field","id")
          .option("hoodie.datasource.write.partitionpath.field","dt")
          .option("hoodie.datasource.write.hive_style_partitioning","true")
          .option("hoodie.datasource.write.precombine.field","rev")
          .option("hoodie.index.type","SIMPLE")
          .option("hoodie.metadata.enable","false")
          .option("hoodie.compact.inline","false")
          .option("hoodie.compact.schedule.inline","false")
          .option("hoodie.parquet.compression.codec","snappy")
          .option("hoodie.insert.shuffle.parallelism","4")
          .option("hoodie.upsert.shuffle.parallelism","4")
          .mode("append").save(new File(t).getAbsolutePath());
    }
    static void verify(Dataset<Row> expected,int r){
        for(String t:engines){
            Dataset<Row> got=read(t);
            long n=got.count();
            if(n!=1048560 || expected.withColumn("sign",lit(1)).union(got.withColumn("sign",lit(-1))).groupBy("id","uid","item","cat","action","ts","rev","dt").agg(sum("sign").alias("balance")).filter("balance<>0").count()!=0) throw new IllegalStateException(t+" mismatch");
            log.println("check\t"+r+"\t"+t+"\t0\t"+n+"\tPASS");
        }
    }
    public static void main(String[] args) throws Exception{
        s=SparkSession.builder().appName("Stage7").enableHiveSupport().getOrCreate();
        s.sparkContext().setLogLevel("WARN");
        s.sql("set hive.exec.dynamic.partition.mode=nonstrict");
        s.sql("create table baseline (id bigint,uid bigint,item bigint,cat bigint,action string,ts bigint,rev int) partitioned by (dt string) stored as parquet");
        log=new PrintWriter(new FileWriter("results/runs.tsv"),true);
        log.println("task\tround\tengine\tms\trows\tresult");
        Dataset<Row> base=s.read().schema("id long,uid long,item long,cat long,action string,ts long,rev int,dt string")
            .option("mode","FAILFAST").csv("input.csv").repartition(4,col("dt")).cache();
        long day=base.filter("dt="+date).count();
        for(String t:engines) write(t,base,true);
        verify(base,-1);
        String updated="id>1047560";
        for(int r=0;r<=3;r++){
            Dataset<Row> patch=base.filter(updated).withColumn("rev",lit(r+1)).cache();
            if(patch.count()!=1000 || patch.filter("dt="+date).count()!=1000) throw new IllegalStateException();
            for(int i=0;i<3;i++){
                String t=engines[(i+r)%3];
                long start=System.nanoTime();
                write(t,patch,false);
                double ms=(System.nanoTime()-start)/1e6;
                long valid=read(t).filter(updated+" and rev="+(r+1)).count();
                if(valid!=1000) throw new IllegalStateException(t+" patch");
                log.println("update\t"+r+"\t"+t+"\t"+ms+"\t"+valid+"\tPASS");
            }
            patch.unpersist();
            if(r==0 || r==3) verify(base.withColumn("rev",when(expr(updated),lit(r+1)).otherwise(lit(0))),r);
        }
        base.unpersist(true);
        for(int q=0;q<3;q++){
            String ref=null;
            for(int r=0;r<=3;r++) for(int i=0;i<3;i++){
                String t=engines[(r+i+q)%3];
                long start=System.nanoTime();
                read(t).createOrReplaceTempView("events");
                String result=s.sql(queries[q]).collectAsList().toString();
                double ms=(System.nanoTime()-start)/1e6;
                if(ref==null) ref=result;
                if(!ref.equals(result)) throw new IllegalStateException(t+" result differs");
                String hash=Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-256").digest(result.getBytes("UTF-8")));
                log.println("Q"+(q+1)+"\t"+r+"\t"+t+"\t"+ms+"\t"+(q==2?day:1048560)+"\t"+hash);
            }
            System.out.println("Q"+(q+1)+" "+ref);
        }
        log.close();
        s.stop();
    }
}
