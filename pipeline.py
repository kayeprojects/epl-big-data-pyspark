# EPL descriptive analytics pipeline
# Run in Colab or local Python after installing pyspark pandas pyarrow seaborn requests.
import findspark
findspark.init()

from pathlib import Path
import io, csv, time, requests, pandas as pd
from pyspark.sql import SparkSession, functions as F
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt, seaborn as sns

DATA=Path(__file__).resolve().parent/"data"; DATA.mkdir(exist_ok=True)
spark=SparkSession.builder.appName("EPL-Pipeline").config("spark.sql.ansi.enabled","false").config("spark.sql.shuffle.partitions","8").getOrCreate()
if (DATA/"epl_original.csv").exists():
    raw=pd.read_csv(DATA/"epl_original.csv",encoding="utf-8")
    print("Loaded cached EPL dataset",raw.shape)
else:
    parts=[]; audit=[]
    for y in range(2000,2025):
        code=f"{y%100:02d}{(y+1)%100:02d}"
        url=f"https://www.football-data.co.uk/mmz4281/{code}/E0.csv"
        try:
            r=requests.get(url,timeout=30); r.raise_for_status()
            rows=list(csv.reader(io.StringIO(r.content.decode("latin1")))); header=rows[0]; wanted=["Date","HomeTeam","AwayTeam","FTHG","FTAG","FTR"]; idx={c:header.index(c) for c in wanted}
            d=pd.DataFrame([{c:(row[idx[c]] if idx[c]<len(row) else None) for c in wanted} for row in rows[1:] if row])
            d["Season"]=f"{y}/{(y+1)%100:02d}"
            parts.append(d); audit.append((code,len(d),"OK"))
        except Exception as e: audit.append((code,0,str(e)))
    raw=pd.concat(parts,ignore_index=True)
    print("Download audit"); print(pd.DataFrame(audit,columns=["season","rows","status"]))
    core=["Date","HomeTeam","AwayTeam","FTHG","FTAG","FTR","Season"]
    raw=raw[core].copy()
    raw.to_csv(DATA/"epl_original.csv",index=False)
print("Shape/columns",raw.shape,raw.columns.tolist())
print(raw.isna().sum().sort_values(ascending=False).head(20))


# Seeded data quality simulation (keep original untouched)
core=["Date","HomeTeam","AwayTeam","FTHG","FTAG","FTR","Season"]; raw=raw[core].replace(r"^\s*$",pd.NA,regex=True).dropna(subset=["HomeTeam","AwayTeam","FTHG","FTAG"]).copy()
raw.to_csv(DATA/"epl_original.csv",index=False)
dirty=raw.copy().reset_index(drop=True)
ix=dirty.index[::137]; dirty.loc[ix,"HomeTeam"]=dirty.loc[ix,"HomeTeam"].astype(str)+" "
if "Date" in dirty:
    ix=dirty.index[::3]
    parsed=pd.to_datetime(dirty.loc[ix,"Date"],dayfirst=True,errors="coerce")
    dirty.loc[ix,"Date"]=parsed.dt.strftime("%d/%m/%Y").fillna("INVALID_DATE")
for c in ["FTHG","FTAG","FTR"]:
    if c in dirty: dirty.loc[dirty.index[::211],c]=None
dirty=pd.concat([dirty,dirty.sample(min(200,len(dirty)),random_state=42)],ignore_index=True)
dirty.to_csv(DATA/"epl_dirty.csv",index=False)

# PySpark cleaning
df=spark.read.option("header",True).option("inferSchema",True).csv(str(DATA/"epl_dirty.csv"))
print("Dirty rows:",df.count())
audit_cols=["Date","HomeTeam","AwayTeam","FTHG","FTAG","FTR","Season"]; df.select([F.count(F.when(F.col(f"`{c}`").isNull(),F.lit(1))).alias(c) for c in audit_cols]).show()
df=df.withColumn("HomeTeam",F.trim("HomeTeam")).withColumn("AwayTeam",F.trim("AwayTeam"))
df=df.withColumn("match_date",F.coalesce(F.to_date("Date","dd/MM/yyyy"),F.to_date("Date","d/M/yyyy"),F.to_date("Date","dd/MM/yy"),F.to_date("Date","d/M/yy"),F.to_date("Date","yyyy-MM-dd")))
for c in ["FTHG","FTAG"]: df=df.withColumn(c,F.col(c).cast("double"))
clean=(df.dropDuplicates(["Season","match_date","HomeTeam","AwayTeam"])
 .filter(F.col("match_date").isNotNull() & F.col("HomeTeam").isNotNull() & F.col("AwayTeam").isNotNull() & F.col("FTHG").isNotNull() & F.col("FTAG").isNotNull()).cache())
print("Clean rows:",clean.count()); clean.show(5,truncate=False)

# Same query and data for CSV/Parquet; local timings are indicative only
bench=clean.select("Season","match_date","HomeTeam","AwayTeam","FTHG","FTAG")
for fmt in ["csv","parquet"]:
    p=DATA/("bench_"+fmt)
    writer=bench.coalesce(1) if fmt=="csv" else bench
    if fmt=="csv": writer.write.mode("overwrite").option("header",True).csv(str(p))
    else: writer.write.mode("overwrite").parquet(str(p))
def size_mb(p): return sum(f.stat().st_size for f in Path(p).rglob("*") if f.is_file())/2**20
def query(fmt):
    p=str(DATA/("bench_"+fmt)); t=time.perf_counter()
    x=(spark.read.option("header",True).option("inferSchema",True).csv(p) if fmt=="csv" else spark.read.parquet(p))
    x.groupBy("Season").count().collect(); return time.perf_counter()-t
for f in ["csv","parquet"]: query(f)
storage=pd.DataFrame([(f.upper(),size_mb(DATA/("bench_"+f)),pd.Series([query(f) for _ in range(3)]).median()) for f in ["csv","parquet"]],columns=["format","size_MB","median_query_seconds"])
print(storage); storage.to_csv(DATA/"storage_benchmark_real.csv",index=False)

# Descriptive findings from cleaned real matches only
base=spark.read.option("header",True).option("inferSchema",True).csv(str(DATA/"epl_original.csv")).withColumn("result",F.when(F.col("FTHG")>F.col("FTAG"),"H").when(F.col("FTHG")<F.col("FTAG"),"A").otherwise("D")).withColumn("goals",F.col("FTHG")+F.col("FTAG"))
summary=(base.groupBy("Season").agg(F.count("*").alias("matches"),F.avg("goals").alias("avg_goals"),F.avg(F.when(F.col("result")=="H",1).otherwise(0)).alias("home_win"),F.avg(F.when(F.col("result")=="D",1).otherwise(0)).alias("draw"),F.avg(F.when(F.col("result")=="A",1).otherwise(0)).alias("away_win")).orderBy("Season").collect())
summary=pd.DataFrame([r.asDict() for r in summary])
summary.to_csv(DATA/"season_summary.csv",index=False)
sns.lineplot(data=summary,x="Season",y="avg_goals",marker="o"); plt.xticks(rotation=70); plt.title("Average goals per match by season"); plt.tight_layout(); plt.savefig(DATA/"trend_avg_goals.png",dpi=160); plt.close()
sns.lineplot(data=summary.melt("Season",value_vars=["home_win","draw","away_win"],var_name="result",value_name="share"),x="Season",y="share",hue="result",marker="o"); plt.xticks(rotation=70); plt.tight_layout(); plt.savefig(DATA/"trend_match_results.png",dpi=160); plt.close()



# Optional scale-out simulation ONLY for storage benchmark (not for findings).
# Increase factor only if local RAM/disk permits; 25*380*50 is about 475k rows.
SCALE_FACTOR=5
scaled=bench.crossJoin(spark.range(SCALE_FACTOR).withColumnRenamed("id","synthetic_copy_id"))
for fmt in ["csv","parquet"]:
    p=DATA/("scaled_"+fmt)
    if fmt=="csv": scaled.coalesce(1).write.mode("overwrite").option("header",True).csv(str(p))
    else: scaled.write.mode("overwrite").parquet(str(p))
def scaled_query(fmt):
    p=str(DATA/("scaled_"+fmt)); t=time.perf_counter()
    x=(spark.read.option("header",True).option("inferSchema",True).csv(p) if fmt=="csv" else spark.read.parquet(p))
    x.groupBy("Season").count().collect(); return time.perf_counter()-t
print("Scaled benchmark rows:",scaled.count())
scaled_benchmark=pd.DataFrame([(f.upper(),size_mb(DATA/("scaled_"+f)),pd.Series([scaled_query(f) for _ in range(3)]).median()) for f in ["csv","parquet"]],columns=["format","size_MB","median_query_seconds"])
print(scaled_benchmark); scaled_benchmark.to_csv(DATA/"storage_benchmark_scaled.csv",index=False)













