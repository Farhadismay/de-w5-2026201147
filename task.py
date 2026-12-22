import sys, time, glob
from pyspark.sql import SparkSession, functions as F

ID = "2026201147"
spark = (SparkSession.builder.master("local[*]").appName(f"w5_{ID}")
         .config("spark.driver.memory", "2g").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

def job(name): spark.sparkContext.setJobDescription(name)

def olc(name, fn):
    t = []
    for _ in range(3):
        s = time.time(); fn(); t.append(time.time() - s)
    print(f"{name}: {sorted(t)[1]:.2f} san")

def run(d): d.write.format("noop").mode("overwrite").save()

print("\n=== 1. HAZIRLIQ ===")
job("1 hazirliq")
raw = spark.read.parquet(f"trips_{ID}")
print("setir:", raw.count(), "partition:", raw.rdd.getNumPartitions())
raw.printSchema()

print("\n=== 2. TEMIZLEME ===")
job("2 temizleme")
raw.groupBy("payment").count().show()
print("menfi fare:", raw.filter("fare < 0").count())
print("sifir fare:", raw.filter("fare = 0").count())
print("distance<=0:", raw.filter("distance_km <= 0").count())
print("null:", raw.filter(" or ".join(f"{c} is null" for c in raw.columns)).count())
print("dublikat:", raw.count() - raw.select("trip_id").distinct().count())
df = (raw.filter("fare > 0 and distance_km > 0")
      .withColumn("payment", F.lower(F.trim("payment")))
      .withColumn("fare", F.col("fare").cast("decimal(12,2)"))
      .withColumn("distance_km", F.col("distance_km").cast("decimal(10,2)"))
      .withColumn("gun", F.to_date("pickup_ts")))
print("temiz setir:", df.count())
df.groupBy("payment").count().show()

print("\n=== 3. JOIN ===")
zones = spark.read.csv(f"zones_{ID}.csv", header=True, inferSchema=True)

def report(d):
    return d.groupBy("district", "gun").agg(
        F.count("*").alias("gedis"), F.sum("fare").alias("gelir"),
        F.avg("distance_km").alias("orta_mesafe"))

def joined():
    return report(df.join(F.broadcast(zones), df.pickup_zone == zones.zone_id))

job("3 broadcast")
res = joined()
res.explain("formatted"); res.orderBy("district", "gun").show(10)
olc("broadcast", lambda: run(res))

job("3 broadcastsiz")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
res2 = report(df.join(zones, df.pickup_zone == zones.zone_id))
res2.explain("formatted")
olc("broadcastsiz", lambda: run(res2))
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10485760)

df.createOrReplaceTempView("trips"); zones.createOrReplaceTempView("zones")
sql = spark.sql("""SELECT /*+ BROADCAST(z) */ district, gun, count(*) gedis,
  sum(fare) gelir, avg(distance_km) orta_mesafe
  FROM trips t JOIN zones z ON t.pickup_zone = z.zone_id GROUP BY district, gun""")
sql.explain("formatted")
print("SQL ferqi:", res.exceptAll(sql).count())

print("\n=== 4. SKEW ===")
spark.conf.set("spark.sql.adaptive.enabled", "false")
total = df.count()
(df.groupBy("pickup_zone").count()
   .withColumn("faiz", F.round(F.col("count") * 100 / total, 2))
   .orderBy(F.desc("count")).show(5))
aggs = [F.count("*").alias("n"), F.sum("fare").alias("gelir")]
skew = df.repartition(64, "pickup_zone").groupBy("pickup_zone").agg(*aggs)
salted = (df.withColumn("salt", F.floor(F.rand(1) * 16))
          .repartition(64, "pickup_zone", "salt")
          .groupBy("pickup_zone", "salt").agg(*aggs)
          .groupBy("pickup_zone").agg(F.sum("n").alias("n"), F.sum("gelir").alias("gelir")))
job("4 skew"); olc("skew", lambda: run(skew))
job("4 salting"); olc("salting", lambda: run(salted))
print("ferq:", skew.exceptAll(salted).count(), salted.exceptAll(skew).count())

print("\n=== 5. PERFORMANS ===")
for p in [200, 8]:
    spark.conf.set("spark.sql.shuffle.partitions", p)
    job(f"5 shuffle {p}"); olc(f"shuffle={p}", lambda: run(joined()))

def iki():
    run(df.groupBy("pickup_zone").count()); run(df.groupBy("payment").count())

job("5 cachesiz"); olc("cachesiz", iki)
job("5 cache")
s = time.time(); df.cache().count(); print(f"cache yaratma: {time.time()-s:.2f} san")
olc("cache ile", iki)
df.unpersist()

print("\n=== 6. DATA LAKE ===")
job("6 lake")
out = f"lake_{ID}"
joined().repartition("gun").write.mode("overwrite").partitionBy("gun").parquet(out)
print("qovluq:", len(glob.glob(f"{out}/gun=*")), "fayl:", len(glob.glob(f"{out}/gun=*/*.parquet")))
one = spark.read.parquet(out).filter("gun = '2026-02-10'")
one.explain("formatted"); one.show()

import duckdb
q = f"""SELECT district, CAST(pickup_ts AS DATE) gun, count(*), sum(fare), avg(distance_km)
FROM 'trips_{ID}/*.parquet' t JOIN 'zones_{ID}.csv' z ON t.pickup_zone = z.zone_id
WHERE fare > 0 AND distance_km > 0 GROUP BY ALL"""
olc("duckdb", lambda: duckdb.sql(q).fetchall())

if sys.stdin.isatty():
    print("\nhttp://localhost:4040 ac, screenshot cek, sonra Enter bas", flush=True)
    input()
