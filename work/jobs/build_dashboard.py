"""Calcule les indicateurs du dashboard à partir des parties brutes stockées dans HDFS.

Sorties (petits fichiers JSON lus par le dashboard via WebHDFS) :
    /chess/analytics/dashboard/kpis           une ligne : totaux et moyennes
    /chess/analytics/dashboard/daily          une ligne par jour
    /chess/analytics/dashboard/speeds         parties par cadence (Bullet, Blitz...)
    /chess/analytics/dashboard/time_controls  contrôles de temps les plus joués
    /chess/analytics/dashboard/openings       résultats par famille d'ouverture et tranche Elo
    /chess/analytics/dashboard/ratings        résultats par tranche Elo et cadence

Lancement depuis le conteneur spark-master :
    spark-submit /home/jovyan/work/jobs/build_dashboard.py
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, IntegerType, ShortType, StringType, StructField, StructType

RAW = "/chess/raw/year=2025/month=09/*.parquet"
OUT = "/chess/analytics/dashboard"

# UTCTime est lu en INT (millisecondes depuis minuit UTC), voir le README.
RAW_SCHEMA = StructType([
    StructField("Event", StringType()),
    StructField("Result", StringType()),
    StructField("WhiteElo", ShortType()),
    StructField("BlackElo", ShortType()),
    StructField("UTCDate", DateType()),
    StructField("UTCTime", IntegerType()),
    StructField("TimeControl", StringType()),
    StructField("Opening", StringType()),
])

SPEED_LABELS = {"UltraBullet": "UltraBullet", "Bullet": "Bullet", "Blitz": "Blitz",
                "Rapid": "Rapide", "Classical": "Classique", "Correspondence": "Correspondance"}
DAY_MS = 24 * 3600 * 1000
TOP_TIME_CONTROLS = 12


def write_json(df, name):
    df.coalesce(1).write.mode("overwrite").json(f"{OUT}/{name}")


def count_results(games, *dimensions):
    return games.groupBy(*dimensions).agg(
        F.count("*").alias("games"),
        F.count_if(F.col("Result") == "1-0").alias("white_wins"),
        F.count_if(F.col("Result") == "1/2-1/2").alias("draws"),
        F.count_if(F.col("Result") == "0-1").alias("black_wins"),
    )


def time_control_label(col):
    """'180+2' -> '3+2' (minutes + secondes d'incrément), '30+0' -> '30s+0'."""
    base = F.split(col, r"\+").getItem(0).cast("int")
    inc = F.split(col, r"\+").getItem(1)
    minutes = F.when(base % 60 == 0, (base / 60).cast("int").cast("string")) \
               .otherwise(F.concat(base.cast("string"), F.lit("s")))
    return F.when(col == "-", F.lit("Correspondance")).otherwise(F.concat_ws("+", minutes, inc))


def main():
    spark = SparkSession.builder.appName("lichess-build-dashboard").getOrCreate()
    labels = F.create_map(*[F.lit(x) for kv in SPEED_LABELS.items() for x in kv])

    games = (spark.read.schema(RAW_SCHEMA).parquet(RAW)
             .withColumn("avg_elo", (F.col("WhiteElo") + F.col("BlackElo")) / 2)
             .withColumn("is_draw", (F.col("Result") == "1/2-1/2").cast("int"))
             .withColumn("speed", labels[F.regexp_extract("Event", r"^Rated (\w+)", 1)])
             .cache())

    # Un jour est complet si on a des parties dès la première et jusqu'à la dernière minute.
    daily = (games.groupBy(F.col("UTCDate").alias("date"))
             .agg(F.count("*").alias("games"),
                  F.round(F.avg("avg_elo"), 1).alias("avg_elo"),
                  F.round(F.avg("is_draw"), 4).alias("draw_rate"),
                  ((F.min("UTCTime") < 60_000) & (F.max("UTCTime") > DAY_MS - 60_000))
                  .alias("complete"))
             .orderBy("date"))
    daily.cache()
    write_json(daily.withColumn("date", F.date_format("date", "yyyy-MM-dd")), "daily")

    complete = daily.where("complete")
    per_day = complete.agg(F.avg("games").alias("games_per_day"),
                           F.count("*").alias("complete_days"))
    kpis = (games.agg(F.count("*").alias("total_games"),
                      F.round(F.avg("avg_elo"), 1).alias("avg_elo"),
                      F.round(F.avg("is_draw"), 4).alias("draw_rate"),
                      F.date_format(F.min("UTCDate"), "yyyy-MM-dd").alias("first_date"),
                      F.date_format(F.max("UTCDate"), "yyyy-MM-dd").alias("last_date"))
            .crossJoin(per_day)
            .withColumn("games_per_day", F.round("games_per_day").cast("long")))
    write_json(kpis, "kpis")

    total = games.count()
    speeds = (games.where(F.col("speed").isNotNull())
              .groupBy("speed")
              .agg(F.count("*").alias("games"),
                   F.round(F.avg("avg_elo"), 1).alias("avg_elo"),
                   F.round(F.avg("is_draw"), 4).alias("draw_rate"))
              .withColumn("share", F.round(F.col("games") / total, 4))
              .orderBy(F.desc("games")))
    write_json(speeds, "speeds")

    time_controls = (games.groupBy("TimeControl", "speed")
                     .agg(F.count("*").alias("games"))
                     .withColumn("share", F.round(F.col("games") / total, 4))
                     .withColumn("label", time_control_label(F.col("TimeControl")))
                     .orderBy(F.desc("games"))
                     .limit(TOP_TIME_CONTROLS))
    write_json(time_controls, "time_controls")

    results = (games.where(F.col("Result").isin("1-0", "0-1", "1/2-1/2")
                           & F.col("avg_elo").isNotNull())
               .withColumn("elo", (F.floor(F.col("avg_elo") / 200) * 200).cast("int")))
    openings = (results.withColumn("opening", F.trim(F.split("Opening", ":", 2).getItem(0)))
                .where(~F.col("opening").isin("", "?")))
    write_json(count_results(openings, "opening", "elo"), "openings")
    write_json(count_results(results.fillna({"speed": "Inconnue"}), "elo", "speed"), "ratings")

    print(kpis.first())
    spark.stop()


if __name__ == "__main__":
    main()
