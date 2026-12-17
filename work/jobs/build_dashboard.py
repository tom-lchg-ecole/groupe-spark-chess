"""Calcule les indicateurs du dashboard à partir des parties brutes stockées dans HDFS.

Toutes les sorties sont de petits fichiers JSON (une ligne par enregistrement) écrits dans
/chess/analytics/dashboard/<nom>, puis lus par le dashboard via WebHDFS.

Vue d'ensemble
    kpis               une ligne : totaux, moyennes, répartition des résultats
    daily              une ligne par jour
    speeds             parties par cadence (Bullet, Blitz...)
    time_controls      contrôles de temps les plus joués
    activity           parties moyennes par jour de la semaine et par heure
    elo_distribution   nombre de joueurs par tranche de 50 points d'Elo
Ouvertures
    openings           résultats par famille d'ouverture, niveau, cadence et équilibre des Elo
Niveau des joueurs et gestion du temps
    levels             résultats, défaites au temps et points Elo par niveau et cadence
    elo_gap            résultats selon l'écart d'Elo entre les deux joueurs
    terminations       façons dont se terminent les parties, par cadence

Les statistiques qui demandent de lire les coups (movetext) sont dans build_time_stats.py.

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
    StructField("White", StringType()),
    StructField("Black", StringType()),
    StructField("Result", StringType()),
    StructField("WhiteElo", ShortType()),
    StructField("BlackElo", ShortType()),
    StructField("WhiteRatingDiff", ShortType()),
    StructField("BlackRatingDiff", ShortType()),
    StructField("UTCDate", DateType()),
    StructField("UTCTime", IntegerType()),
    StructField("Opening", StringType()),
    StructField("Termination", StringType()),
    StructField("TimeControl", StringType()),
])

SPEED_LABELS = {"UltraBullet": "UltraBullet", "Bullet": "Bullet", "Blitz": "Blitz",
                "Rapid": "Rapide", "Classical": "Classique", "Correspondence": "Correspondance"}
DAY_MS = 24 * 3600 * 1000
TOP_TIME_CONTROLS = 12
BALANCED_GAP = 100   # écart d'Elo maximal pour une partie "équilibrée"
MAX_GAP = 800        # au-delà, les écarts sont regroupés dans la dernière tranche


def write_json(df, name):
    df.coalesce(1).write.mode("overwrite").json(f"{OUT}/{name}")


def time_control_label(col):
    """'180+2' -> '3+2' (minutes + secondes d'incrément), '30+0' -> '30s+0'."""
    base = F.split(col, r"\+").getItem(0).cast("int")
    inc = F.split(col, r"\+").getItem(1)
    minutes = F.when(base % 60 == 0, (base / 60).cast("int").cast("string")) \
               .otherwise(F.concat(base.cast("string"), F.lit("s")))
    return F.when(col == "-", F.lit("Correspondance")).otherwise(F.concat_ws("+", minutes, inc))


def elo_bucket(elo):
    """Tranche de 200 points : 600 = moins de 800, 2400 = 2400 et plus."""
    return F.least(F.greatest(F.floor(elo / 200) * 200, F.lit(600)), F.lit(2400)).cast("int")


def result_counts():
    """Compteurs de résultats réutilisés dans plusieurs agrégations."""
    return [F.count("*").alias("games"),
            F.sum("white_win").alias("white_wins"),
            F.sum("is_draw").alias("draws"),
            F.sum("black_win").alias("black_wins")]


def load_games(spark):
    labels = F.create_map(*[F.lit(x) for kv in SPEED_LABELS.items() for x in kv])
    gap = F.col("WhiteElo") - F.col("BlackElo")
    return (spark.read.schema(RAW_SCHEMA).parquet(RAW)
            .withColumn("avg_elo", (F.col("WhiteElo") + F.col("BlackElo")) / 2)
            .withColumn("elo_bucket", elo_bucket(F.col("avg_elo")))
            .withColumn("white_win", (F.col("Result") == "1-0").cast("int"))
            .withColumn("is_draw", (F.col("Result") == "1/2-1/2").cast("int"))
            .withColumn("black_win", (F.col("Result") == "0-1").cast("int"))
            .withColumn("speed", labels[F.regexp_extract("Event", r"^Rated (\w+)", 1)])
            # Écart d'Elo blancs - noirs, arrondi à 50 points et borné à +/- 800.
            .withColumn("gap", F.least(F.greatest((F.round(gap / 50) * 50).cast("int"),
                                                  F.lit(-MAX_GAP)), F.lit(MAX_GAP)))
            .withColumn("balanced", F.abs(gap) < BALANCED_GAP)
            # "Sicilian Defense: Najdorf Variation" -> "Sicilian Defense"
            .withColumn("family", F.trim(F.split("Opening", ":").getItem(0)))
            .withColumn("time_forfeit", (F.col("Termination") == "Time forfeit").cast("int")))


# --------------------------------------------------------------------------
# Vue d'ensemble
# --------------------------------------------------------------------------

def overview(spark, games, total):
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

    # Joueurs : chaque partie compte pour les deux joueurs. On garde l'Elo moyen de chacun.
    players = (spark.read.schema(RAW_SCHEMA).parquet(RAW)
               .select(F.col("White").alias("player"), F.col("WhiteElo").alias("elo"))
               .unionByName(spark.read.schema(RAW_SCHEMA).parquet(RAW)
                            .select(F.col("Black").alias("player"), F.col("BlackElo").alias("elo")))
               .where(F.col("player").isNotNull() & F.col("elo").isNotNull())
               .groupBy("player").agg(F.avg("elo").alias("elo")))
    players.cache()
    unique_players = players.count()
    elo_distribution = (players.groupBy((F.floor(F.col("elo") / 50) * 50).cast("int").alias("elo"))
                        .agg(F.count("*").alias("players"))
                        .orderBy("elo"))
    write_json(elo_distribution, "elo_distribution")

    complete = daily.where("complete")
    per_day = complete.agg(F.avg("games").alias("games_per_day"),
                           F.count("*").alias("complete_days"))
    kpis = (games.agg(F.count("*").alias("total_games"),
                      F.round(F.avg("avg_elo"), 1).alias("avg_elo"),
                      F.percentile_approx("avg_elo", 0.5).alias("median_elo"),
                      F.round(F.avg("white_win"), 4).alias("white_rate"),
                      F.round(F.avg("is_draw"), 4).alias("draw_rate"),
                      F.round(F.avg("black_win"), 4).alias("black_rate"),
                      F.date_format(F.min("UTCDate"), "yyyy-MM-dd").alias("first_date"),
                      F.date_format(F.max("UTCDate"), "yyyy-MM-dd").alias("last_date"))
            .crossJoin(per_day)
            .withColumn("games_per_day", F.round("games_per_day").cast("long"))
            .withColumn("unique_players", F.lit(unique_players)))
    write_json(kpis, "kpis")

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

    # Moyenne par jour : certains jours de la semaine apparaissent plus souvent que d'autres.
    activity = (games.withColumn("weekday", (F.dayofweek("UTCDate") + 5) % 7 + 1)  # 1 = lundi
                .withColumn("hour", (F.col("UTCTime") / 3_600_000).cast("int"))
                .groupBy("weekday", "hour")
                .agg(F.count("*").alias("games"), F.countDistinct("UTCDate").alias("days"))
                .withColumn("avg_games", F.round(F.col("games") / F.col("days")).cast("long")))
    write_json(activity, "activity")
    return kpis


# --------------------------------------------------------------------------
# Ouvertures
# --------------------------------------------------------------------------

def openings(games):
    table = (games.where(F.col("family").isNotNull() & (F.col("family") != "?")
                         & F.col("speed").isNotNull())
             .groupBy(F.col("family").alias("opening"), "elo_bucket", "speed", "balanced")
             .agg(*result_counts()))
    write_json(table, "openings")


# --------------------------------------------------------------------------
# Niveau des joueurs et fins de partie
# --------------------------------------------------------------------------

def levels(games):
    decisive = F.col("white_win") + F.col("black_win") == 1
    winner_diff = F.when(F.col("white_win") == 1, F.col("WhiteRatingDiff")) \
                   .when(F.col("black_win") == 1, F.col("BlackRatingDiff"))
    loser_diff = F.when(F.col("white_win") == 1, F.col("BlackRatingDiff")) \
                  .when(F.col("black_win") == 1, F.col("WhiteRatingDiff"))
    table = (games.where(F.col("speed").isNotNull() & F.col("elo_bucket").isNotNull())
             .groupBy("elo_bucket", "speed")
             .agg(*result_counts(),
                  F.sum("time_forfeit").alias("time_forfeits"),
                  F.sum(decisive.cast("int")).alias("decisive"),
                  F.sum(winner_diff).alias("winner_diff_sum"),
                  F.sum(loser_diff).alias("loser_diff_sum")))
    write_json(table, "levels")

    gap = (games.where(F.col("speed").isNotNull() & F.col("gap").isNotNull())
           .groupBy("gap", "speed")
           .agg(*result_counts()))
    write_json(gap, "elo_gap")

    terminations = (games.where(F.col("speed").isNotNull())
                    .groupBy("speed", F.col("Termination").alias("termination"))
                    .agg(F.count("*").alias("games")))
    write_json(terminations, "terminations")


def main():
    spark = SparkSession.builder.appName("lichess-build-dashboard").getOrCreate()

    games = load_games(spark).drop("White", "Black", "Opening", "Event").cache()
    total = games.count()

    kpis = overview(spark, games, total)
    openings(games)
    levels(games)

    print(kpis.first())
    spark.stop()


if __name__ == "__main__":
    main()
