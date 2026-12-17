"""Statistiques sur la gestion du temps, calculées à partir des coups (movetext).

Le movetext contient la pendule après chaque coup : "1. e4 { [%clk 0:03:00] } 1... e5 ...".
C'est la colonne la plus lourde du dataset : on travaille sur un échantillon (--fraction).

Sorties (JSON dans /chess/analytics/dashboard/<nom>) :
    game_length    nombre de parties selon leur nombre de coups, par cadence
    clock_usage    temps restant moyen (en % du temps initial) selon le numéro du coup
    think_time     temps moyen par coup selon le niveau du joueur et la cadence
    time_sample    une ligne : taille de l'échantillon utilisé

Lancement depuis le conteneur spark-master :
    spark-submit /home/jovyan/work/jobs/build_time_stats.py --fraction 0.02
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ShortType, StringType, StructField, StructType

RAW = "/chess/raw/year=2025/month=09/*.parquet"
OUT = "/chess/analytics/dashboard"

RAW_SCHEMA = StructType([
    StructField("Event", StringType()),
    StructField("WhiteElo", ShortType()),
    StructField("BlackElo", ShortType()),
    StructField("TimeControl", StringType()),
    StructField("movetext", StringType()),
])

SPEED_LABELS = {"UltraBullet": "UltraBullet", "Bullet": "Bullet", "Blitz": "Blitz",
                "Rapid": "Rapide", "Classical": "Classique"}
MAX_MOVES = 150   # les parties plus longues sont regroupées dans la dernière barre
MAX_PLIES = 160   # demi-coups suivis pour la consommation de la pendule

# Toutes les valeurs de pendule de la partie, converties en secondes : [180.0, 179.0, ...]
CLOCKS_SQL = """
transform(regexp_extract_all(movetext, '%clk ([0-9:.]+)', 1),
          c -> cast(split(c, ':')[0] as int) * 3600
             + cast(split(c, ':')[1] as int) * 60
             + cast(split(c, ':')[2] as double))
"""


def write_json(df, name):
    df.coalesce(1).write.mode("overwrite").json(f"{OUT}/{name}")


def elo_bucket(elo):
    """Mêmes tranches que build_dashboard.py : 600 = moins de 800, 2400 = 2400 et plus."""
    return F.least(F.greatest(F.floor(elo / 200) * 200, F.lit(600)), F.lit(2400)).cast("int")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fraction", type=float, default=0.02,
                        help="part des parties analysées (1.0 = toutes)")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("lichess-build-time-stats").getOrCreate()
    labels = F.create_map(*[F.lit(x) for kv in SPEED_LABELS.items() for x in kv])

    games = (spark.read.schema(RAW_SCHEMA).parquet(RAW)
             .sample(fraction=args.fraction, seed=42)
             .withColumn("speed", labels[F.regexp_extract("Event", r"^Rated (\w+)", 1)])
             .where(F.col("speed").isNotNull() & F.col("TimeControl").contains("+"))
             .withColumn("base", F.split("TimeControl", r"\+").getItem(0).cast("int"))
             .withColumn("inc", F.split("TimeControl", r"\+").getItem(1).cast("int"))
             .withColumn("clocks", F.expr(CLOCKS_SQL))
             .withColumn("plies", F.size("clocks"))
             .where((F.col("plies") > 0) & (F.col("base") > 0))
             .select("speed", "WhiteElo", "BlackElo", "base", "inc", "clocks", "plies")
             .cache())
    sample_size = games.count()

    # 1. Durée des parties en coups (un coup = un demi-coup blanc + un demi-coup noir).
    moves = F.least(F.ceil(F.col("plies") / 2), F.lit(MAX_MOVES)).cast("int")
    game_length = games.groupBy("speed", moves.alias("moves")).agg(F.count("*").alias("games"))
    write_json(game_length, "game_length")

    # 2. Temps restant après chaque demi-coup, en % du temps initial.
    #    posexplode donne une ligne par valeur de pendule avec sa position (0 = 1er coup blanc).
    clock_usage = (games.select("speed", "base", F.posexplode("clocks").alias("ply", "clock"))
                   .where(F.col("ply") < MAX_PLIES)
                   .withColumn("move", (F.col("ply") / 2).cast("int") + 1)
                   .groupBy("speed", "move")
                   .agg(F.round(F.avg(F.col("clock") / F.col("base")), 4).alias("remaining"),
                        F.count("*").alias("plies")))
    write_json(clock_usage, "clock_usage")

    # 3. Temps moyen par coup pour chaque joueur :
    #    (temps initial + incréments reçus - temps restant à la fin) / nombre de coups joués.
    #    Les pendules des blancs sont aux positions paires, celles des noirs aux impaires.
    white = games.select("speed", "base", "inc", F.col("WhiteElo").alias("elo"),
                         F.expr("filter(clocks, (c, i) -> i % 2 = 0)").alias("own"))
    black = games.select("speed", "base", "inc", F.col("BlackElo").alias("elo"),
                         F.expr("filter(clocks, (c, i) -> i % 2 = 1)").alias("own"))
    per_player = (white.unionByName(black)
                  .where((F.size("own") > 0) & F.col("elo").isNotNull())
                  .withColumn("n", F.size("own"))
                  .withColumn("seconds_per_move",
                              (F.col("base") + F.col("inc") * F.col("n")
                               - F.element_at("own", -1)) / F.col("n")))
    think_time = (per_player.groupBy("speed", elo_bucket(F.col("elo")).alias("elo_bucket"))
                  .agg(F.round(F.avg("seconds_per_move"), 2).alias("seconds_per_move"),
                       F.count("*").alias("players")))
    write_json(think_time, "think_time")

    write_json(spark.createDataFrame([(sample_size, args.fraction)],
                                     ["games", "fraction"]), "time_sample")
    print(f"Échantillon : {sample_size} parties")
    spark.stop()


if __name__ == "__main__":
    main()
