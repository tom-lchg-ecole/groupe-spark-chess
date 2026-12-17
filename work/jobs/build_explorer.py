"""Construit l'explorer d'ouvertures à partir des parties Lichess stockées dans HDFS.

Pour chaque position des premiers demi-coups, on compte les coups joués par niveau
et le résultat des parties. Le flux live (live_explorer.py) cherche ensuite la
position courante dans cette table pour afficher les coups les plus probables.

Toutes les parties dont l'Elo moyen dépasse --full-from sont gardées (niveau des parties
Lichess TV) ; les autres sont échantillonnées avec --fraction.

Lancement depuis le conteneur spark-master :
    spark-submit /home/jovyan/work/jobs/build_explorer.py --fraction 0.05 --full-from 2200
"""
import argparse
import os
import re

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, IntegerType, LongType, ShortType, StringType,
                               StructField, StructType)

RAW = "/chess/raw/year=2025/month=09"
MOVES_OUT = "/chess/analytics/explorer_moves"
TOP_OUT = "/chess/analytics/explorer_top"

# Spark 3.5 ne sait pas lire UTCTime (time32) : on ne déclare que les colonnes utiles.
RAW_SCHEMA = StructType([
    StructField("Result", StringType()),
    StructField("WhiteElo", ShortType()),
    StructField("BlackElo", ShortType()),
    StructField("Termination", StringType()),
    StructField("movetext", StringType()),
])

COMMENT = re.compile(r"\{[^}]*\}")
NOT_A_MOVE = re.compile(r"^(\d+\.+|1-0|0-1|1/2-1/2|\*)$")


def parse_games(rows, max_plies):
    """Rejoue chaque partie et émet (position, coup, niveau, résultat) par demi-coup."""
    import chess  # importé sur les executors
    from chess_keys import board_key, elo_bucket

    for row in rows:
        bucket = elo_bucket(row.WhiteElo, row.BlackElo)
        board = chess.Board()
        tokens = COMMENT.sub(" ", row.movetext).split()
        plies = 0
        for token in tokens:
            if plies >= max_plies:
                break
            if NOT_A_MOVE.match(token):
                continue
            san = token.rstrip("!?")
            key = board_key(board)
            try:
                move = board.push_san(san)
            except ValueError:
                break  # coup illisible : on garde les positions déjà émises
            yield key, move.uci(), san, bucket, row.Result, row.in_sample
            plies += 1


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fraction", type=float, default=0.05,
                        help="part des parties analysées sous --full-from (1.0 = toutes)")
    parser.add_argument("--full-from", type=int, default=2200,
                        help="Elo moyen à partir duquel toutes les parties sont gardées")
    parser.add_argument("--max-plies", type=int, default=24,
                        help="nombre de demi-coups rejoués par partie")
    parser.add_argument("--min-games", type=int, default=5,
                        help="nombre minimal de parties pour garder une position")
    parser.add_argument("--top", type=int, default=5, help="coups gardés par position")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("lichess-build-explorer").getOrCreate()
    spark.sparkContext.addPyFile(os.path.join(os.path.dirname(__file__), "chess_keys.py"))
    from chess_keys import ALL_LEVELS

    games = (spark.read.schema(RAW_SCHEMA).parquet(f"{RAW}/*.parquet")
             .where(F.col("Result").isin("1-0", "0-1", "1/2-1/2"))
             .where(F.col("Termination") != "Abandoned")
             .where(F.col("WhiteElo").isNotNull() & F.col("BlackElo").isNotNull())
             .where(F.col("movetext").isNotNull()))
    # in_sample : partie tirée dans l'échantillon uniforme. Seules ces parties alimentent la
    # ligne "tous niveaux", sinon les forts joueurs, gardés en totalité, y pèseraient trop.
    avg_elo = (F.col("WhiteElo") + F.col("BlackElo")) / 2
    games = (games.withColumn("in_sample", F.rand(seed=42) < args.fraction)
             .where(F.col("in_sample") | (avg_elo >= args.full_from)))

    ply_schema = StructType([
        StructField("position_key", LongType()),
        StructField("move_uci", StringType()),
        StructField("move_san", StringType()),
        StructField("elo_bucket", IntegerType()),
        StructField("result", StringType()),
        StructField("in_sample", BooleanType()),
    ])
    max_plies = args.max_plies
    plies = spark.createDataFrame(
        games.select("Result", "WhiteElo", "BlackElo", "movetext", "in_sample").rdd
        .mapPartitions(lambda rows: parse_games(rows, max_plies)),
        ply_schema)

    # Une ligne par niveau, plus une ligne "tous niveaux" pour les positions rares.
    plies = plies.withColumn("elo_bucket", F.explode(
        F.when(F.col("in_sample"), F.array(F.col("elo_bucket"), F.lit(ALL_LEVELS)))
         .otherwise(F.array(F.col("elo_bucket")))))

    moves = (plies.groupBy("position_key", "elo_bucket", "move_uci", "move_san")
             .agg(F.count("*").cast(LongType()).alias("games"),
                  F.sum((F.col("result") == "1-0").cast("int")).alias("white_wins"),
                  F.sum((F.col("result") == "1/2-1/2").cast("int")).alias("draws"),
                  F.sum((F.col("result") == "0-1").cast("int")).alias("black_wins")))

    position = Window.partitionBy("position_key", "elo_bucket")
    moves = (moves
             .withColumn("position_games", F.sum("games").over(position))
             .where(F.col("position_games") >= args.min_games)
             .withColumn("share", F.col("games") / F.col("position_games")))
    moves.write.mode("overwrite").parquet(MOVES_OUT)

    # Table de lecture rapide pour le streaming : une ligne par position et niveau.
    moves = spark.read.parquet(MOVES_OUT)
    ranked = moves.withColumn(
        "rank", F.row_number().over(position.orderBy(F.desc("games"), "move_uci")))
    top = (ranked.where(F.col("rank") <= args.top)
           .groupBy("position_key", "elo_bucket")
           .agg(F.first("position_games").alias("position_games"),
                F.sort_array(F.collect_list(F.struct(
                    "rank", "move_uci", "move_san", "games",
                    F.round("share", 4).alias("share"),
                    F.round(F.col("white_wins") / F.col("games"), 4).alias("white_rate"),
                    F.round(F.col("draws") / F.col("games"), 4).alias("draw_rate"),
                    F.round(F.col("black_wins") / F.col("games"), 4).alias("black_rate"),
                ))).alias("top_moves")))
    top.write.mode("overwrite").parquet(TOP_OUT)

    print(f"Positions retenues : {top.count()} -> {TOP_OUT}")
    spark.stop()


if __name__ == "__main__":
    main()
