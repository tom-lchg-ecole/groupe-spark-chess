"""Associe chaque coup des parties Lichess TV, lu dans Kafka, aux statistiques historiques.

Entrée  : topic Kafka "lichess-tv" alimenté par producer/tv_producer.py
Table   : /chess/analytics/explorer_top produite par build_explorer.py
Sorties : topic Kafka "lichess-predictions" (pour le dashboard)
          /chess/processed/live_moves en Parquet (historique des coups reçus)

Lancement depuis le conteneur spark-master :
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
        /home/jovyan/work/jobs/live_explorer.py
"""
import os

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

KAFKA = "kafka:9092"
TOPIC_IN = "lichess-tv"
TOPIC_OUT = "lichess-predictions"
TOP = "/chess/analytics/explorer_top"
HISTORY = "/chess/processed/live_moves"
CHECKPOINT = "/chess/checkpoints/live_explorer"

ALL_LEVELS = 0  # ligne "tous niveaux" de build_explorer.py

EVENT_SCHEMA = StructType([
    StructField("game_id", StringType()),
    StructField("channel", StringType()),
    StructField("event", StringType()),  # "start" (position initiale) ou "move"
    StructField("ply", IntegerType()),   # demi-coups joués depuis le début
    StructField("fen", StringType()),
    StructField("last_move", StringType()),
    StructField("white_name", StringType()),
    StructField("white_rating", IntegerType()),
    StructField("black_name", StringType()),
    StructField("black_rating", IntegerType()),
    StructField("white_clock", IntegerType()),
    StructField("black_clock", IntegerType()),
    StructField("received_at", LongType()),  # millisecondes epoch côté producteur
])


def main():
    spark = (SparkSession.builder.appName("lichess-live-explorer")
             .config("spark.sql.shuffle.partitions", "4")
             # Un seul cœur : le job tourne en continu et doit laisser l'autre aux jobs batch.
             .config("spark.cores.max", "1")
             .getOrCreate())
    spark.sparkContext.addPyFile(os.path.join(os.path.dirname(__file__), "chess_keys.py"))

    @F.udf(LongType())
    def position_key(fen):
        from chess_keys import fen_key
        return fen_key(fen) if fen else None

    @F.udf(IntegerType())
    def elo_bucket(white, black):
        from chess_keys import elo_bucket as bucket  # mêmes tranches que le batch
        return bucket(white, black)

    # Table statique (~1,3 M de lignes) : trop grosse pour être diffusée à chaque micro-batch.
    # On la garde en cache sur les executors et on y cherche les quelques positions reçues.
    top = (spark.read.parquet(TOP)
           .select("position_key", "elo_bucket", "position_games", "top_moves")
           .persist(StorageLevel.MEMORY_AND_DISK))
    print(f"Explorer chargé : {top.count()} lignes")

    events = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA)
              .option("subscribe", TOPIC_IN)
              .option("startingOffsets", "latest")
              .option("failOnDataLoss", "false")
              .load()
              .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
              .select("e.*")
              .where(F.col("fen").isNotNull())
              .withColumn("position_key", position_key("fen"))
              .withColumn("side_to_move", F.split("fen", " ").getItem(1))
              .withColumn("elo_bucket", elo_bucket("white_rating", "black_rating")))

    def enrich(batch):
        """Statistiques du niveau de la partie, sinon tous niveaux confondus."""
        keys = batch.select("position_key").distinct()
        hits = top.join(F.broadcast(keys), "position_key")  # quelques lignes au plus
        by_level = hits.where(F.col("elo_bucket") != ALL_LEVELS).alias("lvl")
        all_levels = hits.where(F.col("elo_bucket") == ALL_LEVELS).alias("all")
        return (batch.alias("ev")
                .join(F.broadcast(by_level),
                      (F.col("ev.position_key") == F.col("lvl.position_key"))
                      & (F.col("ev.elo_bucket") == F.col("lvl.elo_bucket")), "left")
                .join(F.broadcast(all_levels),
                      F.col("ev.position_key") == F.col("all.position_key"), "left")
                .select("ev.*",
                        F.when(F.col("lvl.top_moves").isNotNull(), F.lit("level"))
                         .when(F.col("all.top_moves").isNotNull(), F.lit("all_levels"))
                         .otherwise(F.lit("unknown")).alias("source"),
                        F.coalesce("lvl.position_games", "all.position_games")
                         .alias("position_games"),
                        F.coalesce("lvl.top_moves", "all.top_moves").alias("top_moves")))

    def write_batch(events_batch, batch_id):
        if events_batch.isEmpty():
            return
        batch = enrich(events_batch).persist()
        (batch.select(F.col("game_id").alias("key"),
                      F.to_json(F.struct(*batch.columns)).alias("value"))
         .write.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA)
         .option("topic", TOPIC_OUT)
         .save())
        (batch.withColumn("date", F.to_date(F.from_unixtime(F.col("received_at") / 1000)))
         .write.mode("append").partitionBy("date").parquet(HISTORY))
        # Journal lisible pendant la démo.
        for row in batch.orderBy("received_at", "ply").select(
                "game_id", "ply", "last_move", "elo_bucket", "source",
                "position_games", "top_moves").collect():
            moves = ", ".join(f"{m.move_san} {m.share:.0%}" for m in (row.top_moves or [])[:3])
            print(f"[{batch_id}] {row.game_id} #{row.ply} après {row.last_move or '-'} "
                  f"(Elo {row.elo_bucket}, {row.source}, {row.position_games or 0} parties)"
                  f" -> {moves or 'position inconnue'}")
        batch.unpersist()

    (events.writeStream
     .foreachBatch(write_batch)
     .option("checkpointLocation", CHECKPOINT)
     .trigger(processingTime="1 second")
     .start()
     .awaitTermination())


if __name__ == "__main__":
    main()
