"""Extrait des positions d'entraînement et les résultats des coups joués par niveau.

spark-submit /home/jovyan/work/jobs/build_training.py
"""
import hashlib
from functools import lru_cache
from uuid import uuid4

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

SOURCE = "/chess/raw/year=2025/month=09/*.parquet"
OUT = "/chess/analytics/dashboard/training_elo"
VERSION = "1"
SCHEMA = "Site string, Result string, WhiteElo smallint, BlackElo smallint, movetext string"
RESULTS = ("1-0", "1/2-1/2", "0-1")
PGN_MARKERS = r"\{[^}]*\}|\d+\.{1,3}"


def rating_band(elo):
    return min(3000, max(600, (elo + 100) // 200 * 200)) if elo is not None else None


def observations(rows):
    import chess

    initial = chess.Board()

    @lru_cache(maxsize=32_768)
    def advance(prefix):
        if len(prefix) == 1:
            board = initial
        else:
            previous = advance(prefix[:-1])
            if previous is None:
                return None
            board = previous[0]
        try:
            move = board.parse_san(prefix[-1])
        except ValueError:
            return None
        if not move:
            return None
        next_board = board.copy(stack=False)
        next_board.push(move)
        observation = None
        if len(prefix) >= 3:
            fen = board.fen().rsplit(" ", 2)[0] + " 0 1"
            observation = (fen, move.uci(), board.san(move))
        return next_board, observation

    for row in rows:
        board = initial
        seen = set()
        prefix = ()
        for token in row.tokens[:11]:
            if token in RESULTS:
                break
            prefix += (token.rstrip("!?"),)
            step = advance(prefix)
            if step is None:
                break
            next_board, observation = step
            if observation is not None and observation not in seen:
                seen.add(observation)
                winning_result = "1-0" if board.turn == chess.WHITE else "0-1"
                outcome = 1 if row.Result == winning_result else (
                    0 if row.Result == "1/2-1/2" else -1
                )
                elo = rating_band(row.WhiteElo if board.turn == chess.WHITE else row.BlackElo)
                yield (*observation, elo, outcome)
            board = next_board


def main():
    spark = (SparkSession.builder.appName("lichess-build-training")
             .config("spark.sql.shuffle.partitions", "32")
             .getOrCreate())
    jvm = spark._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path
    source = path(SOURCE)
    fs = source.getFileSystem(conf)
    files = sorted((str(s.getPath()), s.getLen(), s.getModificationTime())
                   for s in (fs.globStatus(source) or []) if s.isFile())
    if not files:
        raise FileNotFoundError(SOURCE)
    signature = hashlib.sha256(repr((VERSION, files)).encode()).hexdigest()
    output = path(OUT)
    backup = path(OUT + "_previous")
    if fs.exists(backup):
        if not fs.exists(output) and not fs.rename(backup, output):
            raise OSError("Impossible de restaurer les exercices précédents")
        if fs.exists(backup):
            fs.delete(backup, True)
    marker = path(output, "_signature")
    if fs.exists(path(output, "_SUCCESS")) and fs.exists(marker):
        stream = fs.open(marker)
        try:
            if stream.readUTF() == signature:
                print("Agrégats d'entraînement déjà à jour")
                spark.stop()
                return
        finally:
            stream.close()

    clean = F.trim(F.regexp_replace("movetext", PGN_MARKERS, " "))
    sample = (spark.read.schema(SCHEMA).parquet(*(file[0] for file in files))
              .where((F.pmod(F.xxhash64("Site"), F.lit(100)) < 4)
                     & F.col("Site").isNotNull()
                     & F.col("Result").isin(*RESULTS) & F.col("movetext").isNotNull())
              .select("Result", "WhiteElo", "BlackElo", F.split(clean, r"\s+", 12).alias("tokens")))
    moves = spark.createDataFrame(sample.rdd.mapPartitions(observations),
                                  "fen string, uci string, san string, elo int, outcome int")
    moves = moves.withColumn("elo", F.explode(
        F.when(F.col("elo").isNull(), F.array(F.lit(0)))
        .otherwise(F.array(F.lit(0), F.col("elo")))
    ))
    stats = (moves.groupBy("fen", "uci", "san", "elo")
             .agg(F.count("*").alias("games"),
                  F.count_if(F.col("outcome") == 1).alias("wins"),
                  F.count_if(F.col("outcome") == 0).alias("draws"),
                  F.count_if(F.col("outcome") == -1).alias("losses")))
    eligible = F.count_if(F.col("games") >= 20).over(Window.partitionBy("fen", "elo"))
    staging = path(OUT + "_tmp_" + uuid4().hex)
    try:
        (stats.withColumn("eligible", eligible).where(F.col("eligible") >= 2)
         .drop("eligible").coalesce(1).write.json(str(staging)))
        stream = fs.create(path(staging, "_signature"))
        try:
            stream.writeUTF(signature)
        finally:
            stream.close()
        if fs.exists(output) and not fs.rename(output, backup):
            raise OSError("Impossible de sauvegarder les exercices précédents")
        if not fs.rename(staging, output):
            if fs.exists(backup):
                fs.rename(backup, output)
            raise OSError("Impossible de publier les exercices")
        if fs.exists(backup):
            fs.delete(backup, True)
    finally:
        if fs.exists(staging):
            fs.delete(staging, True)
        spark.stop()


if __name__ == "__main__":
    main()
