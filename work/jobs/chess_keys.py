"""Fonctions partagées par le job batch et le job de streaming.

board.board_fen() coûte ~30 µs par appel, trop cher pour des milliards de positions.
Les bitboards de python-chess décrivent la même chose en ~1 µs : placement des pièces,
trait et droits de roque (la prise en passant est ignorée). On en garde une empreinte
de 64 bits : 8 octets au lieu d'~100 caractères dans les shuffles Spark, avec un risque
de collision d'environ 1 sur 10 000 pour 100 millions de positions distinctes.
"""
from bisect import bisect_right
from hashlib import blake2b

import chess

# Borne basse de chaque tranche d'Elo (moyenne des deux joueurs). Tranches de 200 points,
# puis de 100 points au-dessus de 2400 où se jouent les parties Lichess TV. 0 = tous niveaux.
ELO_BUCKETS = [800, 1000, 1200, 1400, 1600, 1800, 2000, 2200, 2400, 2500, 2600, 2700, 2800]
ALL_LEVELS = 0


def elo_bucket(white_elo, black_elo):
    if white_elo is None or black_elo is None:
        return None
    avg = (white_elo + black_elo) / 2
    return ELO_BUCKETS[max(bisect_right(ELO_BUCKETS, avg) - 1, 0)]


def board_key(board):
    state = (f"{board.pawns:x}.{board.knights:x}.{board.bishops:x}.{board.rooks:x}."
             f"{board.queens:x}.{board.kings:x}.{board.occupied_co[chess.WHITE]:x}."
             f"{int(board.turn)}.{board.clean_castling_rights():x}")
    return int.from_bytes(blake2b(state.encode(), digest_size=8).digest(), "big", signed=True)


def fen_key(fen):
    """Clé d'une position reçue en FEN depuis le flux live, None si la FEN est invalide."""
    try:
        return board_key(chess.Board(fen))
    except ValueError:
        return None
