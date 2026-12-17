# Analyse des parties Lichess avec Apache Spark

Le projet vise à analyser avec PySpark les parties classées de [Lichess en septembre 2025](https://huggingface.co/datasets/Lichess/standard-chess-games/tree/de4e636eddf568a9394cc01fb0b9e1da04a6babf/data/year%3D2025/month%3D09). Une des questions étudiées est de savoir comment le taux de victoire des blancs varie selon l'ouverture et le niveau des joueurs.

Le mois complet compte 87 049 890 parties réparties dans 62 fichiers Parquet (62,5 Go). Pour tenir sur un poste, le projet importe par défaut les 19 premiers fichiers, soit environ 26 millions de parties et 19 Go (38 Go dans HDFS avec deux copies). La variable `LICHESS_FILES` change ce nombre, par exemple `LICHESS_FILES=62 docker compose up -d` pour le mois complet.

## Installation

Prévoyez **environ 45 Go d'espace disque dans Docker** pour les deux copies HDFS des 19 fichiers et le fichier temporaire, plus environ 5 Go pour les traitements et environ 12 Go pour les images. Quand le disque de Docker est plein, HDFS passe en lecture seule (*safe mode*) : libérez de la place puis lancez `docker compose exec namenode hdfs dfsadmin -safemode leave`.

Démarrez Docker, puis lancez ces commandes à la racine du projet pour démarrer les services et suivre l'import.

```bash
docker compose up -d
docker compose logs -f lichess-init
```

[Docker Compose](docker-compose.yml) démarre HDFS avec un NameNode et deux DataNodes, le cluster Spark, Spark History et JupyterLab. Une fois les dossiers HDFS créés, le service `lichess-init` exécute automatiquement [init.sh](init.sh).

Le script télécharge les fichiers Parquet un par un depuis Hugging Face dans le volume `downloads`. Pour chaque fichier, il vérifie l'empreinte SHA-256, le copie dans [`/chess/raw/year=2025/month=09`](http://localhost:9880/explorer.html#/chess/raw/year=2025/month=09), puis supprime la copie temporaire après vérification de la taille dans HDFS.

En cas d'interruption, relancez `docker compose up -d`. Le script reprend le téléchargement en cours et ignore les fichiers déjà présents dans HDFS avec la taille attendue. Attendez le message `Import terminé : 19 fichiers Parquet dans /chess/raw/year=2025/month=09` avant de lancer les traitements.

Avec Spark 3.5.0, indiquez explicitement le schéma à la lecture des fichiers Parquet. Déclarez `UTCTime` en `INT` pour lire l'heure en millisecondes depuis minuit UTC. La détection automatique du schéma échoue sur cette colonne.

Pour ouvrir [JupyterLab](http://localhost:8889), récupérez le jeton avec `docker compose exec jupyter jupyter server list`. Le [Spark Master](http://localhost:8085) affiche les workers actifs et [Spark History](http://localhost:18085) les applications terminées.

## Dashboard

Après l’import Lichess, Docker Compose lance les deux jobs Spark [build_dashboard.py](work/jobs/build_dashboard.py) et [build_training.py](work/jobs/build_training.py). Le dashboard démarre quand leurs résultats sont disponibles dans `/chess/analytics/dashboard`. Ouvrez ensuite [localhost:8501](http://localhost:8501).

Si une ancienne image du dashboard existe déjà, reconstruisez-la pour prendre en compte le code et les dépendances de l’échiquier.

```bash
docker compose build dashboard
docker compose up -d
```

La page **Général** présente le volume et les résultats des parties, l’Elo moyen et les cadences. Avec les 19 fichiers importés par défaut, elle couvre du 1er au 10 septembre. La dernière journée est incomplète et ne compte pas dans la moyenne quotidienne. Les pages **Ouvertures** et **Niveau Elo** permettent de comparer les résultats par famille d’ouverture, tranche d’Elo et cadence.

### Entraînement

Jouez un coup sur une position réelle, relevée après 2 à 10 demi-coups dans un échantillon de 4 % des parties importées. Le filtre Elo porte sur le joueur au trait. Sélectionner **2000** affiche les statistiques des joueurs classés de **1900 à 2099**.

Le classement compare les coups observés dans au moins 20 parties. Leur score historique donne un point par victoire et un demi-point par nulle, divisés par le nombre de parties, du point de vue du joueur au trait. La fréquence indique la part des parties où chaque coup a été joué. Après votre réponse, la flèche verte indique le meilleur score et la bleue, le coup le plus joué, lorsque ces coups diffèrent de votre choix. Une seule flèche suffit si le même coup arrive en tête des deux mesures.

## Explorer live des parties Lichess TV

Cette partie compare les coups des parties diffusées en direct sur Lichess TV à ce que jouent habituellement les joueurs du même niveau.

```
HDFS /chess/raw ──► build_explorer.py (batch) ──► /chess/analytics/explorer_top
                                                          │ jointure
Lichess TV ──► tv-producer ──► Kafka lichess-tv ──► live_explorer.py (streaming)
                                                          ├──► Kafka lichess-predictions
                                                          └──► HDFS /chess/processed/live_moves
```

1. Le job batch [build_explorer.py](work/jobs/build_explorer.py) rejoue les 24 premiers demi-coups des parties avec python-chess. Il compte, pour chaque position et chaque tranche d'Elo, les coups joués et les résultats. Les tranches font 200 points jusqu'à 2400, puis 100 points jusqu'à 2800+, le niveau des parties Lichess TV. Toutes les parties au-dessus de 2200 de moyenne sont gardées (`--full-from`), les autres sont échantillonnées à 5 % (`--fraction`). Seul l'échantillon uniforme alimente la ligne « tous niveaux », pour ne pas la biaiser vers les forts joueurs. Le job produit 1,3 million de positions en 16 minutes et a besoin d'environ 4 Go libres dans Docker pendant les shuffles.

   ```bash
   docker compose exec spark-master spark-submit /home/jovyan/work/jobs/build_explorer.py --fraction 0.05 --full-from 2200
   ```

2. Le profil `realtime` démarre Kafka et [tv-producer](producer/tv_producer.py). Le producteur demande à Lichess TV la partie diffusée, la suit avec `/api/stream/game/{id}` depuis la position initiale jusqu'à la fin, puis passe à la suivante. Chaque coup est publié dans le topic `lichess-tv`. Pour suivre une cadence précise, ajoutez par exemple `TV_CHANNEL=blitz` devant la commande.

   ```bash
   docker compose --profile realtime up -d
   ```

3. Le job de streaming [live_explorer.py](work/jobs/live_explorer.py) cherche chaque position reçue dans la table du batch : d'abord au niveau des joueurs, sinon tous niveaux confondus. Il publie le résultat dans le topic `lichess-predictions`, l'enregistre dans HDFS et l'affiche dans la console. La table reste en cache sur les executors : à chaque micro-batch, seules les positions reçues y sont cherchées. Le job se limite à un cœur pour laisser l'autre aux jobs batch.

   ```bash
   docker compose exec spark-master spark-submit \
       --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
       /home/jovyan/work/jobs/live_explorer.py
   ```

La table est indexée par position plutôt que par suite de coups, ce qui reconnaît aussi les interversions de coups. La clé est une empreinte de 64 bits des bitboards de python-chess ([chess_keys.py](work/jobs/chess_keys.py)) : environ 30 fois plus rapide à calculer qu'une FEN, et 8 octets au lieu d'une centaine de caractères dans les shuffles.

Sur 5 parties Lichess TV à plus de 2800 de moyenne, suivies depuis le premier coup, les positions sont trouvées jusqu'au 6e à 13e demi-coup. Sur ces 51 coups, le coup le plus joué historiquement était celui de la partie dans 41 % des cas, et il figurait parmi les trois plus joués dans 80 % des cas. Ensuite, les positions sont presque toujours absentes de la table et le job affiche `position inconnue`.

Pour arrêter les services en conservant les données, lancez `docker compose down`. L'option `-v` supprime les volumes et leurs données.
