# Analyse des parties Lichess avec Apache Spark

Le projet vise à analyser avec PySpark les parties classées de [Lichess en septembre 2025](https://huggingface.co/datasets/Lichess/standard-chess-games/tree/de4e636eddf568a9394cc01fb0b9e1da04a6babf/data/year%3D2025/month%3D09). Une des questions étudiées est de savoir comment le taux de victoire des blancs varie selon l'ouverture et le niveau des joueurs.

Le mois complet compte 87 049 890 parties réparties dans 62 fichiers Parquet (62,5 Go). Pour tenir sur un poste, le projet importe par défaut les 19 premiers fichiers, soit environ 26 millions de parties et 19 Go (38 Go dans HDFS avec deux copies). La variable `LICHESS_FILES` change ce nombre, par exemple `LICHESS_FILES=62 docker compose up` pour le mois complet.

## Installation

Démarrez Docker et prévoyez **environ 62 Go d'espace libre dans Docker** pour l'installation par défaut, dont 45 Go pour le stockage et l'import, 5 Go pour les traitements et 12 Go pour les images.

Depuis la racine du projet, lancez une seule commande pour préparer les données et démarrer le dashboard avec le simulateur d'entraînement.

```bash
docker compose up
```

Gardez ce terminal ouvert. Il affiche les journaux des services et la progression de l'import, de `[1/19]` à `[19/19]`. [Docker Compose](docker-compose.yml) enchaîne automatiquement les étapes suivantes.

1. **Démarrage des services.** Docker récupère ou construit les images nécessaires, puis démarre HDFS (un NameNode et deux DataNodes) et Spark (un master et un worker). Une fois HDFS prêt, `hdfs-init` crée les répertoires du projet. Spark History et JupyterLab peuvent alors démarrer.
2. **Import des parties.** Le service `lichess-init` exécute [init.sh](init.sh). Il télécharge les 19 fichiers Parquet depuis Hugging Face, un par un, vérifie leur empreinte SHA-256 et les copie dans [HDFS](http://localhost:9880/explorer.html#/chess/raw/year=2025/month=09). Il vérifie la taille de chaque copie avant de supprimer le fichier temporaire.
3. **Calcul des statistiques.** Après le message `Import terminé`, le service `build-dashboard` lance [build_dashboard.py](work/jobs/build_dashboard.py). Spark calcule les indicateurs généraux et les résultats par ouverture, niveau Elo et cadence.
4. **Préparation des exercices.** [build_training.py](work/jobs/build_training.py) rejoue les premiers coups d'un échantillon de parties et calcule la fréquence et le score de chaque coup par niveau Elo. Il réutilise les résultats déjà enregistrés dans HDFS si les fichiers et la version du calcul sont inchangés.
5. **Ouverture du dashboard.** Une fois les deux traitements terminés avec succès, Streamlit démarre. Dès qu'il répond, le service `liens` affiche les adresses dans le terminal. Ouvrez le [dashboard](http://localhost:8501) ou accédez directement à [l'entraînement](http://localhost:8501/entrainement).

Le suivi des parties en direct sur Lichess TV est facultatif. Pour activer Kafka et le flux en direct, suivez la section [Explorer live](#explorer-live-des-parties-lichess-tv).

### Accès aux services

| Service | Utilisation |
|---|---|
| [Dashboard](http://localhost:8501) | Explorer les statistiques et jouer sur l'échiquier |
| [HDFS](http://localhost:9880) | Vérifier le stockage et [parcourir les fichiers importés](http://localhost:9880/explorer.html#/chess/raw/year=2025/month=09) |
| [Spark Master](http://localhost:8085) | Suivre les applications et les workers actifs |
| [Spark History](http://localhost:18085) | Consulter les traitements terminés |
| [JupyterLab](http://localhost:8889) | Ouvrir les notebooks et tester des requêtes PySpark |

Pour récupérer le jeton de JupyterLab, lancez `docker compose exec jupyter jupyter server list` dans un second terminal à la racine du projet.

### Arrêt et reprise

Appuyez sur `Ctrl+C` dans le terminal de démarrage pour arrêter les services. Les volumes conservent les données. Relancez `docker compose up` pour reprendre un téléchargement interrompu ou redémarrer le projet. Le script ignore les fichiers déjà présents dans HDFS avec la taille attendue.

Si vous avez déjà une ancienne image du dashboard, lancez `docker compose build dashboard` avant de redémarrer pour intégrer les changements de code et de dépendances.

Si HDFS passe en lecture seule (*safe mode*) faute d'espace, libérez de la place dans Docker puis lancez `docker compose exec namenode hdfs dfsadmin -safemode leave`.

Pour lire les fichiers Parquet dans un notebook avec Spark 3.5.0, indiquez explicitement le schéma. Déclarez `UTCTime` en `INT` pour lire l'heure en millisecondes depuis minuit UTC. La détection automatique du schéma échoue sur cette colonne.

## Dashboard

Le [dashboard Streamlit](dashboard/app.py) s'ouvre sur [localhost:8501](http://localhost:8501). Il ne calcule rien lui-même : il lit de petits agrégats JSON que Spark écrit dans `/chess/analytics/dashboard`, via WebHDFS. Il est organisé en sept pages.

| Page | Contenu | Source |
|---|---|---|
| Entraînement | jouer un coup dans une vraie position d'ouverture et le comparer aux coups joués sur Lichess par les joueurs du même niveau | `build_training.py` |
| Vue d'ensemble | parties, joueurs, Elo moyen et médian, résultats, distribution des Elo, activité par jour et par heure, cadences | `build_dashboard.py` |
| Ouvertures | ouvertures les plus jouées, heatmap du taux de victoire des blancs par ouverture et niveau, classements, favorites des débutants et des experts | `build_dashboard.py` |
| Niveau des joueurs | score réel contre score prévu par la formule Elo, victoires du moins bien classé, avantage des blancs, points Elo gagnés et perdus | `build_dashboard.py` |
| Gestion du temps | défaites au temps par cadence et par niveau, durée des parties, consommation de la pendule, temps par coup | `build_dashboard.py`, `build_time_stats.py` |
| Live & prédictions | partie Lichess TV en direct, pendules, cinq coups les plus probables, taux de réussite des prédictions | Kafka `lichess-predictions` |
| Performance du cluster | stockage HDFS, durée des jobs Spark, comparaison 1 et 2 workers, messages Kafka | API du NameNode, de Spark History et Kafka |

Les filtres de la barre latérale (cadences, niveau) s'appliquent aux pages Ouvertures, Niveau et Gestion du temps. Pour comparer les ouvertures, la page garde par défaut les parties équilibrées (moins de 100 points d'écart) et masque les cases de moins de 1 000 parties.

Au démarrage, Docker Compose lance automatiquement les jobs Spark. [build_dashboard.py](work/jobs/build_dashboard.py) lit toutes les colonnes sauf les coups et calcule les agrégats des pages Vue d'ensemble, Ouvertures et Niveau. [build_training.py](work/jobs/build_training.py) prépare les positions de la page Entraînement. Le dashboard démarre quand ces deux jobs ont fini. [build_time_stats.py](work/jobs/build_time_stats.py) lit ensuite les pendules dans `movetext` sur 2 % des parties tirées au hasard, car cette colonne est la plus lourde du dataset. Le dashboard s'ouvre sans attendre ce dernier job. Pour les relancer à la main :

```bash
docker compose exec spark-master spark-submit /home/jovyan/work/jobs/build_dashboard.py
docker compose exec spark-master spark-submit /home/jovyan/work/jobs/build_training.py
docker compose exec spark-master spark-submit /home/jovyan/work/jobs/build_time_stats.py --fraction 0.02
```

Les fichiers Lichess suivent l'ordre chronologique : avec 19 fichiers, la période va du 1er au 10 septembre, et la dernière journée, incomplète, apparaît en clair et est exclue de la moyenne par jour. La page Live demande le profil `realtime` et le job `live_explorer.py` (section suivante). Pour remplir la comparaison 1 et 2 workers de la page Performance, relancez un job après `docker compose up -d --scale spark-worker=2`.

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
