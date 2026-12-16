# Analyse des parties Lichess avec Apache Spark

Le projet vise à analyser avec PySpark les 87 049 890 parties classées de [Lichess en septembre 2025](https://huggingface.co/datasets/Lichess/standard-chess-games/tree/de4e636eddf568a9394cc01fb0b9e1da04a6babf/data/year%3D2025/month%3D09). Une des questions étudiées est de savoir comment le taux de victoire des blancs varie selon l'ouverture et le niveau des joueurs.

## Installation

Prévoyez **environ 126 Go d'espace disque** pour les deux copies HDFS du jeu de données de 62,5 Go et le fichier temporaire, plus une marge pour Docker et les traitements.

Démarrez Docker, puis lancez ces commandes à la racine du projet pour démarrer les services et suivre l'import.

```bash
docker compose up -d
docker compose logs -f lichess-init
```

[Docker Compose](docker-compose.yml) démarre HDFS avec un NameNode et deux DataNodes, le cluster Spark, Spark History et JupyterLab. Une fois les dossiers HDFS créés, le service `lichess-init` exécute automatiquement [init.sh](init.sh).

Le script télécharge les 62 fichiers Parquet un par un depuis Hugging Face dans le volume `downloads`. Pour chaque fichier, il vérifie l'empreinte SHA-256, le copie dans [`/chess/raw/year=2025/month=09`](http://localhost:9880/explorer.html#/chess/raw/year=2025/month=09), puis supprime la copie temporaire après vérification de la taille dans HDFS.

En cas d'interruption, relancez `docker compose up -d`. Le script reprend le téléchargement en cours et ignore les fichiers déjà présents dans HDFS avec la taille attendue. Attendez le message `Import terminé : 62 fichiers Parquet dans /chess/raw/year=2025/month=09` avant d'analyser le mois complet.

Avec Spark 3.5.0, indiquez explicitement le schéma à la lecture des fichiers Parquet. Déclarez `UTCTime` en `INT` pour lire l'heure en millisecondes depuis minuit UTC. La détection automatique du schéma échoue sur cette colonne.

Pour ouvrir [JupyterLab](http://localhost:8889), récupérez le jeton avec `docker compose exec jupyter jupyter server list`. Le [Spark Master](http://localhost:8085) affiche les workers actifs et [Spark History](http://localhost:18085) les applications terminées.

Pour arrêter les services en conservant les données, lancez `docker compose down`. L'option `-v` supprime les volumes et leurs données.
