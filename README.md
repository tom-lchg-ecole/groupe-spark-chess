# Analyse des parties Lichess avec Apache Spark

L'objectif est d'analyser les parties classées jouées sur [Lichess](https://database.lichess.org/) en novembre 2026. HDFS conserve les données brutes. Les traitements PySpark prévus permettront de visualiser, par exemple, comment le taux de victoire des blancs varie selon l'ouverture et le niveau des joueurs.

## Installation

À la racine du projet, lancez les services puis suivez l'import.

```bash
docker compose up -d
docker compose logs -f lichess-init
```

[Docker Compose](docker-compose.yml) démarre HDFS avec un NameNode et deux DataNodes, le cluster Spark, Spark History et JupyterLab. Une fois les dossiers HDFS créés, le service `lichess-init` exécute automatiquement [init.sh](init.sh).

Au premier lancement, le script télécharge l'archive `.pgn.zst` de 30,89 Go dans le volume `downloads`, vérifier la copie sans la décompresser dans [`/chess/raw`](http://localhost:9880/explorer.html#/chess/raw). HDFS en conserve une copie sur chaque DataNode. En cas d'interruption, relancez `docker compose up -d` pour reprendre le téléchargement.

Le message `Archive importée dans HDFS` confirme la fin de l'import. Les lancements suivants ignorent l'archive si elle est déjà présente dans HDFS avec la taille attendue.

Pour ouvrir [JupyterLab](http://localhost:8889), récupérez le jeton avec `docker compose exec jupyter jupyter server list`. Le [Spark Master](http://localhost:8085) affiche les workers actifs et [Spark History](http://localhost:18085) les applications terminées.

Pour arrêter les services en conservant les données, lancez `docker compose down`. L'option `-v` supprime les volumes et leurs données.
