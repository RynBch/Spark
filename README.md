# TP des pages vues de Wikipédia FR

Le fichier à rendre est `jobs/pages_fr.py`. Il utilise uniquement l'API RDD pour les calculs et reçoit le jour en argument.

## Exécution

Ouvrir PowerShell dans ce dossier, puis démarrer Docker Desktop en mode conteneurs Linux.

```powershell
python telecharger.py 20261101
docker compose up -d spark-master spark-worker-1 spark-worker-2
docker exec crunch-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101
```

Le téléchargement porte sur les 24 fichiers du 1er novembre seulement. Le script fourni télécharge aussi le 2 novembre si on omet l'argument. Les données représentent environ 1 Go selon l'énoncé.

Le fichier Compose présent s'appelle `docker-compose.yml`, et non `docker-compose.1w.yml` comme dans l'énoncé. Les trois services ci-dessus suffisent pour le TP ; les configurations de supervision ne sont pas fournies dans le dossier initial.

L'interface du master est accessible sur <http://localhost:8080>. Pour arrêter les services :

```powershell
docker compose down
```

## Calculs

- Filtrage : conserver seulement `fr` et `fr.m`, retirer la page `-` et tout titre contenant `:`. Les titres sont conservés tels quels.
- Agrégation : `reduceByKey` additionne les vues de chaque article sur les appareils et les 24 heures. Ce RDD est conservé en mémoire et sur disque pour les quatre réponses.
- Q1 : compter les titres après agrégation.
- Q2 : additionner leurs vues.
- Q3 : prendre les dix titres par vues décroissantes, puis par titre croissant en cas d'égalité.
- Q4 : compter les mots avec `split("_")`, puis sommer les vues par nombre de mots. Les groupes sont affichés par nombre de mots croissant.

Seuls les dix premiers articles et les groupes de Q4 sont rapatriés sur le driver. La liste complète des articles reste distribuée. Un fichier horaire manquant provoque un échec plutôt qu'un résultat calculé sur une journée partielle.

## Comparaison avec Topviews

Le lien reçu pointe vers Wikipédia anglais pour novembre entier. L'énoncé demande Wikipédia français pour le 1er novembre 2026 : <https://pageviews.wmcloud.org/topviews/?project=fr.wikipedia.org&date=2026-11-01>.

Topviews applique des exclusions supplémentaires selon l'énoncé ; les classements peuvent donc différer légèrement. Ne pas présenter les résultats mensuels anglais comme une validation des résultats du TP.

Référence de l'API RDD : <https://spark.apache.org/docs/3.5.1/rdd-programming-guide.html>.

## Vérification dans cet environnement

La syntaxe, les filtres et les quatre calculs ont été vérifiés avec des données contrôlées et une simulation en mémoire des opérations RDD. Cette vérification ne remplace pas une exécution PySpark sur le cluster. Docker Desktop n'était pas démarré et PySpark n'était pas installé sur l'hôte lors de la préparation. Aucun résultat numérique sur les données Wikimedia réelles n'est donc annoncé ici.
