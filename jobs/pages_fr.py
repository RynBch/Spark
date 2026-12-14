import argparse
from datetime import datetime
from operator import add


def lire_page(ligne):
    # on separe les quatre champs de la ligne
    champs = ligne.split()
    # on ignore les lignes qui ne respectent pas le format attendu
    if len(champs) != 4:
        return None
    projet, titre, vues, _ = champs
    # on garde seulement wikipedia fr sur ordinateur et sur mobile
    # on retire aussi la page - et les titres contenant deux points
    if projet not in ("fr", "fr.m") or titre == "-" or ":" in titre:
        return None
    try:
        # le nombre de vues doit etre un entier pour pouvoir faire les sommes
        vues = int(vues)
    except ValueError:
        return None
    if vues < 0:
        return None
    # le dernier champ du fichier ne sert pas pour ce tp
    return titre, vues


def calculer(pages):
    # q1 : chaque titre apparait une seule fois apres le regroupement
    # il suffit donc de compter les elements
    nombre_pages = pages.count()
    # q2 : on recupere les vues de chaque article puis on les additionne
    total_vues = pages.values().sum()
    # q3 : on prend les dix articles avec le plus de vues
    # le signe moins permet de classer les vues dans l'ordre decroissant
    # si deux articles ont autant de vues, on les classe par titre
    top10 = pages.takeOrdered(10, key=lambda page: (-page[1], page[0]))
    # q4 : les mots du titre sont separes par des underscores
    # on associe le nombre de mots aux vues de l'article
    # on additionne ensuite les vues pour chaque nombre de mots
    # on trie les groupes avant de recuperer les resultats
    vues_par_mots = (
        pages.map(lambda page: (len(page[0].split("_")), page[1]))
        .reduceByKey(add)
        .sortByKey()
        .collect()
    )
    return nombre_pages, total_vues, top10, vues_par_mots


def jour_valide(valeur):
    # on verifie le format du jour et que la date existe
    try:
        if len(valeur) != 8 or not valeur.isascii() or not valeur.isdigit():
            raise ValueError
        datetime.strptime(valeur, "%Y%m%d")
    except ValueError:
        raise argparse.ArgumentTypeError("Le jour doit être une date au format AAAAMMJJ.")
    return valeur


def main():
    # on recupere le jour donne dans la commande de lancement
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jour", type=jour_valide, help="exemple : 20261101")
    args = parser.parse_args()

    from pyspark import SparkConf, SparkContext, StorageLevel

    # spark-submit fournit l'adresse du master
    # on ne fixe pas de mode local dans le programme
    conf = SparkConf().setAppName("Pages FR " + args.jour)
    sc = SparkContext(conf=conf)
    pages = None
    try:
        sc.setLogLevel("WARN")
        # le tp demande une execution sur le cluster spark
        if not sc.master.startswith("spark://"):
            raise RuntimeError("Soumettre au cluster avec --master spark://spark-master:7077")

        # on prepare le chemin de chaque fichier horaire de la journee
        # les 24 fichiers sont necessaires pour avoir une journee complete
        # ces chemins sont accessibles dans le master et les deux workers
        chemins = ",".join(
            "file:/work/data/pageviews/{0}/pageviews-{0}-{1:02d}0000.gz".format(args.jour, heure)
            for heure in range(24)
        )
        # on lit les fichiers puis on retire les lignes non retenues
        pages = (
            sc.textFile(chemins)
            .map(lire_page)
            .filter(lambda page: page is not None)
            # on additionne les vues du meme titre sur tous les fichiers
            # cela regroupe aussi les vues sur ordinateur et sur mobile
            .reduceByKey(add)
            # on conserve ce resultat pour le reutiliser dans les quatre calculs
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        nombre_pages, total_vues, top10, vues_par_mots = calculer(pages)

        # on affiche les reponses aux quatre questions
        print("Jour :", args.jour)
        print("Q1 : nombre de pages distinctes :", nombre_pages)
        print("Q2 : nombre total de vues :", total_vues)
        print("Q3 : les 10 articles les plus vus")
        for titre, vues in top10:
            print(titre, ":", vues, "vues")
        print("Q4 : vues selon le nombre de mots du titre")
        for nombre_mots, vues in vues_par_mots:
            print(nombre_mots, "mots :", vues, "vues")
    finally:
        # on libere le resultat conserve et on ferme la connexion spark
        if pages is not None:
            pages.unpersist()
        sc.stop()


if __name__ == "__main__":
    main()
