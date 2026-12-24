"""Exécuté à la construction de l'image : force le téléchargement des --packages dans /opt/ivy."""

from pyspark.sql import SparkSession

SparkSession.builder.master("local[1]").getOrCreate().stop()
