#!/bin/bash
# scripts/clean.sh
# Script de nettoyage

echo "🧹 Nettoyage du projet..."

cd "$(dirname "$0")/.."

# Supprimer logs anciens
find logs/ -name "*.log" -mtime +7 -delete 2>/dev/null

# Supprimer métadata Spark
rm -rf data/checkpoints/_spark_metadata/ 2>/dev/null

# Supprimer fichiers temporaires
find . -name "*.tmp" -delete 2>/dev/null
find . -name "*.cache" -delete 2>/dev/null

echo "✅ Nettoyage terminé !"