#!/bin/bash
echo "================================"
echo "📊 Démarrage Batch Analyzer"
echo "================================"

cd "$(dirname "$0")/.."

if [ ! -d "data/sensor_readings" ] || [ -z "$(ls -A data/sensor_readings)" ]; then
    echo "❌ Erreur : Aucune donnée trouvée"
    echo "   Lancez d'abord le streaming"
    exit 1
fi

echo "📦 Compilation..."
sbt compile

echo "📈 Lancement Batch Analyzer..."
sbt "runMain BatchAnalyzer"

echo ""
echo "✅ Analyse terminée !"
echo "📁 Résultats : data/results/"