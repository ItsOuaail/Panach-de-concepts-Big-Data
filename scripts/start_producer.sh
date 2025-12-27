#!/bin/bash
echo "================================"
echo "🚀 Démarrage du producteur"
echo "================================"

cd "$(dirname "$0")/.."

echo "📦 Compilation du projet..."
sbt compile

echo "🎯 Lancement du producteur..."
sbt "runMain Producer"