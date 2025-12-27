#!/bin/bash
echo "================================"
echo "🌊 Démarrage Spark Streaming"
echo "================================"

cd "$(dirname "$0")/.."

echo "📦 Compilation..."
sbt compile

echo "⚡ Lancement Spark Streaming..."
sbt "runMain StreamingConsumer"