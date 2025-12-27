#!/bin/bash
echo "================================"
echo "🔧 Démarrage RDD Example"
echo "================================"

cd "$(dirname "$0")/.."

sbt compile
sbt "runMain RDDExample"