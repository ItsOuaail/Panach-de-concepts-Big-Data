#!/bin/bash
# scripts/setup_environment.sh
# Configuration initiale de l'environnement

echo "================================"
echo "🔧 Configuration environnement"
echo "================================"

cd "$(dirname "$0")/.."

# Créer les dossiers
mkdir -p data/{input,sensor_readings,results,checkpoints}
mkdir -p logs

# Vérifier Java
if ! command -v java &> /dev/null; then
    echo "❌ Java non trouvé. Installez Java 11 :"
    echo "   https://adoptium.net/temurin/releases/?version=11"
    exit 1
fi

echo "✅ Java trouvé : $(java -version 2>&1 | head -n 1)"

# Vérifier Spark
if [ -z "$SPARK_HOME" ]; then
    echo "⚠️  SPARK_HOME non défini"
    echo "   Définissez-le dans votre .bashrc :"
    echo "   export SPARK_HOME=/opt/spark"
else
    echo "✅ SPARK_HOME : $SPARK_HOME"
fi

# Vérifier Redpanda/Docker
if ! command -v docker &> /dev/null; then
    echo "⚠️  Docker non trouvé (optionnel)"
    echo "   Pour utiliser Redpanda, installez Docker Desktop"
else
    echo "✅ Docker trouvé : $(docker --version)"
    
    # Vérifier si Redpanda tourne
    if docker ps | grep -q redpanda; then
        echo "✅ Redpanda actif"
    else
        echo "⚠️  Redpanda non actif. Lancez-le avec :"
        echo "   docker run -d --name redpanda -p 9092:9092 vectorized/redpanda:latest redpanda start --smp 1 --memory 512M"
    fi
fi

echo ""
echo "================================"
echo "✅ Environnement configuré !"
echo "================================"