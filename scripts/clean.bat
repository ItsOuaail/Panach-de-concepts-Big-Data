@echo off
echo 🧹 Nettoyage du projet...

cd %~dp0..

REM Supprimer logs anciens (> 7 jours)
forfiles /p logs /s /m *.log /d -7 /c "cmd /c del @path" 2>nul

REM Supprimer métadata Spark
if exist "data\checkpoints\_spark_metadata" (
    rmdir /s /q "data\checkpoints\_spark_metadata"
)

REM Supprimer fichiers temporaires
del /s /q *.tmp 2>nul
del /s /q *.cache 2>nul

echo ✅ Nettoyage terminé !

pause
