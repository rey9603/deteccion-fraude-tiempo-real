# Guía para Subir el Proyecto a tu GitHub Personal

Ejecuta esto en TU máquina (requiere tus credenciales de GitHub).

## 1. Crear el repositorio en GitHub

En https://github.com/new :
- Nombre sugerido: `fraud-detection-realtime` (o `deteccion-fraude-tiempo-real`)
- Visibilidad: **Público** (para poder compartir el link en la entrevista)
- NO inicialices con README ni .gitignore (ya vienen en el proyecto)

## 2. Inicializar y subir (desde la carpeta del proyecto)

```bat
cd C:\demos\banorte-fraud-detection

git init
git add .
git commit -m "Arquitectura de referencia: deteccion de fraude en tiempo real con explicabilidad y agente de investigacion"
git branch -M main
git remote add origin https://github.com/TU_USUARIO/fraud-detection-realtime.git
git push -u origin main
```

Si Git pide autenticación, usa un Personal Access Token como contraseña
(GitHub → Settings → Developer settings → Personal access tokens) o el
navegador si tienes Git Credential Manager.

## 3. Verificaciones después del push

- El README se renderiza en la portada con las tablas y el diagrama ASCII
- `docs/arquitectura_fraude_es.svg` se ve al abrirlo en GitHub
- `models/metrics.json` y `latency_report.json` están (evidencia de corrida)

## 4. Toque final para la entrevista

- Agrega el link del repo a tu perfil de LinkedIn y tenlo a la mano
- En "About" del repo: "Arquitectura de referencia end-to-end para detección
  de fraude bancario en tiempo real (<50 ms): streaming con estado, XGBoost
  + SHAP, umbral por costo de negocio y agente GenAI de investigación"
- Topics sugeridos: `machine-learning`, `fraud-detection`, `xgboost`,
  `shap`, `mlops`, `streaming`, `genai`, `agents`

## Nota sobre el .gitignore incluido

Excluye `__pycache__`, entornos virtuales y el parquet de datos, pero
INCLUYE deliberadamente `models/*.json` (modelo, métricas y latencias):
en un repo de demostración, los artefactos con resultados reales son parte
de la evidencia.
