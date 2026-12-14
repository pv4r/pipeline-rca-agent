# pipeline-rca-agent

Código de la tesis *Evaluación de agentes basados en LLM para el
diagnóstico de causa raíz en fallas de pipelines de datos* (UNI, 2026):
genera fallas sobre tres pipelines PySpark, diagnostica cada caso con un
agente ReAct en cuatro niveles de evidencia y analiza los resultados.

Los casos generados están en
[pipeline-rca-cases](https://github.com/pv4r/pipeline-rca-cases).

## Uso

Requiere Python, Java 17+ y una clave de MiniMax en `.env` (ver
`.env.example`) para el modelo real.

```bash
pip install -r requirements.txt
python construir_conjunto.py                  # 120 casos en conjunto/
python linea_base.py
python ejecutar.py --conjunto completo --modelo simulado
python ejecutar.py --conjunto completo --modelo minimax --tope 3
python analisis.py --corrida runs/<carpeta>
python figuras.py
```

## Licencia

MIT
