"""Prueba mínima de conexión con MiniMax (una llamada, fracción de centavo).
La key se lee de .env y nunca se imprime."""
import os, time
from dotenv import load_dotenv
from openai import OpenAI

load_dotenv()
cliente = OpenAI(api_key=os.environ["MINIMAX_API_KEY"], base_url="https://api.minimax.io/v1")

MODELO = "MiniMax-M3.1-Flash"
PRECIO_ENTRADA, PRECIO_SALIDA = 0.15, 0.60  # USD por millón de tokens (consola, 10/12/2026)

t0 = time.time()
r = cliente.chat.completions.create(
    model=MODELO,
    reasoning_effort="low",
    max_tokens=300,
    messages=[{"role": "user", "content": "Responde solo con una palabra: ¿de qué color es el cielo despejado?"}],
)
u = r.usage
costo = u.prompt_tokens * PRECIO_ENTRADA / 1e6 + u.completion_tokens * PRECIO_SALIDA / 1e6
print("Respuesta:", r.choices[0].message.content.strip())
print(f"Tokens: entrada={u.prompt_tokens} salida={u.completion_tokens} | costo≈${costo:.6f} | {time.time()-t0:.1f}s")
