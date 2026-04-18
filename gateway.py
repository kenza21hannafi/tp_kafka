from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
import httpx

app = FastAPI()

# servir le dossier static
app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/")
def read_index():
    return FileResponse("static/index.html")


@app.get("/api/users/{user_id}")
async def get_user(user_id: int):
    async with httpx.AsyncClient() as client:
        try:
            response = await client.get(f"http://localhost:8000/users/{user_id}")
            return response.json()
        except httpx.ConnectError:
            return {"error": "Service unavailable"}


@app.get("/api/products/{user_id}")
async def get_products(user_id: int):
    async with httpx.AsyncClient() as client:
        try:
            response = await client.get(f"http://localhost:8001/products/{user_id}")
            return response.json()
        except httpx.ConnectError:
            return {"error": "Service unavailable"}