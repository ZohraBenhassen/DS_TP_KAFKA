from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
import httpx

app = FastAPI()

@app.get("/api/users/{user_id}")
async def get_user(user_id: int):
    async with httpx.AsyncClient() as client:
        res = await client.get(f"http://localhost:8000/users/{user_id}")
        return res.json()

app.mount("/", StaticFiles(directory="static", html=True), name="static")