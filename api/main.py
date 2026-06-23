from fastapi import FastAPI
from pydantic import BaseModel
from typing import List, Dict

app = FastAPI(title="Product Categorization API")

class ProductInput(BaseModel):
    stock_code: str
    description: str

class ProductOutput(BaseModel):
    stock_code: str
    category: str

def infer_category(description: str) -> str:
    desc = description.upper()
    if 'BAG' in desc: return 'Bags'
    if 'MUG' in desc or 'CUP' in desc: return 'Mugs & Cups'
    if 'LIGHT' in desc or 'LAMP' in desc: return 'Lighting'
    if 'HEART' in desc: return 'Decoration'
    if 'TOY' in desc: return 'Toys'
    if 'PAPER' in desc or 'CARD' in desc: return 'Stationery'
    return 'General'

@app.post("/categories/batch", response_model=List[ProductOutput])
async def get_categories_batch(products: List[ProductInput]):
    result = []
    for p in products:
        category = infer_category(p.description)
        result.append(ProductOutput(stock_code=p.stock_code, category=category))
    return result

@app.get("/health")
async def health_check():
    return {"status": "healthy"}
