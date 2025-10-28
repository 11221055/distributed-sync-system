from aiohttp import web
import yaml, os

async def openapi(request):
    here = os.path.dirname(os.path.abspath(__file__))
    spec_path = os.path.join(here, "..", "..", "docs", "api_spec.yaml")
    with open(spec_path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    return web.json_response(data)