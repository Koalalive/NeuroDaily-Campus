"""HTTP surface for the conversational config builder (same style as the workbench API)."""
from __future__ import annotations

import json
from collections.abc import Callable

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field, StrictBool
from starlette.responses import JSONResponse, StreamingResponse

from .config_builder import BuilderNotice, ConfigBuilder


class RequestBody(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class ConversationBody(RequestBody):
    conversation_id: str = Field(min_length=1, max_length=64)


class MessageBody(ConversationBody):
    text: str = Field(min_length=1, max_length=4000)


class SaveBody(ConversationBody):
    name: str = Field(min_length=1, max_length=64)
    activate: StrictBool = False


def _sse(event: str, data) -> str:
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"


def router(builder: ConfigBuilder, *, dependency=None):
    if dependency is None:
        def local_builder():
            return builder
        dependency = local_builder

    api = APIRouter(prefix="/api/optimization/builder")

    def response(operation: Callable):
        try:
            result = operation()
        except LookupError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from None
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        return JSONResponse(result, headers={"Cache-Control": "no-store"})

    @api.post("/conversations")
    def start(engine: ConfigBuilder = Depends(dependency)):
        return response(engine.start)

    @api.post("/messages")
    def message(payload: MessageBody, engine: ConfigBuilder = Depends(dependency)):
        return response(lambda: engine.message(payload.conversation_id, payload.text))

    @api.post("/messages/stream")
    def message_stream(payload: MessageBody, engine: ConfigBuilder = Depends(dependency)):
        def frames():
            try:
                for chunk in engine.stream_message(payload.conversation_id, payload.text):
                    yield _sse("delta", {"text": chunk})
                yield _sse("done", engine.state(payload.conversation_id))
            except LookupError:
                yield _sse("error", {"detail": "未找到这段对话，请重新打开配置助手。"})
            except BuilderNotice as exc:
                yield _sse("error", {"detail": str(exc)})
            except Exception:
                yield _sse("error", {"detail": "暂时无法完成回复，请稍后重试。"})

        return StreamingResponse(frames(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})

    @api.post("/build")
    def build(payload: ConversationBody, engine: ConfigBuilder = Depends(dependency)):
        return response(lambda: engine.build(payload.conversation_id))

    @api.post("/save")
    def save(payload: SaveBody, engine: ConfigBuilder = Depends(dependency)):
        return response(lambda: engine.save(payload.conversation_id, payload.name, payload.activate))

    return api
