"""FastAPI-микросервис рекомендаций (этап 4).

Сервис отдаёт рекомендации по `user_id`, учитывая историю пользователя и
смешивая офлайн- и онлайн-источники:

* офлайн — персональные рекомендации (ALS) из `personal_als.parquet`,
  а для пользователей без персональных — глобальный топ из `top_popular.parquet`;
* онлайн — недавние прослушивания пользователя (приходят в запросе или через
  эндпоинт `/events`), которые разворачиваются в похожие треки через
  `similar.parquet` (i2i) и подмешиваются к офлайн-кандидатам.

Данные читаются из S3 (по переменным окружения, см. `.env`) либо локально
из `LOCAL_ROOT`, если S3 не настроен — как в ноутбуке части 1.
"""

import os
import tempfile
from collections import deque
from threading import Lock
from typing import Dict, List, Optional

import numpy as np
import pandas as pd
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

import boto3
from botocore.config import Config

load_dotenv()

# ----------------------------- конфигурация ---------------------------------
BUCKET = os.environ.get("S3_BUCKET")
LOCAL_ROOT = os.environ.get("LOCAL_ROOT", ".")
USE_S3 = bool(
    BUCKET
    and os.environ.get("AWS_ACCESS_KEY_ID")
    and os.environ.get("AWS_SECRET_ACCESS_KEY")
)

DATA_PATH = os.environ.get("DATA_PATH", "recsys")  # префикс/каталог с parquet
ALPHA = float(os.environ.get("ONLINE_ALPHA", "0.5"))  # вес онлайн-сигнала при смешивании
OFFLINE_POOL = int(os.environ.get("OFFLINE_POOL", "100"))  # сколько офлайн-кандидатов брать
HISTORY_CAP = int(os.environ.get("ONLINE_HISTORY_CAP", "50"))  # длина онлайн-истории на пользователя
N_DEFAULT = int(os.environ.get("N_DEFAULT", "10"))
N_MAX = int(os.environ.get("N_MAX", "100"))

_TOP_KEY = f"{DATA_PATH}/recommendations/top_popular.parquet"
_PERSONAL_KEY = f"{DATA_PATH}/recommendations/personal_als.parquet"
_SIMILAR_KEY = f"{DATA_PATH}/recommendations/similar.parquet"


_S3_CLIENT = None


def _s3_client():
    global _S3_CLIENT
    if _S3_CLIENT is None:
        _S3_CLIENT = boto3.client(
            "s3",
            endpoint_url=os.environ.get("S3_ENDPOINT_URL", "https://storage.yandexcloud.net"),
            region_name=os.environ.get("S3_REGION", "ru-central1"),
            aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
            aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
            config=Config(signature_version="s3v4"),
        )
    return _S3_CLIENT


def _read_parquet(key: str) -> pd.DataFrame:
    if USE_S3:
        fd, tmp = tempfile.mkstemp(suffix=".parquet")
        os.close(fd)
        try:
            _s3_client().download_file(BUCKET, key, tmp)
            return pd.read_parquet(tmp)
        finally:
            os.remove(tmp)
    return pd.read_parquet(os.path.join(LOCAL_ROOT, key))


def _group_arrays(df: pd.DataFrame, key_col: str, val_col: str) -> Dict[int, np.ndarray]:
    """Сгруппировать val_col по key_col. Требует, чтобы df был заранее
    отсортирован по (key_col, rank) — тогда внутри групп сохраняется порядок."""
    keys = df[key_col].to_numpy()
    vals = df[val_col].to_numpy()
    uniq, starts = np.unique(keys, return_index=True)
    bounds = np.append(starts[1:], len(vals))
    return {int(u): vals[s:e] for u, s, e in zip(uniq, starts, bounds)}


# ------------------------------- данные -------------------------------------
def _load_data():
    top_df = _read_parquet(_TOP_KEY).sort_values("rank")
    top_tracks = top_df["track_id"].to_numpy()

    personal_df = _read_parquet(_PERSONAL_KEY)[["user_id", "track_id", "rank"]].sort_values(
        ["user_id", "rank"]
    )
    personal_map = _group_arrays(personal_df, "user_id", "track_id")

    similar_df = _read_parquet(_SIMILAR_KEY)[["track_id", "similar_track_id", "rank"]].sort_values(
        ["track_id", "rank"]
    )
    similar_map = _group_arrays(similar_df, "track_id", "similar_track_id")

    return top_tracks, personal_map, similar_map


# Загрузка данных при старте приложения. При недоступности данных выбрасываем
# понятную ошибку — сервис без данных бесполезен.
try:
    TOP_TRACKS, PERSONAL_MAP, SIMILAR_MAP = _load_data()
    LOAD_ERROR = None
except Exception as exc:  # pragma: no cover - зависит от окружения
    TOP_TRACKS, PERSONAL_MAP, SIMILAR_MAP = np.array([]), {}, {}
    LOAD_ERROR = f"{type(exc).__name__}: {exc}"
    print("!! Не удалось загрузить данные рекомендаций:", LOAD_ERROR)


# --------------------------- онлайн-состояние -------------------------------
# Онлайн-история прослушиваний в памяти процесса (для демонстрации онлайн-сигнала).
_online_store: Dict[int, deque] = {}
_online_lock = Lock()


def _get_online(user_id: int) -> List[int]:
    with _online_lock:
        return list(_online_store.get(int(user_id), []))


def _push_online(user_id: int, track_ids: List[int]) -> int:
    with _online_lock:
        dq = _online_store.get(int(user_id))
        if dq is None:
            dq = deque(maxlen=HISTORY_CAP)
            _online_store[int(user_id)] = dq
        for t in track_ids:
            dq.append(int(t))
        return len(dq)


# ------------------------------ смешивание ----------------------------------
def recommend(user_id: int, n: int, online_history: Optional[List[int]] = None):
    """Смешать офлайн- и онлайн-рекомендации.

    `online_history` — список недавних треков, **последний элемент считается
    самым свежим** (на него — максимальный вес).
    """
    personal = PERSONAL_MAP.get(int(user_id))
    is_personal = personal is not None and len(personal) > 0

    if is_personal:
        offline_tracks = personal[:OFFLINE_POOL]
    else:
        offline_tracks = TOP_TRACKS[:OFFLINE_POOL]

    m = len(offline_tracks)
    scores: Dict[int, float] = {}
    sources: Dict[int, str] = {}
    for i, tid in enumerate(offline_tracks):
        tid = int(tid)
        scores[tid] = (m - i) / m  # rank 1 -> 1.0, дальше линейно убывает
        sources[tid] = "offline"

    online_used = False
    if online_history:
        history = [int(x) for x in online_history]
        length = len(history)
        for i, h in enumerate(history):
            w = (i + 1) / length  # свежее (в конце списка) — выше вес
            sims = SIMILAR_MAP.get(h)
            if sims is None:
                continue
            online_used = True
            for r, s in enumerate(sims, start=1):
                s = int(s)
                add = ALPHA * w * (1.0 / r)  # похожесть убывает с рангом i2i
                if s in scores:
                    scores[s] += add
                else:
                    scores[s] = add
                    sources[s] = "online"

    heard = {int(x) for x in online_history} if online_history else set()
    ranked = sorted(
        ((tid, sc) for tid, sc in scores.items() if tid not in heard),
        key=lambda kv: -kv[1],
    )[:n]

    items = [
        {"track_id": tid, "score": round(float(sc), 6), "source": sources[tid]}
        for tid, sc in ranked
    ]
    return {
        "user_id": int(user_id),
        "n": len(items),
        "personal": is_personal,
        "online_used": online_used,
        "items": items,
    }


# ------------------------------- API ----------------------------------------
app = FastAPI(title="Yandex Music Recommender", version="1.0.0")


class RecommendRequest(BaseModel):
    user_id: int
    n: int = Field(default=N_DEFAULT, ge=1, le=N_MAX)
    online_history: Optional[List[int]] = None


class EventsRequest(BaseModel):
    user_id: int
    track_ids: List[int]


@app.get("/health")
def health():
    return {
        "status": "ok" if LOAD_ERROR is None else "degraded",
        "error": LOAD_ERROR,
        "n_popular": int(len(TOP_TRACKS)),
        "n_personal_users": len(PERSONAL_MAP),
        "n_i2i_sources": len(SIMILAR_MAP),
        "alpha": ALPHA,
    }


@app.get("/recommend/{user_id}")
def recommend_get(user_id: int, n: int = Query(default=N_DEFAULT, ge=1, le=N_MAX)):
    if LOAD_ERROR is not None:
        raise HTTPException(status_code=503, detail=f"Данные не загружены: {LOAD_ERROR}")
    history = _get_online(user_id)
    return recommend(user_id, n, online_history=history)


@app.post("/recommend")
def recommend_post(req: RecommendRequest):
    if LOAD_ERROR is not None:
        raise HTTPException(status_code=503, detail=f"Данные не загружены: {LOAD_ERROR}")
    history = req.online_history if req.online_history is not None else _get_online(req.user_id)
    return recommend(req.user_id, req.n, online_history=history)


@app.post("/events")
def push_events(req: EventsRequest):
    size = _push_online(req.user_id, req.track_ids)
    return {"user_id": int(req.user_id), "history_size": size}


@app.get("/events/{user_id}")
def get_events(user_id: int):
    return {"user_id": int(user_id), "history": _get_online(user_id)}


@app.post("/events/{user_id}/reset")
def reset_events(user_id: int):
    with _online_lock:
        _online_store.pop(int(user_id), None)
    return {"user_id": int(user_id), "history": []}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host=os.environ.get("HOST", "0.0.0.0"),
        port=int(os.environ.get("PORT", "8000")),
    )
