"""Тестирование микросервиса рекомендаций (этап 4).

Скрипт поднимает `recommendations_service:app` на свободном порту, ждёт
готовности (`/health`) и прогоняет три сценария:

1. пользователь **без** персональных рекомендаций (холодный) -> топ популярных;
2. пользователь **с** персональными рекомендациями, **без** онлайн-истории;
3. пользователь **с** персональными рекомендациями **и** онлайн-историей ->
   выдача меняется, появляются онлайн-айтемы.

Весь вывод сохраняется в `test_service.log` (рядом со скриптом), в том числе
при ошибке/прерывании.
"""

import os
import socket
import subprocess
import sys
import tempfile
import time
from typing import List, Optional

import pandas as pd
import requests
from dotenv import load_dotenv

try:
    import boto3
    from botocore.config import Config
except Exception:  # pragma: no cover
    boto3 = None
    Config = None

HERE = os.path.dirname(os.path.abspath(__file__))
LOG_PATH = os.path.join(HERE, "test_service.log")

_lines = []


def emit(msg: str = "") -> None:
    print(msg)
    _lines.append(str(msg))


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_ENDPOINT_URL", "https://storage.yandexcloud.net"),
        region_name=os.environ.get("S3_REGION", "ru-central1"),
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        config=Config(signature_version="s3v4"),
    )


def read_table(key: str, columns: Optional[List[str]] = None) -> pd.DataFrame:
    """Прочитать parquet из S3 или локально (как в сервисе)."""
    bucket = os.environ.get("S3_BUCKET")
    use_s3 = bool(
        bucket
        and os.environ.get("AWS_ACCESS_KEY_ID")
        and os.environ.get("AWS_SECRET_ACCESS_KEY")
    )
    if use_s3:
        fd, tmp = tempfile.mkstemp(suffix=".parquet")
        os.close(fd)
        try:
            _s3_client().download_file(bucket, key, tmp)
            return pd.read_parquet(tmp, columns=columns)
        finally:
            os.remove(tmp)
    root = os.environ.get("LOCAL_ROOT", ".")
    return pd.read_parquet(os.path.join(root, key), columns=columns)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_health(base: str, proc: subprocess.Popen, timeout: float = 180.0):
    start = time.time()
    while time.time() - start < timeout:
        if proc.poll() is not None:
            raise RuntimeError(f"Сервис завершился с кодом {proc.returncode}")
        try:
            r = requests.get(f"{base}/health", timeout=2)
            if r.status_code == 200:
                return r.json()
        except requests.RequestException:
            pass
        time.sleep(1.0)
    raise TimeoutError("Сервис не поднялся за отведённое время")


def main() -> int:
    load_dotenv()

    data_path = os.environ.get("DATA_PATH", "recsys")
    top = read_table(f"{data_path}/recommendations/top_popular.parquet").sort_values("rank")
    top_tracks = [int(t) for t in top["track_id"].tolist()]

    personal_df = read_table(
        f"{data_path}/recommendations/personal_als.parquet",
        columns=["user_id", "track_id", "rank"],
    )
    personal_user = int(personal_df["user_id"].iloc[0])
    user_als_tracks = (
        personal_df[personal_df["user_id"] == personal_user]
        .sort_values("rank")["track_id"]
        .astype(int)
        .tolist()
    )
    # треки-источники i2i: гарантированно есть в similar.parquet -> дадут онлайн-сигнал
    similar_src = read_table(
        f"{data_path}/recommendations/similar.parquet", columns=["track_id"]
    )["track_id"].drop_duplicates()
    online_tracks = [int(t) for t in similar_src.head(3).tolist()]

    cold_user = 999_999_999  # заведомо нет персональных рекомендаций

    port = free_port()
    base = f"http://127.0.0.1:{port}"
    env = os.environ.copy()
    env["PORT"] = str(port)

    cmd = [sys.executable, "-m", "uvicorn", "recommendations_service:app",
           "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"]
    emit("=" * 70)
    emit("Тестирование сервиса рекомендаций (test_service.py)")
    emit(f"Команда запуска: {' '.join(cmd)}")
    emit(f"personal_user = {personal_user} | cold_user = {cold_user}")
    emit(f"online_tracks (i2i-источники) = {online_tracks}")
    emit("=" * 70)

    err_fd, err_path = tempfile.mkstemp(suffix=".svc.log")
    err_file = os.fdopen(err_fd, "w+")
    proc = subprocess.Popen(cmd, cwd=HERE, env=env,
                            stdout=err_file, stderr=subprocess.STDOUT)
    failures = 0
    try:
        health = wait_health(base, proc)
        emit(f"\n/health -> {health}")
        if health.get("status") != "ok":
            raise RuntimeError(f"Данные не загружены: {health.get('error')}")

        # ------------------- Сценарий 1: без персональных --------------------
        emit("\n" + "-" * 70)
        emit("Сценарий 1. Пользователь БЕЗ персональных рекомендаций (холодный)")
        emit("-" * 70)
        r = requests.get(f"{base}/recommend/{cold_user}", params={"n": 10}, timeout=10).json()
        emit(f"GET /recommend/{cold_user}?n=10")
        emit(f"  personal={r['personal']} online_used={r['online_used']} n={r['n']}")
        emit(f"  track_ids: {[i['track_id'] for i in r['items']]}")
        ok1 = (r["personal"] is False and r["n"] == 10 and
               [i["track_id"] for i in r["items"]] == top_tracks[:10])
        emit(f"  RESULT: {'PASS' if ok1 else 'FAIL'} (ожидался топ популярных)")
        failures += 0 if ok1 else 1

        # ---------------- Сценарий 2: персональные, без онлайн ----------------
        emit("\n" + "-" * 70)
        emit("Сценарий 2. Пользователь С персональными, БЕЗ онлайн-истории")
        emit("-" * 70)
        requests.post(f"{base}/events/{personal_user}/reset", timeout=10)
        r2 = requests.get(f"{base}/recommend/{personal_user}", params={"n": 50}, timeout=10).json()
        ids2 = [i["track_id"] for i in r2["items"]]
        emit(f"GET /recommend/{personal_user}?n=50")
        emit(f"  personal={r2['personal']} online_used={r2['online_used']} n={r2['n']}")
        emit(f"  первые 10 track_ids: {ids2[:10]}")
        emit(f"  совпадают с ALS-топом пользователя: {ids2[:10] == user_als_tracks[:10]}")
        emit(f"  доля источника offline: {sum(i['source'] == 'offline' for i in r2['items'])}/{r2['n']}")
        ok2 = (r2["personal"] is True and r2["online_used"] is False and r2["n"] == 50
               and ids2[:10] == user_als_tracks[:10])
        emit(f"  RESULT: {'PASS' if ok2 else 'FAIL'} (ожидались персональные ALS без онлайн)")
        failures += 0 if ok2 else 1

        # ------------- Сценарий 3: персональные + онлайн-история --------------
        emit("\n" + "-" * 70)
        emit("Сценарий 3. Пользователь С персональными И онлайн-историей")
        emit("-" * 70)
        ev = requests.post(f"{base}/events",
                           json={"user_id": personal_user, "track_ids": online_tracks},
                           timeout=10).json()
        emit(f"POST /events -> {ev}")
        r3 = requests.get(f"{base}/recommend/{personal_user}", params={"n": 50}, timeout=10).json()
        ids3 = [i["track_id"] for i in r3["items"]]
        online_items = [i["track_id"] for i in r3["items"] if i["source"] == "online"]
        changed = sum(1 for a, b in zip(ids2, ids3) if a != b)
        emit(f"GET /recommend/{personal_user}?n=50")
        emit(f"  personal={r3['personal']} online_used={r3['online_used']} n={r3['n']}")
        emit(f"  первые 10 track_ids: {ids3[:10]}")
        emit(f"  онлайн-айтемов в выдаче: {len(online_items)} -> {online_items[:10]}")
        emit(f"  изменённых позиций относительно сценария 2: {changed}/50")
        ok3 = (r3["online_used"] is True and len(online_items) >= 1 and changed >= 1
               and set(ids3) != set(ids2))
        emit(f"  RESULT: {'PASS' if ok3 else 'FAIL'} "
             f"(ожидалось: учтена история, выдача изменилась, есть онлайн-айтемы)")
        failures += 0 if ok3 else 1

    except Exception as exc:  # noqa: BLE001
        emit(f"\nОШИБКА: {type(exc).__name__}: {exc}")
        failures += 1
        try:
            err_file.flush()
            with open(err_path, "r", errors="replace") as f:
                tail = f.read()[-2000:]
            if tail.strip():
                emit("\n--- вывод сервиса (stdout/stderr) ---\n" + tail)
        except Exception:  # pragma: no cover
            pass
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        try:
            err_file.close()
            os.remove(err_path)
        except Exception:  # pragma: no cover
            pass

        # Итог и запись лога выполняются всегда (в т.ч. при исключении/прерывании).
        emit("\n" + "=" * 70)
        emit(f"ИТОГ: {'ВСЕ СЦЕНАРИИ ПРОЙДЕНЫ' if failures == 0 else f'ПРОВАЛЕНО СЦЕНАРИЕВ: {failures}'}")
        emit("=" * 70)
        with open(LOG_PATH, "w", encoding="utf-8") as f:
            f.write("\n".join(_lines) + "\n")
        print(f"\nЛог сохранён в {LOG_PATH}")

    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
