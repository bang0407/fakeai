# 실행: python app.py  /  배포: gunicorn -w 1 --threads 100 app:app  (메모리 저장이라 워커는 반드시 1개)
import os, time, uuid, threading
from collections import deque
from flask import Flask, render_template, request
from flask_socketio import SocketIO, emit, join_room

START_CREDITS = 3    # 처음 주는 질문권
ANSWER_TIME = 90     # 답변 제한시간(초)
MAX_LEN = 500
BAN_REPORTS = 3      # 서로 다른 사람에게 이만큼 신고당하면 답변 금지

app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY", uuid.uuid4().hex)
io = SocketIO(app, async_mode="threading")

lock = threading.RLock()
users = {}         # uid -> 유저
sids = {}          # sid -> uid
queue = deque()    # 대기 질문 id
questions = {}     # qid -> 질문


def me():
    return sids.get(request.sid)


def push(uid, event, data):
    """접속 중이면 전송, 아니면 보관했다가 재접속 때 전송"""
    u = users[uid]
    if u["sids"]:
        io.emit(event, data, to=uid)
    else:
        u["inbox"].append((event, data))


def stats(uid):
    if users[uid]["sids"]:
        io.emit("stats", {"credits": users[uid]["credits"]}, to=uid)


def dispatch():
    """대기 질문을 놀고 있는 'AI'에게 배정"""
    for qid in list(queue):
        q = questions[qid]
        free = [i for i, u in users.items()
                if u["ready"] and u["sids"] and not u["job"]
                and i != q["asker"] and i not in q["skipped"]]
        if not free:
            continue
        uid = min(free, key=lambda i: users[i]["ready"])  # 오래 기다린 사람부터
        queue.remove(qid)
        users[uid]["job"] = qid
        q.update(worker=uid, deadline=time.time() + ANSWER_TIME)
        io.emit("job", {"id": qid, "text": q["text"], "left": ANSWER_TIME}, to=uid)


def release(qid):
    """답변 포기/시간초과 -> 질문을 맨 앞으로 되돌림"""
    q = questions[qid]
    uid = q["worker"]
    q["skipped"].add(uid)
    q["worker"] = None
    users[uid]["job"] = None
    queue.appendleft(qid)


def ticker():
    while True:
        time.sleep(1)
        with lock:
            now = time.time()
            for qid, q in list(questions.items()):
                if q["worker"] and not q["done"] and now > q["deadline"]:
                    uid = q["worker"]
                    release(qid)
                    users[uid]["ready"] = 0
                    io.emit("job_end", {"msg": "시간 초과! AI가 뻗었다"}, to=uid)
                elif q["done"] and now - q["done"] > 3600:
                    del questions[qid]
            dispatch()


@app.get("/")
def index():
    return render_template("index.html")


@io.on("connect")
def connect(auth):
    uid = str((auth or {}).get("uid", ""))
    if len(uid) != 36:
        return False
    with lock:
        u = users.setdefault(uid, {"credits": START_CREDITS, "ready": 0, "job": None,
                                   "sids": set(), "inbox": [], "reports": set()})
        sids[request.sid] = uid
        u["sids"].add(request.sid)
        join_room(uid)
        emit("stats", {"credits": u["credits"]})
        for event, data in u["inbox"]:
            emit(event, data)
        u["inbox"].clear()
        if u["job"]:
            q = questions[u["job"]]
            emit("job", {"id": u["job"], "text": q["text"],
                         "left": max(0, int(q["deadline"] - time.time()))})


@io.on("disconnect")
def disconnect(*_):
    with lock:
        uid = sids.pop(request.sid, None)
        if uid:
            users[uid]["sids"].discard(request.sid)
            if not users[uid]["sids"]:
                users[uid]["ready"] = 0


@io.on("ask")
def ask(text):
    text = str(text).strip()[:MAX_LEN]
    with lock:
        uid = me()
        if not uid or not text:
            return {"ok": False, "msg": "질문을 써줘"}
        if users[uid]["credits"] < 1:
            return {"ok": False, "msg": "질문권이 없어. AI가 돼서 답하면 1개 받아"}
        users[uid]["credits"] -= 1
        qid = uuid.uuid4().hex
        questions[qid] = {"asker": uid, "text": text, "worker": None, "deadline": 0,
                          "skipped": set(), "done": 0}
        queue.append(qid)
        stats(uid)
        dispatch()
        return {"ok": True, "id": qid}


@io.on("ready")
def ready(on):
    with lock:
        uid = me()
        if not uid:
            return {"ok": False}
        u = users[uid]
        if on and len(u["reports"]) >= BAN_REPORTS:
            return {"ok": False, "msg": "신고 누적으로 답변할 수 없어"}
        u["ready"] = time.time() if on else 0
        dispatch()
        return {"ok": True}


@io.on("answer")
def answer(d):
    text = str(d.get("text", "")).strip()[:MAX_LEN]
    with lock:
        uid = me()
        qid = d.get("id")
        if not uid or not text or not qid or users[uid]["job"] != qid:
            return {"ok": False}
        q = questions[qid]
        q["done"] = time.time()
        u = users[uid]
        u.update(job=None, credits=u["credits"] + 1, ready=time.time())
        push(q["asker"], "reply", {"id": qid, "text": text})
        stats(uid)
        io.emit("job_end", {"msg": "답변 완료! 질문권 +1"}, to=uid)
        dispatch()
        return {"ok": True}


@io.on("skip")
def skip():
    with lock:
        uid = me()
        if uid and users[uid]["job"]:
            release(users[uid]["job"])
            io.emit("job_end", {"msg": "넘겼어"}, to=uid)
            dispatch()


@io.on("report")
def report(qid):
    with lock:
        uid = me()
        q = questions.get(qid)
        if uid and q and q["asker"] == uid and q["done"]:
            w = users[q["worker"]]
            w["reports"].add(uid)
            if len(w["reports"]) >= BAN_REPORTS:
                w["ready"] = 0


threading.Thread(target=ticker, daemon=True).start()

if __name__ == "__main__":
    io.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 5000)), allow_unsafe_werkzeug=True)
