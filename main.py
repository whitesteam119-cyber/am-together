
import os, json, hmac, hashlib, secrets, time, shutil
from pathlib import Path
from urllib.parse import parse_qsl
from datetime import datetime, timezone
from typing import Optional
from fastapi import FastAPI, HTTPException, Header, WebSocket, WebSocketDisconnect, UploadFile, File, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from sqlalchemy import create_engine, Column, Integer, String, Text, Boolean, DateTime, ForeignKey, UniqueConstraint
from sqlalchemy.orm import declarative_base, sessionmaker
from sqlalchemy.exc import IntegrityError

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./am_together.db")
connect_args = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}
engine = create_engine(DATABASE_URL, connect_args=connect_args, pool_pre_ping=True)
Session = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()
BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
BOT_USERNAME = os.getenv("TELEGRAM_BOT_USERNAME", "AandMtogetherbot")
DEV_AUTH = os.getenv("DEV_AUTH", "true").lower() == "true"
UPLOAD_DIR = Path(os.getenv("UPLOAD_DIR", "static/uploads"))
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)

SEED_QUESTIONS = [
    ("q001","getting_to_know","Какой маленький момент сегодня сделал тебя счастливее?"),
    ("q002","memories","Какое наше воспоминание ты хотел(а) бы пережить ещё раз?"),
    ("q003","care","Что помогает тебе почувствовать заботу?"),
    ("q004","daily","Как выглядит твой идеальный спокойный вечер?"),
    ("q005","future","Какую новую традицию нам стоит создать?"),
    ("q006","dreams","Что ты давно хотел(а) попробовать вместе?"),
    ("q007","relationship","В чём мы особенно хорошо дополняем друг друга?"),
    ("q008","care","Какой комплимент тебе особенно приятно слышать?"),
    ("q009","relationship","Что для тебя означает поддержка?"),
    ("q010","dreams","Куда бы ты отправился(ась) со мной на выходные?")
]

class User(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True)
    telegram_id = Column(String, unique=True, nullable=False)
    first_name = Column(String, default="Друг")
    username = Column(String, nullable=True)
    is_adult = Column(Boolean, default=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))

class Couple(Base):
    __tablename__ = "couples"
    id = Column(Integer, primary_key=True)
    invite_code = Column(String, unique=True, nullable=False)
    user1_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    user2_id = Column(Integer, ForeignKey("users.id"), nullable=True)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))

class Entry(Base):
    __tablename__ = "entries"
    id = Column(Integer, primary_key=True)
    couple_id = Column(Integer, ForeignKey("couples.id"), nullable=False)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    kind = Column(String, nullable=False)
    content = Column(Text, nullable=False)
    visibility = Column(String, default="shared")
    meta = Column(Text, default="{}")
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))

class Question(Base):
    __tablename__ = "questions"
    id = Column(String, primary_key=True)
    category = Column(String, nullable=False)
    text = Column(Text, nullable=False)
    adult_only = Column(Boolean, default=False)

class UsedQuestion(Base):
    __tablename__ = "used_questions"
    id = Column(Integer, primary_key=True)
    couple_id = Column(Integer, ForeignKey("couples.id"), nullable=False)
    question_id = Column(String, ForeignKey("questions.id"), nullable=False)
    used_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    __table_args__ = (UniqueConstraint("couple_id", "question_id", name="uq_couple_question"),)

class GameSession(Base):
    __tablename__ = "game_sessions"
    id = Column(String, primary_key=True)
    couple_id = Column(Integer, ForeignKey("couples.id"), nullable=False)
    game_type = Column(String, default="question")
    state = Column(Text, default="{}")
    status = Column(String, default="active")
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    updated_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))

class Notification(Base):
    __tablename__ = "notifications"
    id = Column(Integer, primary_key=True)
    couple_id = Column(Integer, ForeignKey("couples.id"), nullable=False)
    recipient_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    actor_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    kind = Column(String, nullable=False)
    message = Column(String, nullable=False)
    read = Column(Boolean, default=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))

Base.metadata.create_all(engine)
with Session() as db:
    for qid, category, question in SEED_QUESTIONS:
        if not db.get(Question, qid):
            db.add(Question(id=qid, category=category, text=question, adult_only=False))
    db.commit()

app = FastAPI(title="A&M Together API", version="2.0.0")
app.mount("/static", StaticFiles(directory="static"), name="static")

class ConnectionManager:
    def __init__(self): self.rooms = {}
    async def connect(self, code, ws):
        await ws.accept()
        self.rooms.setdefault(code, set()).add(ws)
    def disconnect(self, code, ws):
        self.rooms.get(code, set()).discard(ws)
    async def broadcast(self, code, payload):
        dead=[]
        for ws in list(self.rooms.get(code, set())):
            try: await ws.send_text(json.dumps(payload, ensure_ascii=False))
            except Exception: dead.append(ws)
        for ws in dead: self.disconnect(code, ws)
manager = ConnectionManager()

def verify_init_data(init_data: str):
    if not BOT_TOKEN:
        if DEV_AUTH:
            try:
                data = dict(parse_qsl(init_data, keep_blank_values=True))
                user = json.loads(data.get("user", "{}"))
                if user.get("id"): return user
            except Exception: pass
            return {"id": 100001, "first_name": "Демо", "username": "demo"}
        raise HTTPException(503, "Telegram bot token is not configured")
    data = dict(parse_qsl(init_data, keep_blank_values=True))
    received_hash = data.pop("hash", None)
    if not received_hash: raise HTTPException(401, "Missing Telegram signature")
    check_string = "\n".join(f"{k}={v}" for k,v in sorted(data.items()))
    secret = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
    calculated = hmac.new(secret, check_string.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(calculated, received_hash): raise HTTPException(401, "Invalid Telegram signature")
    auth_date = int(data.get("auth_date","0"))
    if abs(time.time()-auth_date)>86400: raise HTTPException(401, "Telegram session expired")
    try: return json.loads(data["user"])
    except Exception: raise HTTPException(401, "Invalid Telegram user")

def user_id_from_init(init_data):
    tg=verify_init_data(init_data)
    with Session() as db:
        user=db.query(User).filter_by(telegram_id=str(tg["id"])).first()
        if not user:
            user=User(telegram_id=str(tg["id"]), first_name=tg.get("first_name","Друг"), username=tg.get("username"))
            db.add(user); db.commit(); db.refresh(user)
        return user.id

def current_user(authorization: Optional[str]):
    if not authorization or not authorization.startswith("tma "):
        if DEV_AUTH: return user_id_from_init("")
        raise HTTPException(401,"Telegram authorization required")
    return user_id_from_init(authorization[4:])

def get_couple(db, uid):
    return db.query(Couple).filter((Couple.user1_id==uid)|(Couple.user2_id==uid)).first()

def require_couple(db, uid):
    couple=get_couple(db,uid)
    if not couple: raise HTTPException(400,"Сначала создай комнату пары")
    return couple

def add_notification(db,couple,actor_id,kind,message):
    recipient=couple.user2_id if couple.user1_id==actor_id else couple.user1_id
    if recipient:
        db.add(Notification(couple_id=couple.id,recipient_id=recipient,actor_id=actor_id,kind=kind,message=message))

class EntryIn(BaseModel):
    kind: str = Field(pattern="^(plan|mood|status|journal|attention|answer|photo)$")
    content: str = Field(min_length=1,max_length=5000)
    visibility: str = Field(default="shared",pattern="^(shared|private)$")
    meta: dict = {}
class InviteIn(BaseModel): code: str
class AdultIn(BaseModel): confirmed: bool
class GameIn(BaseModel):
    game_type: str = Field(default="question",pattern="^(question|truth_or_dare|similarity|never_have_i)$")
    action: str = Field(default="start",pattern="^(start|answer|finish)$")
    answer: Optional[str] = Field(default=None,max_length=2000)

@app.get("/")
def home(): return FileResponse("static/index.html")

@app.get("/api/me")
def me(authorization: Optional[str]=Header(default=None)):
    uid=current_user(authorization)
    with Session() as db:
        user=db.get(User,uid); couple=get_couple(db,uid)
        partner=None
        if couple:
            pid=couple.user2_id if couple.user1_id==uid else couple.user1_id
            if pid:
                p=db.get(User,pid); partner={"first_name":p.first_name}
        return {"id":uid,"first_name":user.first_name,"is_adult":user.is_adult,
                "couple":bool(couple),"partner":partner,
                "invite_code":couple.invite_code if couple and not couple.user2_id else None,
                "invite_link":f"https://t.me/{BOT_USERNAME}?startapp={couple.invite_code}" if couple and not couple.user2_id else None}

@app.post("/api/couple")
def create_couple(authorization: Optional[str]=Header(default=None)):
    uid=current_user(authorization)
    with Session() as db:
        existing=get_couple(db,uid)
        if existing: return {"invite_code":existing.invite_code,"invite_link":f"https://t.me/{BOT_USERNAME}?startapp={existing.invite_code}"}
        code=secrets.token_urlsafe(9); db.add(Couple(invite_code=code,user1_id=uid)); db.commit()
        return {"invite_code":code,"invite_link":f"https://t.me/{BOT_USERNAME}?startapp={code}"}

@app.post("/api/couple/join")
async def join_couple(payload: InviteIn, authorization: Optional[str]=Header(default=None)):
    uid=current_user(authorization)
    with Session() as db:
        couple=db.query(Couple).filter_by(invite_code=payload.code).first()
        if not couple: raise HTTPException(404,"Приглашение не найдено")
        if couple.user1_id==uid or couple.user2_id==uid: return {"ok":True}
        if couple.user2_id: raise HTTPException(409,"В комнате уже два участника")
        if get_couple(db,uid): raise HTTPException(409,"Ты уже состоишь в другой паре")
        couple.user2_id=uid; db.commit()
        await manager.broadcast(couple.invite_code,{"type":"partner_joined"})
        return {"ok":True}

@app.post("/api/entries")
async def create_entry(payload: EntryIn, authorization: Optional[str]=Header(default=None)):
    uid=current_user(authorization)
    with Session() as db:
        couple=require_couple(db,uid)
        if payload.kind=="attention": payload.visibility="shared"
        row=Entry(couple_id=couple.id,user_id=uid,kind=payload.kind,content=payload.content,
                  visibility=payload.visibility,meta=json.dumps(payload.meta,ensure_ascii=False))
        db.add(row); add_notification(db,couple,uid,payload.kind, f"Новое событие: {payload.content[:90]}")
        db.commit(); db.refresh(row)
        result={"id":row.id,"kind":row.kind,"content":row.content,"visibility":row.visibility,
                "meta":payload.meta,"created_at":row.created_at.isoformat()}
        await manager.broadcast(couple.invite_code,{"type":"entry_created","entry":result})
        return result

@app.get("/api/entries")
def list_entries(authorization: Optional[str]=Header(default=None)):
    uid=current_user(authorization)
    with Session() as db:
        couple=get_couple(db,uid)
        if not couple: return []
        rows=db.query(Entry).filter(Entry.couple_id==couple.id,
            ((Entry.visibility=="shared")|(Entry.user_id==uid))).order_by(Entry.created_at.desc()).limit(300).all()
        return [{"id":r.id,"kind":r.kind,"content":r.content,"visibility":r.visibility,"mine":r.user_id==uid,
                 "meta":json.loads(r.meta or "{}"),"created_at":r.created_at.isoformat()} for r in rows]

@app.delete("/api/entries/{entry_id}")
async def delete_entry(entry_id:int,authorization:Optional[str]=Header(default=None)):
    uid=current_user(authorization)
    with Session() as db:
        couple=get_couple(db,uid)
        row=db.query(Entry).filter_by(id=entry_id,couple_id=couple.id if couple else -1,user_id=uid).first()
        if not row: raise HTTPException(404,"Запись не найдена или принадлежит не тебе")
        code=couple.invite_code; db.delete(row); db.commit()
        await manager.broadcast(code,{"type":"entry_deleted","id":entry_id})
        return {"ok":True}

@app.get("/api/questions/next")
def next_question(category:Optional[str]=None,authorization:Optional[str]=Header(default=None)):
    uid=current_user(authorization)
    with Session() as db:
        couple=require_couple(db,uid)
        used=db.query(UsedQuestion.question_id).filter_by(couple_id=couple.id).all()
        used_ids=[x[0] for x in used]
        query=db.query(Question).filter(Question.adult_only==False)
        if category: query=query.filter_by(category=category)
        if used_ids: query=query.filter(~Question.id.in_(used_ids))
        q=query.order_by(Question.id).first()
        if not q: return {"finished":True,"message":"В этой категории пока нет новых вопросов. Добавьте новую подборку."}
        db.add(UsedQuestion(couple_id=couple.id,question_id=q.id)); db.commit()
        return {"id":q.id,"category":q.category,"text":q.text}

@app.post("/api/questions/import")
async def import_questions(file:UploadFile=File(...),authorization:Optional[str]=Header(default=None)):
    uid=current_user(authorization)
    with Session() as db: require_couple(db,uid)
    if not file.filename.lower().endswith(".json"): raise HTTPException(400,"Загрузи JSON-файл вопросов")
    try: data=json.loads((await file.read()).decode("utf-8"))
    except Exception: raise HTTPException(400,"Некорректный JSON")
    if not isinstance(data,list): raise HTTPException(400,"Ожидается массив вопросов")
    added=0
    with Session() as db:
        for item in data:
            if not isinstance(item,dict) or not item.get("id") or not item.get("text"): continue
            qid=str(item["id"])[:100]
            if db.get(Question,qid): continue
            db.add(Question(id=qid,category=str(item.get("category","general"))[:60],
                            text=str(item["text"])[:2000],adult_only=bool(item.get("adult_only",False))))
            added+=1
        db.commit()
    return {"added":added,"note":"Повторяющиеся ID пропущены. Вопросы 18+ не выдаются обычным endpoint."}

@app.post("/api/games")
async def games(payload:GameIn,authorization:Optional[str]=Header(default=None)):
    uid=current_user(authorization)
    with Session() as db:
        couple=require_couple(db,uid)
        game=db.query(GameSession).filter_by(couple_id=couple.id,status="active").order_by(GameSession.created_at.desc()).first()
        if payload.action=="start":
            game=GameSession(id=secrets.token_urlsafe(12),couple_id=couple.id,game_type=payload.game_type,
                             state=json.dumps({"players":{},"round":1}))
            db.add(game); db.commit(); db.refresh(game)
        elif not game:
            raise HTTPException(404,"Нет активной игры")
        elif payload.action=="answer":
            state=json.loads(game.state or "{}"); state.setdefault("answers",{})[str(uid)]=payload.answer or ""
            game.state=json.dumps(state,ensure_ascii=False); game.updated_at=datetime.now(timezone.utc); db.commit()
        else:
            game.status="finished"; game.updated_at=datetime.now(timezone.utc); db.commit()
        result={"id":game.id,"game_type":game.game_type,"status":game.status,"state":json.loads(game.state or "{}")}
        await manager.broadcast(couple.invite_code,{"type":"game_update","game":result})
        return result

@app.get("/api/notifications")
def notifications(authorization:Optional[str]=Header(default=None)):
    uid=current_user(authorization)
    with Session() as db:
        rows=db.query(Notification).filter_by(recipient_id=uid).order_by(Notification.created_at.desc()).limit(50).all()
        return [{"id":r.id,"kind":r.kind,"message":r.message,"read":r.read,"created_at":r.created_at.isoformat()} for r in rows]

@app.post("/api/notifications/{notification_id}/read")
def read_notification(notification_id:int,authorization:Optional[str]=Header(default=None)):
    uid=current_user(authorization)
    with Session() as db:
        row=db.query(Notification).filter_by(id=notification_id,recipient_id=uid).first()
        if not row: raise HTTPException(404,"Уведомление не найдено")
        row.read=True; db.commit(); return {"ok":True}

@app.post("/api/adult")
def set_adult(payload:AdultIn,authorization:Optional[str]=Header(default=None)):
    uid=current_user(authorization)
    with Session() as db:
        user=db.get(User,uid); user.is_adult=payload.confirmed; db.commit()
        return {"is_adult":payload.confirmed}

@app.post("/api/photos")
async def upload_photo(file:UploadFile=File(...),visibility:str="shared",authorization:Optional[str]=Header(default=None)):
    uid=current_user(authorization)
    if visibility not in ("shared","private"): raise HTTPException(400,"Неверный режим приватности")
    ext=Path(file.filename or "").suffix.lower()
    if ext not in (".jpg",".jpeg",".png",".webp"): raise HTTPException(400,"Поддерживаются JPG, PNG и WebP")
    raw=await file.read()
    if len(raw)>8*1024*1024: raise HTTPException(413,"Максимальный размер фото — 8 МБ")
    if not raw.startswith((b"\xff\xd8\xff",b"\x89PNG\r\n\x1a\n",b"RIFF")): raise HTTPException(400,"Файл не похож на изображение")
    uid2=uid
    with Session() as db:
        couple=require_couple(db,uid2)
        name=secrets.token_hex(16)+ext; dest=UPLOAD_DIR/name
        dest.write_bytes(raw)
        row=Entry(couple_id=couple.id,user_id=uid,kind="photo",content="/static/uploads/"+name,
                  visibility=visibility,meta=json.dumps({"filename":file.filename}))
        db.add(row); add_notification(db,couple,uid,"photo","Партнёр добавил новое фото")
        db.commit(); db.refresh(row)
        await manager.broadcast(couple.invite_code,{"type":"photo_added","url":row.content})
        return {"id":row.id,"url":row.content,"visibility":visibility}

@app.get("/api/health")
def health(): return {"ok":True,"service":"A&M Together","version":"2.0.0"}

@app.websocket("/ws/{invite_code}")
async def websocket_room(ws:WebSocket,invite_code:str,init_data:str=""):
    try: uid=user_id_from_init(init_data) if init_data else (user_id_from_init("") if DEV_AUTH else None)
    except Exception:
        await ws.close(code=4401); return
    with Session() as db:
        couple=db.query(Couple).filter_by(invite_code=invite_code).first()
        if not couple or uid not in (couple.user1_id,couple.user2_id):
            await ws.close(code=4403); return
    await manager.connect(invite_code,ws)
    try:
        await ws.send_text(json.dumps({"type":"connected"}))
        while True: await ws.receive_text()
    except WebSocketDisconnect: manager.disconnect(invite_code,ws)
