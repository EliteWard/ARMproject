"""Веб-АРМ формирования академических групп. FastAPI, SQLite, Gemini QQ-ассистент."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import re
import secrets
import sqlite3
import time
import urllib.error
import urllib.request
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated
from uuid import uuid4

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from integration_1c import export_bundle, import_bundle

BASE = Path(__file__).resolve().parent
load_dotenv(BASE / ".env")
DB_PATH = Path(os.getenv("DATABASE_PATH", str(BASE / "data" / "school.db")))
DB_PATH.parent.mkdir(parents=True, exist_ok=True)
SECRET = os.getenv("APP_SECRET", "local-demo-secret-change-before-deployment")
COOKIE = "qq_school_session"
PBKDF2_ROUNDS = 420_000

@asynccontextmanager
async def app_lifespan(_app):
    worker = asyncio.create_task(one_c_outbox_worker())
    try:
        yield
    finally:
        worker.cancel()
        try:
            await worker
        except asyncio.CancelledError:
            pass

app = FastAPI(title="QQ Академия — АРМ формирования академических групп", version="1.1.0", description="Система учёта студентов, преподавателей и академических групп. Интеграция с 1С выполняется через очередь HTTP-событий.", lifespan=app_lifespan)
app.mount("/static", StaticFiles(directory=BASE / "static"), name="static")


@contextmanager
def db():
    conn = sqlite3.connect(DB_PATH, timeout=15)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS departments(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, code TEXT NOT NULL UNIQUE, archived INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS programs(id INTEGER PRIMARY KEY, department_id INTEGER NOT NULL REFERENCES departments(id), name TEXT NOT NULL, code TEXT NOT NULL UNIQUE, degree TEXT NOT NULL DEFAULT 'Бакалавриат', archived INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS academic_years(id INTEGER PRIMARY KEY, title TEXT NOT NULL UNIQUE, starts_on TEXT NOT NULL, ends_on TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS courses(id INTEGER PRIMARY KEY, program_id INTEGER NOT NULL REFERENCES programs(id), title TEXT NOT NULL, credits INTEGER NOT NULL DEFAULT 0, archived INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS teachers(id INTEGER PRIMARY KEY, full_name TEXT NOT NULL, email TEXT NOT NULL UNIQUE, phone TEXT NOT NULL DEFAULT '', department_id INTEGER NOT NULL REFERENCES departments(id), status TEXT NOT NULL DEFAULT 'Активен', archived INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
        CREATE TABLE IF NOT EXISTS groups(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, program_id INTEGER NOT NULL REFERENCES programs(id), year_id INTEGER NOT NULL REFERENCES academic_years(id), course_no INTEGER NOT NULL CHECK(course_no BETWEEN 1 AND 8), capacity INTEGER NOT NULL DEFAULT 30 CHECK(capacity BETWEEN 1 AND 100), status TEXT NOT NULL DEFAULT 'Формируется', archived INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
        CREATE TABLE IF NOT EXISTS students(id INTEGER PRIMARY KEY, student_no TEXT NOT NULL UNIQUE, full_name TEXT NOT NULL, email TEXT NOT NULL UNIQUE, phone TEXT NOT NULL DEFAULT '', program_id INTEGER NOT NULL REFERENCES programs(id), admission_year INTEGER NOT NULL CHECK(admission_year BETWEEN 2000 AND 2100), status TEXT NOT NULL DEFAULT 'Обучается', archived INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
        CREATE TABLE IF NOT EXISTS group_memberships(id INTEGER PRIMARY KEY, student_id INTEGER NOT NULL REFERENCES students(id), group_id INTEGER NOT NULL REFERENCES groups(id), started_on TEXT NOT NULL DEFAULT (date('now')), ended_on TEXT, note TEXT NOT NULL DEFAULT '', UNIQUE(student_id, group_id, started_on));
        CREATE UNIQUE INDEX IF NOT EXISTS one_current_group_per_student ON group_memberships(student_id) WHERE ended_on IS NULL;
        CREATE TABLE IF NOT EXISTS curator_assignments(id INTEGER PRIMARY KEY, teacher_id INTEGER NOT NULL REFERENCES teachers(id), group_id INTEGER NOT NULL REFERENCES groups(id), assigned_on TEXT NOT NULL DEFAULT (date('now')), ended_on TEXT);
        CREATE UNIQUE INDEX IF NOT EXISTS one_curator_per_group ON curator_assignments(group_id) WHERE ended_on IS NULL;
        CREATE TABLE IF NOT EXISTS transfer_requests(id INTEGER PRIMARY KEY, student_id INTEGER NOT NULL REFERENCES students(id), from_group_id INTEGER REFERENCES groups(id), to_group_id INTEGER NOT NULL REFERENCES groups(id), reason TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'На рассмотрении', requested_on TEXT NOT NULL DEFAULT (date('now')), reviewed_by INTEGER REFERENCES users(id), reviewed_on TEXT, event_id TEXT, integration_status TEXT NOT NULL DEFAULT 'waiting_configuration', onec_request_id TEXT, onec_order_number TEXT, integration_error TEXT);
        CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, full_name TEXT NOT NULL, email TEXT NOT NULL UNIQUE, password_hash TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ('admin','manager','teacher')), teacher_id INTEGER REFERENCES teachers(id), active INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
        CREATE TABLE IF NOT EXISTS audit_logs(id INTEGER PRIMARY KEY, user_id INTEGER REFERENCES users(id), action TEXT NOT NULL, entity TEXT NOT NULL, entity_id INTEGER, detail TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
        CREATE TABLE IF NOT EXISTS integration_outbox(id INTEGER PRIMARY KEY, event_id TEXT NOT NULL UNIQUE, entity_type TEXT NOT NULL, entity_id INTEGER NOT NULL, payload TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, last_error TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, sent_at TEXT);
        """)
        # Add the 1C integration columns when opening a database created by an earlier release.
        transfer_columns={row["name"] for row in c.execute("PRAGMA table_info(transfer_requests)")}
        for name, sql_type in (("event_id","TEXT"),("integration_status","TEXT NOT NULL DEFAULT 'waiting_configuration'"),("onec_request_id","TEXT"),("onec_order_number","TEXT"),("integration_error","TEXT")):
            if name not in transfer_columns:
                c.execute(f"ALTER TABLE transfer_requests ADD COLUMN {name} {sql_type}")
        # SQLite не допускает ссылку на ещё не созданную таблицу, но разрешает её разрешить после создания.
        c.execute("CREATE INDEX IF NOT EXISTS students_name_idx ON students(full_name)")
        c.execute("CREATE UNIQUE INDEX IF NOT EXISTS transfer_event_id_idx ON transfer_requests(event_id) WHERE event_id IS NOT NULL")
        c.execute("CREATE INDEX IF NOT EXISTS outbox_due_idx ON integration_outbox(status,next_attempt_at,id)")
        if c.execute("SELECT COUNT(*) FROM departments").fetchone()[0] == 0:
            seed(c)


def pw_hash(password: str, salt: bytes | None = None) -> str:
    salt = salt or secrets.token_bytes(16)
    value = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, PBKDF2_ROUNDS)
    return f"pbkdf2_sha256${PBKDF2_ROUNDS}${salt.hex()}${value.hex()}"


def seed(c: sqlite3.Connection):
    c.execute("INSERT INTO departments(name,code) VALUES('Информационные технологии','ИТ')")
    c.execute("INSERT INTO departments(name,code) VALUES('Экономика и управление','ЭУ')")
    c.execute("INSERT INTO programs(department_id,name,code) VALUES(1,'Программная инженерия','09.03.04')")
    c.execute("INSERT INTO programs(department_id,name,code) VALUES(2,'Менеджмент','38.03.02')")
    c.execute("INSERT INTO academic_years(title,starts_on,ends_on,active) VALUES('2026–2027','2026-09-01','2027-06-30',1)")
    c.execute("INSERT INTO courses(program_id,title,credits) VALUES(1,'Основы алгоритмизации',4)")
    c.execute("INSERT INTO courses(program_id,title,credits) VALUES(2,'Введение в менеджмент',3)")
    for full_name, email, phone, dep in [("Анна Смирнова", "a.smirnova@school.local", "+7 700 100 20 30", 1), ("Данияр Ахметов", "d.akhmetov@school.local", "+7 700 100 20 31", 1), ("Елена Петрова", "e.petrova@school.local", "+7 700 100 20 32", 2)]:
        c.execute("INSERT INTO teachers(full_name,email,phone,department_id) VALUES(?,?,?,?)", (full_name,email,phone,dep))
    c.execute("INSERT INTO groups(name,program_id,year_id,course_no,capacity,status) VALUES('ПИ-26-1',1,1,1,25,'Сформирована')")
    c.execute("INSERT INTO groups(name,program_id,year_id,course_no,capacity,status) VALUES('ПИ-26-2',1,1,1,25,'Формируется')")
    c.execute("INSERT INTO groups(name,program_id,year_id,course_no,capacity,status) VALUES('МН-26-1',2,1,1,25,'Сформирована')")
    for num, name, email in [("26001","Алия Нуржанова","a.nurzhanova@student.local"),("26002","Тимур Садыков","t.sadykov@student.local"),("26003","Мадина Ким","m.kim@student.local"),("26004","Илья Волков","i.volkov@student.local"),("26005","София Алиева","s.alieva@student.local"),("26006","Арман Ермеков","a.ermekov@student.local")]:
        c.execute("INSERT INTO students(student_no,full_name,email,program_id,admission_year) VALUES(?,?,?,?,2026)", (num,name,email,1 if num != "26006" else 2))
    for sid, gid in [(1,1),(2,1),(3,1),(4,2),(5,2),(6,3)]:
        c.execute("INSERT INTO group_memberships(student_id,group_id) VALUES(?,?)", (sid,gid))
    c.execute("INSERT INTO curator_assignments(teacher_id,group_id) VALUES(1,1)")
    c.execute("INSERT INTO curator_assignments(teacher_id,group_id) VALUES(2,2)")
    for name,email,pw,role,tid in [("Администратор системы","admin@school.local","demo1234","admin",None),("Специалист учебного отдела","manager@school.local","demo1234","manager",None),("Анна Смирнова","teacher@school.local","demo1234","teacher",1)]:
        c.execute("INSERT INTO users(full_name,email,password_hash,role,teacher_id) VALUES(?,?,?,?,?)", (name,email,pw_hash(pw),role,tid))


init_db()


class LoginBody(BaseModel):
    email: str
    password: str

class StudentBody(BaseModel):
    full_name: str = Field(min_length=3, max_length=120)
    email: str = Field(min_length=5, max_length=254)
    student_no: str = Field(min_length=3, max_length=24)
    program_id: int
    admission_year: int = Field(ge=2000, le=2100)
    group_id: int | None = None
    phone: str = ""

class TeacherBody(BaseModel):
    full_name: str = Field(min_length=3, max_length=120)
    email: str = Field(min_length=5, max_length=254)
    department_id: int
    phone: str = ""

class GroupBody(BaseModel):
    name: str = Field(min_length=2, max_length=40)
    program_id: int
    year_id: int
    course_no: int = Field(ge=1, le=8)
    capacity: int = Field(ge=1, le=100)

class MoveBody(BaseModel):
    student_id: int
    to_group_id: int
    reason: str = Field(min_length=3, max_length=500)

class ReviewBody(BaseModel):
    decision: str

class GroupStatusBody(BaseModel):
    status: str

class ChatBody(BaseModel):
    message: str = Field(min_length=1, max_length=3000)

class PasswordBody(BaseModel):
    current_password: str
    new_password: str = Field(min_length=8, max_length=128)

class OneCBundle(BaseModel):
    format: str = "qq-academy.1c.exchange"
    schema_version: str = "1.0"
    groups: list[dict] = Field(default_factory=list)
    students: list[dict] = Field(default_factory=list)
    teachers: list[dict] = Field(default_factory=list)

class OneCTransferCallback(BaseModel):
    event_id: str = Field(min_length=8, max_length=100)
    decision: str
    onec_request_id: str = ""
    order_number: str = ""
    comment: str = ""


def user_from_cookie(request: Request):
    token = request.cookies.get(COOKIE, "")
    try:
        uid, issued, signature = token.split(".",2)
        expected = hmac.new(SECRET.encode(), f"{uid}.{issued}".encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(signature,expected) or int(issued) < int(time.time()) - 60 * 60 * 12:
            raise ValueError()
        with db() as c:
            row=c.execute("SELECT id,full_name,email,role,teacher_id FROM users WHERE id=? AND active=1",(int(uid),)).fetchone()
        if not row: raise ValueError()
        return dict(row)
    except Exception:
        raise HTTPException(401,"Сначала войдите в систему.")

Current = Annotated[dict, Depends(user_from_cookie)]

def manager(user: dict):
    if user["role"] not in ("admin","manager"):
        raise HTTPException(403,"Для этого действия нужна роль специалиста учебного отдела.")

def audit(user, action, entity, entity_id=None, detail=""):
    with db() as c:
        c.execute("INSERT INTO audit_logs(user_id,action,entity,entity_id,detail) VALUES(?,?,?,?,?)", (user["id"],action,entity,entity_id,detail[:500]))

def clean_email(email: str):
    val=email.strip().casefold()
    if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+",val): raise HTTPException(422,"Введите корректный адрес электронной почты.")
    return val

def one_group(c, group_id):
    row=c.execute("SELECT g.*,p.name AS program_name,p.code AS program_code,y.title AS year_title,(SELECT COUNT(*) FROM group_memberships m WHERE m.group_id=g.id AND m.ended_on IS NULL) AS student_count,(SELECT t.full_name FROM curator_assignments ca JOIN teachers t ON t.id=ca.teacher_id WHERE ca.group_id=g.id AND ca.ended_on IS NULL) AS curator FROM groups g JOIN programs p ON p.id=g.program_id JOIN academic_years y ON y.id=g.year_id WHERE g.id=?",(group_id,)).fetchone()
    return dict(row) if row else None

@app.get("/", include_in_schema=False)
def home(): return FileResponse(BASE / "static" / "index.html")

@app.get("/api/health", tags=["Система"])
def health(): return {"status":"ok","service":"QQ Академия"}

@app.post("/api/auth/login", tags=["Авторизация"])
def login(body: LoginBody, response: Response):
    with db() as c: row=c.execute("SELECT * FROM users WHERE email=? COLLATE NOCASE AND active=1",(body.email.strip(),)).fetchone()
    if not row: raise HTTPException(401,"Проверьте почту и пароль.")
    alg, rounds, salt, digest=row["password_hash"].split("$",3)
    actual=hashlib.pbkdf2_hmac("sha256",body.password.encode(),bytes.fromhex(salt),int(rounds)).hex()
    if alg!="pbkdf2_sha256" or not hmac.compare_digest(actual,digest): raise HTTPException(401,"Проверьте почту и пароль.")
    issued=str(int(time.time())); sig=hmac.new(SECRET.encode(),f"{row['id']}.{issued}".encode(),hashlib.sha256).hexdigest()
    response.set_cookie(COOKIE,f"{row['id']}.{issued}.{sig}",httponly=True,samesite="strict",secure=os.getenv("COOKIE_SECURE","0")=="1",max_age=43200,path="/")
    return {"id":row["id"],"full_name":row["full_name"],"email":row["email"],"role":row["role"]}

@app.post("/api/auth/logout", tags=["Авторизация"])
def logout(response: Response): response.delete_cookie(COOKIE,path="/"); return {"ok":True}

@app.get("/api/auth/me", tags=["Авторизация"])
def me(user: Current): return user

@app.post("/api/auth/password", tags=["Авторизация"])
def change_password(body: PasswordBody,user: Current):
    with db() as c: row=c.execute("SELECT password_hash FROM users WHERE id=?",(user["id"],)).fetchone()
    _, rounds, salt, digest=row[0].split("$",3)
    if not hmac.compare_digest(hashlib.pbkdf2_hmac("sha256",body.current_password.encode(),bytes.fromhex(salt),int(rounds)).hex(),digest): raise HTTPException(400,"Текущий пароль указан неверно.")
    with db() as c: c.execute("UPDATE users SET password_hash=? WHERE id=?",(pw_hash(body.new_password),user["id"]))
    audit(user,"Изменён пароль","user",user["id"]); return {"message":"Пароль обновлён."}

@app.get("/api/dashboard",tags=["Сводка"])
def dashboard(user: Current):
    with db() as c:
        return {"students":c.execute("SELECT COUNT(*) FROM students WHERE archived=0").fetchone()[0],"teachers":c.execute("SELECT COUNT(*) FROM teachers WHERE archived=0").fetchone()[0],"groups":c.execute("SELECT COUNT(*) FROM groups WHERE archived=0").fetchone()[0],"pending_transfers":c.execute("SELECT COUNT(*) FROM transfer_requests WHERE status='На рассмотрении'").fetchone()[0],"groups_preview":[one_group(c,r[0]) for r in c.execute("SELECT id FROM groups WHERE archived=0 ORDER BY id LIMIT 5").fetchall()],"recent_students":[dict(r) for r in c.execute("SELECT s.id,s.student_no,s.full_name,s.email,p.code AS program_code,g.name AS group_name FROM students s JOIN programs p ON p.id=s.program_id LEFT JOIN group_memberships m ON m.student_id=s.id AND m.ended_on IS NULL LEFT JOIN groups g ON g.id=m.group_id WHERE s.archived=0 ORDER BY s.id DESC LIMIT 5")]}

@app.get("/api/catalogs",tags=["Справочники"])
def catalogs(user: Current):
    with db() as c: return {"departments":[dict(r) for r in c.execute("SELECT * FROM departments WHERE archived=0")],"programs":[dict(r) for r in c.execute("SELECT p.*,d.name AS department_name FROM programs p JOIN departments d ON d.id=p.department_id WHERE p.archived=0")],"years":[dict(r) for r in c.execute("SELECT * FROM academic_years ORDER BY starts_on DESC")],"teachers":[dict(r) for r in c.execute("SELECT id,full_name,department_id FROM teachers WHERE archived=0 ORDER BY full_name")]}

@app.get("/api/groups",tags=["Академические группы"])
def groups(user: Current, q: str="", status: str="", program_id: int|None=None):
    where=["g.archived=0"]; args=[]
    if q: where.append("(g.name LIKE ? OR p.name LIKE ? OR t.full_name LIKE ?)"); args += [f"%{q}%"]*3
    if status: where.append("g.status=?"); args.append(status)
    if program_id: where.append("g.program_id=?"); args.append(program_id)
    sql="SELECT g.id FROM groups g JOIN programs p ON p.id=g.program_id LEFT JOIN curator_assignments ca ON ca.group_id=g.id AND ca.ended_on IS NULL LEFT JOIN teachers t ON t.id=ca.teacher_id WHERE "+" AND ".join(where)+" ORDER BY g.name"
    with db() as c: return [one_group(c,r[0]) for r in c.execute(sql,args).fetchall()]

@app.post("/api/groups",tags=["Академические группы"])
def add_group(body: GroupBody,user: Current):
    manager(user)
    with db() as c:
        try: cur=c.execute("INSERT INTO groups(name,program_id,year_id,course_no,capacity,status) VALUES(?,?,?,?,?,'Формируется')",(body.name.strip(),body.program_id,body.year_id,body.course_no,body.capacity))
        except sqlite3.IntegrityError as e: raise HTTPException(409,"Проверьте название и выбранные справочники: группа с таким именем уже может быть.") from e
        gid=cur.lastrowid
    audit(user,"Создана группа","group",gid,body.name); return one_group_for_api(gid)

def one_group_for_api(gid):
    with db() as c: return one_group(c,gid)

@app.patch("/api/groups/{gid}",tags=["Академические группы"])
def update_group(gid:int,body:GroupBody,user:Current):
    manager(user)
    with db() as c:
        current=c.execute("SELECT COUNT(*) FROM group_memberships WHERE group_id=? AND ended_on IS NULL",(gid,)).fetchone()[0]
        if body.capacity<current: raise HTTPException(409,f"В группе уже {current} студентов. Вместимость нельзя установить меньше текущего состава.")
        mismatch=c.execute("SELECT COUNT(*) FROM group_memberships m JOIN students s ON s.id=m.student_id WHERE m.group_id=? AND m.ended_on IS NULL AND s.program_id<>?",(gid,body.program_id)).fetchone()[0]
        if mismatch: raise HTTPException(409,"Нельзя сменить программу группы: в ней уже есть студенты другой программы.")
        try: res=c.execute("UPDATE groups SET name=?,program_id=?,year_id=?,course_no=?,capacity=? WHERE id=? AND archived=0",(body.name.strip(),body.program_id,body.year_id,body.course_no,body.capacity,gid))
        except sqlite3.IntegrityError as e: raise HTTPException(409,"Название группы уже занято или справочник не найден.") from e
        if not res.rowcount: raise HTTPException(404,"Группа не найдена.")
    audit(user,"Изменена группа","group",gid); return one_group_for_api(gid)

@app.post("/api/groups/{gid}/archive",tags=["Академические группы"])
def archive_group(gid:int,user:Current):
    manager(user)
    with db() as c:
        if c.execute("SELECT COUNT(*) FROM group_memberships WHERE group_id=? AND ended_on IS NULL",(gid,)).fetchone()[0]: raise HTTPException(409,"Сначала переведите студентов в другие группы.")
        res=c.execute("UPDATE groups SET archived=1,status='Архив' WHERE id=?",(gid,))
        if not res.rowcount: raise HTTPException(404,"Группа не найдена.")
    audit(user,"Архивирована группа","group",gid); return {"ok":True}

@app.patch("/api/groups/{gid}/status",tags=["Академические группы"])
def set_group_status(gid:int,body:GroupStatusBody,user:Current):
    manager(user)
    if body.status not in ("Формируется","Сформирована"): raise HTTPException(422,"Допустимые статусы: «Формируется» и «Сформирована».")
    with db() as c:
        result=c.execute("UPDATE groups SET status=? WHERE id=? AND archived=0",(body.status,gid))
        if not result.rowcount: raise HTTPException(404,"Группа не найдена.")
    audit(user,"Изменён статус группы","group",gid,body.status); return one_group_for_api(gid)

@app.get("/api/groups/{gid}/students",tags=["Академические группы"])
def group_students(gid:int,user:Current):
    with db() as c: return [dict(r) for r in c.execute("SELECT s.*,m.started_on FROM group_memberships m JOIN students s ON s.id=m.student_id WHERE m.group_id=? AND m.ended_on IS NULL AND s.archived=0 ORDER BY s.full_name",(gid,))]

@app.post("/api/groups/{gid}/curator/{tid}",tags=["Академические группы"])
def assign_curator(gid:int,tid:int,user:Current):
    manager(user)
    with db() as c:
        if not c.execute("SELECT 1 FROM groups WHERE id=? AND archived=0",(gid,)).fetchone() or not c.execute("SELECT 1 FROM teachers WHERE id=? AND archived=0",(tid,)).fetchone(): raise HTTPException(404,"Группа или преподаватель не найден.")
        c.execute("UPDATE curator_assignments SET ended_on=date('now') WHERE group_id=? AND ended_on IS NULL",(gid,))
        c.execute("INSERT INTO curator_assignments(teacher_id,group_id) VALUES(?,?)",(tid,gid))
    audit(user,"Назначен куратор","group",gid,f"teacher={tid}"); return one_group_for_api(gid)

@app.get("/api/students",tags=["Студенты"])
def students(user:Current,q:str="",group_id:int|None=None,status:str="",include_archived:bool=False):
    where=[]; args=[]
    if not include_archived: where.append("s.archived=0")
    if q: where.append("(s.full_name LIKE ? OR s.student_no LIKE ? OR s.email LIKE ?)"); args += [f"%{q}%"]*3
    if group_id: where.append("m.group_id=?"); args.append(group_id)
    if status: where.append("s.status=?"); args.append(status)
    if user["role"]=="teacher": where.append("(ca.teacher_id=? OR m.group_id IN (SELECT group_id FROM curator_assignments WHERE teacher_id=? AND ended_on IS NULL))"); args += [user["teacher_id"],user["teacher_id"]]
    sql="SELECT s.id,s.student_no,s.full_name,s.email,s.phone,s.program_id,s.admission_year,s.status,s.archived,p.name AS program_name,p.code AS program_code,g.id AS group_id,g.name AS group_name FROM students s JOIN programs p ON p.id=s.program_id LEFT JOIN group_memberships m ON m.student_id=s.id AND m.ended_on IS NULL LEFT JOIN groups g ON g.id=m.group_id LEFT JOIN curator_assignments ca ON ca.group_id=g.id AND ca.ended_on IS NULL"+(" WHERE "+" AND ".join(where) if where else "")+" ORDER BY s.full_name"
    with db() as c: return [dict(r) for r in c.execute(sql,args).fetchall()]

@app.post("/api/students",tags=["Студенты"])
def add_student(body:StudentBody,user:Current):
    manager(user); email=clean_email(body.email)
    with db() as c:
        if body.group_id:
            g=c.execute("SELECT program_id,capacity FROM groups WHERE id=? AND archived=0",(body.group_id,)).fetchone()
            if not g: raise HTTPException(404,"Группа не найдена.")
            if g["program_id"]!=body.program_id: raise HTTPException(422,"Программа студента должна совпадать с программой группы.")
            if c.execute("SELECT COUNT(*) FROM group_memberships WHERE group_id=? AND ended_on IS NULL",(body.group_id,)).fetchone()[0]>=g["capacity"]: raise HTTPException(409,"В группе больше нет свободных мест.")
        try:
            cur=c.execute("INSERT INTO students(student_no,full_name,email,phone,program_id,admission_year) VALUES(?,?,?,?,?,?)",(body.student_no.strip(),body.full_name.strip(),email,body.phone.strip(),body.program_id,body.admission_year)); sid=cur.lastrowid
        except sqlite3.IntegrityError as e: raise HTTPException(409,"Номер студента или почта уже используются.") from e
        if body.group_id: c.execute("INSERT INTO group_memberships(student_id,group_id) VALUES(?,?)",(sid,body.group_id))
    audit(user,"Добавлен студент","student",sid,body.full_name); return next(x for x in students(user) if x["id"]==sid)

@app.patch("/api/students/{sid}",tags=["Студенты"])
def edit_student(sid:int,body:StudentBody,user:Current):
    manager(user); email=clean_email(body.email)
    with db() as c:
        current=c.execute("SELECT id FROM students WHERE id=? AND archived=0",(sid,)).fetchone()
        if not current: raise HTTPException(404,"Студент не найден.")
        if body.group_id:
            g=c.execute("SELECT program_id FROM groups WHERE id=? AND archived=0",(body.group_id,)).fetchone()
            if not g or g[0]!=body.program_id: raise HTTPException(422,"Проверьте группу и образовательную программу.")
            exists=c.execute("SELECT id FROM group_memberships WHERE student_id=? AND ended_on IS NULL",(sid,)).fetchone()
            if exists: c.execute("UPDATE group_memberships SET group_id=? WHERE id=?",(body.group_id,exists[0]))
            else: c.execute("INSERT INTO group_memberships(student_id,group_id) VALUES(?,?)",(sid,body.group_id))
        else:
            c.execute("UPDATE group_memberships SET ended_on=date('now') WHERE student_id=? AND ended_on IS NULL",(sid,))
        try: c.execute("UPDATE students SET student_no=?,full_name=?,email=?,phone=?,program_id=?,admission_year=? WHERE id=?",(body.student_no.strip(),body.full_name.strip(),email,body.phone.strip(),body.program_id,body.admission_year,sid))
        except sqlite3.IntegrityError as e: raise HTTPException(409,"Номер студента или почта уже используются.") from e
    audit(user,"Изменены данные студента","student",sid); return next(x for x in students(user) if x["id"]==sid)

@app.post("/api/students/{sid}/archive",tags=["Студенты"])
def archive_student(sid:int,user:Current):
    manager(user)
    with db() as c:
        if not c.execute("UPDATE students SET archived=1,status='Архив' WHERE id=?",(sid,)).rowcount: raise HTTPException(404,"Студент не найден.")
        c.execute("UPDATE group_memberships SET ended_on=date('now') WHERE student_id=? AND ended_on IS NULL",(sid,))
    audit(user,"Архивирован студент","student",sid); return {"ok":True}

@app.get("/api/teachers",tags=["Преподаватели"])
def teachers(user:Current,q:str="",include_archived:bool=False):
    where=[]; args=[]
    if not include_archived: where.append("t.archived=0")
    if q: where.append("(t.full_name LIKE ? OR t.email LIKE ? OR d.name LIKE ?)"); args += [f"%{q}%"]*3
    sql="SELECT t.*,d.name AS department_name,(SELECT COUNT(*) FROM curator_assignments ca WHERE ca.teacher_id=t.id AND ca.ended_on IS NULL) AS groups_count FROM teachers t JOIN departments d ON d.id=t.department_id"+(" WHERE "+" AND ".join(where) if where else "")+" ORDER BY t.full_name"
    with db() as c: return [dict(r) for r in c.execute(sql,args).fetchall()]

@app.post("/api/teachers",tags=["Преподаватели"])
def add_teacher(body:TeacherBody,user:Current):
    manager(user); email=clean_email(body.email)
    with db() as c:
        try: cur=c.execute("INSERT INTO teachers(full_name,email,phone,department_id) VALUES(?,?,?,?)",(body.full_name.strip(),email,body.phone.strip(),body.department_id)); tid=cur.lastrowid
        except sqlite3.IntegrityError as e: raise HTTPException(409,"Почта уже используется или кафедра не найдена.") from e
    audit(user,"Добавлен преподаватель","teacher",tid,body.full_name); return next(x for x in teachers(user) if x["id"]==tid)

@app.patch("/api/teachers/{tid}",tags=["Преподаватели"])
def edit_teacher(tid:int,body:TeacherBody,user:Current):
    manager(user); email=clean_email(body.email)
    with db() as c:
        try: result=c.execute("UPDATE teachers SET full_name=?,email=?,phone=?,department_id=? WHERE id=? AND archived=0",(body.full_name.strip(),email,body.phone.strip(),body.department_id,tid))
        except sqlite3.IntegrityError as e: raise HTTPException(409,"Почта уже используется или кафедра не найдена.") from e
        if not result.rowcount: raise HTTPException(404,"Преподаватель не найден.")
    audit(user,"Изменены данные преподавателя","teacher",tid); return next(x for x in teachers(user) if x["id"]==tid)

@app.post("/api/teachers/{tid}/archive",tags=["Преподаватели"])
def archive_teacher(tid:int,user:Current):
    manager(user)
    with db() as c:
        c.execute("UPDATE curator_assignments SET ended_on=date('now') WHERE teacher_id=? AND ended_on IS NULL",(tid,))
        if not c.execute("UPDATE teachers SET archived=1,status='Архив' WHERE id=?",(tid,)).rowcount: raise HTTPException(404,"Преподаватель не найден.")
    audit(user,"Архивирован преподаватель","teacher",tid); return {"ok":True}

@app.get("/api/transfers",tags=["Переводы между группами"])
def transfers(user:Current,status:str=""):
    sql="SELECT tr.*,s.full_name AS student_name,s.student_no,fg.name AS from_group,tg.name AS to_group,u.full_name AS reviewer FROM transfer_requests tr JOIN students s ON s.id=tr.student_id LEFT JOIN groups fg ON fg.id=tr.from_group_id JOIN groups tg ON tg.id=tr.to_group_id LEFT JOIN users u ON u.id=tr.reviewed_by"; args=[]
    if status: sql+=" WHERE tr.status=?"; args.append(status)
    sql+=" ORDER BY tr.id DESC"
    with db() as c: return [dict(r) for r in c.execute(sql,args).fetchall()]

def one_c_configured():
    return bool(os.getenv("ONE_C_BASE_URL","").strip() and os.getenv("ONE_C_ACCESS_KEY","").strip())

def utc_stamp(value=None):
    value=value or datetime.now(timezone.utc)
    return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

class OneCRequestError(Exception):
    def __init__(self, status_code, message):
        self.status_code=status_code
        super().__init__(message)

def _post_transfer_to_onec(payload, event_id):
    base=os.getenv("ONE_C_BASE_URL","").strip().rstrip("/")
    if not base: raise RuntimeError("Не задан ONE_C_BASE_URL.")
    url=base+"/hs/arm/v1/transfers"
    request=urllib.request.Request(url,data=json.dumps(payload,ensure_ascii=False).encode("utf-8"),headers={"Content-Type":"application/json; charset=utf-8","Accept":"application/json","X-1C-Token":os.getenv("ONE_C_ACCESS_KEY","").strip(),"Idempotency-Key":event_id,"X-Correlation-ID":event_id},method="POST")
    try:
        with urllib.request.urlopen(request,timeout=12) as response:
            raw=response.read(1_000_000).decode("utf-8",errors="replace")
            return response.status,raw
    except urllib.error.HTTPError as error:
        raw=error.read(2000).decode("utf-8",errors="replace")
        raise OneCRequestError(error.code,f"1С вернула HTTP {error.code}: {raw[:1000]}") from error

async def dispatch_onec_event(event_id):
    if not one_c_configured(): return
    with db() as c:
        event=c.execute("SELECT * FROM integration_outbox WHERE event_id=? AND status IN ('pending','retry') AND next_attempt_at<=?",(event_id,utc_stamp())).fetchone()
        if not event: return
        c.execute("UPDATE integration_outbox SET status='processing',attempts=attempts+1 WHERE id=? AND status IN ('pending','retry')",(event["id"],))
        attempts=event["attempts"]+1
        c.execute("UPDATE transfer_requests SET integration_status='sending',integration_error='' WHERE event_id=?",(event_id,))
    try:
        status,raw=await asyncio.to_thread(_post_transfer_to_onec,json.loads(event["payload"]),event_id)
        if status not in (200,202): raise OneCRequestError(status,f"1С вернула неожиданный HTTP-код {status}.")
        reply={}
        if raw.strip():
            try: reply=json.loads(raw)
            except json.JSONDecodeError: reply={}
        with db() as c:
            c.execute("UPDATE integration_outbox SET status='sent',sent_at=?,last_error='' WHERE event_id=?",(utc_stamp(),event_id))
            c.execute("UPDATE transfer_requests SET integration_status='pending_decision',onec_request_id=?,integration_error='' WHERE event_id=?",(str(reply.get("request_id", ""))[:100],event_id))
        if reply.get("decision") in ("approved","rejected","pending"):
            try:
                apply_onec_transfer_result(OneCTransferCallback(event_id=event_id,decision=reply["decision"],onec_request_id=str(reply.get("request_id","")),order_number=str(reply.get("order_number","")),comment=str(reply.get("comment",""))))
            except HTTPException as error:
                with db() as c: c.execute("UPDATE integration_outbox SET last_error=? WHERE event_id=?",(error.detail[:1000],event_id))
    except Exception as error:
        permanent=isinstance(error,OneCRequestError) and 400<=error.status_code<500 and error.status_code!=429
        retry=not permanent and attempts<8
        delay=min(3600,30*(2**min(attempts-1,7)))
        next_at=utc_stamp(datetime.now(timezone.utc)+timedelta(seconds=delay))
        status="retry" if retry else "failed"
        message=str(error)[:1000]
        with db() as c:
            c.execute("UPDATE integration_outbox SET status=?,next_attempt_at=?,last_error=? WHERE event_id=?",(status,next_at,message,event_id))
            c.execute("UPDATE transfer_requests SET integration_status=?,integration_error=? WHERE event_id=?",("retrying" if retry else "failed",message,event_id))
            c.execute("INSERT INTO audit_logs(user_id,action,entity,entity_id,detail) VALUES(NULL,'Не удалось отправить перевод в 1С','transfer', (SELECT entity_id FROM integration_outbox WHERE event_id=?),?)",(event_id,message[:300]))

async def one_c_outbox_worker():
    # Re-queue events interrupted by a server restart; the 1C idempotency key prevents duplicate documents.
    with db() as c:
        c.execute("UPDATE integration_outbox SET status='pending',next_attempt_at=? WHERE status='processing'",(utc_stamp(),))
    while True:
        try:
            if one_c_configured():
                with db() as c:
                    due=[r[0] for r in c.execute("SELECT event_id FROM integration_outbox WHERE status IN ('pending','retry') AND next_attempt_at<=? ORDER BY id LIMIT 10",(utc_stamp(),)).fetchall()]
                for event_id in due: await dispatch_onec_event(event_id)
        except Exception:
            # The persistent outbox remains the source of truth; a later cycle will retry.
            pass
        await asyncio.sleep(5)

def apply_onec_transfer_result(result:OneCTransferCallback):
    if result.decision not in ("pending","approved","rejected"):
        raise HTTPException(422,"decision должен быть pending, approved или rejected.")
    conflict=None
    output=None
    with db() as c:
        tr=c.execute("SELECT * FROM transfer_requests WHERE event_id=?",(result.event_id,)).fetchone()
        if not tr: raise HTTPException(404,"Событие перевода не найдено.")
        if tr["status"] in ("Одобрено","Отклонено"):
            wanted="Одобрено" if result.decision=="approved" else "Отклонено" if result.decision=="rejected" else tr["status"]
            if tr["status"]!=wanted: raise HTTPException(409,"Для этого перевода уже сохранено другое решение.")
            output={"event_id":result.event_id,"status":tr["status"],"duplicate":True}
        else:
            request_id=(result.onec_request_id or tr["onec_request_id"] or "")[:100]
            order_number=(result.order_number or "")[:100]
            if result.decision=="pending":
                c.execute("UPDATE transfer_requests SET integration_status='pending_decision',onec_request_id=?,onec_order_number=?,integration_error=? WHERE id=?",(request_id,order_number,result.comment[:500],tr["id"]))
                output={"event_id":result.event_id,"status":"pending_decision"}
            elif result.decision=="approved":
                current=c.execute("SELECT group_id FROM group_memberships WHERE student_id=? AND ended_on IS NULL",(tr["student_id"],)).fetchone()
                actual_from=current[0] if current else None
                if actual_from!=tr["from_group_id"]:
                    c.execute("UPDATE transfer_requests SET integration_status='apply_conflict',integration_error='Состав студента изменился до ответа 1С.' WHERE id=?",(tr["id"],))
                    conflict="Состав группы изменился после отправки заявки. Требуется сверка с 1С."
                else:
                    target=c.execute("SELECT capacity,program_id FROM groups WHERE id=? AND archived=0",(tr["to_group_id"],)).fetchone()
                    student=c.execute("SELECT program_id FROM students WHERE id=? AND archived=0",(tr["student_id"],)).fetchone()
                    count=c.execute("SELECT COUNT(*) FROM group_memberships WHERE group_id=? AND ended_on IS NULL",(tr["to_group_id"],)).fetchone()[0]
                    if not target or not student or target["program_id"]!=student["program_id"] or count>=target["capacity"]:
                        c.execute("UPDATE transfer_requests SET integration_status='apply_conflict',integration_error='Целевая группа недоступна, переполнена или имеет другую программу.' WHERE id=?",(tr["id"],))
                        conflict="Ответ 1С получен, но локально применить перевод нельзя. Требуется сверка с 1С."
                    else:
                        if current: c.execute("UPDATE group_memberships SET ended_on=date('now') WHERE student_id=? AND ended_on IS NULL",(tr["student_id"],))
                        c.execute("INSERT INTO group_memberships(student_id,group_id,note) VALUES(?,?,?)",(tr["student_id"],tr["to_group_id"],"Перевод подтверждён 1С: "+(order_number or request_id)))
                        final_status="Одобрено"
                        c.execute("UPDATE transfer_requests SET status=?,integration_status=?,onec_request_id=?,onec_order_number=?,integration_error=?,reviewed_on=date('now') WHERE id=?",(final_status,result.decision,request_id,order_number,result.comment[:500],tr["id"]))
                        c.execute("INSERT INTO audit_logs(user_id,action,entity,entity_id,detail) VALUES(NULL,'Получено решение о переводе из 1С','transfer',?,?)",(tr["id"],final_status+" "+order_number))
                        output={"event_id":result.event_id,"status":final_status}
            else:
                final_status="Отклонено"
                c.execute("UPDATE transfer_requests SET status=?,integration_status=?,onec_request_id=?,onec_order_number=?,integration_error=?,reviewed_on=date('now') WHERE id=?",(final_status,result.decision,request_id,order_number,result.comment[:500],tr["id"]))
                c.execute("INSERT INTO audit_logs(user_id,action,entity,entity_id,detail) VALUES(NULL,'Получено решение о переводе из 1С','transfer',?,?)",(tr["id"],final_status+" "+order_number))
                output={"event_id":result.event_id,"status":final_status}
    if conflict: raise HTTPException(409,conflict)
    return output or {"event_id":result.event_id,"status":"unknown"}

@app.post("/api/transfers",tags=["Переводы между группами"])
def request_transfer(body:MoveBody,user:Current):
    manager(user)
    event_id=str(uuid4())
    with db() as c:
        current=c.execute("SELECT group_id FROM group_memberships WHERE student_id=? AND ended_on IS NULL",(body.student_id,)).fetchone()
        target=c.execute("SELECT g.program_id,g.capacity,g.name AS group_name,p.code AS program_code FROM groups g JOIN programs p ON p.id=g.program_id WHERE g.id=? AND g.archived=0",(body.to_group_id,)).fetchone()
        student=c.execute("SELECT s.program_id,s.student_no,s.full_name,s.email,p.code AS program_code FROM students s JOIN programs p ON p.id=s.program_id WHERE s.id=? AND s.archived=0",(body.student_id,)).fetchone()
        if not student or not target: raise HTTPException(404,"Студент или целевая группа не найдены.")
        if current and current[0]==body.to_group_id: raise HTTPException(409,"Студент уже в этой группе.")
        if student[0]!=target[0]: raise HTTPException(422,"Перевод между разными образовательными программами требует смены программы и здесь не поддерживается.")
        count=c.execute("SELECT COUNT(*) FROM group_memberships WHERE group_id=? AND ended_on IS NULL",(body.to_group_id,)).fetchone()[0]
        if count>=target["capacity"]: raise HTTPException(409,"В целевой группе нет свободных мест.")
        from_group=c.execute("SELECT name FROM groups WHERE id=?",(current[0],)).fetchone() if current else None
        sync_state="queued" if one_c_configured() else "waiting_configuration"
        cur=c.execute("INSERT INTO transfer_requests(student_id,from_group_id,to_group_id,reason,integration_status,event_id) VALUES(?,?,?,?,?,?)",(body.student_id,current[0] if current else None,body.to_group_id,body.reason.strip(),sync_state,event_id)); rid=cur.lastrowid
        payload={"schema_version":"1.0","event_id":event_id,"source_system":"QQAcademicGroups","event_type":"student_transfer.requested","transfer_id":rid,"student":{"student_no":student["student_no"],"program_code":student["program_code"]},"from_group":from_group["name"] if from_group else None,"to_group":{"name":target["group_name"],"program_code":target["program_code"]},"reason":body.reason.strip(),"requested_at":datetime.now(timezone.utc).isoformat(timespec="seconds")}
        c.execute("INSERT INTO integration_outbox(event_id,entity_type,entity_id,payload,status,next_attempt_at) VALUES(?,?,?,?, 'pending',?)",(event_id,"transfer",rid,json.dumps(payload,ensure_ascii=False),utc_stamp()))
    audit(user,"Создана заявка на перевод","transfer",rid,event_id)
    return {"id":rid,"event_id":event_id,"status":"На рассмотрении","integration_status":sync_state}

@app.post("/api/transfers/{rid}/review",tags=["Переводы между группами"])
def review_transfer(rid:int,body:ReviewBody,user:Current):
    manager(user)
    if one_c_configured(): raise HTTPException(409,"Решение по переводу должно прийти из 1С. Изменение через сайт отключено при активной интеграции.")
    if body.decision not in ("Одобрено","Отклонено"): raise HTTPException(422,"Решение: «Одобрено» или «Отклонено».")
    with db() as c:
        tr=c.execute("SELECT * FROM transfer_requests WHERE id=?",(rid,)).fetchone()
        if not tr: raise HTTPException(404,"Заявка не найдена.")
        if tr["status"]!="На рассмотрении": raise HTTPException(409,"Заявка уже обработана.")
        if body.decision=="Одобрено":
            group=c.execute("SELECT capacity FROM groups WHERE id=? AND archived=0",(tr["to_group_id"],)).fetchone()
            count=c.execute("SELECT COUNT(*) FROM group_memberships WHERE group_id=? AND ended_on IS NULL",(tr["to_group_id"],)).fetchone()[0]
            if not group or count>=group["capacity"]: raise HTTPException(409,"В целевой группе больше нет места.")
            c.execute("UPDATE group_memberships SET ended_on=date('now') WHERE student_id=? AND ended_on IS NULL",(tr["student_id"],))
            c.execute("INSERT INTO group_memberships(student_id,group_id,note) VALUES(?,?,?)",(tr["student_id"],tr["to_group_id"],tr["reason"]))
        c.execute("UPDATE transfer_requests SET status=?,reviewed_by=?,reviewed_on=date('now'),integration_status='local_only' WHERE id=?",(body.decision,user["id"],rid))
        c.execute("UPDATE integration_outbox SET status='cancelled' WHERE event_id=(SELECT event_id FROM transfer_requests WHERE id=?) AND status IN ('pending','retry')",(rid,))
    audit(user,"Обработана заявка на перевод","transfer",rid,body.decision); return {"id":rid,"status":body.decision}

@app.get("/api/reports",tags=["Отчёты"])
def reports(user:Current):
    with db() as c:
        occupancy=[dict(r) for r in c.execute("SELECT g.name AS group_name,p.code AS program_code,g.capacity,COUNT(m.id) AS students,g.capacity-COUNT(m.id) AS free_places,ROUND(COUNT(m.id)*100.0/g.capacity) AS load_percent FROM groups g JOIN programs p ON p.id=g.program_id LEFT JOIN group_memberships m ON m.group_id=g.id AND m.ended_on IS NULL WHERE g.archived=0 GROUP BY g.id ORDER BY g.name")]
        by_program=[dict(r) for r in c.execute("SELECT p.code,p.name,COUNT(s.id) AS students FROM programs p LEFT JOIN students s ON s.program_id=p.id AND s.archived=0 WHERE p.archived=0 GROUP BY p.id ORDER BY students DESC")]
        transfers_by_status=[dict(r) for r in c.execute("SELECT status,COUNT(*) AS count FROM transfer_requests GROUP BY status")]
        teacher_load=[dict(r) for r in c.execute("SELECT t.full_name,d.name AS department,COUNT(ca.group_id) AS groups_count FROM teachers t JOIN departments d ON d.id=t.department_id LEFT JOIN curator_assignments ca ON ca.teacher_id=t.id AND ca.ended_on IS NULL WHERE t.archived=0 GROUP BY t.id ORDER BY groups_count DESC,t.full_name")]
        group_roster=[dict(r) for r in c.execute("SELECT g.name AS group_name,s.student_no,s.full_name,s.email FROM groups g JOIN group_memberships m ON m.group_id=g.id AND m.ended_on IS NULL JOIN students s ON s.id=m.student_id AND s.archived=0 WHERE g.archived=0 ORDER BY g.name,s.full_name")]
        return {"occupancy":occupancy,"by_program":by_program,"transfers":transfers_by_status,"teacher_load":teacher_load,"roster":group_roster}

@app.get("/api/audit",tags=["Журнал действий"])
def audit_list(user:Current):
    if user["role"]!="admin": raise HTTPException(403,"Журнал доступен администратору.")
    with db() as c: return [dict(r) for r in c.execute("SELECT a.*,u.full_name FROM audit_logs a LEFT JOIN users u ON u.id=a.user_id ORDER BY a.id DESC LIMIT 100")]

def get_1c_bundle():
    with db() as c: return export_bundle(c)

def do_1c_import(bundle: OneCBundle):
    try:
        with db() as c: result=import_bundle(c,bundle.model_dump())
        return result
    except ValueError as e:
        raise HTTPException(422,str(e)) from e
    except sqlite3.IntegrityError as e:
        raise HTTPException(409,"Импорт нарушает уникальность или связи справочников. Проверьте данные.") from e

@app.get("/api/1c/export",tags=["Обмен с 1С"])
def export_1c(user:Current):
    manager(user)
    return JSONResponse(get_1c_bundle(),headers={"Content-Disposition":"attachment; filename=qq_academy_1c_exchange.json"})

@app.get("/api/1c/module",tags=["Обмен с 1С"])
def download_1c_module(user:Current):
    manager(user)
    return FileResponse(BASE/"1c"/"QQAcademy_1C_Exchange_Test.bsl",media_type="text/plain",filename="QQAcademy_1C_Exchange_Test.bsl")

@app.get("/api/1c/http-template",tags=["Обмен с 1С"])
def download_1c_http_template(user:Current):
    manager(user)
    return FileResponse(BASE/"1c"/"QQAcademy_1C_HTTP_Service_Template.bsl",media_type="text/plain",filename="QQAcademy_1C_HTTP_Service_Template.bsl")

@app.get("/api/1c/template",tags=["Обмен с 1С"])
def download_1c_template(user:Current):
    manager(user)
    return FileResponse(BASE/"samples"/"1c-exchange.example.json",media_type="application/json",filename="1c-exchange.example.json")

@app.post("/api/1c/import",tags=["Обмен с 1С"])
def import_1c(bundle:OneCBundle,user:Current):
    manager(user)
    result=do_1c_import(bundle)
    audit(user,"Импортированы данные 1С","1c",None,str(result["imported"]))
    return result

def require_1c_token(token: str | None):
    expected=os.getenv("ONE_C_ACCESS_KEY","").strip()
    if not expected: raise HTTPException(503,"Обмен 1С API выключен: задайте ONE_C_ACCESS_KEY в .env.")
    if not token or not hmac.compare_digest(token,expected): raise HTTPException(401,"Неверный ключ обмена 1С.")

@app.get("/api/1c/status",tags=["Обмен с 1С"])
def one_c_status(user:Current):
    manager(user)
    with db() as c:
        counts={r["status"]:r["n"] for r in c.execute("SELECT status,COUNT(*) AS n FROM integration_outbox GROUP BY status")}
        pending=c.execute("SELECT COUNT(*) FROM transfer_requests WHERE integration_status IN ('waiting_configuration','queued','sending','pending_decision','retrying','failed','apply_conflict')").fetchone()[0]
    return {"configured":one_c_configured(),"endpoint_configured":bool(os.getenv("ONE_C_BASE_URL","")),"token_configured":bool(os.getenv("ONE_C_ACCESS_KEY","")),"outbox":counts,"open_transfers":pending}

@app.post("/api/transfers/{rid}/retry-1c",tags=["Переводы между группами"])
def retry_transfer_to_onec(rid:int,user:Current):
    manager(user)
    if not one_c_configured(): raise HTTPException(503,"Сначала задайте ONE_C_BASE_URL и ONE_C_ACCESS_KEY в .env и перезапустите сайт.")
    with db() as c:
        tr=c.execute("SELECT event_id,status FROM transfer_requests WHERE id=?",(rid,)).fetchone()
        if not tr: raise HTTPException(404,"Заявка не найдена.")
        if not tr["event_id"]: raise HTTPException(409,"Для этой старой заявки нет события интеграции. Создайте новую заявку.")
        if tr["status"] in ("Одобрено","Отклонено"): raise HTTPException(409,"Заявка уже завершена.")
        event=c.execute("SELECT id FROM integration_outbox WHERE event_id=?",(tr["event_id"],)).fetchone()
        if not event: raise HTTPException(404,"Событие интеграции не найдено.")
        c.execute("UPDATE integration_outbox SET status='pending',next_attempt_at=?,last_error='' WHERE event_id=?",(utc_stamp(),tr["event_id"]))
        c.execute("UPDATE transfer_requests SET integration_status='queued',integration_error='' WHERE id=?",(rid,))
    return {"id":rid,"status":"queued"}

@app.get("/api/1c/exchange/export",tags=["Обмен с 1С"])
def exchange_export_1c(one_c_token:str|None=Header(default=None,alias="X-1C-Token")):
    require_1c_token(one_c_token)
    return get_1c_bundle()

@app.post("/api/1c/exchange/import",tags=["Обмен с 1С"])
def exchange_import_1c(bundle:OneCBundle,one_c_token:str|None=Header(default=None,alias="X-1C-Token")):
    require_1c_token(one_c_token)
    result=do_1c_import(bundle)
    with db() as c: c.execute("INSERT INTO audit_logs(user_id,action,entity,detail) VALUES(NULL,'Обмен с 1С','1c',?)",(str(result["imported"]),))
    return result

@app.post("/api/1c/callback/transfer-result",tags=["Обмен с 1С"])
def one_c_transfer_callback(result:OneCTransferCallback,one_c_token:str|None=Header(default=None,alias="X-1C-Token")):
    require_1c_token(one_c_token)
    return apply_onec_transfer_result(result)

def assistant_reply(message:str,user:dict):
    """QQ chat: Gemini function calls reuse AgentService's Google GenAI pattern."""
    key=os.getenv("GEMINI_API_KEY","").strip()
    try:
        from google import genai
        from google.genai import types
        if not key: raise RuntimeError("no_key")
        client=genai.Client(api_key=key)
        def list_groups():
            """Показать учебные группы, программы и число студентов."""
            with db() as c: return json.dumps([one_group(c,r[0]) for r in c.execute("SELECT id FROM groups WHERE archived=0 ORDER BY name")],ensure_ascii=False)
        def list_catalogs():
            """Показать точные названия программ, коды программ и кафедры для корректного заполнения форм."""
            with db() as c:
                programs=[dict(r) for r in c.execute("SELECT code,name FROM programs WHERE archived=0 ORDER BY code")]
                departments=[dict(r) for r in c.execute("SELECT name,code FROM departments WHERE archived=0 ORDER BY name")]
            return json.dumps({"programs":programs,"departments":departments},ensure_ascii=False)
        def find_students(query:str):
            """Найти студента по имени или номеру студенческого билета."""
            with db() as c: rows=c.execute("SELECT s.student_no,s.full_name,s.email,g.name AS group_name FROM students s LEFT JOIN group_memberships m ON m.student_id=s.id AND m.ended_on IS NULL LEFT JOIN groups g ON g.id=m.group_id WHERE s.archived=0 AND (s.full_name LIKE ? OR s.student_no LIKE ?) LIMIT 10",(f"%{query}%",f"%{query}%")).fetchall()
            return json.dumps([dict(r) for r in rows],ensure_ascii=False)
        def add_student_by_chat(full_name:str,email:str,student_no:str,program_code:str,group_name:str=""):
            """Добавить студента; назовите ФИО, почту, номер, код программы и (необязательно) группу. Доступно сотрудникам учебного отдела."""
            manager(user); email_clean=clean_email(email)
            with db() as c:
                p=c.execute("SELECT id FROM programs WHERE code=? AND archived=0",(program_code.strip(),)).fetchone()
                if not p: return "Не найдена программа с таким кодом. Сначала уточните код из справочника программ."
                gid=None
                if group_name.strip():
                    g=c.execute("SELECT id,program_id,capacity FROM groups WHERE name=? AND archived=0",(group_name.strip(),)).fetchone()
                    if not g: return "Группа не найдена. Уточните точное название."
                    if g["program_id"]!=p[0]: return "Программа группы не совпадает с программой студента."
                    if c.execute("SELECT COUNT(*) FROM group_memberships WHERE group_id=? AND ended_on IS NULL",(g["id"],)).fetchone()[0]>=g["capacity"]: return "В выбранной группе нет свободных мест."
                    gid=g["id"]
                try:
                    cur=c.execute("INSERT INTO students(student_no,full_name,email,program_id,admission_year) VALUES(?,?,?,?,2026)",(student_no.strip(),full_name.strip(),email_clean,p[0])); sid=cur.lastrowid
                    if gid: c.execute("INSERT INTO group_memberships(student_id,group_id) VALUES(?,?)",(sid,gid))
                except sqlite3.IntegrityError: return "Не добавлено: проверьте номер студента и почту, возможно запись уже существует."
            audit(user,"Добавлен студент через QQ","student",sid,full_name); return f"Студент {full_name} добавлен."
        def add_teacher_by_chat(full_name:str,email:str,department_name:str,phone:str=""):
            """Добавить преподавателя; укажите ФИО, почту и точное название кафедры. Доступно сотрудникам учебного отдела."""
            manager(user); email_clean=clean_email(email)
            with db() as c:
                d=c.execute("SELECT id FROM departments WHERE name=? AND archived=0",(department_name.strip(),)).fetchone()
                if not d: return "Кафедра не найдена. Уточните название из справочника."
                try: cur=c.execute("INSERT INTO teachers(full_name,email,phone,department_id) VALUES(?,?,?,?)",(full_name.strip(),email_clean,phone.strip(),d[0])); tid=cur.lastrowid
                except sqlite3.IntegrityError: return "Не добавлено: такая почта уже зарегистрирована."
            audit(user,"Добавлен преподаватель через QQ","teacher",tid,full_name); return f"Преподаватель {full_name} добавлен."
        def change_curator(group_name:str,teacher_name:str):
            """Назначить преподавателя куратором указанной группы."""
            manager(user)
            with db() as c:
                g=c.execute("SELECT id FROM groups WHERE name=? AND archived=0",(group_name.strip(),)).fetchone(); t=c.execute("SELECT id FROM teachers WHERE full_name=? AND archived=0",(teacher_name.strip(),)).fetchone()
                if not g or not t: return "Не найдена указанная группа или преподаватель. Проверьте названия."
                c.execute("UPDATE curator_assignments SET ended_on=date('now') WHERE group_id=? AND ended_on IS NULL",(g[0],)); c.execute("INSERT INTO curator_assignments(teacher_id,group_id) VALUES(?,?)",(t[0],g[0]))
            audit(user,"Назначен куратор через QQ","group",g[0],teacher_name); return f"{teacher_name} назначен куратором группы {group_name}."
        config=types.GenerateContentConfig(system_instruction="Ты QQ — помощник АРМ формирования академических групп. Отвечай по-русски, коротко и дружелюбно. Ты можешь искать студентов, группы и точные названия в справочниках. Для добавления студента/преподавателя или назначения куратора сначала собери все необходимые данные; если нужно, узнай коды через list_catalogs и точные группы через list_groups. Не выдумывай, что действие выполнено, если функция этого не подтвердила. При вопросе, где сменить пароль, скажи: аватар в левом нижнем углу → Настройки → Безопасность → Сменить пароль; либо открой раздел «Настройки» в меню. Если API-ключ не настроен, используй встроенные подсказки сайта.",tools=[list_groups,list_catalogs,find_students,add_student_by_chat,add_teacher_by_chat,change_curator])
        response=client.models.generate_content(model=os.getenv("GEMINI_MODEL","gemini-3.8-flash"),contents=message,config=config)
        return response.text or "Ответ не получен. Попробуйте переформулировать запрос."
    except Exception as e:
        if "manager" in str(e): raise
        return local_chat(message)

def local_chat(message:str):
    text=message.casefold()
    if any(w in text for w in ("парол","password")):
        return "Изменить пароль можно в разделе «Настройки» → «Безопасность» → «Сменить пароль». Введите текущий пароль и новый пароль не короче 8 символов."
    if any(w in text for w in ("групп","группа","группы")):
        return "Откройте раздел «Группы», чтобы посмотреть состав и куратора. Для добавления напишите QQ: «добавь группу» и укажите название, программу, учебный год, курс и вместимость."
    if any(w in text for w in ("ученика","студента","студент")):
        return "Чтобы добавить студента, откройте «Студенты» → «Добавить студента». Нужны ФИО, номер, почта, программа и год поступления. Для добавления через QQ подключите GEMINI_API_KEY и укажите данные одним сообщением."
    if any(w in text for w in ("учителя","преподавателя","преподаватель")):
        return "Чтобы добавить преподавателя, откройте «Преподаватели» → «Добавить преподавателя». Укажите ФИО, почту и кафедру. Для чата с AI действиями подключите GEMINI_API_KEY."
    if any(w in text for w in ("помощ","что ты умеешь","привет")):
        return "Я QQ, помощник системы академических групп. Могу помочь найти студента или группу, добавить студента/преподавателя, назначить куратора и подсказать путь к настройкам пароля. Подключите Gemini API ключ, чтобы включить разговорный режим."
    return "Я QQ-Ассистент. Могу подсказать работу с группами, студентами, преподавателями и сменой пароля. Для свободного диалога подключите Gemini API ключ в файле .env."

@app.post("/api/chat",tags=["QQ AI-чат"])
def chat(body:ChatBody,user:Current):
    if user["role"]=="teacher" and any(k in body.message.casefold() for k in ("добавь","создай","назначь","удали")):
        return {"reply":"Изменять данные могут администратор и специалист учебного отдела. Я помогу найти группу или объяснить порядок работы."}
    reply=assistant_reply(body.message,user)
    return {"reply":reply,"ai_enabled":bool(os.getenv("GEMINI_API_KEY",""))}

@app.post("/api/chat/action/student",tags=["QQ AI-чат"])
def chat_add_student(body:StudentBody,user:Current):
    return add_student(body,user)

@app.post("/api/chat/action/teacher",tags=["QQ AI-чат"])
def chat_add_teacher(body:TeacherBody,user:Current):
    return add_teacher(body,user)
