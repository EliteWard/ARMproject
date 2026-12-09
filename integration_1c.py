"""Separate JSON exchange layer for 1C:Enterprise academic reference data."""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone


def export_bundle(conn: sqlite3.Connection) -> dict:
    """Return a stable, integration-oriented snapshot without local database IDs."""
    groups = [dict(r) for r in conn.execute("""
        SELECT g.name AS group_name,p.code AS program_code,y.title AS academic_year,
               g.course_no,g.capacity,g.status,
               (SELECT t.full_name FROM curator_assignments ca JOIN teachers t ON t.id=ca.teacher_id
                WHERE ca.group_id=g.id AND ca.ended_on IS NULL) AS curator
        FROM groups g JOIN programs p ON p.id=g.program_id
        JOIN academic_years y ON y.id=g.year_id WHERE g.archived=0 ORDER BY g.name
    """)]
    students = [dict(r) for r in conn.execute("""
        SELECT s.student_no,s.full_name,s.email,s.phone,p.code AS program_code,
               s.admission_year,s.status,g.name AS group_name
        FROM students s JOIN programs p ON p.id=s.program_id
        LEFT JOIN group_memberships m ON m.student_id=s.id AND m.ended_on IS NULL
        LEFT JOIN groups g ON g.id=m.group_id
        WHERE s.archived=0 ORDER BY s.student_no
    """)]
    teachers = [dict(r) for r in conn.execute("""
        SELECT t.full_name,t.email,t.phone,d.code AS department_code,
               d.name AS department_name,t.status
        FROM teachers t JOIN departments d ON d.id=t.department_id
        WHERE t.archived=0 ORDER BY t.email
    """)]
    transfers = [dict(r) for r in conn.execute("""
        SELECT tr.id AS exchange_id,s.student_no,fg.name AS from_group,tg.name AS to_group,
               tr.reason,tr.status,tr.requested_on,tr.reviewed_on
        FROM transfer_requests tr JOIN students s ON s.id=tr.student_id
        LEFT JOIN groups fg ON fg.id=tr.from_group_id JOIN groups tg ON tg.id=tr.to_group_id
        ORDER BY tr.id
    """)]
    return {
        "format": "qq-academy.1c.exchange",
        "schema_version": "1.0",
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "groups": groups,
        "students": students,
        "teachers": teachers,
        "transfer_requests": transfers,
    }


def import_bundle(conn: sqlite3.Connection, bundle: dict) -> dict:
    """Upsert groups, teachers and students by stable business keys."""
    if bundle.get("format") not in (None, "qq-academy.1c.exchange"):
        raise ValueError("Неизвестный формат файла обмена.")
    if str(bundle.get("schema_version", "1.0")) != "1.0":
        raise ValueError("Версия формата JSON не поддерживается.")
    groups = bundle.get("groups", [])
    teachers = bundle.get("teachers", [])
    students = bundle.get("students", [])
    if not all(isinstance(rows, list) for rows in (groups, teachers, students)):
        raise ValueError("Разделы groups, teachers и students должны быть списками.")
    if not all(isinstance(row, dict) for rows in (groups, teachers, students) for row in rows):
        raise ValueError("Каждая запись обмена должна быть объектом JSON.")
    if sum(map(len, (groups, teachers, students))) > 1000:
        raise ValueError("Один пакет обмена может содержать не более 1000 записей.")

    counts = {"groups": 0, "teachers": 0, "students": 0}
    for row in groups:
        name = _text(row, "group_name", 40)
        program = conn.execute("SELECT id FROM programs WHERE code=? AND archived=0", (_text(row, "program_code", 30),)).fetchone()
        year = conn.execute("SELECT id FROM academic_years WHERE title=?", (_text(row, "academic_year", 30),)).fetchone()
        if not program or not year:
            raise ValueError(f"Для группы «{name}» не найдена программа или учебный год.")
        course = _integer(row, "course_no", 1, 8)
        capacity = _integer(row, "capacity", 1, 100)
        status = str(row.get("status", "Формируется"))
        if status not in ("Формируется", "Сформирована"):
            status = "Формируется"
        current = conn.execute("SELECT id FROM groups WHERE name=?", (name,)).fetchone()
        roster = conn.execute("SELECT COUNT(*) FROM group_memberships WHERE group_id=? AND ended_on IS NULL", (current[0],)).fetchone()[0] if current else 0
        if capacity < roster:
            raise ValueError(f"Вместимость группы «{name}» меньше текущего состава.")
        if current:
            program_mismatch = conn.execute("SELECT COUNT(*) FROM group_memberships m JOIN students s ON s.id=m.student_id WHERE m.group_id=? AND m.ended_on IS NULL AND s.program_id<>?", (current[0], program[0])).fetchone()[0]
            if program_mismatch:
                raise ValueError(f"Нельзя изменить программу группы «{name}»: сначала переведите её студентов.")
            conn.execute("UPDATE groups SET program_id=?,year_id=?,course_no=?,capacity=?,status=?,archived=0 WHERE id=?", (program[0], year[0], course, capacity, status, current[0]))
        else:
            conn.execute("INSERT INTO groups(name,program_id,year_id,course_no,capacity,status) VALUES(?,?,?,?,?,?)", (name, program[0], year[0], course, capacity, status))
        counts["groups"] += 1

    for row in teachers:
        full_name = _text(row, "full_name", 120)
        email = _email(row.get("email", ""))
        dep = conn.execute("SELECT id FROM departments WHERE code=? OR name=?", (str(row.get("department_code", "")).strip(), str(row.get("department_name", "")).strip())).fetchone()
        if not dep:
            raise ValueError(f"Для преподавателя «{full_name}» не найдена кафедра.")
        phone = str(row.get("phone", ""))[:40].strip()
        exists = conn.execute("SELECT id FROM teachers WHERE email=? COLLATE NOCASE", (email,)).fetchone()
        if exists:
            conn.execute("UPDATE teachers SET full_name=?,phone=?,department_id=?,status='Активен',archived=0 WHERE id=?", (full_name, phone, dep[0], exists[0]))
        else:
            conn.execute("INSERT INTO teachers(full_name,email,phone,department_id) VALUES(?,?,?,?)", (full_name, email, phone, dep[0]))
        counts["teachers"] += 1

    new_group_counts: dict[int, int] = {}
    for row in students:
        number = _text(row, "student_no", 24)
        full_name = _text(row, "full_name", 120)
        email = _email(row.get("email", ""))
        program = conn.execute("SELECT id FROM programs WHERE code=? AND archived=0", (_text(row, "program_code", 30),)).fetchone()
        if not program:
            raise ValueError(f"Для студента «{full_name}» не найдена программа.")
        year = _integer(row, "admission_year", 2000, 2100)
        phone = str(row.get("phone", ""))[:40].strip()
        group_name = str(row.get("group_name", "")).strip()
        target = None
        if group_name:
            target = conn.execute("SELECT id,program_id,capacity FROM groups WHERE name=? AND archived=0", (group_name,)).fetchone()
            if not target:
                raise ValueError(f"Для студента «{full_name}» не найдена группа «{group_name}».")
            if target["program_id"] != program[0]:
                raise ValueError(f"Программа студента «{full_name}» не совпадает с программой группы.")
            occupied = conn.execute("SELECT COUNT(*) FROM group_memberships WHERE group_id=? AND ended_on IS NULL", (target["id"],)).fetchone()[0]
            already_here = conn.execute("SELECT 1 FROM students s JOIN group_memberships m ON m.student_id=s.id AND m.ended_on IS NULL WHERE s.student_no=? AND m.group_id=?", (number, target["id"])).fetchone()
            if occupied + new_group_counts.get(target["id"], 0) >= target["capacity"] and not already_here:
                raise ValueError(f"В группе «{group_name}» недостаточно мест для импорта.")
            if not already_here:
                new_group_counts[target["id"]] = new_group_counts.get(target["id"], 0) + 1
        existing = conn.execute("SELECT id FROM students WHERE student_no=?", (number,)).fetchone()
        if existing:
            sid = existing[0]
            clash = conn.execute("SELECT id FROM students WHERE email=? COLLATE NOCASE AND id<>?", (email, sid)).fetchone()
            if clash:
                raise ValueError(f"Электронная почта «{email}» уже связана с другим номером студента.")
            conn.execute("UPDATE students SET full_name=?,email=?,phone=?,program_id=?,admission_year=?,status='Обучается',archived=0 WHERE id=?", (full_name, email, phone, program[0], year, sid))
        else:
            try:
                cur = conn.execute("INSERT INTO students(student_no,full_name,email,phone,program_id,admission_year) VALUES(?,?,?,?,?,?)", (number, full_name, email, phone, program[0], year))
                sid = cur.lastrowid
            except sqlite3.IntegrityError as e:
                raise ValueError(f"Номер или почта студента «{full_name}» уже используются.") from e
        current = conn.execute("SELECT id,group_id FROM group_memberships WHERE student_id=? AND ended_on IS NULL", (sid,)).fetchone()
        if target and (not current or current["group_id"] != target["id"]):
            if current:
                conn.execute("UPDATE group_memberships SET ended_on=date('now') WHERE id=?", (current["id"],))
            conn.execute("INSERT INTO group_memberships(student_id,group_id,note) VALUES(?,?,?)", (sid, target["id"], "Импорт из 1С"))
        elif not target and current:
            conn.execute("UPDATE group_memberships SET ended_on=date('now') WHERE id=?", (current["id"],))
        counts["students"] += 1
    return {"imported": counts, "mode": "upsert", "message": "Данные проверены и обновлены по ключевым полям."}


def _text(row: dict, key: str, limit: int) -> str:
    value = str(row.get(key, "")).strip()
    if not value or len(value) > limit:
        raise ValueError(f"Поле {key} обязательно и должно быть не длиннее {limit} символов.")
    return value


def _integer(row: dict, key: str, minimum: int, maximum: int) -> int:
    try:
        value = int(row.get(key))
    except (TypeError, ValueError) as e:
        raise ValueError(f"Поле {key} должно быть числом.") from e
    if not minimum <= value <= maximum:
        raise ValueError(f"Поле {key} вне допустимого диапазона.")
    return value


def _email(value: object) -> str:
    email = str(value or "").strip().casefold()
    if len(email) > 254 or "@" not in email or "." not in email.rsplit("@", 1)[-1]:
        raise ValueError("Укажите корректную электронную почту.")
    return email
