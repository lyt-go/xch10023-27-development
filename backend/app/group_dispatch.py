"""Grouped dispatch with takeover tickets.

分组键级别的投递队列：组别登记在线时限，失联后由临时接手节点凭分组接管票
接续可接管项；离线前租约与未领取投递分开追踪，原组恢复时同步已确认结果且
不重复派发。每次领取、接管与确认都是单事务。
"""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/dispatch", tags=["分组投递"])

LEASE_SECONDS = 60
TICKET_SECONDS = 90


class GroupRegistration(BaseModel):
    group: str = Field(min_length=1, max_length=100, pattern=r"\S")
    node: str = Field(min_length=1, max_length=100, pattern=r"\S")
    timeout: float = Field(gt=0, le=3600, description="在线时限（秒）")


class GroupDelivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class GroupLease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class TakeoverRequest(BaseModel):
    holder: str = Field(min_length=1, max_length=100, pattern=r"\S")
    timeout: float = Field(default=TICKET_SECONDS, gt=0, le=3600)


class GroupReceipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS group_registry (group_key TEXT PRIMARY KEY, node TEXT NOT NULL, timeout REAL NOT NULL, seen REAL NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS group_deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, group_key TEXT NOT NULL, holder TEXT, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0, acked_by TEXT, created REAL NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS takeover_tickets (ticket TEXT PRIMARY KEY, group_key TEXT NOT NULL, holder TEXT NOT NULL, issued REAL NOT NULL, expires REAL NOT NULL, revoked INTEGER NOT NULL DEFAULT 0, snapshot TEXT NOT NULL)"
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def fetch_group(conn, group):
    row = conn.execute(
        "SELECT * FROM group_registry WHERE group_key=?", (group,)
    ).fetchone()
    if row is None:
        raise HTTPException(404, "分组未登记")
    return row


def fetch_ticket(conn, ticket):
    row = conn.execute(
        "SELECT * FROM takeover_tickets WHERE ticket=?", (ticket,)
    ).fetchone()
    if row is None:
        raise HTTPException(404, "接管票不存在")
    return row


def group_state(row, now):
    return "在线" if now <= row["seen"] + row["timeout"] else "失联"


def ticket_state(row, now):
    if row["revoked"]:
        return "已收回"
    return "有效" if now <= row["expires"] else "已过期"


def delivery_state(row, now):
    if row["done"]:
        return "已完成"
    if (row["expires"] or 0) > now:
        return "执行中"
    return "待领取"


def item_view(row, now):
    """当前责任（responsibility）与最终结果（state）分开展示。"""
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=delivery_state(row, now),
        responsibility=row["holder"],
        worker=row["worker"],
    )


@router.post("/groups", status_code=201)
def register_group(item: GroupRegistration):
    """登记分组：组别、执行节点与在线时限；重复登记刷新在线时刻。"""
    with database() as conn:
        now = time.time()
        conn.execute(
            "INSERT INTO group_registry(group_key,node,timeout,seen) VALUES (?,?,?,?) "
            "ON CONFLICT(group_key) DO UPDATE SET node=excluded.node, timeout=excluded.timeout, seen=excluded.seen",
            (item.group, item.node, item.timeout, now),
        )
        return dict(group=item.group, node=item.node, timeout=item.timeout, state="在线")


@router.post("/groups/{group}/heartbeat")
def heartbeat(group: str):
    """心跳：刷新在线时刻，超过在线时限未心跳视为失联。"""
    with database() as conn:
        fetch_group(conn, group)
        conn.execute(
            "UPDATE group_registry SET seen=? WHERE group_key=?", (time.time(), group)
        )
        return dict(group=group, state="在线")


@router.get("/groups/{group}")
def group_status(group: str):
    with database() as conn:
        row = fetch_group(conn, group)
        return dict(
            group=group,
            node=row["node"],
            timeout=row["timeout"],
            state=group_state(row, time.time()),
        )


@router.post("/groups/{group}/jobs", status_code=201)
def enqueue(group: str, item: GroupDelivery):
    """按分组键投递；重复投递相同编号及内容返回原记录。"""
    with database() as conn:
        fetch_group(conn, group)
        now = time.time()
        conn.execute(
            "INSERT INTO group_deliveries(reference,message,group_key,created) VALUES (?,?,?,?) "
            "ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message, group, now),
        )
        row = conn.execute(
            "SELECT * FROM group_deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        if row["group_key"] != group:
            raise HTTPException(409, "该业务编号已登记在其他分组")
        return item_view(row, now)


@router.post("/groups/{group}/claim")
def claim(group: str, item: GroupLease):
    """原领取方式：能联系到的组按分组键领取，领取本身即在线证明。"""
    with database() as conn:
        fetch_group(conn, group)
        now = time.time()
        row = conn.execute(
            "SELECT id FROM group_deliveries WHERE group_key=? AND done=0 "
            "AND COALESCE(expires,0)<=? AND (holder IS NULL OR holder=?) "
            "ORDER BY id LIMIT 1",
            (group, now, group),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        token = uuid4().hex
        conn.execute(
            "UPDATE group_deliveries SET holder=?,worker=?,token=?,expires=? WHERE id=?",
            (group, item.worker, token, now + LEASE_SECONDS, row["id"]),
        )
        conn.execute(
            "UPDATE group_registry SET seen=? WHERE group_key=?", (now, group)
        )
        return dict(id=row["id"], token=token, expires=now + LEASE_SECONDS, group=group)


@router.post("/groups/{group}/jobs/{job_id}/ack")
def acknowledge(group: str, job_id: int, receipt: GroupReceipt):
    """确认回执：只认租约令牌；迟到的确认不刷新在线状态，不影响接管资格。"""
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM group_deliveries WHERE id=? AND group_key=?",
            (job_id, group),
        ).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute(
            "UPDATE group_deliveries SET done=1, acked_by=? WHERE id=?",
            (row["holder"], job_id),
        )
        return dict(id=job_id, state="已完成", responsibility=row["holder"])


@router.post("/groups/{group}/takeover", status_code=201)
def takeover(group: str, item: TakeoverRequest):
    """申请分组接管票：仅当原组超过在线时限失联时签发，同一分组键只存在一张有效票。

    签发时把离线前取得的有效租约（leases）与未领取投递（pending）分开登记，
    有效租约内的项不可被接管，保证两个组不会同时持有一条有效租约。
    """
    with database() as conn:
        row = fetch_group(conn, group)
        now = time.time()
        if now <= row["seen"] + row["timeout"]:
            raise HTTPException(409, "原组仍在线，交接资格冲突")
        if item.holder == group:
            raise HTTPException(409, "接管方不能是原组本身")
        clash = conn.execute(
            "SELECT ticket FROM takeover_tickets WHERE group_key=? AND revoked=0 AND expires>?",
            (group, now),
        ).fetchone()
        if clash is not None:
            raise HTTPException(409, "已存在有效接管票，交接资格冲突")
        leases = [
            r["id"]
            for r in conn.execute(
                "SELECT id FROM group_deliveries WHERE group_key=? AND done=0 "
                "AND COALESCE(expires,0)>? AND holder=? ORDER BY id",
                (group, now, group),
            )
        ]
        pending = [
            r["id"]
            for r in conn.execute(
                "SELECT id FROM group_deliveries WHERE group_key=? AND done=0 "
                "AND COALESCE(expires,0)<=? AND (holder IS NULL OR holder=?) ORDER BY id",
                (group, now, group),
            )
        ]
        ticket = uuid4().hex
        conn.execute(
            "INSERT INTO takeover_tickets(ticket,group_key,holder,issued,expires,revoked,snapshot) "
            "VALUES (?,?,?,?,?,0,?)",
            (
                ticket,
                group,
                item.holder,
                now,
                now + item.timeout,
                json.dumps({"leases": leases, "pending": pending}, ensure_ascii=False),
            ),
        )
        return dict(
            ticket=ticket,
            group=group,
            holder=item.holder,
            expires=now + item.timeout,
            state="有效",
            leases=leases,
            pending=pending,
        )


@router.post("/takeover/{ticket}/claim")
def takeover_claim(ticket: str, item: GroupLease):
    """凭分组接管票领取可接管项：仅限未持有效租约的项，租约未过期的项留给原组。"""
    with database() as conn:
        row = fetch_ticket(conn, ticket)
        now = time.time()
        if row["revoked"] or row["expires"] <= now:
            raise HTTPException(409, "接管票已失效")
        group = row["group_key"]
        target = conn.execute(
            "SELECT id FROM group_deliveries WHERE group_key=? AND done=0 "
            "AND COALESCE(expires,0)<=? AND (holder IS NULL OR holder=? OR holder=?) "
            "ORDER BY id LIMIT 1",
            (group, now, group, row["holder"]),
        ).fetchone()
        if target is None:
            raise HTTPException(409, "暂时没有可接管的投递")
        token = uuid4().hex
        conn.execute(
            "UPDATE group_deliveries SET holder=?,worker=?,token=?,expires=? WHERE id=?",
            (row["holder"], item.worker, token, now + LEASE_SECONDS, target["id"]),
        )
        return dict(
            id=target["id"],
            token=token,
            expires=now + LEASE_SECONDS,
            group=group,
            holder=row["holder"],
        )


@router.get("/takeover/{ticket}")
def takeover_status(ticket: str):
    """按接管票查询：票状态及该分组键各项的当前责任与最终结果。"""
    with database() as conn:
        row = fetch_ticket(conn, ticket)
        now = time.time()
        snapshot = json.loads(row["snapshot"])
        items = []
        for r in conn.execute(
            "SELECT * FROM group_deliveries WHERE group_key=? ORDER BY id",
            (row["group_key"],),
        ):
            if r["id"] in snapshot["leases"]:
                category = "离线前租约"
            elif r["id"] in snapshot["pending"]:
                category = "未领取"
            else:
                category = "接管后登记"
            items.append(item_view(r, now) | dict(category=category))
        return dict(
            ticket=ticket,
            group=row["group_key"],
            holder=row["holder"],
            state=ticket_state(row, now),
            issued=row["issued"],
            expires=row["expires"],
            leases=snapshot["leases"],
            pending=snapshot["pending"],
            items=items,
        )


@router.post("/groups/{group}/resume")
def resume(group: str):
    """原组恢复：回到在线并收回有效接管票，同步已确认结果，不重复派发。

    返回该分组键全部投递的当前责任与结果；own 列出仍归本组办理的项，
    已被接管的项保持责任不变，恢复过程不重新派发任何投递。
    """
    with database() as conn:
        fetch_group(conn, group)
        now = time.time()
        conn.execute(
            "UPDATE group_registry SET seen=? WHERE group_key=?", (now, group)
        )
        conn.execute(
            "UPDATE takeover_tickets SET revoked=1 WHERE group_key=? AND revoked=0",
            (group,),
        )
        tickets = [
            dict(ticket=t["ticket"], holder=t["holder"], state=ticket_state(t, now))
            for t in conn.execute(
                "SELECT * FROM takeover_tickets WHERE group_key=? ORDER BY issued",
                (group,),
            )
        ]
        rows = conn.execute(
            "SELECT * FROM group_deliveries WHERE group_key=? ORDER BY id", (group,)
        ).fetchall()
        items = [item_view(r, now) for r in rows]
        own = [
            r["id"]
            for r in rows
            if not r["done"] and (r["holder"] is None or r["holder"] == group)
        ]
        return dict(group=group, state="在线", tickets=tickets, items=items, own=own)
