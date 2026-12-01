"""Grouped dispatch contracts: takeover tickets, lease exclusivity, recovery sync."""

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app.group_dispatch import (
    GroupDelivery,
    GroupLease,
    GroupReceipt,
    GroupRegistration,
    TakeoverRequest,
    acknowledge,
    claim,
    enqueue,
    group_status,
    register_group,
    resume,
    takeover,
    takeover_claim,
    takeover_status,
)


class GroupDispatchTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "deliveries.db")})
        )
        self.clock = 1_000.0
        timer = self.enterContext(patch("app.group_dispatch.time"))
        timer.time.side_effect = lambda: self.clock

    def test_g27_takeover_and_recovery(self):
        register_group(GroupRegistration(group="G27", node="node-a", timeout=30))
        register_group(GroupRegistration(group="G28", node="node-b", timeout=30))
        j27 = enqueue("G27", GroupDelivery(reference="J27", message="核对排期"))["id"]
        j28 = enqueue("G27", GroupDelivery(reference="J28", message="发送账单"))["id"]
        # G27 先领 J27，J28 未领取
        lease = claim("G27", GroupLease(worker="node-a"))
        self.assertEqual(lease["id"], j27)

        # G27 失联：隔了一个在线时限，J27 租约(60s)仍有效
        self.clock += 31
        self.assertEqual(group_status("G27")["state"], "失联")

        # 同一时间：备用组申请接管，G27 迟到确认已执行的 J27
        ticket = takeover("G27", TakeoverRequest(holder="G28"))
        self.assertEqual(ticket["leases"], [j27])  # 离线前租约单独追踪
        self.assertEqual(ticket["pending"], [j28])  # 未领取投递单独追踪
        ack = acknowledge("G27", j27, GroupReceipt(token=lease["token"]))
        self.assertEqual(ack["state"], "已完成")  # 迟到确认被接受
        self.assertEqual(group_status("G27")["state"], "失联")  # 确认不等于恢复

        # 备用组凭票领取：只能接管 J28，J27 不会重复派发
        got = takeover_claim(ticket["ticket"], GroupLease(worker="node-b"))
        self.assertEqual(got["id"], j28)
        self.assertEqual(got["holder"], "G28")
        acknowledge("G27", j28, GroupReceipt(token=got["token"]))

        # G27 恢复：同步已确认结果，不重复派发，名下无遗留待办
        recovery = resume("G27")
        self.assertEqual(recovery["state"], "在线")
        self.assertEqual(recovery["own"], [])
        states = {item["reference"]: item for item in recovery["items"]}
        self.assertEqual(states["J27"]["state"], "已完成")
        self.assertEqual(states["J27"]["responsibility"], "G27")
        self.assertEqual(states["J28"]["state"], "已完成")
        self.assertEqual(states["J28"]["responsibility"], "G28")

        # 用原接管票查询 J27、J28 的当前责任与最终结果
        view = takeover_status(ticket["ticket"])
        self.assertEqual(view["state"], "已收回")
        items = {item["reference"]: item for item in view["items"]}
        self.assertEqual(items["J27"]["category"], "离线前租约")
        self.assertEqual(items["J27"]["responsibility"], "G27")
        self.assertEqual(items["J27"]["state"], "已完成")
        self.assertEqual(items["J28"]["category"], "未领取")
        self.assertEqual(items["J28"]["responsibility"], "G28")
        self.assertEqual(items["J28"]["state"], "已完成")

        # 接管票已收回，不能再领取；J28 责任已转移，G27 也领不到
        with self.assertRaises(HTTPException) as error:
            takeover_claim(ticket["ticket"], GroupLease(worker="node-b"))
        self.assertEqual(error.exception.status_code, 409)
        with self.assertRaises(HTTPException) as error:
            claim("G27", GroupLease(worker="node-a"))
        self.assertEqual(error.exception.status_code, 409)

    def test_takeover_requires_offline_and_single_ticket(self):
        register_group(GroupRegistration(group="G27", node="node-a", timeout=30))
        enqueue("G27", GroupDelivery(reference="J27", message="核对排期"))
        # 原组仍在线：交接资格冲突
        with self.assertRaises(HTTPException) as error:
            takeover("G27", TakeoverRequest(holder="G28"))
        self.assertEqual(error.exception.status_code, 409)
        # 失联后只允许一张有效接管票
        self.clock += 31
        takeover("G27", TakeoverRequest(holder="G28"))
        with self.assertRaises(HTTPException) as error:
            takeover("G27", TakeoverRequest(holder="G29"))
        self.assertEqual(error.exception.status_code, 409)

    def test_expired_lease_becomes_takeable_and_stale_ack_fails(self):
        register_group(GroupRegistration(group="G27", node="node-a", timeout=30))
        j27 = enqueue("G27", GroupDelivery(reference="J27", message="核对排期"))["id"]
        lease = claim("G27", GroupLease(worker="node-a"))
        # 失联且租约也过期：接管方可凭票接手该项
        self.clock += 61
        ticket = takeover("G27", TakeoverRequest(holder="G28"))
        self.assertEqual(ticket["leases"], [])
        self.assertEqual(ticket["pending"], [j27])
        got = takeover_claim(ticket["ticket"], GroupLease(worker="node-b"))
        self.assertEqual(got["id"], j27)
        # 原组持旧令牌迟到确认：租约已易主，不能重复确认
        with self.assertRaises(HTTPException) as error:
            acknowledge("G27", j27, GroupReceipt(token=lease["token"]))
        self.assertEqual(error.exception.status_code, 409)
        acknowledge("G27", j27, GroupReceipt(token=got["token"]))

    def test_offline_is_scoped_and_items_are_not_cancelled(self):
        register_group(GroupRegistration(group="G27", node="node-a", timeout=30))
        register_group(GroupRegistration(group="G28", node="node-b", timeout=30))
        j27 = enqueue("G27", GroupDelivery(reference="J27", message="核对排期"))["id"]
        j28 = enqueue("G28", GroupDelivery(reference="J28", message="发送账单"))["id"]
        # G27 失联只影响自己的分组键，G28 继续原来的领取方式
        self.clock += 31
        self.assertEqual(group_status("G27")["state"], "失联")
        got = claim("G28", GroupLease(worker="node-b"))
        self.assertEqual(got["id"], j28)
        # 无人接班时 G27 的项不凭空取消，恢复后仍归它领取
        self.assertEqual(resume("G27")["own"], [j27])
        self.assertEqual(claim("G27", GroupLease(worker="node-a"))["id"], j27)


if __name__ == "__main__":
    unittest.main()
