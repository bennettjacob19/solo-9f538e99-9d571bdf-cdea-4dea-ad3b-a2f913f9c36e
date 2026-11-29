"""轮次状态机：校验请求、调用规划器、执行真实文件传输并记账。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

from .compression import GzipInfeasible, GzipSizing, measure_and_stage
from .errors import PreheatError
from .models import (
    AttemptReport,
    InterruptSpec,
    LayerInfo,
    LayerSpec,
    NodeStatus,
    PlanTransferView,
    RoundRequest,
    RoundResponse,
    SourceUsage,
    StatusResponse,
)
from .planner import Infeasible, PlannedTransfer, plan_round
from .store import REGISTRY, LocalStore


@dataclass
class RoundState:
    round_id: int
    request: RoundRequest
    caps: dict[str, int]
    sent: dict[str, int] = field(default_factory=dict)
    attempts: list[AttemptReport] = field(default_factory=list)
    gzip_records: list[dict] = field(default_factory=list)
    status: str = "interrupted"  # completed | interrupted | infeasible
    active: bool = True
    last_note: str | None = None


class RoundManager:
    def __init__(self, store: LocalStore):
        self.store = store
        self._lock = asyncio.Lock()
        self._round: RoundState | None = None
        self._next_id = 1

    # ---------- 对外入口 ----------

    async def submit(self, request: RoundRequest) -> RoundResponse:
        async with self._lock:
            self._validate_request(request)
            caps = self._initial_caps(request)
            round_id = self._next_id
            self._next_id += 1
            state = RoundState(
                round_id=round_id,
                request=request,
                caps=caps,
                sent={k: 0 for k in caps},
            )
            self._round = state
            return self._run_attempt(state, request.interrupt)

    async def retry(self, interrupt: InterruptSpec | None) -> RoundResponse:
        async with self._lock:
            if self._round is None or not self._round.active:
                raise PreheatError("当前没有可重试的轮次（先提交一轮预热）")
            return self._run_attempt(self._round, interrupt)

    async def status(self) -> StatusResponse:
        async with self._lock:
            return self._status()

    async def reset(self, wipe_registry: bool) -> dict:
        async with self._lock:
            if wipe_registry:
                self.store.reset_all()
            else:
                self.store.reset_nodes()
            self._round = None
            self._next_id = 1
            return {"reset": "all" if wipe_registry else "nodes", "ok": True}

    # ---------- 校验 ----------

    def _validate_request(self, request: RoundRequest) -> None:
        self.store.require_node(request.target_node)
        digests = [layer.digest for layer in request.layers]
        if len(set(digests)) != len(digests):
            raise PreheatError("layers 中存在重复 digest")
        for layer in request.layers:
            actual_size = self.store.registry_layer_size(layer.digest)
            if actual_size is None:
                raise PreheatError(
                    f"层 {layer.digest[:12]}… 在仓库中不存在，请先通过样例初始化或上传 blob"
                )
            if actual_size != layer.size:
                raise PreheatError(
                    f"层 {layer.digest[:12]}… 字节数不符: 请求声明 {layer.size}，仓库实际 {actual_size}"
                )
        if request.mode == "gzip":
            # gzip 仅用于「单层仓库直发」：层先到达目标这一跳由仓库直送
            if len(request.layers) != 1:
                raise PreheatError(
                    "gzip 模式只支持单层仓库直发：layers 必须恰好包含 1 个层"
                )
            if request.direction == "node_to_node":
                raise PreheatError(
                    "gzip 模式只支持仓库直发；direction=node_to_node 时仓库不能发送"
                )

    def _initial_caps(self, request: RoundRequest) -> dict[str, int]:
        caps = {REGISTRY: request.caps[REGISTRY]}
        for node_id in self.store.node_ids:
            caps[node_id] = request.caps.get(node_id, 0)
        return caps

    # ---------- 规划 + 执行 ----------

    def _run_attempt(self, state: RoundState, interrupt: InterruptSpec | None) -> RoundResponse:
        request = state.request
        if request.mode == "gzip":
            return self._run_gzip_attempt(state, interrupt)

        sizes = {layer.digest: layer.size for layer in request.layers}
        holders = self._snapshot_holders()
        remaining = {k: state.caps[k] - state.sent.get(k, 0) for k in state.caps}

        try:
            blocked = (
                frozenset(tuple(link) for link in request.blocked_links)
                if request.blocked_links
                else frozenset()
            )
            plan = plan_round(
                layers=request.layers,
                target_node=request.target_node,
                node_ids=self.store.node_ids,
                holders=holders,
                remaining_caps=remaining,
                sizes=sizes,
                direction=request.direction,
                blocked_links=blocked,
            )
        except Infeasible as exc:
            state.status = "infeasible"
            state.last_note = exc.reason
            # 无解：本次不传任何文件
            return self._response(state, plan=[], feasible=False, note=exc.reason)

        attempt_no = len(state.attempts) + 1
        transfers_log: list[dict] = []
        interrupted_record: dict | None = None
        attempt_status = "completed"

        for index, transfer in enumerate(plan):
            fail_after = None
            if interrupt is not None and interrupt.matches(
                index, transfer.source, transfer.destination
            ):
                fail_after = interrupt.fail_after_bytes

            result = self.store.transfer(
                source=transfer.source,
                destination=transfer.destination,
                digest=transfer.digest,
                size=transfer.size,
                fail_after=fail_after,
            )
            # 已发出的字节照计（包括断流时的半成品字节）
            state.sent[transfer.source] = state.sent.get(transfer.source, 0) + result.bytes_sent
            record = {
                "index": index,
                "source": transfer.source,
                "destination": transfer.destination,
                "digest": transfer.digest,
                "size": transfer.size,
                "bytes_sent": result.bytes_sent,
                "status": "interrupted" if result.interrupted else "completed",
            }
            transfers_log.append(record)

            if result.interrupted:
                attempt_status = "interrupted"
                interrupted_record = record
                break

        state.attempts.append(
            AttemptReport(
                attempt=attempt_no,
                status=attempt_status,
                transfers=transfers_log,
                interrupted_transfer=interrupted_record,
            )
        )

        if attempt_status == "interrupted":
            state.status = "interrupted"
            note = (
                f"第 {attempt_no} 次尝试在传输 {interrupted_record['source']} -> "
                f"{interrupted_record['destination']} 发出 {interrupted_record['bytes_sent']} "
                f"字节后中断，半成品已丢弃；可调用 /retry 按剩余额度重新规划"
            )
            state.last_note = note
            return self._response(state, plan=plan, feasible=False, note=note)

        state.status = "completed"
        state.active = False
        state.last_note = None
        return self._response(state, plan=plan, feasible=True)

    # ---------- gzip 单层仓库直发 ----------

    def _run_gzip_attempt(
        self, state: RoundState, interrupt: InterruptSpec | None
    ) -> RoundResponse:
        """单层仓库直发：发前计量 -> 完整 gzip 长度核对三项上限 -> 发送 -> 接收端还原。

        * 发送余额：``state.caps[registry] - state.sent[registry]``（本轮剩余，累计扣减）；
        * 读取上限：``max_registry_read_bytes``，**每次尝试**独立计量；
        * 暂存上限：``max_staged_bytes``，**每次尝试**独立计量（同一尝试内取峰值）。

        任何一项不足都判定无解、本次不发。发前计量读出的原文件字节照实计入本次尝试的读取消耗，
        但不扣发送余额（发送余额只按 gzip 实发字节扣）。重试沿用原模式与本轮剩余发送余额。
        """
        request = state.request
        layer = request.layers[0]
        target = request.target_node
        attempt_no = len(state.attempts) + 1

        remaining_send = state.caps[REGISTRY] - state.sent.get(REGISTRY, 0)
        read_limit = request.max_registry_read_bytes
        staging_limit = request.max_staged_bytes

        attempt_read = 0
        attempt_staging_peak = 0
        gzip_records: list[dict] = []

        # 幂等：目标已持有完整且校验通过的层，不读仓库、不发、不扣账
        already = self.store.has_valid_layer(target, layer.digest, layer.size)

        def infeasible(reason: str, *, wire_size: int | None = None) -> RoundResponse:
            record = {
                "attempt": attempt_no,
                "stage": "precheck",
                "digest": layer.digest,
                "mode": None,
                "wire_size": wire_size,
                "registry_read_bytes": attempt_read,
                "staging_peak_bytes": attempt_staging_peak,
                "wire_bytes_sent": 0,
                "status": "infeasible",
                "reason": reason,
            }
            gzip_records.append(record)
            state.gzip_records.append(record)
            state.attempts.append(
                AttemptReport(
                    attempt=attempt_no,
                    status="infeasible",
                    transfers=[],
                    mode="gzip",
                    gzip_attempts=gzip_records,
                    registry_read_bytes=attempt_read,
                    staging_peak_bytes=attempt_staging_peak,
                )
            )
            state.status = "infeasible"
            state.last_note = reason
            state.active = True  # 无解不发，可放宽额度或条件后重试
            return self._response(state, plan=[], feasible=False, note=reason)

        if already:
            sizing = GzipSizing(mode="staged")
        else:
            # 1) 发前计量：读出整份原层并确定性压缩，确定完整 gzip 长度。
            #    measure_and_stage 同时负责核对「读取上限」与「暂存上限」，
            #    并决定只能暂存发送（读一遍）还是必须流式重读（读两遍）。
            try:
                sizing = measure_and_stage(
                    self.store._blob_path(REGISTRY, layer.digest),
                    layer.size,
                    read_limit,
                    staging_limit,
                )
            except GzipInfeasible as exc:
                attempt_read = exc.bytes_read
                attempt_staging_peak = exc.staging_peak
                return infeasible(exc.reason, wire_size=exc.wire_size)

            attempt_read = sizing.bytes_read
            attempt_staging_peak = sizing.staging_peak

            # 2) 发前按完整 gzip 长度核对本轮剩余发送余额；额度内发不完就不发
            if remaining_send < sizing.wire_size:
                return infeasible(
                    f"发送余额 {remaining_send} 字节不足以发出完整 gzip 正文 "
                    f"{sizing.wire_size} 字节（gzip 实发字节扣账），本次不发",
                    wire_size=sizing.wire_size,
                )

        # 3) 发送（按 gzip 线格式字节扣账）
        fail_after = None
        if interrupt is not None and interrupt.matches(0, REGISTRY, target):
            fail_after = interrupt.fail_after_bytes

        result, wire_sha = self.store.gzip_transfer(
            destination=target,
            digest=layer.digest,
            size=layer.size,
            fail_after=fail_after,
            premeasured=None if already else sizing,
        )
        state.sent[REGISTRY] = state.sent.get(REGISTRY, 0) + result.wire_bytes_sent
        # 流式模式下发送时重读原文件，也计入本次尝试的读取消耗
        attempt_read += result.raw_bytes_read

        plan: list[PlanTransferView] = []
        if not already:
            plan.append(
                PlanTransferView(
                    index=0,
                    source=REGISTRY,
                    destination=target,
                    digest=layer.digest,
                    size=layer.size,
                    mode="gzip",
                    wire_size=sizing.wire_size,
                    staging_peak=attempt_staging_peak,
                    read_bytes=attempt_read,
                    note=result.mode,
                )
            )

        transfer_record = {
            "index": 0,
            "source": REGISTRY,
            "destination": target,
            "digest": layer.digest,
            "size": layer.size,
            "bytes_sent": result.wire_bytes_sent,
            "status": "interrupted" if result.interrupted else "completed",
            "mode": "gzip",
        }
        gzip_record = {
            "attempt": attempt_no,
            "stage": "send",
            "digest": layer.digest,
            "mode": result.mode if not already else "skipped",
            "wire_size": sizing.wire_size if not already else 0,
            "registry_read_bytes": attempt_read,
            "staging_peak_bytes": attempt_staging_peak,
            "wire_bytes_sent": result.wire_bytes_sent,
            "wire_sha256": wire_sha,
            "status": "interrupted" if result.interrupted else "completed",
            "reason": None,
        }
        gzip_records.append(gzip_record)
        state.gzip_records.append(gzip_record)

        attempt_status = "interrupted" if result.interrupted else "completed"
        state.attempts.append(
            AttemptReport(
                attempt=attempt_no,
                status=attempt_status,
                transfers=[transfer_record] if not already else [],
                interrupted_transfer=gzip_record if result.interrupted else None,
                mode="gzip",
                gzip_attempts=gzip_records,
                registry_read_bytes=attempt_read,
                staging_peak_bytes=attempt_staging_peak,
            )
        )

        if result.interrupted:
            state.status = "interrupted"
            note = (
                f"第 {attempt_no} 次尝试在 gzip 直发 {REGISTRY} -> {target} 写出 "
                f"{result.wire_bytes_sent} 字节线格式后断流，接收端半成品已丢弃；"
                f"实读仓库 {attempt_read} 字节、暂存峰值 {attempt_staging_peak} 字节；"
                "可调用 /retry 沿用 gzip 模式与本轮剩余额度重试"
            )
            state.last_note = note
            return self._response(state, plan=plan, feasible=False, note=note)

        state.status = "completed"
        state.active = False
        state.last_note = None
        return self._response(state, plan=plan, feasible=True)

    # ---------- 快照与状态汇总 ----------

    def _snapshot_holders(self) -> dict[str, frozenset[str]]:
        holders: dict[str, frozenset[str]] = {
            REGISTRY: frozenset(self.store.list_validated(REGISTRY))
        }
        for node_id in self.store.node_ids:
            holders[node_id] = frozenset(self.store.list_validated(node_id))
        return holders

    def _node_layers(self, node_id: str, layers: list[LayerSpec]) -> list[LayerInfo]:
        infos: list[LayerInfo] = []
        for layer in layers:
            ok, reason = self.store.verify_blob(node_id, layer.digest, layer.size)
            infos.append(
                LayerInfo(
                    digest=layer.digest,
                    size=layer.size,
                    present=ok,
                    missing_reason=None if ok else reason,
                )
            )
        return infos

    def _missing_at_target(self, state: RoundState) -> list[str]:
        return [
            layer.digest
            for layer in state.request.layers
            if not self.store.has_valid_layer(
                state.request.target_node, layer.digest, layer.size
            )
        ]

    def _node_statuses(self, state: RoundState) -> list[NodeStatus]:
        result: list[NodeStatus] = []
        for node_id in self.store.node_ids:
            infos = self._node_layers(node_id, state.request.layers)
            ready = all(info.present for info in infos)
            result.append(
                NodeStatus(
                    node_id=node_id,
                    ready=ready,
                    layers=infos,
                    sent_bytes=state.sent.get(node_id, 0),
                    remaining_cap=state.caps[node_id] - state.sent.get(node_id, 0),
                )
            )
        return result

    def _source_usage(self, state: RoundState) -> dict[str, SourceUsage]:
        return {
            source: SourceUsage(
                cap=state.caps[source],
                sent=state.sent.get(source, 0),
                remaining=state.caps[source] - state.sent.get(source, 0),
            )
            for source in state.caps
        }

    def _response(
        self,
        state: RoundState,
        plan: list[PlannedTransfer | PlanTransferView],
        feasible: bool,
        note: str | None = None,
    ) -> RoundResponse:
        plan_views: list[PlanTransferView] = []
        for i, t in enumerate(plan):
            if isinstance(t, PlanTransferView):
                plan_views.append(t.model_copy(update={"index": i}))
            else:
                plan_views.append(
                    PlanTransferView(
                        index=i,
                        source=t.source,
                        destination=t.destination,
                        digest=t.digest,
                        size=t.size,
                    )
                )
        return RoundResponse(
            round_id=state.round_id,
            feasible=feasible,
            status=state.status,
            target_node=state.request.target_node,
            missing_layers=self._missing_at_target(state),
            plan=plan_views,
            attempts=list(state.attempts),
            nodes=self._node_statuses(state),
            sources=self._source_usage(state),
            mode=state.request.mode,
            gzip_attempts=list(state.gzip_records),
            note=note,
        )

    def _status(self) -> StatusResponse:
        if self._round is None:
            return StatusResponse(
                round_id=None,
                active=False,
                target_node=None,
                direction=None,
                layers=[],
                feasible=None,
                status=None,
                nodes=[],
                sources={},
                attempts=[],
            )
        state = self._round
        return StatusResponse(
            round_id=state.round_id,
            active=state.active,
            target_node=state.request.target_node,
            direction=state.request.direction,
            layers=state.request.layers,
            feasible=(state.status == "completed"),
            status=state.status,
            nodes=self._node_statuses(state),
            sources=self._source_usage(state),
            attempts=list(state.attempts),
            mode=state.request.mode,
            max_registry_read_bytes=state.request.max_registry_read_bytes,
            max_staged_bytes=state.request.max_staged_bytes,
            gzip_attempts=list(state.gzip_records),
        )
