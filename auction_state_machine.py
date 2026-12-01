from __future__ import annotations

import hashlib
import json
import random
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional


class TaskState(str, Enum):
    OPEN = "OPEN"
    COMMITTED = "COMMITTED"
    SETTLED_OPTIMISTIC = "SETTLED_OPTIMISTIC"
    VERIFIED = "VERIFIED"
    CHALLENGED = "CHALLENGED"


def sha256_hex(data: str) -> str:
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def compute_commit_hash(worker_id: str, price_sats: int, result_hash: str, nonce: str) -> str:
    """フロントランニングを防ぐための秘匿コミットハッシュ"""
    canonical = f"{worker_id}:{price_sats}:{result_hash}:{nonce}"
    return sha256_hex(canonical)


def compute_proof_hash(task_id: str, input_payload: str, result_payload: str, worker_id: str) -> str:
    """実行結果の真正性を担保する成果ハッシュ"""
    canonical = json.dumps(
        {
            "task_id": task_id,
            "input_hash": sha256_hex(input_payload),
            "result_hash": sha256_hex(result_payload),
            "worker_id": worker_id,
        },
        sort_keys=True,
    )
    return sha256_hex(canonical)


@dataclass
class WorkerAccount:
    worker_id: str
    stake_sats: int
    balance_sats: int = 0
    reputation: float = 1.0
    slashed_sats: int = 0
    banned: bool = False


@dataclass
class BidCommitment:
    worker_id: str
    commit_hash: str
    committed_at: float
    revealed_price_sats: Optional[int] = None
    revealed_result_payload: Optional[str] = None
    revealed_result_hash: Optional[str] = None
    revealed_nonce: Optional[str] = None
    latency_ms: Optional[int] = None
    revealed: bool = False


@dataclass
class SettlementReceipt:
    task_id: str
    winner_id: str
    paid_sats: int
    proof_hash: str
    op_return_payload: List[str]
    settled_at: float
    bsv_tx_status: str = "0CONF_SIMULATED"


@dataclass
class TaskAuction:
    task_id: str
    input_payload: str
    max_budget_sats: int
    spot_check_rate: float = 0.5  # デモ用に50%で抜打ち検証を発動
    slash_penalty_sats: int = 1000
    state: TaskState = TaskState.OPEN
    commits: Dict[str, BidCommitment] = field(default_factory=dict)
    winner_id: Optional[str] = None
    receipt: Optional[SettlementReceipt] = None
    audit_log: List[str] = field(default_factory=list)

    def log(self, msg: str) -> None:
        self.audit_log.append(f"[{self.state.value}] {msg}")


class AutonomousAuctionEngine:
    def __init__(self, seed: int = 42) -> None:
        self.rng = random.Random(seed)
        self.workers: Dict[str, WorkerAccount] = {}
        self.tasks: Dict[str, TaskAuction] = {}

    def register_worker(self, worker_id: str, stake_sats: int) -> WorkerAccount:
        acc = WorkerAccount(worker_id=worker_id, stake_sats=stake_sats)
        self.workers[worker_id] = acc
        return acc

    def create_task(
        self,
        task_id: str,
        input_payload: str,
        max_budget_sats: int,
        spot_check_rate: float = 0.5,
        slash_penalty_sats: int = 1000,
    ) -> TaskAuction:
        task = TaskAuction(
            task_id=task_id,
            input_payload=input_payload,
            max_budget_sats=max_budget_sats,
            spot_check_rate=spot_check_rate,
            slash_penalty_sats=slash_penalty_sats,
        )
        task.log(f"Task created (budget={max_budget_sats} sats)")
        self.tasks[task_id] = task
        return task

    def commit_bid(self, task_id: str, worker_id: str, commit_hash: str) -> None:
        task = self.tasks[task_id]
        worker = self.workers[worker_id]
        if task.state != TaskState.OPEN:
            raise RuntimeError(f"Task {task_id} is not OPEN")
        if worker.banned:
            raise PermissionError(f"Worker {worker_id} is banned due to fraud")
        if worker.stake_sats < task.slash_penalty_sats:
            raise ValueError(f"Worker {worker_id} lacks sufficient stake")

        task.commits[worker_id] = BidCommitment(
            worker_id=worker_id,
            commit_hash=commit_hash,
            committed_at=time.time(),
        )
        task.log(f"Commit accepted from {worker_id}: {commit_hash[:12]}...")

    def close_commits(self, task_id: str) -> None:
        task = self.tasks[task_id]
        if task.state != TaskState.OPEN:
            raise RuntimeError(f"Cannot close commits in state {task.state}")
        task.state = TaskState.COMMITTED
        task.log(f"Commit phase closed ({len(task.commits)} bids)")

    def reveal_bid(
        self,
        task_id: str,
        worker_id: str,
        price_sats: int,
        result_payload: str,
        nonce: str,
        latency_ms: int,
    ) -> bool:
        task = self.tasks[task_id]
        if task.state != TaskState.COMMITTED:
            raise RuntimeError(f"Task {task_id} is not in COMMITTED state")
        commit = task.commits.get(worker_id)
        if not commit:
            return False

        result_hash = sha256_hex(result_payload)
        expected_hash = compute_commit_hash(worker_id, price_sats, result_hash, nonce)

        if expected_hash != commit.commit_hash:
            self._slash_worker(worker_id, task.slash_penalty_sats, task, "Commit-Reveal hash mismatch")
            return False

        commit.revealed_price_sats = price_sats
        commit.revealed_result_payload = result_payload
        commit.revealed_result_hash = result_hash
        commit.revealed_nonce = nonce
        commit.latency_ms = latency_ms
        commit.revealed = True
        task.log(f"Reveal valid from {worker_id}: price={price_sats} sats, latency={latency_ms}ms")
        return True

    def settle_optimistic(self, task_id: str) -> Optional[SettlementReceipt]:
        """コミットしたのに未公開のワーカーを罰則処理し、最良入札へ0-conf楽観決済"""
        task = self.tasks[task_id]
        if task.state != TaskState.COMMITTED:
            raise RuntimeError(f"Task {task_id} is not in COMMITTED state")

        valid_bids: List[BidCommitment] = []
        for worker_id, commit in task.commits.items():
            if not commit.revealed or commit.revealed_price_sats is None:
                self._slash_worker(
                    worker_id,
                    task.slash_penalty_sats,
                    task,
                    "Failed to reveal committed bid (anti- griefing)",
                )
                continue
            if commit.revealed_price_sats > task.max_budget_sats:
                task.log(f"Bid from {worker_id} exceeds budget ({commit.revealed_price_sats} > {task.max_budget_sats})")
                continue
            valid_bids.append(commit)

        if not valid_bids:
            task.log("No valid bids within budget")
            return None

        # スコア算出: 低価格・低レイテンシ・高レピュテーションが有利
        def score(b: BidCommitment) -> float:
            w = self.workers[b.worker_id]
            latency_penalty = (b.latency_ms or 100) / 50.0
            return (b.revealed_price_sats or 0) + latency_penalty - (w.reputation * 20.0)

        winner_bid = min(valid_bids, key=score)
        winner_acc = self.workers[winner_bid.worker_id]

        assert winner_bid.revealed_result_payload is not None
        proof_hash = compute_proof_hash(
            task_id=task.task_id,
            input_payload=task.input_payload,
            result_payload=winner_bid.revealed_result_payload,
            worker_id=winner_bid.worker_id,
        )

        # BSV OP_RETURN 刻印用ペイロード構造（プロトコルタグ + タスクID + 成果ハッシュ）
        op_return_payload = [
            "M2M_PROOF_V1",
            task.task_id,
            winner_bid.worker_id,
            proof_hash,
        ]

        # 楽観的決済（0-conf相当で即時報酬反映）
        paid = winner_bid.revealed_price_sats or 0
        winner_acc.balance_sats += paid
        task.winner_id = winner_bid.worker_id
        task.state = TaskState.SETTLED_OPTIMISTIC

        receipt = SettlementReceipt(
            task_id=task.task_id,
            winner_id=winner_bid.worker_id,
            paid_sats=paid,
            proof_hash=proof_hash,
            op_return_payload=op_return_payload,
            settled_at=time.time(),
        )
        task.receipt = receipt
        task.log(f"Optimistic settlement -> winner={winner_bid.worker_id}, paid={paid} sats, proof={proof_hash[:12]}...")
        return receipt

    def run_spot_check_audit(self, task_id: str, reference_result_payload: str, force_audit: bool = False) -> TaskState:
        """
        抜打ち検証（Optimistic Verification）:
        独立検証器が算出した正当な結果（reference_result_payload）と勝者の成果ハッシュを照合する。
        """
        task = self.tasks[task_id]
        if task.state != TaskState.SETTLED_OPTIMISTIC or not task.receipt or not task.winner_id:
            return task.state

        triggered = force_audit or (self.rng.random() < task.spot_check_rate)
        if not triggered:
            task.state = TaskState.VERIFIED
            task.log("Spot-check skipped by random sampling -> marked VERIFIED")
            return task.state

        expected_proof = compute_proof_hash(
            task_id=task.task_id,
            input_payload=task.input_payload,
            result_payload=reference_result_payload,
            worker_id=task.winner_id,
        )

        if task.receipt.proof_hash == expected_proof:
            self.workers[task.winner_id].reputation = min(5.0, self.workers[task.winner_id].reputation + 0.25)
            task.state = TaskState.VERIFIED
            task.log("Spot-check PASSED: proof_hash matches independent verifier")
        else:
            # 不正検知（Fraud Proof 発動）: 支払済み報酬の巻き戻し相当＋担保没収＋BAN
            winner_acc = self.workers[task.winner_id]
            winner_acc.balance_sats = max(0, winner_acc.balance_sats - task.receipt.paid_sats)
            self._slash_worker(
                task.winner_id,
                task.slash_penalty_sats,
                task,
                f"FRAUD DETECTED: proof_hash mismatch (got {task.receipt.proof_hash[:12]}..., expected {expected_proof[:12]}...)",
            )
            task.state = TaskState.CHALLENGED

        return task.state

    def _slash_worker(self, worker_id: str, penalty_sats: int, task: TaskAuction, reason: str) -> None:
        acc = self.workers[worker_id]
        slashed = min(acc.stake_sats, penalty_sats)
        acc.stake_sats -= slashed
        acc.slashed_sats += slashed
        acc.reputation = 0.0
        acc.banned = True
        task.log(f"SLASHED {worker_id}: -{slashed} sats stake, BANNED | reason={reason}")


def demo() -> None:
    engine = AutonomousAuctionEngine(seed=7)

    # ワーカー登録（十分な担保ステークを設定）
    engine.register_worker("worker_fast_honest", stake_sats=5000)
    engine.register_worker("worker_cheater_liar", stake_sats=5000)
    engine.register_worker("worker_non_revealer", stake_sats=5000)

    input_data = "sensor_stream_window_001: calc_anomaly_score"
    true_result = '{"anomaly_score": 0.12, "status": "NOMINAL"}'
    fake_result = '{"anomaly_score": 0.99, "status": "FALSE_ALARM_INJECTION"}'

    # --- ケース1: 嘘つきワーカーが最安入札で勝ったが、抜打ち検証で即バレてスラッシングされるケース ---
    t1 = engine.create_task("task_001", input_data, max_budget_sats=1000, spot_check_rate=1.0)

    c_honest = compute_commit_hash("worker_fast_honest", 400, sha256_hex(true_result), "nonce_h1")
    c_liar = compute_commit_hash("worker_cheater_liar", 150, sha256_hex(fake_result), "nonce_l1")
    c_ghost = compute_commit_hash("worker_non_revealer", 100, sha256_hex(true_result), "nonce_g1")

    engine.commit_bid("task_001", "worker_fast_honest", c_honest)
    engine.commit_bid("task_001", "worker_cheater_liar", c_liar)
    engine.commit_bid("task_001", "worker_non_revealer", c_ghost)
    engine.close_commits("task_001")

    # worker_non_revealer は reveal しない（コミット妨害）
    engine.reveal_bid("task_001", "worker_fast_honest", 400, true_result, "nonce_h1", latency_ms=25)
    engine.reveal_bid("task_001", "worker_cheater_liar", 150, fake_result, "nonce_l1", latency_ms=20)

    receipt_1 = engine.settle_optimistic("task_001")
    print("Receipt 1:", receipt_1)

    engine.run_spot_check_audit("task_001", reference_result_payload=true_result, force_audit=True)
    print("\n--- Task 001 Audit Log ---")
    for line in t1.audit_log:
        print(line)

    # --- ケース2: 粛清後、正規ワーカーがクリーンな入札で完遂するケース ---
    t2 = engine.create_task("task_002", input_data, max_budget_sats=1000, spot_check_rate=1.0)
    c_honest_2 = compute_commit_hash("worker_fast_honest", 350, sha256_hex(true_result), "nonce_h2")
    engine.commit_bid("task_002", "worker_fast_honest", c_honest_2)
    engine.close_commits("task_002")
    engine.reveal_bid("task_002", "worker_fast_honest", 350, true_result, "nonce_h2", latency_ms=22)

    receipt_2 = engine.settle_optimistic("task_002")
    engine.run_spot_check_audit("task_002", reference_result_payload=true_result, force_audit=True)
    print("\n--- Task 002 Audit Log ---")
    for line in t2.audit_log:
        print(line)

    print("\n--- Final Worker States ---")
    for w_id, acc in engine.workers.items():
        print(w_id, acc)


if __name__ == "__main__":
    demo()
