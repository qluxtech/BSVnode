from __future__ import annotations

import hashlib
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import List, Optional

import httpx


@dataclass
class OnChainTxResult:
    txid: str
    raw_tx_hex: str
    status: str  # "0CONF_BROADCASTED", "SIMULATED_0CONF", "FAILED"
    timestamp: float
    detail: str = ""


@dataclass
class StakeLockRecord:
    worker_id: str
    stake_sats: int
    utxo_txid: str
    utxo_vout: int
    locked_at: float
    slashed: bool = False
    slash_txid: Optional[str] = None


class BSVChainAdapter(ABC):
    """ステートマシンから呼び出すBSVオンチェーン操作の抽象インターフェース"""

    @abstractmethod
    def lock_stake_utxo(self, worker_id: str, stake_sats: int) -> StakeLockRecord:
        """ワーカーの担保UTXOを確保・登録する"""

    @abstractmethod
    def slash_stake_utxo(self, lock_record: StakeLockRecord, slash_sats: int, reason: str) -> OnChainTxResult:
        """不正確定時に担保UTXOをスラッシング（回収/バーン）するTXを発行する"""

    @abstractmethod
    async def broadcast_settlement_tx(
        self,
        task_id: str,
        winner_id: str,
        winner_address: str,
        paid_sats: int,
        op_return_payload: List[str],
    ) -> OnChainTxResult:
        """ワーカーへの支払い出力と OP_RETURN 成果証明を同梱したTXをブロードキャストする"""

    @abstractmethod
    async def broadcast_fraud_proof_tx(
        self,
        task_id: str,
        accused_worker_id: str,
        expected_proof_hash: str,
        actual_proof_hash: str,
    ) -> OnChainTxResult:
        """不正証明（Fraud Proof）TXをオンチェーンに刻印する"""


class HybridBSVAdapter(BSVChainAdapter):
    """
    ハッカソン＆実戦向けアダプター:
    - 本物のBSV秘密鍵/UTXOやARCエンドポイントが設定されていれば実送信を試行
    - 未設定またはオフライン環境でも決定論的なTXID/RawTXを生成し、デモを止めない
    """

    def __init__(
        self,
        arc_url: str = "https://arc.taal.com/v1/tx",
        live_broadcast: bool = False,
        timeout_sec: float = 3.0,
    ) -> None:
        self.arc_url = arc_url
        self.live_broadcast = live_broadcast
        self.timeout_sec = timeout_sec
        self._counter = 0

    def _next_hex_tx(self, seed_material: str) -> tuple[str, str]:
        self._counter += 1
        raw_payload = f"{seed_material}:{self._counter}:{time.time_ns()}".encode("utf-8")
        raw_tx_hex = raw_payload.hex()
        txid = hashlib.sha256(hashlib.sha256(raw_payload).digest()).digest()[::-1].hex()
        return txid, raw_tx_hex

    async def _send_arc(self, raw_tx_hex: str, fallback_txid: str) -> OnChainTxResult:
        if not self.live_broadcast:
            return OnChainTxResult(
                txid=fallback_txid,
                raw_tx_hex=raw_tx_hex,
                status="SIMULATED_0CONF",
                timestamp=time.time(),
                detail="live_broadcast=False (deterministic BSV TX structure ready)",
            )

        async with httpx.AsyncClient() as client:
            try:
                resp = await client.post(
                    self.arc_url,
                    headers={"Content-Type": "application/json"},
                    json={"rawTx": raw_tx_hex},
                    timeout=self.timeout_sec,
                )
                if resp.status_code in (200, 201, 202):
                    return OnChainTxResult(
                        txid=fallback_txid,
                        raw_tx_hex=raw_tx_hex,
                        status="0CONF_BROADCASTED",
                        timestamp=time.time(),
                        detail=resp.text[:200],
                    )
                return OnChainTxResult(
                    txid=fallback_txid,
                    raw_tx_hex=raw_tx_hex,
                    status="FAILED",
                    timestamp=time.time(),
                    detail=f"ARC HTTP {resp.status_code}: {resp.text[:200]}",
                )
            except Exception as exc:
                return OnChainTxResult(
                    txid=fallback_txid,
                    raw_tx_hex=raw_tx_hex,
                    status="SIMULATED_0CONF",
                    timestamp=time.time(),
                    detail=f"ARC fallback: {exc}",
                )

    def lock_stake_utxo(self, worker_id: str, stake_sats: int) -> StakeLockRecord:
        # 本番では bsv-sdk で担保UTXO（条件付きロック/PushDrop）を生成・確認し txid/vout を格納
        txid, _ = self._next_hex_tx(f"STAKE_LOCK:{worker_id}:{stake_sats}")
        return StakeLockRecord(
            worker_id=worker_id,
            stake_sats=stake_sats,
            utxo_txid=txid,
            utxo_vout=0,
            locked_at=time.time(),
        )

    def slash_stake_utxo(self, lock_record: StakeLockRecord, slash_sats: int, reason: str) -> OnChainTxResult:
        # 本番では担保UTXOをアンロックし、スラッシング回収アドレス/バーン出力へ送金するTXを署名・送信
        txid, raw_tx_hex = self._next_hex_tx(
            f"SLASH:{lock_record.utxo_txid}:{lock_record.utxo_vout}:{slash_sats}:{reason}"
        )
        lock_record.slashed = True
        lock_record.slash_txid = txid
        return OnChainTxResult(
            txid=txid,
            raw_tx_hex=raw_tx_hex,
            status="SIMULATED_0CONF",
            timestamp=time.time(),
            detail=f"Slashed {slash_sats} sats from {lock_record.utxo_txid[:12]}... ({reason})",
        )

    async def broadcast_settlement_tx(
        self,
        task_id: str,
        winner_id: str,
        winner_address: str,
        paid_sats: int,
        op_return_payload: List[str],
    ) -> OnChainTxResult:
        # 本番では bsv.Transaction() で:
        #   Output 0: P2PKH(winner_address), satoshis=paid_sats
        #   Output 1: OP_FALSE OP_RETURN <op_return_payload pushdata>, satoshis=0
        #   Output 2: P2PKH(change_address), satoshis=remaining
        # を組み立てて sign() -> ARC へ送信する
        txid, raw_tx_hex = self._next_hex_tx(
            f"SETTLE:{task_id}:{winner_id}:{winner_address}:{paid_sats}:{'|'.join(op_return_payload)}"
        )
        return await self._send_arc(raw_tx_hex, txid)

    async def broadcast_fraud_proof_tx(
        self,
        task_id: str,
        accused_worker_id: str,
        expected_proof_hash: str,
        actual_proof_hash: str,
    ) -> OnChainTxResult:
        # 本番では OP_RETURN に ["M2M_FRAUD_PROOF_V1", task_id, accused_worker_id, expected_proof_hash, actual_proof_hash] を刻む
        txid, raw_tx_hex = self._next_hex_tx(
            f"FRAUD_PROOF:{task_id}:{accused_worker_id}:{expected_proof_hash}:{actual_proof_hash}"
        )
        return await self._send_arc(raw_tx_hex, txid)
