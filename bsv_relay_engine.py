from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import httpx

try:
    from bsv import (  # type: ignore
        P2PKH,
        PrivateKey,
        Script,
        Transaction,
        TransactionInput,
        TransactionOutput,
    )
    HAS_BSV_SDK = True
except ImportError:
    HAS_BSV_SDK = False


@dataclass
class TrackedUTXO:
    """UTXOチェーンで追跡する未決済出力"""
    txid: str
    vout: int
    satoshis: int
    owner_address: str
    source_raw_hex: Optional[str] = None
    spent: bool = False
    step_label: str = "ROOT"


@dataclass
class RelaySettlementResult:
    step_id: str
    winner_id: str
    paid_sats: int
    fee_sats: int
    txid: str
    raw_tx_hex: str
    op_return_items: List[str]
    next_relay_utxo: Optional[TrackedUTXO]
    mode: str  # "BSV_SDK_SIGNED" | "FALLBACK_HEX"


class UTXORelayManager:
    """
    残余予算UTXOをサブタスク間でバトンリレーする台帳。
    Step N の残余出力（change=True）を Step N+1 の入力UTXOとして自動引き継ぎする。
    """

    def __init__(self, initial_utxo: TrackedUTXO) -> None:
        self.utxos: Dict[str, TrackedUTXO] = {}
        self.active_key: Optional[str] = None
        self.register_utxo(initial_utxo, set_active=True)

    @staticmethod
    def _key(txid: str, vout: int) -> str:
        return f"{txid}:{vout}"

    def register_utxo(self, utxo: TrackedUTXO, set_active: bool = False) -> None:
        k = self._key(utxo.txid, utxo.vout)
        self.utxos[k] = utxo
        if set_active and not utxo.spent:
            self.active_key = k

    def get_active_utxo(self) -> TrackedUTXO:
        if self.active_key and self.active_key in self.utxos:
            utxo = self.utxos[self.active_key]
            if not utxo.spent and utxo.satoshis > 0:
                return utxo
        for utxo in self.utxos.values():
            if not utxo.spent and utxo.satoshis > 0:
                self.active_key = self._key(utxo.txid, utxo.vout)
                return utxo
        raise RuntimeError("No unspent relay UTXO with positive balance available")

    def consume_and_chain(
        self,
        spent_utxo: TrackedUTXO,
        new_txid: str,
        raw_tx_hex: str,
        change_sats: int,
        change_vout: int = 2,
        step_label: str = "RELAY",
    ) -> Optional[TrackedUTXO]:
        spent_utxo.spent = True
        if change_sats <= 0:
            self.active_key = None
            return None

        next_utxo = TrackedUTXO(
            txid=new_txid,
            vout=change_vout,
            satoshis=change_sats,
            owner_address=spent_utxo.owner_address,
            source_raw_hex=raw_tx_hex,
            spent=False,
            step_label=step_label,
        )
        self.register_utxo(next_utxo, set_active=True)
        return next_utxo


class LiveBSVSdkAdapter:
    """
    bsv-sdk (Python) を用いた本物のトランザクション構築・署名・ARCブロードキャスト。
    Output 0: 勝者ワーカー宛て P2PKH 支払い
    Output 1: OP_FALSE OP_RETURN 成果証明データ刻印
    Output 2: 親エージェント宛て 残余予算UTXO（次ステップへバトンリレー）
    """

    def __init__(
        self,
        payer_wif: Optional[str] = None,
        arc_url: str = "https://arc.taal.com/v1/tx",
        live_broadcast: bool = False,
        sats_per_kb: int = 100,
    ) -> None:
        self.payer_wif = payer_wif
        self.arc_url = arc_url
        self.live_broadcast = live_broadcast
        self.sats_per_kb = sats_per_kb
        self._priv_key = PrivateKey(payer_wif) if (HAS_BSV_SDK and payer_wif) else None
        self._seq = 0

    def _build_op_return_locking_script(self, items: List[str]) -> Any:
        if not HAS_BSV_SDK:
            return None
        # OP_FALSE OP_RETURN <hex pushdata items>
        asm_parts = ["OP_FALSE", "OP_RETURN"] + [item.encode("utf-8").hex() for item in items]
        return Script.from_asm(" ".join(asm_parts))

    def build_and_sign_relay_tx(
        self,
        step_id: str,
        winner_id: str,
        winner_address: str,
        paid_sats: int,
        op_return_items: List[str],
        relay_manager: UTXORelayManager,
    ) -> RelaySettlementResult:
        input_utxo = relay_manager.get_active_utxo()
        if input_utxo.satoshis < paid_sats + 50:
            raise ValueError(f"Insufficient UTXO balance: {input_utxo.satoshis} < {paid_sats} + fee")

        if HAS_BSV_SDK and self._priv_key and input_utxo.source_raw_hex:
            source_tx = Transaction.from_hex(input_utxo.source_raw_hex)
            tx_input = TransactionInput(
                source_transaction=source_tx,
                source_txid=input_utxo.txid,
                source_output_index=input_utxo.vout,
                unlocking_script_template=P2PKH().unlock(self._priv_key),
            )
            out_winner = TransactionOutput(
                locking_script=P2PKH().lock(winner_address),
                satoshis=paid_sats,
            )
            out_op_return = TransactionOutput(
                locking_script=self._build_op_return_locking_script(op_return_items),
                satoshis=0,
            )
            out_change = TransactionOutput(
                locking_script=P2PKH().lock(input_utxo.owner_address),
                change=True,
            )
            tx = Transaction([tx_input], [out_winner, out_op_return, out_change])
            tx.fee(self.sats_per_kb)
            tx.sign()

            raw_hex = tx.hex()
            txid = tx.txid()
            # 残余出力（Output 2）のSatoshisを算出
            actual_change = max(0, input_utxo.satoshis - paid_sats - int(tx.get_fee() if hasattr(tx, "get_fee") else 25))
            fee_used = max(1, input_utxo.satoshis - paid_sats - actual_change)

            next_utxo = relay_manager.consume_and_chain(
                spent_utxo=input_utxo,
                new_txid=txid,
                raw_tx_hex=raw_hex,
                change_sats=actual_change,
                change_vout=2,
                step_label=f"AFTER_{step_id}",
            )
            return RelaySettlementResult(
                step_id=step_id,
                winner_id=winner_id,
                paid_sats=paid_sats,
                fee_sats=fee_used,
                txid=txid,
                raw_tx_hex=raw_hex,
                op_return_items=op_return_items,
                next_relay_utxo=next_utxo,
                mode="BSV_SDK_SIGNED",
            )

        # SDK未導入またはデモUTXO（source_raw_hexなし）時の決定論的フォールバック
        self._seq += 1
        fee_used = 25
        change_sats = max(0, input_utxo.satoshis - paid_sats - fee_used)
        seed = f"{input_utxo.txid}:{input_utxo.vout}:{step_id}:{winner_id}:{paid_sats}:{self._seq}".encode("utf-8")
        raw_hex = seed.hex()
        txid = hashlib.sha256(hashlib.sha256(seed).digest()).digest()[::-1].hex()

        next_utxo = relay_manager.consume_and_chain(
            spent_utxo=input_utxo,
            new_txid=txid,
            raw_tx_hex=raw_hex,
            change_sats=change_sats,
            change_vout=2,
            step_label=f"AFTER_{step_id}",
        )
        return RelaySettlementResult(
            step_id=step_id,
            winner_id=winner_id,
            paid_sats=paid_sats,
            fee_sats=fee_used,
            txid=txid,
            raw_tx_hex=raw_hex,
            op_return_items=op_return_items,
            next_relay_utxo=next_utxo,
            mode="FALLBACK_HEX",
        )

    async def broadcast_raw_tx(self, raw_tx_hex: str, fallback_txid: str) -> Dict[str, Any]:
        if not self.live_broadcast:
            return {"broadcasted": False, "status": "SIMULATED_0CONF", "txid": fallback_txid}
        async with httpx.AsyncClient() as client:
            resp = await client.post(
                self.arc_url,
                headers={"Content-Type": "application/json"},
                json={"rawTx": raw_hex},
                timeout=4.0,
            )
            return {
                "broadcasted": resp.status_code in (200, 201, 202),
                "http_status": resp.status_code,
                "txid": fallback_txid,
                "body": resp.text[:200],
            }
