from __future__ import annotations

import hashlib
import os
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import httpx

try:
    from bsv import (  # type: ignore
        P2PKH,
        PrivateKey,
        Transaction,
        TransactionInput,
        TransactionOutput,
    )
    try:
        from bsv import OpReturn  # type: ignore
        HAS_OP_RETURN_CLS = True
    except ImportError:
        from bsv import Script  # type: ignore
        HAS_OP_RETURN_CLS = False
    HAS_BSV_SDK = True
except ImportError:
    HAS_BSV_SDK = False
    HAS_OP_RETURN_CLS = False


@dataclass
class BSVRuntimeConfig:
    """テストネット／少額メインネット実署名パラメータ"""
    network: str = "testnet"  # "testnet" | "mainnet"
    payer_wif: str = ""
    change_address: str = ""
    arc_url: str = "https://arc.taal.com/v1/tx"
    arc_api_key: str = ""
    live_broadcast: bool = False
    sat_per_kb: int = 100
    max_single_payment_sats: int = 2000  # 少額メインネット事故防止ガード

    @classmethod
    def from_env(cls) -> "BSVRuntimeConfig":
        net = os.getenv("BSV_NETWORK", "testnet").lower()
        default_arc = (
            "https://arc.taal.com/v1/tx"
            if net == "mainnet"
            else "https://arc-test.taal.com/v1/tx"
        )
        return cls(
            network=net,
            payer_wif=os.getenv("BSV_PAYER_WIF", ""),
            change_address=os.getenv("BSV_CHANGE_ADDRESS", ""),
            arc_url=os.getenv("BSV_ARC_URL", default_arc),
            arc_api_key=os.getenv("BSV_ARC_API_KEY", ""),
            live_broadcast=os.getenv("BSV_LIVE_BROADCAST", "false").lower() == "true",
            sat_per_kb=int(os.getenv("BSV_SAT_PER_KB", "100")),
            max_single_payment_sats=int(os.getenv("BSV_MAX_TX_SATS", "2000")),
        )


@dataclass
class TrackedUTXO:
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
    mode: str  # "BSV_SDK_SIGNED" | "SIMULATED_FALLBACK"
    network: str


class UTXORelayManager:
    def __init__(self, initial_utxo: TrackedUTXO) -> None:
        self.utxos: Dict[str, TrackedUTXO] = {}
        self.active_key: Optional[str] = None
        self.register_utxo(initial_utxo, set_active=True)

    @staticmethod
    def _key(txid: str, vout: int) -> str:
        return f"{txid}:{vout}"

    def register_utxo(self, utxo: TrackedUTXO, set_active: bool = False) -> None:
        key = self._key(utxo.txid, utxo.vout)
        self.utxos[key] = utxo
        if set_active and not utxo.spent:
            self.active_key = key

    def get_active_utxo(self) -> TrackedUTXO:
        if self.active_key and self.active_key in self.utxos:
            utxo = self.utxos[self.active_key]
            if not utxo.spent and utxo.satoshis > 0:
                return utxo
        for utxo in self.utxos.values():
            if not utxo.spent and utxo.satoshis > 0:
                self.active_key = self._key(utxo.txid, utxo.vout)
                return utxo
        raise RuntimeError("No unspent relay UTXO remaining in chain")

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

    def list_chain(self) -> List[Dict[str, Any]]:
        return [
            {
                "txid": u.txid,
                "vout": u.vout,
                "satoshis": u.satoshis,
                "owner_address": u.owner_address,
                "spent": u.spent,
                "step_label": u.step_label,
                "has_source_raw_hex": bool(u.source_raw_hex),
            }
            for u in self.utxos.values()
        ]


class LiveBSVSdkAdapter:
    def __init__(self, config: BSVRuntimeConfig) -> None:
        self.config = config
        self._priv_key: Optional[Any] = None
        self._seq = 0
        self.reload_signer(config)

    def reload_signer(self, config: BSVRuntimeConfig) -> None:
        self.config = config
        if HAS_BSV_SDK and config.payer_wif.strip():
            self._priv_key = PrivateKey(config.payer_wif.strip())
            if not self.config.change_address:
                self.config.change_address = self._priv_key.address()
        else:
            self._priv_key = None

    def _build_op_return_locking_script(self, items: List[str]) -> Any:
        if not HAS_BSV_SDK:
            return None
        if HAS_OP_RETURN_CLS:
            return OpReturn().lock(items)
        asm_parts = ["OP_FALSE", "OP_RETURN"] + [item.encode("utf-8").hex() for item in items]
        return Script.from_asm(" ".join(asm_parts))

    @staticmethod
    async def fetch_woc_utxos(address: str, network: str = "testnet") -> List[Dict[str, Any]]:
        """WhatsOnChain API から未spent UTXO一覧を取得する補助メソッド（テストネット／メインネット対応）"""
        prefix = "main" if network == "mainnet" else "test"
        url = f"https://api.whatsonchain.com/v1/bsv/{prefix}/address/{address}/unspent"
        async with httpx.AsyncClient() as client:
            resp = await client.get(url, timeout=6.0)
            resp.raise_for_status()
            return resp.json()

    @staticmethod
    async def fetch_woc_raw_tx(txid: str, network: str = "testnet") -> str:
        """WhatsOnChain API からソースTXの Raw Hex を取得する補助メソッド"""
        prefix = "main" if network == "mainnet" else "test"
        url = f"https://api.whatsonchain.com/v1/bsv/{prefix}/tx/{txid}/hex"
        async with httpx.AsyncClient() as client:
            resp = await client.get(url, timeout=6.0)
            resp.raise_for_status()
            return resp.text.strip()

    def build_and_sign_relay_tx(
        self,
        step_id: str,
        winner_id: str,
        winner_address: str,
        paid_sats: int,
        op_return_items: List[str],
        relay_manager: UTXORelayManager,
    ) -> RelaySettlementResult:
        if paid_sats <= 0:
            raise ValueError("paid_sats must be positive")
        if paid_sats > self.config.max_single_payment_sats:
            raise ValueError(
                f"paid_sats ({paid_sats}) exceeds safety cap ({self.config.max_single_payment_sats})"
            )

        input_utxo = relay_manager.get_active_utxo()
        estimated_fee = max(25, (self.config.sat_per_kb * 300) // 1000)
        if input_utxo.satoshis < paid_sats + estimated_fee:
            raise ValueError(
                f"Insufficient active UTXO balance: {input_utxo.satoshis} < {paid_sats} + est_fee({estimated_fee})"
            )

        change_dest = self.config.change_address or input_utxo.owner_address

        # 実署名パス（bsv-sdk + WIF秘密鍵 + ソースRaw TXが揃っている場合）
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
                locking_script=P2PKH().lock(change_dest),
                change=True,
            )
            tx = Transaction([tx_input], [out_winner, out_op_return, out_change])
            tx.fee(self.config.sat_per_kb)
            tx.sign()

            raw_hex = tx.hex()
            txid = tx.txid()
            change_sats = 0
            for out in tx.outputs:
                if getattr(out, "change", False) and out.satoshis:
                    change_sats = int(out.satoshis)
            actual_fee = max(1, input_utxo.satoshis - paid_sats - change_sats)

            next_utxo = relay_manager.consume_and_chain(
                spent_utxo=input_utxo,
                new_txid=txid,
                raw_tx_hex=raw_hex,
                change_sats=change_sats,
                change_vout=2,
                step_label=f"CHAIN_{step_id}",
            )
            return RelaySettlementResult(
                step_id=step_id,
                winner_id=winner_id,
                paid_sats=paid_sats,
                fee_sats=actual_fee,
                txid=txid,
                raw_tx_hex=raw_hex,
                op_return_items=op_return_items,
                next_relay_utxo=next_utxo,
                mode="BSV_SDK_SIGNED",
                network=self.config.network,
            )

        # シミュレーション／ドライラン用フォールバック
        self._seq += 1
        change_sats = max(0, input_utxo.satoshis - paid_sats - estimated_fee)
        seed = (
            f"{self.config.network}:{input_utxo.txid}:{input_utxo.vout}:"
            f"{step_id}:{winner_id}:{winner_address}:{paid_sats}:{self._seq}"
        ).encode("utf-8")
        raw_hex = seed.hex()
        txid = hashlib.sha256(hashlib.sha256(seed).digest()).digest()[::-1].hex()

        next_utxo = relay_manager.consume_and_chain(
            spent_utxo=input_utxo,
            new_txid=txid,
            raw_tx_hex=raw_hex,
            change_sats=change_sats,
            change_vout=2,
            step_label=f"CHAIN_{step_id}",
        )
        return RelaySettlementResult(
            step_id=step_id,
            winner_id=winner_id,
            paid_sats=paid_sats,
            fee_sats=estimated_fee,
            txid=txid,
            raw_tx_hex=raw_hex,
            op_return_items=op_return_items,
            next_relay_utxo=next_utxo,
            mode="SIMULATED_FALLBACK",
            network=self.config.network,
        )

    async def broadcast_raw_tx(self, raw_tx_hex: str, fallback_txid: str) -> Dict[str, Any]:
        if not self.config.live_broadcast:
            return {
                "broadcasted": False,
                "status": "DRY_RUN_0CONF",
                "network": self.config.network,
                "txid": fallback_txid,
            }

        headers: Dict[str, str] = {"Content-Type": "application/json"}
        if self.config.arc_api_key:
            headers["Authorization"] = f"Bearer {self.config.arc_api_key}"

        async with httpx.AsyncClient() as client:
            resp = await client.post(
                self.config.arc_url,
                headers=headers,
                json={"rawTx": raw_tx_hex},
                timeout=6.0,
            )
            return {
                "broadcasted": resp.status_code in (200, 201, 202),
                "http_status": resp.status_code,
                "network": self.config.network,
                "txid": fallback_txid,
                "arc_body": resp.text[:300],
            }
