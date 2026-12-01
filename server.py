from __future__ import annotations

import asyncio
import json
import time
from typing import Any, AsyncGenerator, Dict, List

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel

from bsv_relay_engine import LiveBSVSdkAdapter, TrackedUTXO, UTXORelayManager

app = FastAPI(title="ASGARD BSV Autonomous Swarm & UTXO Relay Stream")

# 初期予算UTXO（親エージェントのバトンリレー起点）
root_utxo = TrackedUTXO(
    txid="0000000000000000000000000000000000000000000000000000000000000001",
    vout=0,
    satoshis=10000,
    owner_address="1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa",
    step_label="ROOT_BUDGET",
)
relay_manager = UTXORelayManager(root_utxo)
bsv_adapter = LiveBSVSdkAdapter(live_broadcast=False)

# SSE 購読キュー一覧とイベント履歴
subscribers: List[asyncio.Queue[str]] = []
event_history: List[Dict[str, Any]] = []


async def emit_event(event_type: str, payload: Dict[str, Any]) -> None:
    record = {
        "ts": round(time.time(), 3),
        "type": event_type,
        "payload": payload,
    }
    event_history.append(record)
    encoded = f"event: {event_type}\ndata: {json.dumps(record, ensure_ascii=False)}\n\n"
    for q in list(subscribers):
        await q.put(encoded)


class RelayStepRequest(BaseModel):
    step_id: str
    winner_id: str
    winner_address: str
    paid_sats: int
    proof_hash: str
    fraud_detected: bool = False


@app.post("/api/v1/relay-step")
async def execute_relay_step(req: RelayStepRequest) -> Dict[str, Any]:
    op_items = [
        "ASGARD_M2M_V2",
        req.step_id,
        req.winner_id,
        req.proof_hash,
    ]
    res = bsv_adapter.build_and_sign_relay_tx(
        step_id=req.step_id,
        winner_id=req.winner_id,
        winner_address=req.winner_address,
        paid_sats=req.paid_sats,
        op_return_items=op_items,
        relay_manager=relay_manager,
    )
    arc_info = await bsv_adapter.broadcast_raw_tx(res.raw_tx_hex, res.txid)

    await emit_event(
        "UTXO_RELAY_SETTLED",
        {
            "step_id": res.step_id,
            "winner_id": res.winner_id,
            "paid_sats": res.paid_sats,
            "txid": res.txid,
            "mode": res.mode,
            "next_utxo_sats": res.next_relay_utxo.satoshis if res.next_relay_utxo else 0,
            "arc": arc_info,
        },
    )

    if req.fraud_detected:
        await emit_event(
            "WORKER_SLASHED",
            {
                "step_id": req.step_id,
                "accused_worker": req.winner_id,
                "penalty": "STAKE_SLASHED_AND_BANNED",
                "proof_hash": req.proof_hash,
            },
        )

    return {
        "txid": res.txid,
        "mode": res.mode,
        "paid_sats": res.paid_sats,
        "next_relay_utxo": res.next_relay_utxo.__dict__ if res.next_relay_utxo else None,
        "arc": arc_info,
    }


@app.get("/api/v1/stream")
async def sse_stream() -> StreamingResponse:
    queue: asyncio.Queue[str] = asyncio.Queue()
    subscribers.append(queue)

    async def event_generator() -> AsyncGenerator[str, None]:
        try:
            # 接続直後に過去ログを流す
            for past in event_history[-20:]:
                yield f"event: {past['type']}\ndata: {json.dumps(past, ensure_ascii=False)}\n\n"
            while True:
                msg = await queue.get()
                yield msg
        finally:
            if queue in subscribers:
                subscribers.remove(queue)

    return StreamingResponse(event_generator(), media_type="text/event-stream")


@app.get("/", response_class=HTMLResponse)
async def live_dashboard() -> str:
    return """
<!DOCTYPE html>
<html lang="ja">
<head>
  <meta charset="UTF-8" />
  <title>BSV Swarm & UTXO Relay Live Monitor</title>
  <style>
    body { background: #070b12; color: #e2e8f0; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; padding: 24px; }
    h1 { color: #38bdf8; font-size: 18px; margin-bottom: 12px; }
    button { background: #0284c7; color: #fff; border: none; padding: 8px 14px; border-radius: 6px; cursor: pointer; margin-right: 8px; }
    button.danger { background: #dc2626; }
    #log { margin-top: 16px; border: 1px solid #1e293b; border-radius: 8px; padding: 12px; height: 420px; overflow-y: auto; background: #0b1120; }
    .ev { padding: 6px 8px; border-bottom: 1px solid #131c2e; font-size: 12px; }
    .slash { color: #f87171; font-weight: bold; }
    .settle { color: #34d399; }
  </style>
</head>
<body>
  <h1>ASGARD // BSV UTXO Relay & Slashing Live Stream</h1>
  <div>
    <button onclick="sendStep(false)">Run Subtask Relay (Honest)</button>
    <button class="danger" onclick="sendStep(true)">Trigger Fraud & Slash</button>
  </div>
  <div id="log"></div>
  <script>
    let count = 0;
    const logEl = document.getElementById("log");
    const es = new EventSource("/api/v1/stream");

    function appendLine(cls, text) {
      const div = document.createElement("div");
      div.className = "ev " + cls;
      div.textContent = text;
      logEl.prepend(div);
    }

    es.addEventListener("UTXO_RELAY_SETTLED", (e) => {
      const d = JSON.parse(e.data);
      appendLine("settle", `[SETTLED] step=${d.payload.step_id} winner=${d.payload.winner_id} paid=${d.payload.paid_sats}sats nextUTXO=${d.payload.next_utxo_sats}sats tx=${d.payload.txid.slice(0, 16)}...`);
    });

    es.addEventListener("WORKER_SLASHED", (e) => {
      const d = JSON.parse(e.data);
      appendLine("slash", `[SLASHED] worker=${d.payload.accused_worker} step=${d.payload.step_id} status=${d.payload.penalty}`);
    });

    async function sendStep(fraud) {
      count += 1;
      await fetch("/api/v1/relay-step", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          step_id: "subtask_" + count,
          winner_id: fraud ? "worker_liar_01" : "worker_swarm_0" + count,
          winner_address: "1BoatSLRHtKNngkdXEeobR76b53LETtpyT",
          paid_sats: 400,
          proof_hash: fraud ? "deadbeef_tampered_proof_999" : "sha256_valid_proof_" + count,
          fraud_detected: fraud
        })
      });
    }
  </script>
</body>
</html>
"""
