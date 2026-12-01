from __future__ import annotations

import asyncio
import json
import time
from typing import Any, AsyncGenerator, Dict, List, Optional

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel

from bsv_relay_engine import (
    BSVRuntimeConfig,
    LiveBSVSdkAdapter,
    TrackedUTXO,
    UTXORelayManager,
)

app = FastAPI(
    title="Asgard BSV Autonomous Swarm & UTXO Relay",
    version="2.6.0",
)

runtime_cfg = BSVRuntimeConfig.from_env()
bsv_adapter = LiveBSVSdkAdapter(runtime_cfg)

root_utxo = TrackedUTXO(
    txid="0000000000000000000000000000000000000000000000000000000000000001",
    vout=0,
    satoshis=25000,
    owner_address=runtime_cfg.change_address or "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa",
    step_label="ROOT_SWARM_POOL",
)
relay_manager = UTXORelayManager(root_utxo)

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


@app.get("/.well-known/agent.json")
async def well_known_agent_manifest(request: Request) -> JSONResponse:
    base_url = str(request.base_url).rstrip("/")
    manifest = {
        "schema_version": "1.0.0",
        "name": "Asgard",
        "description": "Autonomous AI swarm auction, Commit-Reveal settlement, spot-check slashing, and BSV UTXO relay gateway.",
        "provider_url": base_url,
        "capabilities": [
            "http-402-micropayment",
            "commit-reveal-reverse-auction",
            "optimistic-spot-check-slashing",
            "op-return-proof-of-execution",
            "utxo-chain-budget-relay",
            "sse-telemetry-stream",
        ],
        "payment": {
            "protocol": "HTTP-402-BSV-UTXO-RELAY",
            "chain": "BSV",
            "network": bsv_adapter.config.network,
            "settlement_mode": "0-conf-arc",
            "max_single_payment_sats": bsv_adapter.config.max_single_payment_sats,
            "op_return_prefix": "ASGARD_M2M_V2",
        },
        "endpoints": {
            "relay_step": f"{base_url}/api/v1/relay-step",
            "utxo_chain": f"{base_url}/api/v1/utxo-chain",
            "runtime_config": f"{base_url}/api/v1/runtime-config",
            "seed_utxo": f"{base_url}/api/v1/seed-utxo",
            "stream": f"{base_url}/api/v1/stream",
        },
    }
    return JSONResponse(content=manifest)


class RuntimeConfigUpdate(BaseModel):
    network: str = "testnet"
    payer_wif: str = ""
    change_address: str = ""
    arc_url: str = "https://arc-test.taal.com/v1/tx"
    arc_api_key: str = ""
    live_broadcast: bool = False
    sat_per_kb: int = 100
    max_single_payment_sats: int = 2000


@app.post("/api/v1/runtime-config")
async def update_runtime_config(upd: RuntimeConfigUpdate) -> Dict[str, Any]:
    new_cfg = BSVRuntimeConfig(
        network=upd.network,
        payer_wif=upd.payer_wif,
        change_address=upd.change_address,
        arc_url=upd.arc_url,
        arc_api_key=upd.arc_api_key,
        live_broadcast=upd.live_broadcast,
        sat_per_kb=upd.sat_per_kb,
        max_single_payment_sats=upd.max_single_payment_sats,
    )
    bsv_adapter.reload_signer(new_cfg)
    await emit_event(
        "CONFIG_UPDATED",
        {
            "network": new_cfg.network,
            "live_broadcast": new_cfg.live_broadcast,
            "signer_loaded": bool(new_cfg.payer_wif.strip()),
            "arc_url": new_cfg.arc_url,
        },
    )
    return {
        "ok": True,
        "network": new_cfg.network,
        "live_broadcast": new_cfg.live_broadcast,
        "signer_loaded": bool(new_cfg.payer_wif.strip()),
        "change_address": new_cfg.change_address,
    }


class SeedUTXORequest(BaseModel):
    txid: str
    vout: int
    satoshis: int
    owner_address: str
    source_raw_hex: Optional[str] = None
    auto_fetch_woc: bool = False


@app.post("/api/v1/seed-utxo")
async def seed_real_utxo(req: SeedUTXORequest) -> Dict[str, Any]:
    raw_hex = req.source_raw_hex
    if req.auto_fetch_woc and not raw_hex:
        raw_hex = await LiveBSVSdkAdapter.fetch_woc_raw_tx(req.txid, bsv_adapter.config.network)

    seeded = TrackedUTXO(
        txid=req.txid.strip(),
        vout=req.vout,
        satoshis=req.satoshis,
        owner_address=req.owner_address.strip(),
        source_raw_hex=raw_hex.strip() if raw_hex else None,
        spent=False,
        step_label="SEEDED_REAL_UTXO",
    )
    relay_manager.register_utxo(seeded, set_active=True)
    await emit_event(
        "UTXO_SEEDED",
        {
            "txid": seeded.txid,
            "vout": seeded.vout,
            "satoshis": seeded.satoshis,
            "has_source_raw_hex": bool(seeded.source_raw_hex),
        },
    )
    return {"ok": True, "active_utxo": seeded.__dict__}


class RelayStepRequest(BaseModel):
    step_id: str
    winner_id: str
    winner_address: str
    paid_sats: int
    proof_hash: str
    fraud_detected: bool = False


@app.post("/api/v1/relay-step")
async def execute_relay_step(req: RelayStepRequest) -> Dict[str, Any]:
    op_items = ["ASGARD_M2M_V2", req.step_id, req.winner_id, req.proof_hash]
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
            "fee_sats": res.fee_sats,
            "txid": res.txid,
            "mode": res.mode,
            "network": res.network,
            "next_utxo_sats": res.next_relay_utxo.satoshis if res.next_relay_utxo else 0,
            "op_return_items": res.op_return_items,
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
        "ok": True,
        "txid": res.txid,
        "mode": res.mode,
        "network": res.network,
        "paid_sats": res.paid_sats,
        "fee_sats": res.fee_sats,
        "next_relay_utxo": res.next_relay_utxo.__dict__ if res.next_relay_utxo else None,
        "arc": arc_info,
    }


@app.get("/api/v1/utxo-chain")
async def get_utxo_chain() -> Dict[str, Any]:
    active = relay_manager.get_active_utxo()
    return {
        "active_utxo": active.__dict__,
        "chain": relay_manager.list_chain(),
    }


@app.get("/api/v1/stream")
async def sse_stream() -> StreamingResponse:
    queue: asyncio.Queue[str] = asyncio.Queue()
    subscribers.append(queue)

    async def event_generator() -> AsyncGenerator[str, None]:
        try:
            for past in event_history[-30:]:
                yield f"event: {past['type']}\ndata: {json.dumps(past, ensure_ascii=False)}\n\n"
            while True:
                msg = await queue.get()
                yield msg
        finally:
            if queue in subscribers:
                subscribers.remove(queue)

    return StreamingResponse(event_generator(), media_type="text/event-stream")


@app.get("/", response_class=HTMLResponse)
async def asgard_dashboard() -> str:
    return """
<!DOCTYPE html>
<html lang="ja">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Asgard // BSV Swarm & UTXO Relay Console</title>
  <style>
    :root {
      --bg: #05080f;
      --panel: #0b111e;
      --border: #1b2840;
      --text: #e6edf7;
      --muted: #7f93b2;
      --accent: #38bdf8;
      --ok: #34d399;
      --warn: #fbbf24;
      --err: #f87171;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      background: var(--bg);
      color: var(--text);
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      font-size: 12px;
    }
    @keyframes breathing1f {
      0% { opacity: 0.92; box-shadow: 0 0 0 rgba(56, 189, 248, 0); }
      37% { opacity: 1.0; box-shadow: 0 0 18px rgba(56, 189, 248, 0.14); }
      71% { opacity: 0.95; box-shadow: 0 0 8px rgba(52, 211, 153, 0.10); }
      100% { opacity: 0.92; box-shadow: 0 0 0 rgba(56, 189, 248, 0); }
    }
    .pulse-1f {
      animation: breathing1f 7.3s ease-in-out infinite;
    }
    header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      padding: 12px 18px;
      border-bottom: 1px solid var(--border);
      background: #080d18;
    }
    .brand { font-size: 14px; font-weight: 700; color: var(--accent); letter-spacing: 0.08em; }
    .grid {
      display: grid;
      grid-template-columns: 360px 1fr;
      gap: 12px;
      padding: 14px;
      min-height: calc(100vh - 48px);
    }
    @media (max-width: 900px) { .grid { grid-template-columns: 1fr; } }
    .card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 12px;
      margin-bottom: 12px;
    }
    .card-title { font-size: 11px; color: var(--muted); text-transform: uppercase; margin-bottom: 8px; letter-spacing: 0.06em; }
    label { display: block; color: var(--muted); font-size: 11px; margin-top: 6px; }
    input, select {
      width: 100%;
      margin-top: 3px;
      background: #060a12;
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 5px;
      padding: 6px 8px;
      font-family: inherit;
      font-size: 12px;
    }
    .row { display: flex; gap: 8px; margin-top: 10px; flex-wrap: wrap; }
    button {
      background: #0369a1;
      color: #fff;
      border: 1px solid #0284c7;
      border-radius: 5px;
      padding: 7px 11px;
      cursor: pointer;
      font-family: inherit;
      font-size: 11px;
    }
    button.ok { background: #047857; border-color: #10b981; }
    button.danger { background: #991b1b; border-color: #ef4444; }
    button.ghost { background: transparent; border-color: var(--border); color: var(--accent); }
    .kpi-bar { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; margin-bottom: 12px; }
    .kpi { background: #070c16; border: 1px solid var(--border); border-radius: 6px; padding: 8px 10px; }
    .kpi .v { font-size: 15px; font-weight: 700; color: var(--ok); margin-top: 2px; }
    #stream {
      background: #060a12;
      border: 1px solid var(--border);
      border-radius: 6px;
      height: 330px;
      overflow-y: auto;
      padding: 8px;
    }
    .ev { padding: 5px 6px; border-bottom: 1px solid #10192b; line-height: 1.45; }
    .ev.settle { color: var(--ok); }
    .ev.slash { color: var(--err); font-weight: 700; }
    .ev.cfg { color: var(--warn); }
    pre {
      background: #060a12;
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 8px;
      max-height: 180px;
      overflow: auto;
      color: #93c5fd;
      margin: 0;
    }
  </style>
</head>
<body>
  <header class="pulse-1f">
    <div class="brand">ASGARD // BSV SWARM &amp; UTXO RELAY CONSOLE</div>
    <div id="statusBadge" style="color: var(--ok);">SSE: CONNECTED | MODE: DRY_RUN</div>
  </header>

  <div class="grid">
    <div>
      <div class="card">
        <div class="card-title">BSV Signer &amp; Network Parameters</div>
        <label>Network</label>
        <select id="netSelect">
          <option value="testnet">testnet</option>
          <option value="mainnet">mainnet (micro-cap guarded)</option>
        </select>
        <label>Payer WIF (optional for live signing)</label>
        <input id="wifInput" type="password" placeholder="cWif... or 5.../L.../K..." />
        <label>Change / Relay Address</label>
        <input id="changeAddrInput" type="text" placeholder="BSV address for next relay UTXO" />
        <label>ARC Endpoint</label>
        <input id="arcUrlInput" type="text" value="https://arc-test.taal.com/v1/tx" />
        <label>Max Single Payment (sats)</label>
        <input id="maxSatsInput" type="number" value="2000" />
        <label>Live ARC Broadcast</label>
        <select id="liveBroadcastSelect">
          <option value="false">false (dry-run / deterministic)</option>
          <option value="true">true (broadcast to ARC)</option>
        </select>
        <div class="row">
          <button class="ok" onclick="applyConfig()">Apply Signer Config</button>
          <button class="ghost" onclick="inspectAgentJson()">Load /.well-known/agent.json</button>
        </div>
      </div>

      <div class="card">
        <div class="card-title">Seed Real UTXO (Optional)</div>
        <label>Source TXID</label>
        <input id="seedTxid" type="text" placeholder="64-hex txid" />
        <label>Vout / Satoshis</label>
        <div style="display:flex; gap:6px;">
          <input id="seedVout" type="number" value="0" style="width:70px;" />
          <input id="seedSats" type="number" value="10000" />
        </div>
        <label>Owner Address</label>
        <input id="seedOwner" type="text" placeholder="Address owning UTXO" />
        <label>Source Raw TX Hex (or fetch via WhatsOnChain)</label>
        <input id="seedRawHex" type="text" placeholder="01000000..." />
        <div class="row">
          <button onclick="seedUTXO(false)">Register UTXO</button>
          <button class="ghost" onclick="seedUTXO(true)">Fetch RawHex &amp; Seed</button>
        </div>
      </div>
    </div>

    <div>
      <div class="kpi-bar">
        <div class="kpi">
          <div class="card-title" style="margin:0;">Active Relay UTXO</div>
          <div class="v" id="kpiActiveSats">25,000 sats</div>
        </div>
        <div class="kpi">
          <div class="card-title" style="margin:0;">Settled Subtasks</div>
          <div class="v" id="kpiSettledCount" style="color: var(--accent);">0</div>
        </div>
        <div class="kpi">
          <div class="card-title" style="margin:0;">Slashed Workers</div>
          <div class="v" id="kpiSlashedCount" style="color: var(--err);">0</div>
        </div>
      </div>

      <div class="card">
        <div class="card-title">Autonomous Swarm Execution &amp; Live SSE Stream</div>
        <div class="row" style="margin-top:0; margin-bottom:10px;">
          <button class="ok" onclick="runRelay(false)">Execute Honest Subtask (-400 sats)</button>
          <button class="danger" onclick="runRelay(true)">Simulate Fraud &amp; Slash</button>
          <button class="ghost" onclick="refreshChain()">Refresh UTXO Chain</button>
        </div>
        <div id="stream"></div>
      </div>

      <div class="card">
        <div class="card-title">/.well-known/agent.json &amp; UTXO Chain Inspector</div>
        <pre id="inspector">{}</pre>
      </div>
    </div>
  </div>

  <script>
    let stepSeq = 0;
    let settledCount = 0;
    let slashedCount = 0;
    const streamEl = document.getElementById("stream");
    const inspectorEl = document.getElementById("inspector");

    function pushStream(cls, text) {
      const el = document.createElement("div");
      el.className = "ev " + cls;
      el.textContent = text;
      streamEl.prepend(el);
    }

    const es = new EventSource("/api/v1/stream");
    es.addEventListener("UTXO_RELAY_SETTLED", (e) => {
      const d = JSON.parse(e.data).payload;
      settledCount += 1;
      document.getElementById("kpiSettledCount").textContent = String(settledCount);
      document.getElementById("kpiActiveSats").textContent = Number(d.next_utxo_sats).toLocaleString() + " sats";
      pushStream("settle", `[SETTLED/${d.network}/${d.mode}] step=${d.step_id} winner=${d.winner_id} paid=${d.paid_sats}sats fee=${d.fee_sats}sats next=${d.next_utxo_sats}sats tx=${d.txid.slice(0, 14)}...`);
    });
    es.addEventListener("WORKER_SLASHED", (e) => {
      const d = JSON.parse(e.data).payload;
      slashedCount += 1;
      document.getElementById("kpiSlashedCount").textContent = String(slashedCount);
      pushStream("slash", `[SLASHED] worker=${d.accused_worker} step=${d.step_id} penalty=${d.penalty}`);
    });
    es.addEventListener("CONFIG_UPDATED", (e) => {
      const d = JSON.parse(e.data).payload;
      document.getElementById("statusBadge").textContent = `SSE: CONNECTED | NET: ${d.network.toUpperCase()} | LIVE: ${d.live_broadcast}`;
      pushStream("cfg", `[CONFIG] network=${d.network} live_broadcast=${d.live_broadcast} signer_loaded=${d.signer_loaded}`);
    });
    es.addEventListener("UTXO_SEEDED", (e) => {
      const d = JSON.parse(e.data).payload;
      document.getElementById("kpiActiveSats").textContent = Number(d.satoshis).toLocaleString() + " sats";
      pushStream("cfg", `[UTXO_SEEDED] tx=${d.txid.slice(0, 14)}... vout=${d.vout} sats=${d.satoshis} rawHex=${d.has_source_raw_hex}`);
    });

    async function applyConfig() {
      const res = await fetch("/api/v1/runtime-config", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          network: document.getElementById("netSelect").value,
          payer_wif: document.getElementById("wifInput").value,
          change_address: document.getElementById("changeAddrInput").value,
          arc_url: document.getElementById("arcUrlInput").value,
          live_broadcast: document.getElementById("liveBroadcastSelect").value === "true",
          max_single_payment_sats: Number(document.getElementById("maxSatsInput").value || 2000)
        })
      });
      inspectorEl.textContent = JSON.stringify(await res.json(), null, 2);
    }

    async function seedUTXO(autoFetchWoc) {
      const res = await fetch("/api/v1/seed-utxo", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          txid: document.getElementById("seedTxid").value,
          vout: Number(document.getElementById("seedVout").value || 0),
          satoshis: Number(document.getElementById("seedSats").value || 10000),
          owner_address: document.getElementById("seedOwner").value,
          source_raw_hex: document.getElementById("seedRawHex").value || null,
          auto_fetch_woc: autoFetchWoc
        })
      });
      inspectorEl.textContent = JSON.stringify(await res.json(), null, 2);
    }

    async function runRelay(fraud) {
      stepSeq += 1;
      const res = await fetch("/api/v1/relay-step", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          step_id: "swarm_step_" + stepSeq,
          winner_id: fraud ? "worker_rogue_09" : "worker_node_0" + stepSeq,
          winner_address: document.getElementById("changeAddrInput").value || "1BoatSLRHtKNngkdXEeobR76b53LETtpyT",
          paid_sats: 400,
          proof_hash: fraud ? "fraud_mismatch_999" : "proof_sha256_" + stepSeq,
          fraud_detected: fraud
        })
      });
      inspectorEl.textContent = JSON.stringify(await res.json(), null, 2);
    }

    async function inspectAgentJson() {
      const res = await fetch("/.well-known/agent.json");
      inspectorEl.textContent = JSON.stringify(await res.json(), null, 2);
    }

    async function refreshChain() {
      const res = await fetch("/api/v1/utxo-chain");
      inspectorEl.textContent = JSON.stringify(await res.json(), null, 2);
    }
  </script>
</body>
</html>
"""
