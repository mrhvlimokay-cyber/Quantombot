import asyncio
import json
import os
import threading
import websockets
from flask import Flask

app = Flask(__name__)

SYMBOL = "BOOM1000"
STAKE = 1.0  # Adjust stake size carefully; start on a demo account


@app.route("/")
@app.route("/health")
def health():
    return "QuantumBot alive", 200


def run_keep_alive():
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port, use_reloader=False)


async def execute_boom_trade(ws, contract_type="PUT", duration=1, duration_unit="t", stake=STAKE):
    """
    Place a contract on BOOM1000.
    Verify allowed contract types and parameters for BOOM1000 via Deriv's
    `contracts_for` API call before enabling live or automated orders.
    """
    proposal_req = {
        "proposal": 1,
        "amount": stake,
        "basis": "stake",
        "contract_type": contract_type,
        "currency": "USD",
        "duration": duration,
        "duration_unit": duration_unit,
        "symbol": SYMBOL,
    }
    await ws.send(json.dumps(proposal_req))
    raw_prop = await ws.recv()
    prop_data = json.loads(raw_prop)

    if "error" in prop_data:
        print(f"[-] Proposal error: {prop_data['error'].get('message')}", flush=True)
        return

    proposal_id = prop_data.get("proposal", {}).get("id")
    if not proposal_id:
        print("[-] No proposal ID returned", flush=True)
        return

    buy_req = {"buy": proposal_id, "price": stake}
    await ws.send(json.dumps(buy_req))
    raw_buy = await ws.recv()
    buy_data = json.loads(raw_buy)

    if "error" in buy_data:
        print(f"[-] Buy error: {buy_data['error'].get('message')}", flush=True)
    else:
        contract_id = buy_data.get("buy", {}).get("contract_id")
        print(f"[+] Trade executed! Contract ID: {contract_id}", flush=True)


async def stream_quantumbot():
    app_id = os.environ.get("APP_ID", "").strip()
    token = os.environ.get("DERIV_API_TOKEN", "").strip()

    if not app_id or not token:
        print("[-] Missing APP_ID or DERIV_API_TOKEN in environment variables.", flush=True)
        return

    uri = f"wss://ws.derivws.com/websockets/v3?app_id={app_id}"
    last_quote = None

    while True:
        try:
            print("[*] Connecting to Deriv Cloud WebSocket...", flush=True)
            async with websockets.connect(uri, ping_interval=20, ping_timeout=20) as ws:
                await ws.send(json.dumps({"authorize": token}))
                auth_res = json.loads(await ws.recv())

                if "error" in auth_res:
                    err_msg = auth_res["error"].get("message", "Unknown auth error")
                    print(f"[-] Auth Failed: {err_msg}", flush=True)
                    await asyncio.sleep(5)
                    continue

                print("[+] Authorized with Deriv API.", flush=True)
                await ws.send(json.dumps({"ticks": SYMBOL, "subscribe": 1}))
                print(f"[*] Subscribed to {SYMBOL} ticks...", flush=True)

                while True:
                    msg = json.loads(await ws.recv())

                    if "error" in msg:
                        print(f"[!] API message error: {msg['error'].get('message')}", flush=True)
                        continue

                    if "tick" in msg:
                        quote = float(msg["tick"]["quote"])
                        epoch = msg["tick"]["epoch"]

                        # Basic tick-delta example (spike detection on BOOM1000 often looks for sharp upward jumps)
                        delta = (quote - last_quote) if last_quote is not None else 0.0
                        print(f"[{epoch}] {SYMBOL}: {quote} | delta: {delta:+.5f}", flush=True)

                        # Example placeholder condition—replace with your validated strategy rules:
                        # if last_quote is not None and delta > 5.0:
                        #     await execute_boom_trade(ws, contract_type="PUT", duration=1, duration_unit="t", stake=STAKE)

                        last_quote = quote

        except Exception as e:
            print(f"[!] WebSocket loop error: {e}. Reconnecting in 5s...", flush=True)
            last_quote = None
            await asyncio.sleep(5)


if __name__ == "__main__":
    keep_alive_thread = threading.Thread(target=run_keep_alive, daemon=True)
    keep_alive_thread.start()
    asyncio.run(stream_quantumbot())
