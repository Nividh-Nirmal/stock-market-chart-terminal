import os
import json
from flask import Flask, send_from_directory, request, jsonify
from flask_sock import Sock
from data_source import get_historical_candles, subscription_manager

app = Flask(__name__, static_folder='static', static_url_path='')
# Set up websocket handler with 10MB max message size (plenty)
sock = Sock(app)

@app.route('/')
def index():
    return send_from_directory(app.static_folder, 'index.html')

@app.route('/api/history')
def history():
    source = request.args.get('source')
    symbol = request.args.get('symbol')
    timeframe = request.args.get('timeframe')
    
    if not source or not symbol or not timeframe:
        return jsonify({"error": "Missing parameters source, symbol, or timeframe"}), 400
        
    try:
        candles = get_historical_candles(source, symbol, timeframe)
        return jsonify(candles)
    except Exception as e:
        print(f"[Backend] Error fetching history for {source}:{symbol} ({timeframe}): {e}")
        return jsonify({"error": str(e)}), 400

# WebSocket route to bridge updates to the frontend
@sock.route('/ws')
def ws_handler(ws):
    print(f"[WS] Client connected: {ws}")
    
    # Track subscriptions active on this socket connection: { pane_id: (source, symbol, timeframe) }
    socket_subs = {}
    
    def on_tick_callback(tick_data, pane_id):
        # We need to include the pane_id so the frontend knows which chart to update
        response = {
            "pane_id": pane_id,
            "tick": tick_data
        }
        try:
            ws.send(json.dumps(response))
        except Exception as e:
            # Client probably disconnected, callback will be removed on close
            pass

    try:
        while True:
            data_str = ws.receive()
            if not data_str:
                break
                
            try:
                msg = json.loads(data_str)
                action = msg.get('action')  # 'subscribe' or 'unsubscribe'
                pane_id = msg.get('pane_id')
                source = msg.get('source')
                symbol = msg.get('symbol')
                timeframe = msg.get('timeframe')
                
                if not pane_id or not action:
                    continue
                    
                pane_id = int(pane_id)
                
                if action == 'subscribe':
                    if not source or not symbol or not timeframe:
                        continue
                        
                    # If pane was already subscribed, unsubscribe first
                    if pane_id in socket_subs:
                        old_source, old_symbol, old_timeframe, old_cb = socket_subs[pane_id]
                        subscription_manager.unsubscribe(old_source, old_symbol, old_timeframe, old_cb)
                        
                    # Create a customized callback bound to this pane_id
                    cb = lambda tick, p=pane_id: on_tick_callback(tick, p)
                    
                    # Register subscription
                    subscription_manager.subscribe(source, symbol, timeframe, cb)
                    socket_subs[pane_id] = (source, symbol, timeframe, cb)
                    
                elif action == 'unsubscribe':
                    if pane_id in socket_subs:
                        old_source, old_symbol, old_timeframe, old_cb = socket_subs.pop(pane_id)
                        subscription_manager.unsubscribe(old_source, old_symbol, old_timeframe, old_cb)
                        
            except json.JSONDecodeError:
                print(f"[WS] Received invalid JSON: {data_str}")
            except Exception as e:
                print(f"[WS] Error processing message: {e}")
                
    except Exception as e:
        print(f"[WS] Client error: {e}")
    finally:
        print(f"[WS] Client disconnected. Cleaning up subscriptions.")
        # Clean up all active subscriptions for this socket
        for pane_id, (source, symbol, timeframe, cb) in socket_subs.items():
            subscription_manager.unsubscribe(source, symbol, timeframe, cb)
        socket_subs.clear()

if __name__ == '__main__':
    # Disable reloader in thread-based WS to prevent duplicate background workers
    app.run(host='0.0.0.0', port=5000, debug=True, use_reloader=False)
