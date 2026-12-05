#!/usr/bin/env python3
"""
Лента реальных сделок Polymarket (публичный WebSocket, канал market, событие last_trade_price).
Используется и маркет-мейкинг-симулятором (mm_sim.py), и основным ботом (симуляция лимитных заявок).
Только чтение публичных данных, никаких ордеров.
"""
import json, time, threading, logging

log = logging.getLogger('tape')
EPS = 1e-9

# ============================ ЛЕНТА СДЕЛОК (WebSocket) ============================
WSS = 'wss://ws-subscriptions-clob.polymarket.com/ws/market'


class Feed:
    """Публичный WebSocket Polymarket (канал market): события last_trade_price -> буфер сделок по токенам."""
    def __init__(self):
        self.lock = threading.RLock()
        self.seq = 0
        self.total = 0
        self.buf = {}                 # asset -> [(seq, ts_ms, price, size, side)]
        self.want = set()
        self.quote = {}               # asset -> (best_bid, best_ask) из последнего опроса стакана
        self.cal = {'SELL': [0, 0], 'BUY': [0, 0]}     # [ближе к bid, ближе к ask]
        self.flip = False             # True, если поле side означает сторону мейкера, а не тейкера
        self.connected = False
        self.initial_sent = False
        self.ws = None
        self.started = False
        self.fee_bps = {}           # fee_rate_bps -> сколько раз встретилось (диагностика)
        try:
            import websocket          # noqa: F401
            self.enabled = True
        except Exception:
            self.enabled = False

    # --- данные
    def ingest(self, ev):
        if not isinstance(ev, dict) or ev.get('event_type') != 'last_trade_price':
            return
        try:
            asset = str(ev['asset_id']); price = float(ev['price']); size = float(ev['size'])
            side = str(ev.get('side', '')).upper()
            ts = int(float(ev.get('timestamp', 0) or 0))
        except Exception:
            return
        with self.lock:
            if asset not in self.want:
                return
            self.seq += 1; self.total += 1
            fb = str(ev.get('fee_rate_bps'))
            self.fee_bps[fb] = self.fee_bps.get(fb, 0) + 1
            lst = self.buf.setdefault(asset, [])
            lst.append((self.seq, ts, price, size, side))
            if len(lst) > 5000:
                del lst[:1000]
            if self.total <= 3:
                log.info('WS пример сделки: %s', ev)
            self._calibrate(asset, price, side)

    def _calibrate(self, asset, price, side):
        q = self.quote.get(asset)
        if not q or side not in self.cal or q[0] is None or q[1] is None:
            return
        near_bid = abs(price - q[0]) <= abs(price - q[1])
        self.cal[side][0 if near_bid else 1] += 1
        n = sum(self.cal['SELL']) + sum(self.cal['BUY'])
        if n >= 40 and sum(self.cal['SELL']) and sum(self.cal['BUY']):
            score = (self.cal['SELL'][0] / sum(self.cal['SELL']) + self.cal['BUY'][1] / sum(self.cal['BUY'])) / 2
            if score < 0.4:
                self.flip = True
            elif score > 0.6:
                self.flip = False

    def is_sell(self, side):
        """Тейкер продаёт (бьёт по заявкам на покупку)?"""
        return (side == 'BUY') if self.flip else (side == 'SELL')

    def set_quote(self, asset, bb, ba):
        self.quote[asset] = (bb, ba)

    def cur_seq(self):
        with self.lock:
            return self.seq

    def pop_new(self, asset, cursor):
        with self.lock:
            new = [t for t in self.buf.get(asset, []) if t[0] > cursor]
            return new, self.seq

    # --- подписки
    def subscribe(self, assets):
        with self.lock:
            self.want.update(assets)
        self._send_sub(assets, 'subscribe')

    def unsubscribe(self, assets):
        with self.lock:
            for a in assets:
                self.want.discard(a); self.buf.pop(a, None); self.quote.pop(a, None)
        self._send_sub(assets, 'unsubscribe')

    def _send_sub(self, assets, op):
        ws = self.ws
        if not (self.connected and ws):
            return
        try:
            if op == 'subscribe' and not self.initial_sent:
                with self.lock:
                    allw = list(self.want)
                ws.send(json.dumps({'assets_ids': allw, 'type': 'market'})); self.initial_sent = True
            elif self.initial_sent:
                ws.send(json.dumps({'operation': op, 'assets_ids': list(assets)}))
        except Exception as e:
            log.warning('WS %s: %s', op, e)

    # --- соединение
    def start(self):
        if not self.enabled:
            log.warning('Нет библиотеки websocket-client: лента сделок отключена')
            return False
        if self.started:
            return True
        self.started = True
        threading.Thread(target=self._run, daemon=True, name='tape-ws').start()
        return True

    def _run(self):
        import websocket
        while True:
            try:
                self.ws = websocket.WebSocketApp(WSS, on_open=self._on_open, on_message=self._on_msg,
                                                 on_close=self._on_close, on_error=self._on_err)
                self.ws.run_forever()
            except Exception as e:
                log.warning('WS: %s', e)
            self.connected = False; self.initial_sent = False
            time.sleep(3)

    def _on_open(self, ws):
        self.connected = True; self.initial_sent = False
        log.info('WS подключён')
        with self.lock:
            allw = list(self.want)
        if allw:
            try:
                ws.send(json.dumps({'assets_ids': allw, 'type': 'market'})); self.initial_sent = True
            except Exception as e:
                log.warning('WS send: %s', e)
        threading.Thread(target=self._pinger, args=(ws,), daemon=True).start()

    def _pinger(self, ws):
        while self.ws is ws and self.connected:
            time.sleep(10)
            if not self.initial_sent:      # без подписки сервер считает PING мусором (код 1008)
                continue
            try:
                ws.send('PING')
            except Exception:
                break

    def _on_msg(self, ws, raw):
        if raw in ('PONG', 'pong'):
            return
        try:
            data = json.loads(raw)
        except Exception:
            return
        for ev in (data if isinstance(data, list) else [data]):
            self.ingest(ev)

    def _on_close(self, ws, *a):
        self.connected = False; self.initial_sent = False

    def _on_err(self, ws, err):
        log.warning('WS ошибка: %s', err)


FEED = Feed()
