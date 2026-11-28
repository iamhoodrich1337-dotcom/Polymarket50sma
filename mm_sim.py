#!/usr/bin/env python3
"""
Симулятор маркет-мейкинга на бумаге для 15-минутных крипторынков Polymarket (Up/Down).
НИКАКИХ реальных ордеров: только чтение публичных стаканов и виртуальные заявки.

Идея: на каждом рынке выставляем виртуальные заявки на ПОКУПКУ Up и на ПОКУПКУ Down вокруг лучшей цены.
Если исполнились обе — пара стоит меньше 1$, а выплата ровно 1$ => гарантированная прибыль (спред).
Если исполнилась только одна сторона — достраиваем пару по цене, дающей минимум lock_edge, а перед концом окна
остаток продаём по рынку (тейкер, с комиссией). Это и есть инвентарный риск и «неблагоприятный отбор»:
заявку чаще исполняют именно тогда, когда цена идёт против нас.

Как моделируется исполнение (по опросу стакана каждые MM_POLL_SEC секунд):
  * «cross»: лучшая цена продажи опустилась до нашей цены заявки -> рынок прошёл сквозь нас, заявка исполнена целиком
    (это неблагоприятный отбор, учитывается всегда);
  * «passive»: объём на нашем уровне стакана уменьшился (сделки/отмены). Мы не знаем, что из этого сделки, поэтому
    считаем сразу ТРИ сценария: доля уменьшения, засчитываемая как исполнение, = 0 / 0.25 / 0.5 (MM_FILL_CREDITS).
    Сначала «съедается» очередь перед нами.
  * «лента» (tape): реальные сделки из WebSocket Polymarket (событие last_trade_price). Наша заявка исполняется, только
    когда по этой цене или ниже реально проходят сделки продавца-тейкера; перед нами стоит очередь, которую сначала
    «съедают» сделки (отмены чужих заявок уменьшают очередь пропорционально). Это самый честный из сценариев.
Награды/ребейты мейкера НЕ учитываются (консервативно). Комиссия мейкера 0, тейкерский выход — по формуле.
Результат — оценка, а не гарантия: честной очереди исполнения у нас нет.
"""
import os, sys, time, json, csv, math, threading, logging
import requests

log = logging.getLogger('mm')


def _env(name, default, cast=str):
    v = os.environ.get(name)
    if v is None or v == '':
        return default
    if cast is bool:
        return v.strip().lower() in ('1', 'true', 'yes', 'y', 'on')
    try:
        return cast(v)
    except Exception:
        return default


CFG = dict(
    enabled=_env('MM_ENABLED', True, bool),
    coins=[c.strip().upper() for c in _env('MM_COINS', 'BTC,ETH,SOL,XRP').split(',') if c.strip()],
    shares=_env('MM_SHARES', 10.0, float),               # размер котировки на сторону, акций
    bankroll=_env('MM_BANKROLL', 100.0, float),          # отдельный бумажный банк симулятора, $
    poll_sec=_env('MM_POLL_SEC', 4, int),
    start_delay_sec=_env('MM_START_DELAY_SEC', 10, int),
    stop_quote_sec=_env('MM_STOP_QUOTE_SEC', 180, int),  # за сколько секунд до конца окна снимаем заявки
    unwind_sec=_env('MM_UNWIND_SEC', 90, int),           # за сколько секунд до конца продаём непарный остаток
    min_gap=_env('MM_MIN_GAP', 0.01, float),             # минимальный спред для котировки: 1 - bid_up - bid_down
    lock_edge=_env('MM_LOCK_EDGE', 0.01, float),         # минимальный гарантированный плюс при достройке пары ($/акция)
    fee_rate=_env('MM_TAKER_FEE_RATE', _env('FEE_RATE', 0.07, float), float),
    credits=[float(x) for x in _env('MM_FILL_CREDITS', '0,0.25,0.5').split(',') if x.strip() != ''],
    notify_hours=_env('MM_NOTIFY_HOURS', 6.0, float),
    data_dir=_env('DATA_DIR', '.'),
    window_sec=900,
)
GAMMA = 'https://gamma-api.polymarket.com'
CLOB = 'https://clob.polymarket.com'
EPS = 1e-9
_now = time.time
LOCK = threading.RLock()
STATS = {}          # credit(str) -> dict
_notify = lambda m: None


def _path(name):
    os.makedirs(CFG['data_dir'], exist_ok=True)
    return os.path.join(CFG['data_dir'], name)


# ============================ ВВОД-ВЫВОД (публичные API) ============================
def _loads(x):
    return json.loads(x) if isinstance(x, str) else x


def get_market(coin, start):
    slug = f'{coin.lower()}-updown-15m-{start}'
    for p in ('events', 'markets'):
        try:
            data = requests.get(f'{GAMMA}/{p}', params={'slug': slug}, timeout=10).json()
        except Exception as e:
            log.warning('Gamma %s: %s', p, e); continue
        if not data:
            continue
        item = data[0] if isinstance(data, list) else data
        m = item['markets'][0] if p == 'events' and item.get('markets') else item
        outcomes = [str(o).lower() for o in _loads(m.get('outcomes', '[]'))]
        tokens = _loads(m.get('clobTokenIds', '[]'))
        if len(outcomes) == len(tokens) and 'up' in outcomes and 'down' in outcomes:
            tick = float(m.get('orderPriceMinTickSize') or 0.01)
            return dict(slug=slug, tokens=dict(zip(outcomes, tokens)), tick=tick, raw=m)
    return None


def fetch_book(token):
    b = requests.get(f'{CLOB}/book', params={'token_id': token}, timeout=10).json()
    bids = sorted([(float(x['price']), float(x['size'])) for x in b.get('bids', []) if float(x['size']) > 0], reverse=True)
    asks = sorted([(float(x['price']), float(x['size'])) for x in b.get('asks', []) if float(x['size']) > 0])
    return bids, asks


def get_result(coin, start):
    mk = get_market(coin, start)
    if not mk:
        return None
    m = mk['raw']
    try:
        prices = [float(x) for x in _loads(m.get('outcomePrices', '[]'))]
        outcomes = [str(o).lower() for o in _loads(m.get('outcomes', '[]'))]
        if m.get('closed') and prices and max(prices) >= 0.99:
            return outcomes[prices.index(max(prices))]
    except Exception:
        pass
    return None


def taker_fee(shares, price, rate):
    return shares * rate * price * (1 - price)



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
            log.warning('Нет библиотеки websocket-client: сценарий «лента» отключён')
            return False
        threading.Thread(target=self._run, daemon=True, name='mm-ws').start()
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


# ============================ МОДЕЛЬ ============================
def floor_tick(x, tick):
    return round(math.floor(x / tick + 1e-9) * tick, 4)


def level_size(bids, price):
    return sum(s for p, s in bids if abs(p - price) < 1e-9)


class Order:
    __slots__ = ('price', 'size', 'filled', 'queue', 'last_level', 'seq')

    def __init__(self, price, size, queue, seq=0):
        self.price, self.size, self.filled, self.queue, self.last_level, self.seq = price, size, 0.0, queue, queue, seq


class ScState:
    """Состояние одного сценария (доля «пассивных» исполнений) в одном окне."""
    def __init__(self, credit):
        self.credit = credit                       # None = сценарий «лента» (реальные сделки)
        self.key = 'tape' if credit is None else str(credit)
        self.orders = {'up': None, 'down': None}
        self.qty = {'up': 0.0, 'down': 0.0}
        self.cost = {'up': 0.0, 'down': 0.0}
        self.bought = {'up': 0.0, 'down': 0.0}       # всего куплено (для статистики пар)
        self.cross_sh = 0.0
        self.pass_sh = 0.0
        self.proceeds = 0.0
        self.unwound_sh = 0.0


def other(t):
    return 'down' if t == 'up' else 'up'


def apply_fills(sc, books):
    for t in ('up', 'down'):
        o = sc.orders[t]
        if o is None:
            continue
        bids, asks = books[t]
        best_ask = asks[0][0] if asks else None
        rem = o.size - o.filled
        got, kind = 0.0, None
        if best_ask is not None and best_ask <= o.price + EPS:
            got, kind = rem, 'cross'                                  # рынок прошёл сквозь нас
        else:
            lvl = level_size(bids, o.price)
            dec = max(0.0, o.last_level - lvl)
            o.last_level = lvl
            credit_amt = sc.credit * dec
            if credit_amt > 0:
                if o.queue > 0:
                    use = min(o.queue, credit_amt)
                    o.queue -= use; credit_amt -= use
                if credit_amt > 0 and o.queue <= EPS:
                    got, kind = min(rem, credit_amt), 'passive'
        if got > EPS:
            sc.qty[t] += got; sc.bought[t] += got; sc.cost[t] += got * o.price
            if kind == 'cross':
                sc.cross_sh += got
            else:
                sc.pass_sh += got
            o.filled += got
            if o.filled >= o.size - EPS:
                sc.orders[t] = None


def _fill(sc, t, o, got, kind):
    sc.qty[t] += got; sc.bought[t] += got; sc.cost[t] += got * o.price
    if kind == 'cross':
        sc.cross_sh += got
    else:
        sc.pass_sh += got
    o.filled += got
    if o.filled >= o.size - EPS:
        sc.orders[t] = None


def apply_tape(sc, trades, books):
    """Исполнение по реальной ленте сделок: сначала съедается очередь перед нами, потом исполняемся мы."""
    for t in ('up', 'down'):
        o = sc.orders[t]
        if o is None:
            continue
        bids, _ = books[t]
        at_level = 0.0
        for seq, ts, price, size, side in trades[t]:
            o = sc.orders[t]
            if o is None:
                break
            if seq <= o.seq or not FEED.is_sell(side):
                continue
            rem = o.size - o.filled
            if price < o.price - EPS:                              # цена прошла сквозь наш уровень
                _fill(sc, t, o, rem, 'cross')
            elif abs(price - o.price) < EPS:                       # сделка ровно на нашем уровне
                at_level += size
                vol = size
                if o.queue > 0:
                    use = min(o.queue, vol); o.queue -= use; vol -= use
                if vol > EPS and o.queue <= EPS:
                    _fill(sc, t, o, min(rem, vol), 'passive')
        o = sc.orders[t]
        if o is not None:                                          # отмены: уменьшение уровня без сделок
            lvl = level_size(bids, o.price)
            cancels = max(0.0, (o.last_level - lvl) - at_level)
            if cancels > EPS and o.last_level > EPS:
                o.queue = max(0.0, o.queue - cancels * o.queue / o.last_level)
            o.last_level = lvl


def requote(sc, books, tick, bank):
    """Выставляет/переставляет заявки: присоединяемся к лучшей цене покупки, не улучшая её."""
    for t in ('up', 'down'):
        o_t = other(t)
        need = CFG['shares'] - sc.qty[t]
        if need <= EPS:
            sc.orders[t] = None
            continue
        bids, asks = books[t]
        obids = books[o_t][0]
        price = None
        if bids:
            if sc.qty[o_t] > sc.qty[t] + EPS:                          # достраиваем пару
                avg = sc.cost[o_t] / sc.qty[o_t]
                cap = floor_tick(1 - avg - CFG['lock_edge'], tick)
                cands = [p for p, _ in bids if p <= cap + EPS]
                if cands:
                    price = max(cands)
            elif obids and (1 - bids[0][0] - obids[0][0]) >= CFG['min_gap'] - EPS:
                price = bids[0][0]
        cur = sc.orders[t]
        if price is None:
            sc.orders[t] = None
            continue
        if cur is not None and abs(cur.price - price) < EPS and abs((cur.size - cur.filled) - need) < 1e-6:
            continue
        if sum(sc.cost.values()) + price * need > bank:
            sc.orders[t] = None
            continue
        sc.orders[t] = Order(price, need, level_size(bids, price), FEED.cur_seq())   # новая заявка: в хвост очереди


def unwind(sc, books):
    """Продаём непарный остаток по рынку (тейкер)."""
    for t in ('up', 'down'):
        extra = sc.qty[t] - sc.qty[other(t)]
        if extra <= EPS:
            continue
        bids, _ = books[t]
        rem = extra
        for p, s in bids:
            take = min(rem, s)
            sc.proceeds += take * p - taker_fee(take, p, CFG['fee_rate'])
            sc.qty[t] -= take; sc.unwound_sh += take; rem -= take
            if rem <= EPS:
                break


class WindowSim:
    def __init__(self, coin, start, mk):
        self.coin, self.start, self.mk = coin, start, mk
        self.sc = ([ScState(None)] if FEED.enabled else []) + [ScState(c) for c in CFG['credits']]
        self.phase = 'quoting'
        self.next_poll = 0.0
        self.cursor = {'up': FEED.cur_seq(), 'down': FEED.cur_seq()}
        if FEED.enabled:
            FEED.subscribe(list(mk['tokens'].values()))

    def release(self):
        if FEED.enabled:
            FEED.unsubscribe(list(self.mk['tokens'].values()))

    def books(self):
        bk = {t: fetch_book(self.mk['tokens'][t]) for t in ('up', 'down')}
        for t in ('up', 'down'):
            bids, asks = bk[t]
            FEED.set_quote(self.mk['tokens'][t], bids[0][0] if bids else None, asks[0][0] if asks else None)
        return bk

    def step(self, books):
        trades = {}
        for t in ('up', 'down'):
            trades[t], self.cursor[t] = FEED.pop_new(self.mk['tokens'][t], self.cursor[t])
        for sc in self.sc:
            if sc.credit is None:
                apply_tape(sc, trades, books)
            else:
                apply_fills(sc, books)
            requote(sc, books, self.mk['tick'], STATS[sc.key]['bank'])

    def cancel_all(self):
        for sc in self.sc:
            sc.orders = {'up': None, 'down': None}

    def do_unwind(self, books):
        for sc in self.sc:
            unwind(sc, books)

    def finish(self, winner):
        for sc in self.sc:
            payout = sc.qty[winner]
            cost = sum(sc.cost.values())
            vol = cost
            pnl = payout + sc.proceeds - cost
            st = STATS[sc.key]
            st['bank'] += pnl
            st['pnl'] += pnl
            st['peak'] = max(st['peak'], st['bank'])
            st['maxdd'] = max(st['maxdd'], (st['peak'] - st['bank']) / st['peak'] if st['peak'] > 0 else 0)
            if vol > 0:
                st['windows'] += 1
                st['volume'] += vol
                st['pair_sh'] += min(sc.bought['up'], sc.bought['down'])
                st['fill_sh'] += sc.bought['up'] + sc.bought['down']
                st['cross_sh'] += sc.cross_sh
                st['pass_sh'] += sc.pass_sh
                st['unwound_sh'] += sc.unwound_sh
                st['recent'].append([self.coin, self.start, round(pnl, 3), round(vol, 2)])
                st['recent'] = st['recent'][-12:]
                _log_row(sc.credit, self, winner, pnl, vol, sc)
        save_stats()

    def void(self):
        self.release()
        log.warning('%s %d: итог рынка не получен — окно пропущено', self.coin, self.start)


# ============================ ДВИЖОК ============================
class Engine:
    def __init__(self):
        self.sims = {}
        self.seen = set()
        self.last_notify = _now()

    def tick(self, now):
        W = CFG['window_sec']
        T = int(now // W * W)
        age0 = now - T
        if CFG['start_delay_sec'] <= age0 < W - CFG['stop_quote_sec']:
            for coin in CFG['coins']:
                key = (coin, T)
                if key in self.seen:
                    continue
                self.seen.add(key)
                try:
                    mk = get_market(coin, T)
                except Exception as e:
                    log.warning('%s: рынок: %s', coin, e); mk = None
                if mk:
                    self.sims[key] = WindowSim(coin, T, mk)
                else:
                    log.info('%s: рынок %s-updown-15m-%d не найден', coin, coin.lower(), T)
        for key, sim in list(self.sims.items()):
            age = now - sim.start
            try:
                if sim.phase == 'quoting':
                    if age >= W - CFG['stop_quote_sec']:
                        sim.cancel_all(); sim.phase = 'wait_unwind'
                    elif now >= sim.next_poll:
                        sim.next_poll = now + CFG['poll_sec']
                        sim.step(sim.books())
                if sim.phase == 'wait_unwind' and age >= W - CFG['unwind_sec']:
                    sim.do_unwind(sim.books()); sim.phase = 'await_result'
                if sim.phase == 'await_result' and age >= W + 45:
                    res = get_result(sim.coin, sim.start)
                    if res:
                        sim.finish(res); sim.release(); del self.sims[key]
                    elif age > 3 * 3600:
                        sim.void(); del self.sims[key]
            except Exception as e:
                log.warning('%s %d: ошибка симуляции: %s', sim.coin, sim.start, e)
                if age > W + 3600:
                    self.sims.pop(key, None)
        if len(self.seen) > 2000:
            self.seen = {k for k in self.seen if k[1] > T - 6 * 3600}
        if CFG['notify_hours'] > 0 and now - self.last_notify >= CFG['notify_hours'] * 3600:
            self.last_notify = now
            _notify(summary_text())


# ============================ СТАТИСТИКА ============================
def new_stats():
    b = CFG['bankroll']
    return dict(bank=b, start=b, peak=b, maxdd=0.0, pnl=0.0, volume=0.0, windows=0, pair_sh=0.0, fill_sh=0.0,
                cross_sh=0.0, pass_sh=0.0, unwound_sh=0.0, recent=[])


def load_stats():
    global STATS
    STATS = {k: new_stats() for k in (['tape'] if FEED.enabled else []) + [str(c) for c in CFG['credits']]}
    p = _path('mm_state.json')
    if os.path.exists(p):
        try:
            old = json.load(open(p))
            for k, v in old.items():
                if k in STATS and abs(v.get('start', 0) - CFG['bankroll']) < 1e-9:
                    STATS[k].update(v)
        except Exception as e:
            log.warning('mm_state: %s', e)


def save_stats():
    with LOCK:
        json.dump(STATS, open(_path('mm_state.json'), 'w'), indent=1)


def _log_row(credit, sim, winner, pnl, vol, sc):
    p = _path('mm_trades.csv')
    new = not os.path.exists(p)
    with open(p, 'a', newline='') as f:
        w = csv.writer(f)
        if new:
            w.writerow(['time', 'coin', 'window', 'scenario_credit', 'winner', 'up_bought', 'down_bought', 'cross_sh',
                        'passive_sh', 'unwound_sh', 'volume', 'pnl'])
        w.writerow([time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime()), sim.coin, sim.start, credit, winner,
                    round(sc.bought['up'], 2), round(sc.bought['down'], 2), round(sc.cross_sh, 2), round(sc.pass_sh, 2),
                    round(sc.unwound_sh, 2), round(vol, 2), round(pnl, 4)])


def summary_text():
    lines = ['📊 Симулятор маркет-мейкинга (бумага):']
    for k, s in STATS.items():
        cents = s['pnl'] / s['volume'] * 100 if s['volume'] else 0
        lines.append(f"сценарий {'лента' if k == 'tape' else k}: окон {s['windows']}, pnl {s['pnl']:+.2f}$ ({cents:+.2f}¢ на 1$ оборота), банк {s['bank']:.2f}$")
    return '\n'.join(lines)


def render_card():
    import html
    e = html.escape
    rows = ''
    for k, s in STATS.items():
        cents = s['pnl'] / s['volume'] * 100 if s['volume'] else 0
        pairs = s['pair_sh'] * 2 / s['fill_sh'] * 100 if s['fill_sh'] else 0
        adv = s['cross_sh'] / (s['cross_sh'] + s['pass_sh']) * 100 if (s['cross_sh'] + s['pass_sh']) else 0
        cls = 'g' if s['pnl'] > 0 else ('r' if s['pnl'] < 0 else '')
        rows += (f"<tr><td>{'лента' if k == 'tape' else e(k)}</td><td>{s['windows']}</td><td class='{cls}'>{s['pnl']:+.2f}</td>"
                 f"<td>{cents:+.2f}</td><td>{pairs:.0f}%</td><td>{adv:.0f}%</td><td>{s['maxdd'] * 100:.0f}%</td></tr>")
    mid = STATS.get('tape') or STATS.get('0.25') or (list(STATS.values())[0] if STATS else None)
    nshow = 'ленты' if 'tape' in STATS else '0.25'
    cal_n = sum(FEED.cal['SELL']) + sum(FEED.cal['BUY'])
    feed_line = ('нет библиотеки websocket-client — сценарий «лента» выключен' if not FEED.enabled else
                 f"лента: {'подключена' if FEED.connected else 'НЕТ СВЯЗИ'}, сделок получено {FEED.total}; "
                 f"side = {'сторона мейкера (инверсия)' if FEED.flip else 'сторона тейкера'} (калибровка по {cal_n} сделкам)")
    rec = ''
    if mid:
        rec = ''.join(f"<li>{e(str(r[0]))} · {r[2]:+.2f}$ из {r[3]:.2f}$</li>" for r in mid['recent'][::-1][:8]) or '<li>нет</li>'
    return f"""<div class=card><b>Маркет-мейкинг (симуляция, бумага)</b><br>
<span style="font-size:12px;color:#999">«лента» — исполнение по реальным сделкам с очередью (самый честный сценарий). Остальные — доля уменьшения очереди,
засчитанная как исполнение (0 = только неблагоприятные). Ребейты не учтены. Оценка, не гарантия.</span><br>
<span style="font-size:12px;color:#999">{e(feed_line)}</span>
<table><tr><th>сценарий</th><th>окон</th><th>pnl $</th><th>¢/1$</th><th>пары</th><th>adverse</th><th>просадка</th></tr>{rows}</table>
<div style="font-size:12px;color:#999;margin-top:6px">Последние окна (сценарий {nshow}):<ul>{rec}</ul></div></div>"""


# ============================ ЗАПУСК ============================
def start(notify=None, data_dir=None):
    global _notify
    if not CFG['enabled']:
        return None
    if notify:
        _notify = notify
    if data_dir:
        CFG['data_dir'] = data_dir
    FEED.start()
    load_stats()
    eng = Engine()

    def loop():
        log.info('MM-симулятор запущен: %s, сценарии %s', ','.join(CFG['coins']), CFG['credits'])
        while True:
            try:
                eng.tick(_now())
            except Exception as e:
                log.error('MM цикл: %s', e)
            time.sleep(1)

    t = threading.Thread(target=loop, daemon=True, name='mm-sim')
    t.start()
    return t


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s', stream=sys.stdout)
    start(notify=lambda m: log.info(m))
    while True:
        time.sleep(3600)
