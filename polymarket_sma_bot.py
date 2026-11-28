#!/usr/bin/env python3
"""
Polymarket-бот: SMA50 на рынках "Up or Down" 15 минут. Предназначен для Railway (или любого сервера).
По умолчанию РЕЖИМ БУМАГИ: ставки симулируются по реальным ценам стакана, деньги не тратятся.
Все настройки и риск-менеджмент — через переменные окружения (см. README.md).
"""
import os, sys, time, json, csv, html, logging, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs
import numpy as np
import pandas as pd
import requests


def env(name, default, cast=str):
    v = os.environ.get(name)
    if v is None or v == '':
        return default
    if cast is bool:
        return v.strip().lower() in ('1', 'true', 'yes', 'y', 'on')
    try:
        return cast(v)
    except Exception:
        return default


# ============================ НАСТРОЙКИ (из переменных окружения) ============================
CFG = dict(
    live=env('LIVE', False, bool),                      # LIVE=true + CONFIRM_LIVE=YES -> реальные деньги
    pause=env('PAUSE', False, bool),                    # PAUSE=true -> новые ставки не открываются
    bankroll=env('BANKROLL', 100.0, float),             # твой банк, $ (смена значения = пересчёт от нового банка)
    stake_pct=env('STAKE_PCT', 3.0, float),             # ставка = % от ТЕКУЩЕГО банка
    max_stake_usd=env('MAX_STAKE_USD', 25.0, float),    # потолок ставки в $ (ликвидность), 0 = без потолка
    max_daily_loss_pct=env('MAX_DAILY_LOSS_PCT', 10.0, float),   # дневной лимит убытка, % от банка на начало суток (UTC)
    max_drawdown_pct=env('MAX_DRAWDOWN_PCT', 30.0, float),       # просадка от пика -> полная остановка
    max_consecutive_losses=env('MAX_CONSEC_LOSSES', 8, int),
    max_trades_per_window=env('MAX_TRADES_PER_WINDOW', 2, int),  # монеты коррелируют
    max_trades_per_day=env('MAX_TRADES_PER_DAY', 40, int),       # потолок числа ставок за сутки (UTC)
    max_entry_delay_sec=env('MAX_ENTRY_DELAY_SEC', 60, int),     # не ставим, если окно уже идёт дольше (после рестарта)
    coins=[c.strip().upper() for c in env('COINS', 'SOL,ETH,XRP,BTC').split(',') if c.strip()],
    mode=env('MODE', 'contrarian'),                     # contrarian | trend
    k=env('K', 2.0, float),                             # фильтр |close-SMA|/ATR >= K
    max_entry_price=env('MAX_ENTRY_PRICE', 0.55, float),
    fee_rate=env('FEE_RATE', 0.07, float),              # ~3.5% при цене 0.50 (актуально для 15m крипторынков); fee = shares*rate*p*(1-p)
    min_shares=env('MIN_SHARES', 5.0, float),           # минимальный ордер в акциях (если рынок не сообщает свой)
    sma_period=50, atr_period=14, candle_tf='15m', window_sec=900,
    start_delay_sec=env('START_DELAY_SEC', 6, int),
    exchanges=['okx', 'bybit', 'binanceusdm', 'kucoinfutures'],
    data_dir=env('DATA_DIR', '.'),
    dash_token=env('DASH_TOKEN', ''),                   # пароль для веб-панели (?token=...)
    tg_token=env('TG_BOT_TOKEN', ''), tg_chat=env('TG_CHAT_ID', ''),
)
GAMMA = 'https://gamma-api.polymarket.com'
CLOB = 'https://clob.polymarket.com'
log = logging.getLogger('bot')
LOCK = threading.Lock()
STATE = {}
START_TIME = time.time()


def path(name):
    os.makedirs(CFG['data_dir'], exist_ok=True)
    return os.path.join(CFG['data_dir'], name)


def notify(msg):
    log.info('NOTIFY: %s', msg)
    if CFG['tg_token'] and CFG['tg_chat']:
        try:
            requests.post(f"https://api.telegram.org/bot{CFG['tg_token']}/sendMessage",
                          data={'chat_id': CFG['tg_chat'], 'text': msg}, timeout=10)
        except Exception as e:
            log.warning('telegram: %s', e)


# ============================ СИГНАЛ ============================
def compute_signal(df, cfg=CFG):
    if len(df) < cfg['sma_period'] + cfg['atr_period'] + 2:
        return None, 0.0
    close = df['close']
    sma = close.rolling(cfg['sma_period']).mean()
    pc = close.shift(1)
    tr = pd.concat([df['high'] - df['low'], (df['high'] - pc).abs(), (df['low'] - pc).abs()], axis=1).max(axis=1)
    atr = tr.rolling(cfg['atr_period']).mean()
    a, s, c = atr.iloc[-1], sma.iloc[-1], close.iloc[-1]
    if not (a > 0) or np.isnan(s):
        return None, 0.0
    dist = float((c - s) / a)
    if abs(dist) < cfg['k']:
        return None, dist
    up = dist > 0
    if cfg['mode'] == 'contrarian':
        up = not up
    return ('Up' if up else 'Down'), dist


def taker_fee(shares, price, rate):
    return shares * rate * price * (1 - price)


def stake_usd(bankroll):
    s = bankroll * CFG['stake_pct'] / 100.0
    if CFG['max_stake_usd'] > 0:
        s = min(s, CFG['max_stake_usd'])
    return s


# ============================ ДАННЫЕ ============================
_ex = None
def get_exchange():
    global _ex
    if _ex is not None:
        return _ex
    import ccxt
    for name in CFG['exchanges']:
        try:
            ex = getattr(ccxt, name)({'enableRateLimit': True})
            ex.load_markets()
            ex.fetch_ohlcv('BTC/USDT:USDT', '15m', limit=5)
            log.info('Биржа для свечей: %s', name)
            _ex = ex
            return ex
        except Exception as e:
            log.warning('%s недоступна: %s', name, str(e)[:80])
    raise RuntimeError('Нет доступной биржи для свечей')


def closed_candles(coin, window_start, limit=150):
    rows = get_exchange().fetch_ohlcv(f'{coin}/USDT:USDT', CFG['candle_tf'], limit=limit)
    df = pd.DataFrame(rows, columns=['ts', 'open', 'high', 'low', 'close', 'volume'])
    return df[df['ts'] < window_start * 1000].reset_index(drop=True)


def _loads(x):
    return json.loads(x) if isinstance(x, str) else x


def get_market(coin, window_start):
    slug = f'{coin.lower()}-updown-15m-{window_start}'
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
            return dict(slug=slug, tokens=dict(zip(outcomes, tokens)), raw=m)
    return None


def get_book(token_id):
    b = requests.get(f'{CLOB}/book', params={'token_id': token_id}, timeout=10).json()
    return sorted([(float(x['price']), float(x['size'])) for x in b.get('asks', [])])


def avg_buy_price(asks, shares, max_price):
    """Возвращает (средняя цена, худшая цена уровня) для покупки `shares` акций, либо (None, None)."""
    need, cost = shares, 0.0
    for price, size in asks:
        if price > max_price:
            break
        take = min(need, size)
        cost += take * price; need -= take
        if need <= 1e-9:
            return cost / shares, price
    return None, None


def market_result(coin, window_start):
    mk = get_market(coin, window_start)
    if not mk:
        return None
    m = mk['raw']
    try:
        prices = [float(x) for x in _loads(m.get('outcomePrices', '[]'))]
        outcomes = [str(o).lower() for o in _loads(m.get('outcomes', '[]'))]
        if m.get('closed') and prices and max(prices) >= 0.99:
            return outcomes[int(np.argmax(prices))]
    except Exception:
        pass
    return None


def candle_result(coin, window_start):
    rows = get_exchange().fetch_ohlcv(f'{coin}/USDT:USDT', CFG['candle_tf'], since=window_start * 1000, limit=2)
    for ts, o, h, l, c, v in rows:
        if ts == window_start * 1000:
            return 'up' if c >= o else 'down'
    return None


# ============================ СОСТОЯНИЕ ============================
def new_state():
    b = CFG['bankroll']
    return dict(bankroll=b, start_bankroll=b, peak=b, pending=[], day='', day_start=b, day_pnl=0.0,
                consec_losses=0, halted='', total_pnl=0.0, wins=0, losses=0,
                placed=[], day_trades=0, last_window=0)


def load_state():
    st = new_state()
    if os.path.exists(path('bot_state.json')):
        st.update(json.load(open(path('bot_state.json'))))
        if abs(st['start_bankroll'] - CFG['bankroll']) > 1e-9:      # сменили BANKROLL -> перезапуск от нового банка
            log.warning('BANKROLL изменён (%.2f -> %.2f): пересчёт от нового банка', st['start_bankroll'], CFG['bankroll'])
            keep = st['pending']
            st = new_state(); st['pending'] = keep
    if env('RESET_HALT', False, bool):                              # снять остановку по риску
        st['halted'] = ''; st['consec_losses'] = 0; st['peak'] = st['bankroll']
        log.warning('RESET_HALT: остановка снята, пик банка = %.2f$ (потом удали переменную RESET_HALT)', st['bankroll'])
    return st


def save_state(st):
    with LOCK:
        json.dump(st, open(path('bot_state.json'), 'w'), indent=1)


TRADE_FIELDS = ['time', 'coin', 'side', 'window', 'price', 'shares', 'stake', 'fee', 'result', 'pnl', 'live', 'dist']
def log_trade(row):
    new = not os.path.exists(path('bot_trades.csv'))
    with open(path('bot_trades.csv'), 'a', newline='') as f:
        w = csv.DictWriter(f, fieldnames=TRADE_FIELDS)
        if new:
            w.writeheader()
        w.writerow(row)


# ============================ РИСК ============================
def risk_ok(st):
    day = time.strftime('%Y-%m-%d', time.gmtime())
    if st['day'] != day:
        st['day'] = day; st['day_pnl'] = 0.0; st['day_start'] = st['bankroll']; st['day_trades'] = 0
        if st['halted'].startswith('daily'):
            st['halted'] = ''
    if CFG['pause']:
        return False, 'PAUSE=true'
    if st.get('day_trades', 0) >= CFG['max_trades_per_day']:
        return False, f"достигнут лимит {CFG['max_trades_per_day']} ставок за сутки"
    if st['halted'].startswith('drawdown') or st['halted'].startswith('losses'):
        return False, st['halted']
    daily_limit = st['day_start'] * CFG['max_daily_loss_pct'] / 100.0
    if st['day_pnl'] <= -daily_limit:
        st['halted'] = f'daily: убыток за день {st["day_pnl"]:.2f}$ >= лимита {daily_limit:.2f}$'
        return False, st['halted']
    if st['bankroll'] <= st['peak'] * (1 - CFG['max_drawdown_pct'] / 100.0):
        st['halted'] = f'drawdown: просадка от пика {st["peak"]:.2f}$ больше {CFG["max_drawdown_pct"]}%'
        notify('⛔ ' + st['halted'])
        return False, st['halted']
    if st['consec_losses'] >= CFG['max_consecutive_losses']:
        st['halted'] = f'losses: {st["consec_losses"]} проигрышей подряд'
        notify('⛔ ' + st['halted'])
        return False, st['halted']
    return True, ''


# ============================ ИСПОЛНЕНИЕ ============================
class Live:
    """Боевой режим через py-clob-client-v2 (по документации; сначала проверь на минимальной сумме)."""
    def __init__(self):
        from py_clob_client_v2 import ClobClient
        pk = os.environ['POLY_PRIVATE_KEY']
        kw = {}
        if os.environ.get('POLY_FUNDER'):
            kw['funder'] = os.environ['POLY_FUNDER']
        if os.environ.get('POLY_SIG_TYPE'):
            kw['signature_type'] = int(os.environ['POLY_SIG_TYPE'])
        creds = ClobClient(host=CLOB, chain_id=137, key=pk, **kw).create_or_derive_api_key()
        self.client = ClobClient(host=CLOB, chain_id=137, key=pk, creds=creds, **kw)

    def buy(self, token_id, price, shares):
        from py_clob_client_v2 import OrderArgs, OrderType, PartialCreateOrderOptions, Side
        return self.client.create_and_post_order(
            order_args=OrderArgs(token_id=token_id, price=round(price, 2), size=round(shares, 2), side=Side.BUY),
            options=PartialCreateOrderOptions(tick_size='0.01'), order_type=OrderType.FOK)


def parse_fill(resp):
    """(исполнен?, акций, потрачено $) по ответу биржи. Если деталей нет — (True/False, None, None)."""
    if not isinstance(resp, dict):
        return False, None, None
    if resp.get('errorMsg') or resp.get('success') is False:
        return False, None, None
    status = str(resp.get('status', '')).lower()
    if status and status != 'matched':
        return False, None, None
    try:
        sh, usd = float(resp['takingAmount']), float(resp['makingAmount'])
        if sh > 0 and usd > 0:
            return True, sh, usd
    except Exception:
        pass
    return bool(resp.get('success', status == 'matched')), None, None


def settle_pending(st, now):
    keep = []
    for p in st['pending']:
        end = p['start'] + CFG['window_sec']
        if now < end + 45:
            keep.append(p); continue
        res = None
        try:
            res = market_result(p['coin'], p['start'])
            if res is None and now > end + (3 * 3600 if p['live'] else 20 * 60):
                res = candle_result(p['coin'], p['start'])
        except Exception as e:
            log.warning('settle %s: %s', p['coin'], e)
        if res is None:
            keep.append(p); continue
        win = (res == p['side'].lower())
        pnl = (p['shares'] if win else 0.0) - p['stake'] - p['fee']
        st['bankroll'] += pnl; st['day_pnl'] += pnl; st['total_pnl'] += pnl
        st['peak'] = max(st['peak'], st['bankroll'])
        st['wins' if win else 'losses'] += 1
        st['consec_losses'] = 0 if win else st['consec_losses'] + 1
        log_trade(dict(time=time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(now)), coin=p['coin'], side=p['side'],
                       window=p['start'], price=round(p['price'], 4), shares=round(p['shares'], 2),
                       stake=round(p['stake'], 2), fee=round(p['fee'], 4), result=res, pnl=round(pnl, 4),
                       live=p['live'], dist=round(p['dist'], 2)))
        notify(f"{'✅' if win else '❌'} {p['coin']} {p['side']} {pnl:+.2f}$ | банк {st['bankroll']:.2f}$ | день {st['day_pnl']:+.2f}$"
               f"{' (LIVE: забери выигрыш на сайте)' if p['live'] and win else ''}")
    st['pending'] = keep


def process_window(st, window_start, live):
    ok, why = risk_ok(st)
    if not ok:
        log.warning('Новые ставки не открываем: %s', why); return
    cands = []
    for coin in CFG['coins']:
        try:
            side, dist = compute_signal(closed_candles(coin, window_start))
            log.info('%s dist=%+.2f -> %s', coin, dist, side or 'нет сигнала')
            if side:
                cands.append((abs(dist), coin, side, dist))
        except Exception as e:
            log.warning('%s: ошибка данных: %s', coin, e)
    cands.sort(reverse=True)
    placed = sum(1 for k in st['placed'] if k.endswith(f':{window_start}'))   # уже сделанные в этом окне (с учётом рестарта)
    for _, coin, side, dist in cands:
        if placed >= CFG['max_trades_per_window'] or st['day_trades'] >= CFG['max_trades_per_day']:
            break
        key = f'{coin}:{window_start}'
        if key in st['placed']:
            log.info('%s: ставка на это окно уже была — пропуск', coin); continue
        try:
            mk = get_market(coin, window_start)
            if not mk:
                log.warning('%s: рынок не найден', coin); continue
            token = mk['tokens'][side.lower()]
            asks = get_book(token)
            if not asks:
                log.info('%s: пустой стакан', coin); continue
            min_shares = float(mk['raw'].get('orderMinSize') or CFG['min_shares'])
            target = stake_usd(st['bankroll'])
            shares = round(target / asks[0][0], 2)
            if shares < min_shares:
                log.warning('%s: ставка %.2f$ (%.1f%% банка) меньше минимального ордера (%.0f акций ≈ %.2f$) — пропуск. '
                            'Увеличь STAKE_PCT или банк.', coin, target, CFG['stake_pct'], min_shares, min_shares * asks[0][0])
                continue
            price, worst = avg_buy_price(asks, shares, CFG['max_entry_price'])
            if price is None:
                log.info('%s %s: цена выше %.2f или нет глубины — пропуск', coin, side, CFG['max_entry_price']); continue
            stake = shares * price
            fee = taker_fee(shares, price, CFG['fee_rate'])
            exposure = sum(p['stake'] + p['fee'] for p in st['pending'])
            if stake + fee > st['bankroll'] - exposure:
                log.warning('%s: не хватает свободного банка', coin); continue
            if live:
                st['placed'].append(key)            # фиксируем ДО отправки: после сбоя/рестарта дубль не уйдёт
                save_state(st)
                try:
                    resp = live.buy(token, worst, shares)          # FOK по худшему нужному уровню стакана
                except Exception as e:
                    notify(f'⚠️ {coin} {side}: ошибка отправки ордера ({e}). Проверь позиции на сайте Polymarket!')
                    continue
                log.info('LIVE ответ: %s', resp)
                filled, sh_real, usd_real = parse_fill(resp)
                if not filled:
                    notify(f'⚠️ ордер {coin} {side} не исполнен: {resp}'); continue
                if sh_real and usd_real:
                    shares, stake = sh_real, usd_real
                    price = stake / shares
                    fee = taker_fee(shares, price, CFG['fee_rate'])
            if key not in st['placed']:
                st['placed'].append(key)
            st['placed'] = st['placed'][-400:]
            st['pending'].append(dict(coin=coin, side=side, start=window_start, price=price, shares=shares,
                                      stake=stake, fee=fee, live=bool(live), dist=dist))
            placed += 1; st['day_trades'] += 1
            notify(f"🎯 {coin} {side}: {shares} акций @ {price:.3f} (ставка {stake:.2f}$, {CFG['stake_pct']}% банка) "
                   f"{'LIVE' if live else 'paper'}")
        except Exception as e:
            log.warning('%s: ошибка ставки: %s', coin, e)


# ============================ ВЕБ-ПАНЕЛЬ ============================
def read_trades(n=25):
    if not os.path.exists(path('bot_trades.csv')):
        return []
    with open(path('bot_trades.csv')) as f:
        return list(csv.DictReader(f))[-n:][::-1]


def render(st, trades):
    e = html.escape
    tot = st['wins'] + st['losses']
    wr = f"{st['wins'] / tot * 100:.1f}%" if tot else '—'
    roi = (st['bankroll'] / st['start_bankroll'] - 1) * 100 if st['start_bankroll'] else 0
    status = f"⛔ ОСТАНОВЛЕН: {e(st['halted'])}" if st['halted'] else ('⏸ PAUSE' if CFG['pause'] else '🟢 работает')
    rows = ''.join(
        f"<tr><td>{e(t['time'][5:16])}</td><td>{e(t['coin'])}</td><td>{e(t['side'])}</td><td>{e(t['price'])}</td>"
        f"<td>{e(t['stake'])}</td><td class='{'g' if float(t['pnl']) > 0 else 'r'}'>{e(t['pnl'])}</td></tr>" for t in trades)
    try:
        import mm_sim
        mm_html = mm_sim.render_card() if mm_sim.CFG['enabled'] else ''
    except Exception:
        mm_html = ''
    pend = ''.join(f"<li>{e(p['coin'])} {e(p['side'])} {p['stake']:.2f}$</li>" for p in st['pending']) or '<li>нет</li>'
    return f"""<!doctype html><html><head><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<meta http-equiv=refresh content=30><title>Polymarket bot</title><style>
body{{font:15px system-ui;background:#111;color:#eee;margin:12px}}h2{{margin:.3em 0}}.card{{background:#1c1c1e;border-radius:10px;padding:10px;margin:8px 0}}
table{{width:100%;border-collapse:collapse}}td,th{{padding:4px;text-align:left;border-bottom:1px solid #333;font-size:13px}}.g{{color:#4ade80}}.r{{color:#f87171}}</style></head><body>
<h2>Polymarket SMA-бот — {'LIVE' if CFG['live'] else 'PAPER'}</h2><div class=card>{status}</div>
<div class=card>Банк: <b>{st['bankroll']:.2f}$</b> (старт {st['start_bankroll']:.2f}$, {roi:+.1f}%)<br>
За день: {st['day_pnl']:+.2f}$ · Всего: {st['total_pnl']:+.2f}$ · Пик: {st['peak']:.2f}$<br>
Сделок: {tot} · винрейт {wr} · проигрышей подряд: {st['consec_losses']}</div>
<div class=card>Настройки: ставка {CFG['stake_pct']}% банка (≤{CFG['max_stake_usd']}$) · режим {e(CFG['mode'])}, K={CFG['k']}<br>
монеты {e(','.join(CFG['coins']))} · лимит дня {CFG['max_daily_loss_pct']}% · просадка {CFG['max_drawdown_pct']}%</div>
<div class=card>Открытые ставки:<ul>{pend}</ul></div>
<div class=card><table><tr><th>UTC</th><th>монета</th><th>сторона</th><th>цена</th><th>$</th><th>pnl</th></tr>{rows}</table></div>
{mm_html}
<div class=card style="font-size:12px;color:#999">Аптайм {int(time.time() - START_TIME) // 60} мин · обновление каждые 30 с</div></body></html>"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        u = urlparse(self.path)
        if u.path == '/health':
            self.send_response(200); self.end_headers(); self.wfile.write(b'ok'); return
        tok = parse_qs(u.query).get('token', [''])[0]
        if CFG['dash_token'] and tok != CFG['dash_token']:
            self.send_response(401); self.end_headers(); self.wfile.write(b'unauthorized'); return
        with LOCK:
            body = render(STATE, read_trades()).encode()
        self.send_response(200); self.send_header('Content-Type', 'text/html; charset=utf-8'); self.end_headers()
        self.wfile.write(body)


def start_dashboard():
    port = env('PORT', 0, int)
    if not port:
        return
    if not CFG['dash_token']:
        log.warning('DASH_TOKEN не задан: панель открыта всем, у кого есть ссылка! Задай DASH_TOKEN.')
    threading.Thread(target=lambda: ThreadingHTTPServer(('0.0.0.0', port), Handler).serve_forever(), daemon=True).start()
    log.info('Веб-панель на порту %d', port)


# ============================ ОСНОВНОЙ ЦИКЛ ============================
def main():
    global STATE
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s', stream=sys.stdout)
    live = None
    if CFG['live']:
        if os.environ.get('CONFIRM_LIVE') != 'YES' or not os.environ.get('POLY_PRIVATE_KEY'):
            sys.exit('Для LIVE=true нужны POLY_PRIVATE_KEY и CONFIRM_LIVE=YES')
        if not os.environ.get('BANKROLL'):
            sys.exit('Для LIVE задай BANKROLL = реальная сумма на кошельке (в $)')
        live = Live()
        log.warning('БОЕВОЙ РЕЖИМ')
    else:
        log.info('Режим БУМАГИ (деньги не тратятся)')
    STATE = load_state()
    start_dashboard()
    try:
        import mm_sim
        mm_sim.start(notify=notify, data_dir=CFG['data_dir'])     # симулятор маркет-мейкинга (бумага), MM_ENABLED=false отключает
    except Exception as e:
        log.warning('MM-симулятор не запущен: %s', e)
    notify(f"🚀 Бот запущен ({'LIVE' if live else 'paper'}). Банк {STATE['bankroll']:.2f}$, ставка {CFG['stake_pct']}%")
    last = None
    while True:
        try:
            now = time.time()
            T = int(now // CFG['window_sec'] * CFG['window_sec'])
            settle_pending(STATE, now)
            if last != T and now - T >= CFG['start_delay_sec']:
                if STATE.get('last_window') == T:
                    log.info('Окно %d уже обработано до рестарта', T)
                elif now - T > CFG['max_entry_delay_sec']:
                    log.info('Окно %d идёт уже %d с — слишком поздно для входа, пропуск', T, now - T)
                else:
                    STATE['last_window'] = T
                    save_state(STATE)
                    process_window(STATE, T, live)
                last = T
            save_state(STATE)
            time.sleep(2)
        except KeyboardInterrupt:
            save_state(STATE); break
        except Exception as e:
            log.error('Цикл: %s', e); time.sleep(5)


if __name__ == '__main__':
    main()
