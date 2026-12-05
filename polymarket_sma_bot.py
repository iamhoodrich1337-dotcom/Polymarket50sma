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
from tape import FEED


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
    bankroll=env('BANKROLL', 160.0, float),             # твой банк, $ (по умолчанию 160$)
    martingale_enabled=env('MARTINGALE_ENABLED', True, bool),  # включить систему Мартингейла
    base_stake_usd=env('BASE_STAKE_USD', 2.5, float),   # начальная ставка в $ (по умолчанию 2.5$)
    martingale_mult=env('MARTINGALE_MULT', 2.0, float), # множитель ставки после проигрыша (x2)
    base_stake_div=env('BASE_STAKE_DIV', 64.0, float),   # базовая ставка серии = банк / 64 (пересчитывается в начале каждой серии)
    redeem_enabled=env('REDEEM_ENABLED', True, bool),   # авто-забор выигрышей (только LIVE)
    redeem_interval_sec=env('REDEEM_INTERVAL_SEC', 300, int),
    martingale_cover_losses=env('MARTINGALE_COVER_LOSSES', False, bool),  # учитывать накопленный убыток серии и кэфы (цену входа + комиссию)
    martingale_on_max=env('MARTINGALE_ON_MAX', 'reset'),      # reset = фиксируем убыток серии и начинаем заново; halt = остановка до RESET_HALT
    martingale_max_steps=env('MARTINGALE_MAX_STEPS', 6, int),  # макс. шагов в серии (2.5 -> 5 -> 10 -> 20 -> 40 -> 80 = 157.5$ <= 160$)
    stake_pct=env('STAKE_PCT', 3.0, float),             # резервный % от банка (если MARTINGALE_ENABLED=false)
    max_stake_usd=env('MAX_STAKE_USD', 0.0, float),   # потолок ставки в $ (0 = без потолка)
    max_daily_loss_pct=env('MAX_DAILY_LOSS_PCT', 100.0, float),  # дневной лимит убытка, % (100% чтобы не резал серию Мартингейла)
    max_drawdown_pct=env('MAX_DRAWDOWN_PCT', 100.0, float),      # просадка от пика, % (100% чтобы серия могла отыграться до конца банка)
    max_consecutive_losses=env('MAX_CONSEC_LOSSES', 6, int),     # стоп при достижении макс. серии проигрышей
    max_trades_per_window=env('MAX_TRADES_PER_WINDOW', 1, int),  # 1 сделка на окно для чистой последовательности Мартингейла
    max_trades_per_day=env('MAX_TRADES_PER_DAY', 40, int),       # потолок числа ставок за сутки (UTC)
    max_entry_delay_sec=env('MAX_ENTRY_DELAY_SEC', 60, int),     # не ставим, если окно уже идёт дольше (после рестарта)
    coins=[c.strip().upper() for c in env('COINS', 'SOL,ETH,XRP,BTC').split(',') if c.strip()],
    mode=env('MODE', 'contrarian'),                     # contrarian | trend
    k=env('K', 2.0, float),                             # фильтр |close-SMA|/ATR >= K
    max_entry_price=env('MAX_ENTRY_PRICE', 0.55, float),
    fee_rate=env('FEE_RATE', 0.07, float),              # ~3.5% при цене 0.50 (актуально для 15m крипторынков); fee = shares*rate*p*(1-p)
    maker_enabled=env('MAKER_ENABLED', True, bool),     # параллельная симуляция лимитных входов (мейкер, без комиссии)
    maker_wait_sec=env('MAKER_WAIT_SEC', 120, int),     # сколько ждём исполнения лимитной заявки
    min_usd=env('MIN_ORDER_USD', 1.0, float),           # минимум рыночного ордера в $ (на Polymarket = 1$)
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
STORAGE = dict(loaded=False, existed=False)
LAST_FEE = dict(rate=None, exp=None, src='ещё нет данных', raw=None)
EPS = 1e-9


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


def taker_fee(shares, price, rate, exp=1.0):
    """Комиссия тейкера Polymarket: C * feeRate * (p*(1-p))^exp (для exp=1 это C*rate*p*(1-p)). Мейкер не платит."""
    return shares * rate * (price * (1 - price)) ** exp


def fee_params(raw):
    """Параметры комиссии рынка из Gamma (feeSchedule / feesEnabled); если их нет или они странные — FEE_RATE из настроек."""
    rate, exp, src = CFG['fee_rate'], 1.0, 'настройка FEE_RATE'
    fs = raw.get('feeSchedule') if isinstance(raw, dict) else None
    try:
        if isinstance(fs, dict) and fs.get('rate') is not None:
            r, e = float(fs['rate']), float(fs.get('exponent') or 1)
            if 0.005 <= r <= 0.3 and 0.5 <= e <= 3:
                rate, exp, src = r, e, 'рынок (feeSchedule)'
            else:
                src = f'feeSchedule вне диапазона ({r}, {e}) — FEE_RATE'
        elif isinstance(raw, dict) and raw.get('feesEnabled') is False:
            rate, src = 0.0, 'рынок: комиссии выключены'
    except Exception:
        pass
    if LAST_FEE['raw'] is None and isinstance(raw, dict):
        log.info('Комиссия рынка (пример): feesEnabled=%s feeSchedule=%s -> rate=%s exp=%s (%s)',
                 raw.get('feesEnabled'), fs, rate, exp, src)
    LAST_FEE.update(rate=rate, exp=exp, src=src, raw=str(fs))
    return dict(rate=rate, exp=exp, src=src)


def calc_target_stake(st, est_price=0.50, fee_rate=0.0, fee_exp=1.0):
    """
    Расчёт целевой ставки с учётом Мартингейла, накопленного убытка серии и кэфа (цены акции + комиссии).
    На Polymarket покупка акций по цене `p` эквивалентна кэфу `1 / p`.
    Чистая прибыль при выигрыше: shares * (1 - p) - fee = stake * ((1 - p) / p - fee_per_dollar).
    """
    bankroll = st['bankroll']
    if not CFG['martingale_enabled']:
        s = bankroll * CFG['stake_pct'] / 100.0
        if CFG['max_stake_usd'] > 0:
            s = min(s, CFG['max_stake_usd'])
        return s

    step = st.get('martingale_step', 0)
    series_loss = st.get('series_loss', 0.0)
    if step == 0 or not st.get('series_base'):
        st['series_base'] = bankroll / CFG['base_stake_div']   # 1/64 банка на старте серии
    base = st['series_base']
    mult = CFG['martingale_mult']

    # Классический шаг Мартингейла: 2.5 -> 5.0 -> 10.0 -> 20.0 -> 40.0 -> 80.0
    classic_stake = base * (mult ** step)

    if step == 0 or series_loss <= 0 or not CFG['martingale_cover_losses']:
        target = classic_stake
    else:
        # Учёт кэфов (цены p) и комиссии: считаем, сколько нужно поставить,
        # чтобы при победе отбить весь series_loss + получить целевую прибыль базовой ставки!
        p = max(0.05, min(0.95, est_price))
        fee_factor = (fee_rate * (p * (1.0 - p)) ** fee_exp) / p
        net_profit_mult = (1.0 - p) / p - fee_factor  # чистый профит на 1$ ставки при победе

        # Целевая прибыль от базовой ставки при текущем кэфе (минимум 0.5 * base, если кэф низкий)
        base_target_profit = max(base * 0.5, base * net_profit_mult)

        if net_profit_mult > 0.05:
            recovery_stake = (series_loss + base_target_profit) / net_profit_mult
            # Берём максимум между классическим x2 и ставкой полного отыгрыша с учётом кэфа
            target = max(classic_stake, recovery_stake)
        else:
            target = classic_stake

    if CFG['max_stake_usd'] > 0:
        target = min(target, CFG['max_stake_usd'])

    # Не ставим больше доступного свободного баланса (с небольшим запасом под комиссию)
    exposure = sum(p['stake'] + p['fee'] for p in st.get('pending', []))
    free_bank = max(0.0, bankroll - exposure)
    if target > free_bank * 0.96:
        target = free_bank * 0.96

    return round(target, 2)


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
            return dict(slug=slug, tokens=dict(zip(outcomes, tokens)), raw=m, fee=fee_params(m))
    return None


def get_book(token_id):
    b = requests.get(f'{CLOB}/book', params={'token_id': token_id}, timeout=10).json()
    return sorted([(float(x['price']), float(x['size'])) for x in b.get('asks', [])])


def get_book_full(token_id):
    b = requests.get(f'{CLOB}/book', params={'token_id': token_id}, timeout=10).json()
    bids = sorted([(float(x['price']), float(x['size'])) for x in b.get('bids', []) if float(x['size']) > 0], reverse=True)
    asks = sorted([(float(x['price']), float(x['size'])) for x in b.get('asks', []) if float(x['size']) > 0])
    return bids, asks


def level_size(bids, price):
    return sum(s for p, s in bids if abs(p - price) < 1e-9)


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
                consec_losses=0, martingale_step=0, series_loss=0.0, max_series_reached=0, series_busts=0, series_bust_loss=0.0, note='',
                halted='', total_pnl=0.0, wins=0, losses=0,
                placed=[], day_trades=0, last_window=0,
                maker=new_maker(b), maker_open=[], maker_pending=[], maker_missed=[])


def new_maker(b):
    return dict(bank=b, start=b, peak=b, pnl=0.0, placed=0, filled=0, partial=0, unfilled=0, wins=0, losses=0,
                stake_sum=0.0, price_sum=0.0, miss_win=0, miss_loss=0)


def load_state():
    st = new_state()
    STORAGE['existed'] = os.path.exists(path('bot_state.json'))
    if STORAGE['existed']:
        st.update(json.load(open(path('bot_state.json'))))
        STORAGE['loaded'] = True
        if abs(st['start_bankroll'] - CFG['bankroll']) > 1e-9:      # сменили BANKROLL -> перезапуск от нового банка
            log.warning('BANKROLL изменён (%.2f -> %.2f): пересчёт от нового банка', st['start_bankroll'], CFG['bankroll'])
            keep = st['pending']
            st = new_state(); st['pending'] = keep; STORAGE['loaded'] = False
    if st.get('maker_open'):
        log.warning('Открытые лимитные заявки (мейкер) до рестарта сброшены: %d', len(st['maker_open']))
    st['maker_open'] = []                                            # состояние ленты после рестарта потеряно
    if env('RESET_HALT', False, bool):                              # снять остановку по риску
        st['halted'] = ''; st['consec_losses'] = 0; st['martingale_step'] = 0; st['series_loss'] = 0.0
        st['peak'] = st['bankroll']
        log.warning('RESET_HALT: остановка и серия Мартингейла сброшены, пик банка = %.2f$', st['bankroll'])
    return st


def save_state(st):
    with LOCK:
        json.dump(st, open(path('bot_state.json'), 'w'), indent=1)


TRADE_FIELDS = ['time', 'coin', 'side', 'window', 'price', 'odds', 'shares', 'stake', 'fee', 'step', 'series_loss', 'result', 'pnl', 'live', 'dist']
def ensure_csv_format(fname, fields):
    """Если файл от старой версии с другим заголовком — переименовываем его, чтобы колонки не смешались."""
    p = path(fname)
    if not os.path.exists(p):
        return
    try:
        with open(p, newline='') as f:
            head = next(csv.reader(f), [])
        if head != fields:
            old = p + '.old_' + time.strftime('%Y%m%d_%H%M%S')
            os.rename(p, old)
            log.warning('Формат %s изменился — старый файл сохранён как %s', fname, os.path.basename(old))
    except Exception as e:
        log.warning('ensure_csv_format %s: %s', fname, e)


def log_trade(row):
    ensure_csv_format('bot_trades.csv', TRADE_FIELDS)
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
    if st['halted'].startswith('drawdown') or st['halted'].startswith('losses') or st['halted'].startswith('martingale') or st['halted'].startswith('bank'):
        return False, st['halted']
    daily_limit = st['day_start'] * CFG['max_daily_loss_pct'] / 100.0
    if CFG['max_daily_loss_pct'] < 100.0 and st['day_pnl'] <= -daily_limit:
        st['halted'] = f'daily: убыток за день {st["day_pnl"]:.2f}$ >= лимита {daily_limit:.2f}$'
        return False, st['halted']
    if CFG['max_drawdown_pct'] < 100.0 and st['bankroll'] <= st['peak'] * (1 - CFG['max_drawdown_pct'] / 100.0):
        st['halted'] = f'drawdown: просадка от пика {st["peak"]:.2f}$ больше {CFG["max_drawdown_pct"]}%'
        notify('⛔ ' + st['halted'])
        return False, st['halted']
    if st['bankroll'] < 3.0:
        st['halted'] = f"bank: банк исчерпан ({st['bankroll']:.2f}$). Измени BANKROLL, чтобы начать заново"
        notify('⛔ ' + st['halted'])
        return False, st['halted']
    if CFG['martingale_enabled'] and st.get('martingale_step', 0) >= CFG['martingale_max_steps']:
        if CFG['martingale_on_max'] == 'reset':
            st['series_busts'] = st.get('series_busts', 0) + 1
            st['series_bust_loss'] = st.get('series_bust_loss', 0.0) + st.get('series_loss', 0.0)
            notify(f"⚠️ Серия из {CFG['martingale_max_steps']} проигрышей: убыток {st.get('series_loss', 0):.2f}$ зафиксирован. "
                   f"Начинаем новую серию с 1/{CFG['base_stake_div']:g} банка. Банк {st['bankroll']:.2f}$")
            st['martingale_step'] = 0; st['series_loss'] = 0.0; st['consec_losses'] = 0
        else:
            st['halted'] = f'martingale: достигнут лимит {CFG["martingale_max_steps"]} колен (убыток серии {st.get("series_loss", 0):.2f}$)'
            notify('⛔ ' + st['halted'])
            return False, st['halted']
    if st['consec_losses'] >= CFG['max_consecutive_losses']:
        if CFG['martingale_enabled'] and CFG['martingale_on_max'] == 'reset':
            st['consec_losses'] = 0
            return True, ''
        st['halted'] = f'losses: {st["consec_losses"]} проигрышей подряд'
        notify('⛔ ' + st['halted'])
        return False, st['halted']
    return True, ''



# ============================ АВТО-ЗАБОР ВЫИГРЫШЕЙ (LIVE) ============================
DATA_API = 'https://data-api.polymarket.com'
CTF_ADDR = env('CTF_ADDRESS', '0x4D97DCd97eC945f40cF65F87097ACe5EA0476045')
COLLATERAL = env('COLLATERAL_ADDRESS', '0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174')
_relay = None


def _redeem_calldata(condition_id):
    from eth_abi import encode
    from eth_utils import keccak
    sel = keccak(text='redeemPositions(address,bytes32,bytes32,uint256[])')[:4]
    args = encode(['address', 'bytes32', 'bytes32', 'uint256[]'],
                  [COLLATERAL, b'\x00' * 32, bytes.fromhex(condition_id[2:].zfill(64)), [1, 2]])
    return '0x' + (sel + args).hex()


_HOOKED = False


def _hook_relayer_headers():
    """Добавляет заголовки RELAYER_API_KEY / RELAYER_API_KEY_ADDRESS ко всем запросам к релейеру."""
    global _HOOKED
    if _HOOKED:
        return
    orig = requests.Session.request
    hdr = {'RELAYER_API_KEY': os.environ.get('RELAYER_API_KEY', ''),
           'RELAYER_API_KEY_ADDRESS': os.environ.get('RELAYER_API_KEY_ADDRESS', '')}

    def patched(self, method, url, **kw):
        if 'relayer' in str(url) and 'polymarket' in str(url):
            h = dict(kw.get('headers') or {}); h.update(hdr); kw['headers'] = h
        return orig(self, method, url, **kw)
    requests.Session.request = patched
    _HOOKED = True


def _make_relay_clients():
    """Варианты клиента релейера: 1) по заголовкам API-ключа, 2) через BuilderConfig. Пробуем по очереди."""
    from py_builder_relayer_client.client import RelayClient
    url, pk = 'https://relayer-v2.polymarket.com', os.environ['POLY_PRIVATE_KEY']
    _hook_relayer_headers()
    out = []
    try:
        from py_builder_relayer_client.models import RelayerTxType
        t = RelayerTxType.PROXY if os.environ.get('POLY_SIG_TYPE', '1') == '1' else RelayerTxType.SAFE
        out.append(lambda: RelayClient(url, 137, pk, None, t))
    except Exception:
        pass
    out.append(lambda: RelayClient(url, 137, pk))
    def with_builder():
        from py_builder_signing_sdk.config import BuilderConfig
        from py_builder_signing_sdk.sdk_types import BuilderApiKeyCreds
        import base64
        # библиотека требует непустые builder-данные; если настоящих secret/passphrase нет — подставляем заглушки,
        # а авторизацию по RELAYER_API_KEY делают заголовки из _hook_relayer_headers
        dummy = base64.urlsafe_b64encode(b'0' * 32).decode()
        creds = BuilderApiKeyCreds(key=os.environ['RELAYER_API_KEY'],
                                   secret=os.environ.get('RELAYER_API_SECRET') or dummy,
                                   passphrase=os.environ.get('RELAYER_API_PASSPHRASE') or 'x')
        return RelayClient(url, 137, pk, BuilderConfig(local_builder_creds=creds))
    out.insert(0, with_builder)
    return out


def _redeem_one(cid):
    from py_builder_relayer_client.models import SafeTransaction, OperationType
    tx = SafeTransaction(to=CTF_ADDR, operation=OperationType.Call, data=_redeem_calldata(cid), value='0')
    errs = []
    for mk in _make_relay_clients():
        try:
            resp = mk().execute([tx], 'redeem')
            try:
                resp.wait()
            except Exception:
                pass
            return True, ''
        except Exception as e:
            errs.append(repr(e)[:300])
    return False, ' | '.join(errs)


def redeem_all():
    """Находит выигравшие позиции (Data API v2) и забирает их. Все ошибки пишет в лог и в Telegram."""
    user = os.environ.get('POLY_FUNDER')
    if not user:
        return
    conds, cursor = set(), None
    for _ in range(10):
        params = dict(user=user, status='REDEEMABLE', limit=100)
        if cursor:
            params['cursor'] = cursor
        r = requests.get(f'{DATA_API}/v2/positions', params=params, timeout=20,
                         headers={'User-Agent': 'Mozilla/5.0 (compatible; polybot)'})
        r.raise_for_status()
        j = r.json()
        for p in (j.get('data') or []):
            cid = p.get('condition_id') or p.get('conditionId')
            size = float(p.get('current_size', p.get('size', 0)) or 0)
            if cid and size > 0:
                conds.add(cid)
        cursor = (j.get('pagination') or {}).get('next_cursor')
        if not cursor:
            break
    log.info('Redeem: выигравших позиций к забору: %d', len(conds))
    for cid in sorted(conds):
        ok, err = _redeem_one(cid)
        if ok:
            notify(f'💰 Выигрыш забран ({cid[:10]}…)')
        else:
            log.warning('REDEEM ОШИБКА %s: %s', cid[:10], err)
            notify(f'⚠️ Авто-забор не сработал: {err[:500]}\nЗабери вручную: кнопка Claim на polymarket.com')
            break


def redeem_loop():
    while True:
        try:
            redeem_all()
        except Exception as e:
            log.warning('redeem loop: %s', e)
        time.sleep(CFG['redeem_interval_sec'])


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

    def buy(self, token_id, price, shares, usd=None):
        from py_clob_client_v2 import OrderArgs, OrderType, PartialCreateOrderOptions, Side
        if usd:
            try:    # рыночный FOK-ордер на сумму в $ (минимум 1$)
                from py_clob_client_v2 import MarketOrderArgs
                order = self.client.create_market_order(MarketOrderArgs(
                    token_id=token_id, amount=max(round(usd, 2), CFG['min_usd']), side=Side.BUY, price=round(price, 2)))
                return self.client.post_order(order, OrderType.FOK)
            except ImportError as e:
                log.warning('market order недоступен (%s) — шлю лимитный FOK', e)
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

        step_used = p.get('step', st.get('martingale_step', 0))
        if win:
            st['consec_losses'] = 0
            # Если чистый профит перекрыл убыток серии (или нет других открытых сделок в серии) — сбрасываем серию
            if pnl >= st.get('series_loss', 0.0) - 0.05:
                st['martingale_step'] = 0
                st['series_loss'] = 0.0
            else:
                st['series_loss'] = max(0.0, st.get('series_loss', 0.0) - pnl)
                st['martingale_step'] = max(0, st.get('martingale_step', 1) - 1)
        else:
            st['consec_losses'] += 1
            st['martingale_step'] = st.get('martingale_step', 0) + 1
            st['series_loss'] = st.get('series_loss', 0.0) + abs(pnl)
            st['max_series_reached'] = max(st.get('max_series_reached', 0), st['martingale_step'])

        odds = round(1.0 / p['price'], 2) if p['price'] > 0 else 0.0
        log_trade(dict(time=time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(now)), coin=p['coin'], side=p['side'],
                       window=p['start'], price=round(p['price'], 4), odds=odds, shares=round(p['shares'], 2),
                       stake=round(p['stake'], 2), fee=round(p['fee'], 4), step=step_used + 1,
                       series_loss=round(st.get('series_loss', 0.0), 2), result=res, pnl=round(pnl, 4),
                       live=p['live'], dist=round(p['dist'], 2)))
        notify(f"{'✅' if win else '❌'} {p['coin']} {p['side']} (шаг {step_used + 1}, кэф {odds:.2f}) {pnl:+.2f}$ | "
               f"банк {st['bankroll']:.2f}$ | убыток серии {st.get('series_loss', 0.0):.2f}$"
               f"{' (LIVE: забери выигрыш на сайте)' if p['live'] and win else ''}")
    st['pending'] = keep


def process_window(st, window_start, live):
    ok, why = risk_ok(st)
    st['note'] = '' if ok else why
    if not ok:
        log.warning('Новые ставки не открываем: %s', why); return
    # Если включён Мартингейл и уже есть нерассчитанная ставка в pending — ждём её исхода, чтобы знать размер следующей ставки
    if CFG['martingale_enabled'] and len(st.get('pending', [])) > 0:
        log.info('Мартингейл: ждём расчёта текущей открытой сделки перед следующим шагом')
        st['note'] = 'ждём расчёта открытой ставки (мартингейл ставит по одной)'
        return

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
    placed = sum(1 for k in st['placed'] if not k.startswith('m:') and k.endswith(f':{window_start}'))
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
            min_shares = round(CFG['min_usd'] / max(asks[0][0], 0.05) + 0.02, 2)   # рыночный ордер: минимум 1$, а не 5 акций

            # Предварительная оценка цены по лучшему уровню стакана для расчёта ставки Мартингейла с учётом кэфа и комиссии
            est_price = asks[0][0]
            if est_price > CFG['max_entry_price']:
                log.info('%s %s: лучшая цена %.3f > max %.2f — пропуск', coin, side, est_price, CFG['max_entry_price'])
                continue

            target = calc_target_stake(st, est_price=est_price, fee_rate=mk['fee']['rate'], fee_exp=mk['fee']['exp'])
            shares = round(target / est_price, 2)
            if shares < min_shares:
                # На Polymarket минимум 5 акций. Если начальная ставка 2.5$ при цене 0.52 даёт 4.81 акций,
                # подтягиваем до min_shares, если это не превышает допустимый лимит и свободный банк
                min_cost = min_shares * est_price
                if min_cost <= max(target * 1.15, 2.80) and min_cost <= st['bankroll']:
                    log.info('%s: подтягиваем ордер до минимума биржи %.0f акций (%.2f$ вместо %.2f$)',
                             coin, min_shares, min_cost, target)
                    shares = min_shares
                else:
                    log.warning('%s: ставка %.2f$ меньше минимального ордера (%.0f акций ≈ %.2f$) — пропуск.',
                                coin, target, min_shares, min_cost)
                    continue

            price, worst = avg_buy_price(asks, shares, CFG['max_entry_price'])
            if price is None:
                log.info('%s %s: цена выше %.2f или нет глубины — пропуск', coin, side, CFG['max_entry_price']); continue

            # Пересчитываем точное количество акций под среднюю цену исполнения с учётом кэфа и комиссии
            target_exact = calc_target_stake(st, est_price=price, fee_rate=mk['fee']['rate'], fee_exp=mk['fee']['exp'])
            shares_exact = max(min_shares, round(target_exact / price, 2))
            price2, worst2 = avg_buy_price(asks, shares_exact, CFG['max_entry_price'])
            if price2 is not None:
                shares, price, worst = shares_exact, price2, worst2

            stake = shares * price
            fee = taker_fee(shares, price, mk['fee']['rate'], mk['fee']['exp'])
            exposure = sum(p['stake'] + p['fee'] for p in st['pending'])
            if stake + fee > st['bankroll'] - exposure:
                # Если не хватает на полный шаг, пробуем поставить весь остаток банка (ва-банк последнего колена)
                avail = (st['bankroll'] - exposure) * 0.96
                shares_allin = round(avail / price, 2)
                if shares_allin >= min_shares:
                    shares = shares_allin
                    stake = shares * price
                    fee = taker_fee(shares, price, mk['fee']['rate'], mk['fee']['exp'])
                    log.warning('%s: последний шанс серии — ставим остаток банка %.2f$', coin, stake)
                else:
                    log.warning('%s: не хватает свободного банка (нужно %.2f$, есть %.2f$)',
                                coin, stake + fee, st['bankroll'] - exposure)
                    continue

            if live:
                st['placed'].append(key)            # фиксируем ДО отправки: после сбоя/рестарта дубль не уйдёт
                save_state(st)
                try:
                    resp = live.buy(token, worst, shares, usd=stake)          # FOK по худшему нужному уровню стакана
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
                    fee = taker_fee(shares, price, mk['fee']['rate'], mk['fee']['exp'])
            if key not in st['placed']:
                st['placed'].append(key)
            st['placed'] = st['placed'][-400:]
            cur_step = st.get('martingale_step', 0)
            odds = round(1.0 / price, 2) if price > 0 else 0.0
            st['pending'].append(dict(coin=coin, side=side, start=window_start, price=price, shares=shares,
                                      stake=stake, fee=fee, step=cur_step, live=bool(live), dist=dist))
            placed += 1; st['day_trades'] += 1
            notify(f"🎯 {coin} {side} [Шаг {cur_step + 1}]: {shares:.2f} акций @ {price:.3f} (кэф {odds:.2f}, "
                   f"ставка {stake:.2f}$, комиссия {fee:.2f}$) {'LIVE' if live else 'paper'}")
        except Exception as e:
            log.warning('%s: ошибка ставки: %s', coin, e)
    try:
        place_maker_orders(st, cands, window_start)
    except Exception as e:
        log.warning('мейкер: ошибка: %s', e)


# ============================ МЕЙКЕР (лимитные входы, симуляция по ленте сделок) ============================
MAKER_FIELDS = ['time', 'coin', 'side', 'window', 'price', 'shares', 'stake', 'result', 'pnl', 'dist']


def log_maker(row):
    new = not os.path.exists(path('bot_maker_trades.csv'))
    with open(path('bot_maker_trades.csv'), 'a', newline='') as f:
        w = csv.DictWriter(f, fieldnames=MAKER_FIELDS)
        if new:
            w.writeheader()
        w.writerow(row)


def place_maker_orders(st, cands, window_start):
    """На те же сигналы ставим виртуальную лимитную заявку на покупку у лучшей цены (в хвост очереди). Комиссии нет."""
    if not CFG['maker_enabled'] or not FEED.enabled:
        return
    if not FEED.connected:
        log.warning('мейкер: лента сделок не подключена — заявки не ставим')
        return
    m = st['maker']
    for _, coin, side, dist in cands[:CFG['max_trades_per_window']]:
        key = f'm:{coin}:{window_start}'
        if key in st['placed']:
            continue
        try:
            mk = get_market(coin, window_start)
            if not mk:
                continue
            token = mk['tokens'][side.lower()]
            bids, asks = get_book_full(token)
            if not bids or bids[0][0] > CFG['max_entry_price']:
                log.info('мейкер %s %s: нет подходящей цены покупки', coin, side); continue
            price = bids[0][0]
            min_shares = float(mk['raw'].get('orderMinSize') or CFG['min_shares'])
            shares = round(CFG['base_stake_usd'] / price, 2)
            if shares < min_shares:
                shares = min_shares
            st['placed'].append(key)
            st['placed'] = st['placed'][-400:]
            FEED.subscribe([token])
            seq = FEED.cur_seq()
            lvl = level_size(bids, price)
            st['maker_open'].append(dict(coin=coin, side=side, token=token, start=window_start, price=price, shares=shares,
                                         filled=0.0, queue=lvl, last_level=lvl, seq=seq, cursor=seq, next_poll=0.0,
                                         deadline=window_start + CFG['maker_wait_sec'], dist=dist))
            m['placed'] += 1
            log.info('мейкер: заявка %s %s %.2f акций @ %.3f (очередь перед нами %.0f)', coin, side, shares, price, lvl)
        except Exception as e:
            log.warning('мейкер %s: %s', coin, e)


def _maker_fill(o, trades, bids):
    """Исполнение по ленте: сначала съедается очередь перед нами, потом исполняемся мы. Сквозная сделка исполняет сразу."""
    at_level = 0.0
    for seq, ts, price, size, side in trades:
        rem = o['shares'] - o['filled']
        if rem <= EPS:
            break
        if seq <= o['seq'] or not FEED.is_sell(side):
            continue
        got = 0.0
        if price < o['price'] - EPS:
            got = rem
        elif abs(price - o['price']) < EPS:
            at_level += size
            vol = size
            if o['queue'] > 0:
                use = min(o['queue'], vol); o['queue'] -= use; vol -= use
            if vol > EPS and o['queue'] <= EPS:
                got = min(rem, vol)
        o['filled'] += got
    if bids is not None and o['filled'] < o['shares'] - EPS:       # отмены чужих заявок сокращают очередь
        lvl = level_size(bids, o['price'])
        cancels = max(0.0, (o['last_level'] - lvl) - at_level)
        if cancels > EPS and o['last_level'] > EPS:
            o['queue'] = max(0.0, o['queue'] - cancels * o['queue'] / o['last_level'])
        o['last_level'] = lvl


def process_maker(st, now):
    if not st['maker_open']:
        return
    keep = []
    for o in st['maker_open']:
        try:
            trades, cur = FEED.pop_new(o['token'], o['cursor'])
            o['cursor'] = cur
            bids = None
            if now >= o['next_poll']:
                o['next_poll'] = now + 5
                bids, _ = get_book_full(o['token'])
            _maker_fill(o, trades, bids)
        except Exception as e:
            log.warning('мейкер %s: %s', o['coin'], e)
        if o['filled'] >= o['shares'] - EPS or now >= o['deadline']:
            close_maker(st, o)
        else:
            keep.append(o)
    st['maker_open'] = keep


def close_maker(st, o):
    m = st['maker']
    FEED.unsubscribe([o['token']])
    if o['filled'] > EPS:
        m['filled'] += 1
        if o['filled'] < o['shares'] - EPS:
            m['partial'] += 1
        st['maker_pending'].append(dict(coin=o['coin'], side=o['side'], start=o['start'], price=o['price'],
                                        shares=o['filled'], stake=o['filled'] * o['price'], dist=o['dist']))
        notify(f"🧩 мейкер {o['coin']} {o['side']}: исполнено {o['filled']:.1f} из {o['shares']:.1f} акций @ {o['price']:.3f}")
    else:
        m['unfilled'] += 1
        st['maker_missed'].append(dict(coin=o['coin'], side=o['side'], start=o['start'], price=o['price'], shares=o['shares']))


def resolve_result(coin, start, now):
    end = start + CFG['window_sec']
    if now < end + 45:
        return None
    res = market_result(coin, start)
    if res is None and now > end + 20 * 60:
        res = candle_result(coin, start)
    return res


def settle_maker(st, now):
    m = st['maker']
    keep = []
    for p in st['maker_pending']:
        try:
            res = resolve_result(p['coin'], p['start'], now)
        except Exception as e:
            log.warning('мейкер settle: %s', e); res = None
        if res is None:
            keep.append(p); continue
        win = (res == p['side'].lower())
        pnl = (p['shares'] if win else 0.0) - p['stake']                 # мейкер комиссию не платит
        m['bank'] += pnl; m['pnl'] += pnl; m['peak'] = max(m['peak'], m['bank'])
        m['wins' if win else 'losses'] += 1
        m['stake_sum'] += p['stake']; m['price_sum'] += p['price']
        log_maker(dict(time=time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(now)), coin=p['coin'], side=p['side'],
                       window=p['start'], price=round(p['price'], 4), shares=round(p['shares'], 2),
                       stake=round(p['stake'], 2), result=res, pnl=round(pnl, 4), dist=round(p['dist'], 2)))
    st['maker_pending'] = keep
    keep = []
    for p in st['maker_missed']:                                         # что было бы, если бы заявка исполнилась
        try:
            res = resolve_result(p['coin'], p['start'], now)
        except Exception:
            res = None
        if res is None:
            if now < p['start'] + CFG['window_sec'] + 3 * 3600:
                keep.append(p)
            continue
        m['miss_win' if res == p['side'].lower() else 'miss_loss'] += 1
    st['maker_missed'] = keep


# ============================ ВЕБ-ПАНЕЛЬ ============================
def read_trades(n=25):
    if not os.path.exists(path('bot_trades.csv')):
        return []
    with open(path('bot_trades.csv')) as f:
        return list(csv.DictReader(f))[-n:][::-1]


def read_csv(fname):
    p = path(fname)
    if not os.path.exists(p):
        return []
    with open(p) as f:
        return list(csv.DictReader(f))


def _f(x, default=0.0):
    try:
        return float(x)
    except Exception:
        return default


def wilson(w, n, z=1.96):
    if n == 0:
        return 0.0, 0.0
    p = w / n
    d = 1 + z * z / n
    c = p + z * z / (2 * n)
    a = z * ((p * (1 - p) + z * z / (4 * n)) / n) ** 0.5
    return (c - a) / d, (c + a) / d


def trade_stats(rows):
    n = len(rows)
    wins = sum(1 for r in rows if str(r.get('result', '')).lower() == str(r.get('side', '')).lower())
    pnl = sum(_f(r.get('pnl')) for r in rows)
    stake = sum(_f(r.get('stake')) for r in rows)
    fee = sum(_f(r.get('fee')) for r in rows)
    be = [(_f(r.get('stake')) + _f(r.get('fee'))) / _f(r.get('shares')) for r in rows if _f(r.get('shares')) > 0]
    return dict(n=n, wins=wins, wr=(wins / n * 100 if n else 0.0), pnl=pnl, stake=stake, fee=fee,
                roi=(pnl / stake * 100 if stake else 0.0), be=(sum(be) / len(be) * 100 if be else 0.0),
                avg_price=(sum(_f(r.get('price')) for r in rows) / n if n else 0.0))


PRICE_BUCKETS = [('<0.45', 0, 0.45), ('0.45–0.50', 0.45, 0.50), ('0.50–0.55', 0.50, 0.55), ('≥0.55', 0.55, 9)]
DIST_BUCKETS = [('2.0–2.5', 0, 2.5), ('2.5–3.0', 2.5, 3.0), ('≥3.0', 3.0, 99)]


def _bucket(v, buckets):
    for name, lo, hi in buckets:
        if lo <= v < hi:
            return name
    return buckets[-1][0]


def render_breakdown(rows):
    e = html.escape
    if not rows:
        return '<div class=card><b>Разбор сделок (тейкер)</b><br><span class=dim>Сделок пока нет.</span></div>'
    t = trade_stats(rows)
    lo, hi = wilson(t['wins'], t['n'])

    def table(title, keyfn, order):
        groups = {}
        for r in rows:
            groups.setdefault(keyfn(r), []).append(r)
        body = ''
        for k in order:
            if k in groups:
                g = trade_stats(groups[k])
                cls = 'g' if g['roi'] > 0 else 'r'
                dim = ' class=dim' if g['n'] < 20 else ''
                body += (f"<tr{dim}><td>{e(str(k))}</td><td>{g['n']}</td><td>{g['wr']:.0f}%</td>"
                         f"<td class='{cls}'>{g['roi']:+.1f}%</td></tr>")
        return f"<div class=dim style='margin-top:8px'>{title}</div><table><tr><th></th><th>сделок</th><th>винрейт</th><th>ROI</th></tr>{body}</table>"

    coins = sorted({r['coin'] for r in rows})
    return (f"<div class=card><b>Разбор сделок (тейкер)</b><br>Сделок {t['n']}: винрейт <b>{t['wr']:.1f}%</b> "
            f"(95%-интервал {lo * 100:.0f}–{hi * 100:.0f}%), безубыточный ≈ {t['be']:.1f}%, ROI на ставку {t['roi']:+.1f}%, "
            f"комиссий уплачено {t['fee']:.2f}$.<br><span class=dim>Для выводов нужно хотя бы 300 сделок. Серые строки — меньше 20 сделок.</span>"
            + table('По монете', lambda r: r['coin'], coins)
            + table('По цене входа', lambda r: _bucket(_f(r['price']), PRICE_BUCKETS), [b[0] for b in PRICE_BUCKETS])
            + table('По силе сигнала |dist|', lambda r: _bucket(abs(_f(r['dist'])), DIST_BUCKETS), [b[0] for b in DIST_BUCKETS])
            + "</div>")


def render_compare(st, rows):
    e = html.escape
    m = st['maker']
    t = trade_stats(rows)
    mn = m['wins'] + m['losses']
    m_wr = f"{m['wins'] / mn * 100:.0f}%" if mn else '—'
    m_roi = m['pnl'] / m['stake_sum'] * 100 if m['stake_sum'] else 0.0
    fill_rate = m['filled'] / m['placed'] * 100 if m['placed'] else 0.0
    t_fee = t['fee'] / t['n'] if t['n'] else 0.0
    cls = lambda v: 'g' if v > 0 else ('r' if v < 0 else '')
    feed = ('лента сделок выключена' if not FEED.enabled else
            f"лента: {'подключена' if FEED.connected else 'НЕТ СВЯЗИ'}, сделок {FEED.total}")
    top_bps = ', '.join(f'{k}×{v}' for k, v in sorted(FEED.fee_bps.items(), key=lambda kv: -kv[1])[:3]) or '—'
    fee_line = (f"комиссия тейкера: {LAST_FEE['rate']} ({e(str(LAST_FEE['src']))}); fee_rate_bps по ленте: {e(top_bps)}"
                if LAST_FEE['rate'] is not None else 'комиссия: данных пока нет')
    return f"""<div class=card><b>Тейкер (по рынку) против мейкера (лимитная заявка)</b><br>
<span class=dim>Одни и те же сигналы. Мейкер ставит заявку у лучшей цены покупки в конец очереди и ждёт {CFG['maker_wait_sec']} с;
исполнение считается по реальной ленте сделок. Комиссии мейкеру нет. Ребейты не учтены.</span>
<table><tr><th></th><th>тейкер</th><th>мейкер</th></tr>
<tr><td>Сделок</td><td>{t['n']}</td><td>{mn}</td></tr>
<tr><td>Винрейт</td><td>{t['wr']:.0f}%</td><td>{m_wr}</td></tr>
<tr><td>PnL, $</td><td class='{cls(t['pnl'])}'>{t['pnl']:+.2f}</td><td class='{cls(m['pnl'])}'>{m['pnl']:+.2f}</td></tr>
<tr><td>ROI на ставку</td><td class='{cls(t['roi'])}'>{t['roi']:+.1f}%</td><td class='{cls(m_roi)}'>{m_roi:+.1f}%</td></tr>
<tr><td>Ср. цена входа</td><td>{t['avg_price']:.3f}</td><td>{(m['price_sum'] / mn if mn else 0):.3f}</td></tr>
<tr><td>Комиссия на сделку</td><td>{t_fee:.2f}$</td><td>0</td></tr>
<tr><td>Заявок / исполнено</td><td>—</td><td>{m['placed']} / {fill_rate:.0f}%</td></tr>
<tr><td>Пропущено: выиграли / проиграли бы</td><td>—</td><td>{m['miss_win']} / {m['miss_loss']}</td></tr></table>
<div class=dim style='margin-top:6px'>Если пропущенных выигрышей заметно больше проигрышей, заявки исполняются в основном тогда, когда цена идёт против нас.<br>{feed}<br>{fee_line}</div></div>"""


def render(st, trades):
    e = html.escape
    tot = st['wins'] + st['losses']
    wr = f"{st['wins'] / tot * 100:.1f}%" if tot else '—'
    roi = (st['bankroll'] / st['start_bankroll'] - 1) * 100 if st['start_bankroll'] else 0
    status = (f"⛔ ОСТАНОВЛЕН: {e(st['halted'])}" if st['halted'] else ('⏸ PAUSE' if CFG['pause'] else '🟢 работает'))
    if not st['halted'] and st.get('note'):
        status += f" · {e(st['note'])}"
    next_est = calc_target_stake(st, est_price=0.50, fee_rate=CFG['fee_rate'])
    rows = ''.join(
        f"<tr><td>{e(t['time'][5:16])}</td><td>{e(t['coin'])}</td><td>{e(t['side'])}</td><td>{e(t['price'])}</td>"
        f"<td>{e(t.get('step', '1'))}</td><td>{e(t['stake'])}</td>"
        f"<td class='{'g' if float(t['pnl']) > 0 else 'r'}'>{e(t['pnl'])}</td></tr>" for t in trades)
    try:
        import mm_sim
        mm_html = mm_sim.render_card() if mm_sim.CFG['enabled'] else ''
    except Exception:
        mm_html = ''
    try:
        all_rows = read_csv('bot_trades.csv')
        compare_html = render_compare(st, all_rows)
        breakdown_html = render_breakdown(all_rows)
    except Exception as ex:
        compare_html = breakdown_html = f'<div class=card>ошибка расчёта: {e(str(ex))}</div>'
    d = CFG['data_dir']
    mounted = os.path.ismount(d) if d not in ('.', '') else False
    stor = ('том смонтирован ✓' if mounted else ('папка есть, но это НЕ том — данные пропадут при обновлении' if d not in ('.', '')
            else 'DATA_DIR не задан — данные пропадут при обновлении'))
    stor_html = f"Хранилище: {e(d)} · {stor} · состояние при старте: {'загружено' if STORAGE['loaded'] else 'создано заново'}"
    pend = ''.join(f"<li>{e(p['coin'])} {e(p['side'])} [Шаг {p.get('step', 0) + 1}] {p['stake']:.2f}$ @ {p['price']:.3f}</li>"
                   for p in st['pending']) or '<li>нет</li>'
    return f"""<!doctype html><html><head><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<meta http-equiv=refresh content=30><title>Polymarket bot</title><style>
body{{font:15px system-ui;background:#111;color:#eee;margin:12px}}h2{{margin:.3em 0}}.card{{background:#1c1c1e;border-radius:10px;padding:10px;margin:8px 0}}
table{{width:100%;border-collapse:collapse}}td,th{{padding:4px;text-align:left;border-bottom:1px solid #333;font-size:13px}}.g{{color:#4ade80}}.r{{color:#f87171}}.dim{{color:#999;font-size:12px}}</style></head><body>
<h2>Polymarket SMA-бот — {'LIVE' if CFG['live'] else 'PAPER'}</h2><div class=card>{status}</div>
<div class=card>Банк: <b>{st['bankroll']:.2f}$</b> (старт {st['start_bankroll']:.2f}$, {roi:+.1f}%)<br>
За день: {st['day_pnl']:+.2f}$ · Всего: {st['total_pnl']:+.2f}$ · Пик: {st['peak']:.2f}$<br>
Сделок: {tot} · винрейт {wr} · проигрышей подряд: {st['consec_losses']}<br>
Проиграно серий до макс. колена: <b>{st.get('series_busts', 0)}</b> (потеряно {st.get('series_bust_loss', 0.0):.2f}$)<br>
Мартингейл: <b>Шаг {st.get('martingale_step', 0) + 1}/{CFG['martingale_max_steps']}</b> · убыток серии: <b>{st.get('series_loss', 0.0):.2f}$</b> · след. ставка (при p=0.50): ~{next_est:.2f}$</div>
<div class=card>Настройки: Мартингейл {'ВКЛ' if CFG['martingale_enabled'] else 'ВЫКЛ'} (база {CFG['base_stake_usd']}$ × {CFG['martingale_mult']}, учёт кэфов/профита: {'ДА' if CFG['martingale_cover_losses'] else 'НЕТ'})<br>
режим {e(CFG['mode'])}, K={CFG['k']} · монеты {e(','.join(CFG['coins']))} · макс. цена {CFG['max_entry_price']}</div>
<div class=card>Открытые ставки:<ul>{pend}</ul></div>
<div class=card><table><tr><th>UTC</th><th>монета</th><th>сторона</th><th>цена</th><th>шаг</th><th>$</th><th>pnl</th></tr>{rows}</table></div>
{compare_html}
{breakdown_html}
{mm_html}
<div class=card style="font-size:12px;color:#999">Аптайм {int(time.time() - START_TIME) // 60} мин · обновление каждые 30 с<br>{stor_html}<br>Выгрузка: /trades.csv?token=… · /maker.csv?token=…</div></body></html>"""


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
        if u.path in ('/trades.csv', '/maker.csv'):
            p = path('bot_trades.csv' if u.path == '/trades.csv' else 'bot_maker_trades.csv')
            data = open(p, 'rb').read() if os.path.exists(p) else b''
            self.send_response(200); self.send_header('Content-Type', 'text/csv; charset=utf-8'); self.end_headers()
            self.wfile.write(data); return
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
        if CFG['redeem_enabled'] and os.environ.get('RELAYER_API_KEY'):
            threading.Thread(target=redeem_loop, daemon=True).start()
    else:
        log.info('Режим БУМАГИ (деньги не тратятся)')
    STATE = load_state()
    ensure_csv_format('bot_trades.csv', TRADE_FIELDS)
    if CFG['maker_enabled']:
        FEED.start()                                                  # лента реальных сделок для симуляции лимитных заявок
    start_dashboard()
    try:
        import mm_sim
        mm_sim.start(notify=notify, data_dir=CFG['data_dir'])     # симулятор маркет-мейкинга (бумага), MM_ENABLED=false отключает
    except Exception as e:
        log.warning('MM-симулятор не запущен: %s', e)
    notify(f"🚀 Бот запущен ({'LIVE' if live else 'paper'}). Банк {STATE['bankroll']:.2f}$, "
           f"Мартингейл от 1/{CFG['base_stake_div']:g} банка (x{CFG['martingale_mult']})")
    last = None
    while True:
        try:
            now = time.time()
            T = int(now // CFG['window_sec'] * CFG['window_sec'])
            settle_pending(STATE, now)
            try:
                process_maker(STATE, now)
                settle_maker(STATE, now)
            except Exception as e:
                log.warning('мейкер-цикл: %s', e)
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
