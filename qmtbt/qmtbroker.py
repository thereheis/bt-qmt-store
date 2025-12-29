# qmtbt/qmtbroker.py
# Adapted to use ai4trade/XtQuant's XtQuantTrader API (order_stock, order_stock_async, cancel_order_stock, ...)
# Original repo reference (for context):
# https://github.com/ai4trade/XtQuant/blob/main/xtquant/xttrader.py
#
# Notes:
# - This implementation creates a TraderCallback subclass to receive XtQuant async pushes and map them
#   back to Backtrader QMTOrder objects via notify().
# - You MUST validate price_type/order_type mapping and size units for your broker/exchange before using.
# - Test thoroughly in sandbox/simulated environment before real trading.

from backtrader import BrokerBase, OrderBase
from backtrader.position import Position
from backtrader.utils.py3 import queue
import random
import threading
from xtquant.xttrader import XtQuantTrader, XtQuantTraderCallback
from xtquant.xttype import StockAccount
from .qmtstore import QMTStore

class QMTOrder(OrderBase):
    def __init__(self, owner, data, raw):
        """
        raw: dict-like container we use to store xtquant response/details.
             expected keys may include: 'xt_order_id', 'seq', 'side', 'amount', 'price', 'status', ...
        """
        self.owner = owner
        self.data = data
        self.ccxt_order = raw or {}
        self.executed_fills = []
        side = (self.ccxt_order.get('side') or '').lower()
        self.ordtype = self.Buy if side == 'buy' else self.Sell
        try:
            self.size = float(self.ccxt_order.get('amount', 0) or 0)
        except Exception:
            self.size = 0.0
        super(QMTOrder, self).__init__()

    def __repr__(self):
        return f"<QMTOrder xt_id={self.ccxt_order.get('xt_order_id')} seq={self.ccxt_order.get('seq')} side={self.ccxt_order.get('side')} size={self.size}>"

class MetaQMTBroker(BrokerBase.__class__):
    def __init__(cls, name, bases, dct):
        super(MetaQMTBroker, cls).__init__(name, bases, dct)
        QMTStore.BrokerCls = cls

class _TraderCallback(XtQuantTraderCallback):
    """
    Adapter callback: receives xtquant pushes and forwards to broker.
    Broker must implement methods:
      - _on_xt_order_push(xt_order_obj)
      - _on_xt_trade_push(xt_trade_obj)
      - _on_xt_order_async_response(resp_obj)
      - _on_xt_cancel_async_response(resp_obj)
      - _on_xt_order_error(err)
      - _on_xt_cancel_error(err)
      - _on_xt_asset_push(asset)
      - _on_xt_position_push(position)
    """
    def __init__(self, broker):
        self._broker = broker

    def on_stock_order(self, order):
        # order: XtOrder object from xtquant
        self._broker._on_xt_order_push(order)

    def on_stock_trade(self, trade):
        self._broker._on_xt_trade_push(trade)

    def on_order_stock_async_response(self, response):
        self._broker._on_xt_order_async_response(response)

    def on_cancel_order_stock_async_response(self, response):
        self._broker._on_xt_cancel_async_response(response)

    def on_order_error(self, order_error):
        self._broker._on_xt_order_error(order_error)

    def on_cancel_error(self, cancel_error):
        self._broker._on_xt_cancel_error(cancel_error)

    def on_stock_asset(self, asset):
        self._broker._on_xt_asset_push(asset)

    def on_stock_position(self, position):
        self._broker._on_xt_position_push(position)

class QMTBroker(BrokerBase, metaclass=MetaQMTBroker):
    """
    Broker that bridges Backtrader orders <-> XtQuant (miniQMT) trader.
    """

    def __init__(self, **kwargs):
        self.store = QMTStore(**kwargs)
        self.mini_qmt_path = kwargs.get('mini_qmt_path')
        self.account_id = kwargs.get('account_id')
        self.notifs = queue.Queue()

        # order tracking
        self._orders_by_xtid = {}   # xt order id -> QMTOrder
        self._orders_by_seq = {}    # async seq -> QMTOrder
        self._lock = threading.Lock()

        # prepare and connect xt_trader with callback
        session_id = int(random.randint(100000, 999999))
        cb = _TraderCallback(self)
        xt_trader = XtQuantTrader(self.mini_qmt_path, session_id, callback=cb)
        xt_trader.start()
        connect_result = xt_trader.connect()
        if connect_result == 0:
            print("XtQuant connect success")
        else:
            print(f"XtQuant connect failed: {connect_result}")

        self.xt_trader = xt_trader
        self.account = StockAccount(self.account_id)

        # subscribe account (so xtquant pushes asset/position/order/trade)
        try:
            self.xt_trader.subscribe(self.account)
        except Exception as e:
            print("subscribe error:", e)

    # ----------------- Backtrader query methods -----------------
    def getcash(self):
        res = self.xt_trader.query_stock_asset(self.account)
        cash = getattr(res, 'm_dTotalCash', getattr(res, 'cash', None))
        # fallback field names
        if cash is None:
            # try common attribute names
            for attr in ('cash', 'm_dCash', 'm_dTotalCash', 'm_dEnableCash'):
                if hasattr(res, attr):
                    cash = getattr(res, attr)
                    break
        self.cash = float(cash or 0)
        return self.cash

    def getvalue(self, datas=None):
        res = self.xt_trader.query_stock_asset(self.account)
        mv = getattr(res, 'm_dMarketValue', getattr(res, 'market_value', None))
        if mv is None:
            for attr in ('m_dMarketValue', 'market_value', 'marketValue'):
                if hasattr(res, attr):
                    mv = getattr(res, attr)
                    break
        self.value = float(mv or 0)
        return self.value

    def getposition(self, data, clone=True):
        try:
            xt_position = self.xt_trader.query_stock_position(self.account, data._dataname)
            size = getattr(xt_position, 'm_nVolume', getattr(xt_position, 'volume', 0))
            price = getattr(xt_position, 'm_dAvgPrice', getattr(xt_position, 'avg_price', 0))
            return Position(size=size, price=price)
        except Exception:
            return Position(size=0, price=0)

    def get_notification(self):
        try:
            return self.notifs.get(False)
        except queue.Empty:
            return None

    def notify(self, order):
        try:
            self.notifs.put(order)
        except Exception:
            pass

    # ----------------- Order helpers (mapping & placement) -----------------
    def _map_side_to_order_type(self, side, exectype=None):
        # XtQuant expects order_type for buy/sell (example in xttrader: 23 buy, 24 sell)
        # Adjust if your broker uses different codes.
        return 23 if side == 'buy' else 24

    def _map_exectype_to_price_type(self, exectype):
        # This mapping depends on your xtquant/help doc.
        # Commonly: 0/1/2 indicate Market/Limit/Best... adjust as required.
        # Default to a typical "limit" price type (you must validate).
        return getattr(exectype, 'price_type', 0) if exectype is not None else 0

    def _create_qmt_order(self, owner, data, side, size, price=None, seq=None, xt_order_id=None):
        raw = {
            'xt_order_id': xt_order_id,
            'seq': seq,
            'side': side,
            'amount': size,
            'price': price,
            'status': 'submitted'
        }
        order = QMTOrder(owner, data, raw)
        return order

    def _register_order_by_xtid(self, xt_id, order):
        if xt_id:
            with self._lock:
                self._orders_by_xtid[int(xt_id)] = order

    def _register_order_by_seq(self, seq, order):
        if seq:
            with self._lock:
                self._orders_by_seq[int(seq)] = order

    # ----------------- Public buy/sell/cancel -----------------
    def buy(self, owner, data, size, price=None, plimit=None,
            exectype=None, valid=None, tradeid=0, oco=None,
            trailamount=None, trailpercent=None,
            **kwargs):
        return self._place_order(owner, data, side='buy', size=size, price=price, exectype=exectype, **kwargs)

    def sell(self, owner, data, size, price=None, plimit=None,
             exectype=None, valid=None, tradeid=0, oco=None,
             trailamount=None, trailpercent=None,
             **kwargs):
        return self._place_order(owner, data, side='sell', size=size, price=price, exectype=exectype, **kwargs)

    def _place_order(self, owner, data, side, size, price=None, exectype=None, async_order=False, strategy_name='', order_remark=''):
        """
        Place order via XtQuant.
        - If async_order True, calls order_stock_async (returns seq) and waits for async responses via callback.
        - Otherwise calls order_stock (sync) and uses returned order_id.
        """
        symbol = getattr(data, '_dataname', None) or kwargs.get('dataname', None)
        if symbol is None:
            raise ValueError("symbol (data._dataname) required")

        order_type = self._map_side_to_order_type(side, exectype)
        price_type = self._map_exectype_to_price_type(exectype)
        # XtQuant order_stock expects order_volume in "share" units (e.g., 股) — ensure size is correct
        order_volume = int(size)

        if async_order:
            try:
                seq = self.xt_trader.order_stock_async(self.account, symbol, order_type, order_volume, price_type, price, strategy_name, order_remark)
            except Exception as e:
                seq = None
                print("order_stock_async error:", e)
            order = self._create_qmt_order(owner, data, side, size, price=price, seq=seq, xt_order_id=None)
            self._register_order_by_seq(seq, order)
            # notify creation
            self.notify(order)
            return order
        else:
            try:
                order_ref = self.xt_trader.order_stock(self.account, symbol, order_type, order_volume, price_type, price, strategy_name, order_remark)
            except Exception as e:
                order_ref = -1
                print("order_stock error:", e)

            order = self._create_qmt_order(owner, data, side, size, price=price, seq=None, xt_order_id=order_ref)
            if order_ref and int(order_ref) > 0:
                self._register_order_by_xtid(order_ref, order)
                order.ccxt_order['status'] = 'accepted'
            else:
                order.ccxt_order['status'] = 'rejected'
                order.ccxt_order['error'] = order_ref
            # immediate notify Backtrader about created order
            self.notify(order)
            return order

    def cancel(self, order):
        """
        Cancel by QMTOrder or raw xt order id.
        """
        order_id = None
        if isinstance(order, QMTOrder):
            order_id = order.ccxt_order.get('xt_order_id') or order.ccxt_order.get('id')
        else:
            order_id = order

        if not order_id:
            raise ValueError("order id required to cancel")

        try:
            ret = self.xt_trader.cancel_order_stock(self.account, int(order_id))
        except Exception as e:
            ret = -1
            print("cancel_order_stock error:", e)

        # create a cancel-order object to notify
        cancel_info = {'xt_order_id': order_id, 'cancel_result': ret}
        cancel_order = QMTOrder(None, None, cancel_info)
        cancel_order.ccxt_order['status'] = 'cancel_sent' if ret == 0 else 'cancel_failed'
        # notify broker queue
        self.notify(cancel_order)
        return cancel_order

    # ----------------- XtQuant push handlers -----------------
    def _on_xt_order_push(self, xt_order):
        """
        Called when xt_trader pushes an order update (XtOrder). Map fields and update QMTOrder.
        xt_order has attributes like m_nOrderID (order id), m_strOrderSysID, m_nVolume, m_nFillVolume, m_dPrice, m_nOrderType, m_nOrderStatus, ...
        """
        try:
            xt_id = getattr(xt_order, 'm_nOrderID', getattr(xt_order, 'order_id', None))
            with self._lock:
                order = self._orders_by_xtid.get(int(xt_id)) if xt_id is not None else None
            if order is None:
                # maybe we only had seq mapping previously: try to find by seq, or create new wrapper
                order = QMTOrder(None, None, {'xt_order_id': xt_id})
                if xt_id:
                    self._register_order_by_xtid(xt_id, order)

            # map status fields (adjust attribute names per actual xttype)
            status = getattr(xt_order, 'm_nOrderStatus', getattr(xt_order, 'order_status', None))
            filled = getattr(xt_order, 'm_nFillVolume', getattr(xt_order, 'filled', None))
            total = getattr(xt_order, 'm_nVolume', getattr(xt_order, 'volume', None))
            price = getattr(xt_order, 'm_dPrice', getattr(xt_order, 'price', None))

            order.ccxt_order.update({
                'xt_order_id': xt_id,
                'status': status,
                'filled': filled,
                'amount': total,
                'price': price
            })
            # notify Backtrader
            self.notify(order)
        except Exception as e:
            print("_on_xt_order_push exception:", e)

    def _on_xt_trade_push(self, xt_trade):
        """
        Called when a trade (fill) is pushed. Update order/fills and notify.
        xt_trade likely has m_nOrderID, m_nVolume, m_dPrice, m_nTradeID, ...
        """
        try:
            order_id = getattr(xt_trade, 'm_nOrderID', getattr(xt_trade, 'order_id', None))
            vol = getattr(xt_trade, 'm_nVolume', getattr(xt_trade, 'volume', None))
            price = getattr(xt_trade, 'm_dPrice', getattr(xt_trade, 'price', None))
            with self._lock:
                order = self._orders_by_xtid.get(int(order_id)) if order_id is not None else None
            if order is None:
                # create minimal wrapper if not tracked
                order = QMTOrder(None, None, {'xt_order_id': order_id})
                if order_id:
                    self._register_order_by_xtid(order_id, order)

            # append fill
            order.executed_fills.append({'size': vol, 'price': price})
            order.ccxt_order['filled'] = sum(f.get('size', 0) for f in order.executed_fills)
            order.ccxt_order['status'] = 'partial' if order.ccxt_order['filled'] < order.ccxt_order.get('amount', float('inf')) else 'filled'
            self.notify(order)
        except Exception as e:
            print("_on_xt_trade_push exception:", e)

    def _on_xt_order_async_response(self, resp):
        """
        resp: XtOrderResponse object with fields like order_id, seq, ...
        Called when an async order response arrives (mapping seq -> order).
        """
        try:
            seq = getattr(resp, 'seq', None) or getattr(resp, 'm_nSeq', None)
            order_id = getattr(resp, 'order_id', None) or getattr(resp, 'm_nOrderID', None)
            with self._lock:
                order = self._orders_by_seq.pop(int(seq), None) if seq is not None else None
            if order:
                order.ccxt_order['xt_order_id'] = order_id
                order.ccxt_order['status'] = 'accepted' if int(order_id) > 0 else 'rejected'
                if order_id:
                    self._register_order_by_xtid(order_id, order)
                self.notify(order)
        except Exception as e:
            print("_on_xt_order_async_response exception:", e)

    def _on_xt_cancel_async_response(self, resp):
        try:
            seq = getattr(resp, 'seq', None) or getattr(resp, 'm_nSeq', None)
            order_id = getattr(resp, 'order_id', None) or getattr(resp, 'm_nOrderID', None)
            result = getattr(resp, 'cancel_result', None) or getattr(resp, 'm_nCancelResult', None)
            # create wrapper and notify
            cancel_info = {'xt_order_id': order_id, 'cancel_result': result}
            cancel_order = QMTOrder(None, None, cancel_info)
            cancel_order.ccxt_order['status'] = 'cancelled' if result == 0 else 'cancel_failed'
            self.notify(cancel_order)
        except Exception as e:
            print("_on_xt_cancel_async_response exception:", e)

    def _on_xt_order_error(self, err):
        try:
            # err likely has order_id and error fields
            order_id = getattr(err, 'order_id', None) or getattr(err, 'order_id', None)
            with self._lock:
                order = self._orders_by_xtid.get(int(order_id)) if order_id is not None else None
            if order:
                order.ccxt_order['status'] = 'error'
                order.ccxt_order['error'] = str(err)
                self.notify(order)
        except Exception as e:
            print("_on_xt_order_error exception:", e)

    def _on_xt_cancel_error(self, err):
        try:
            # err likely has order_id and error fields
            order_id = getattr(err, 'order_id', None)
            cancel_info = {'xt_order_id': order_id, 'error': str(err)}
            cancel_order = QMTOrder(None, None, cancel_info)
            cancel_order.ccxt_order['status'] = 'cancel_error'
            self.notify(cancel_order)
        except Exception as e:
            print("_on_xt_cancel_error exception:", e)

    def _on_xt_asset_push(self, asset):
        # forward asset updates if desired
        asset_info = {k: getattr(asset, k) for k in dir(asset) if not k.startswith('_')}
        order = QMTOrder(None, None, {'asset': asset_info})
        self.notify(order)

    def _on_xt_position_push(self, position):
        position_info = {k: getattr(position, k) for k in dir(position) if not k.startswith('_')}
        order = QMTOrder(None, None, {'position': position_info})
        self.notify(order)

    # next is intentionally kept minimal: actual state comes from callbacks
    def next(self):
        pass