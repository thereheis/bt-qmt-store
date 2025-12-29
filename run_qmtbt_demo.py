# 最小示例：用 qmtbt 的 QMTStore 加载单只股票的历史日线并运行一个很简单的策略
from datetime import datetime
import backtrader as bt
from qmtbt import QMTStore

class PrintCloseStrategy(bt.Strategy):
    def next(self):
        # 打印日期与收盘价
        dt = self.datas[0].datetime.date(0)
        print(f"{dt.isoformat()} close={self.datas[0].close[0]}")

if __name__ == "__main__":
    cerebro = bt.Cerebro()
    cerebro.addstrategy(PrintCloseStrategy)

    store = QMTStore()  # 若需要 connect 可调用 store.connect(mini_qmt_path, account)

    data = store.getdata(
        dataname='600115.SH',              # 示例代码，替换为你需要的代码
        timeframe=bt.TimeFrame.Days,
        fromdate=datetime(2022, 1, 1),
        todate=datetime(2023, 1, 1),
        dividend_type='front',
        live=False
    )
    cerebro.adddata(data)

    cerebro.run()