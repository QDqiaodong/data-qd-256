# Event-Time Windows

流处理调用方用 `Windows.add(source, tick, key, value)` 输入带整数事件时间的记录，用 `advance(source, watermark)` 承诺该源以后不会发出更早的事件。只有所有源都已报告进度且最小水位线到达窗口右端，才返回该窗各键的计数和合计。返回结果按窗口起点和键排序，每窗每键只发布一次，空窗没有输出。

窗口是左闭右开的固定整数区间。等于源水位线的记录仍可接收，落在水位线之前的记录抛出 `LateEvent`。本库为单所有者、固定输入源的内存算子。状态规模随未关闭窗口和键数增长。输出交付、持久检查点及源掉线策略由调用方承担。

Python 3.9+，仅标准库，无需安装依赖。演示使用自制合成事件。

```sh
python3 -m unittest -v
python3 demo.py
```

演示先看到较快源无法放行结果，慢源推进后收到计数 2、合计 12，随后看到过时事件被拒绝。

## 源切换与容量

传 `pending_limit` 开启交接模式（容量 1–65,536，最多 32 个源）。`handoff(source, generation, cut)` 把该源最新代次的右端定在 `cut`，返回下一代编号；切点及之后、旧代次已接收的事件当场撤销。旧代次仍可补送 `cut` 之前的事件，直到它的水位到 `cut`；新代次从 `cut` 起接收，水位不得低于 `cut`。`add` / `advance` 都用关键字参数 `generation` 指定代次。

容量按 `(源, 代次, 时刻, 键)` 槽计；槽满时已有槽仍可写，新槽抛 `BufferFull`。被拒的调用不改变状态，调用方可先 `advance` 交付窗口释放容量再重试，或先让旧代次水位到切点使其结束。

```python
from windows import BufferFull, Windows

w = Windows(["west", "east"], 10, pending_limit=4)
w.add("west", 4, "jobs", 11)
w.add("west", 16, "jobs", 13)
w.advance("west", 20)
w.add("east", 2, "jobs", 5)
w.advance("east", 4)
gen = w.handoff("east", 0, 6)               # 返回 1，切点后的旧事件当场撤销
w.add("east", 6, "jobs", 7, generation=gen) # 槽满后已有槽仍可写
try:
    w.add("west", 20, "jobs", 99)           # 新槽 → BufferFull
except BufferFull:
    pass
w.advance("east", 10)                       # 旧代次水位到切点后结束
w.advance("east", 10, generation=gen)       # 所有源连续进度到 10 → 交付 [0,10)
w.advance("east", 10, generation=gen)       # 已交付的窗口不会重复输出
w.add("west", 20, "jobs", 99)               # 容量已随交付释放，重试成功
```

## 分批交付与确认

再传 `delivery_limit`（1–65,536，必须同时给出合法 `pending_limit`）开启分批交付。此时 `advance` 总是返回空元组，只把已封窗的行放入待领取队列；`poll(max_rows)` 按 `(窗口起点, 键)` 顺序取前缀，返回带 `receipt` 和 `rows` 的不可变 `DeliveryBatch`，没有可取行时返回 `None`。已领取未确认的行数合计不超过 `delivery_limit`。

```python
from windows import BufferFull, Windows

w = Windows(["west", "east"], 10, pending_limit=6, delivery_limit=2)
w.add("west", 1, "a", 2)
w.add("west", 2, "a", 5)
w.add("west", 3, "b", 11)
w.add("west", 20, "d", 19)
w.advance("west", 20)
w.advance("east", 10)                       # 水位到 10：封窗 [0,10)，仍返回 ()
w.poll(1)                                   # 领取一行 a，占用 1 个交付额度
```

下游发送失败时用 `retry(receipt)` 取回同一批次原样重发；成功入库后用 `ack(receipt)` 确认，可乱序。首次确认返回 `True` 并只归还该批次的交付额度，重复确认返回 `False`；已确认批次 `retry` 返回 `None`。从未签发的正整数批号在 `retry` / `ack` 中抛 `KeyError`。

```python
first = w.poll(1)          # DeliveryBatch(receipt=1, rows=(Window(... a ...),))
second = w.poll(1)         # DeliveryBatch(receipt=2, rows=(Window(... b ...),))
w.ack(second.receipt)      # True，第二批已确认，第一批仍可补发
w.retry(first.receipt) is first   # True，内容与批号不变，额度与槽位不受影响
```

采集端在交付堵塞时仍可继续 `add` / `advance`：即使交付额度用光，`advance` 也照常记录水位承诺。但已封窗而未被 `poll` 领走的行，其背后的输入槽仍计入 `pending_limit`，所以堵塞的下游不会把有界输入缓冲变成无界待发送队列；`poll` 只释放本次交付各行所占的槽，同窗其余键继续占槽，直到被领走。确认批次本身不释放输入槽，也不会暗中领取后续结果。

