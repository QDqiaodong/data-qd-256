# Event-Time Windows

流处理调用方用 `Windows.add(source, tick, key, value)` 输入带整数事件时间的记录，用 `advance(source, watermark)` 承诺该源以后不会发出更早的事件。只有所有源都已报告进度且最小水位线到达窗口右端，才返回该窗各键的计数和合计。返回结果按窗口起点和键排序，每窗每键只发布一次，空窗没有输出。

窗口是左闭右开的固定整数区间。等于源水位线的记录仍可接收，落在水位线之前的记录抛出 `LateEvent`。本库为单所有者、固定输入源的内存算子。状态规模随未关闭窗口和键数增长。输出交付、持久检查点及源掉线策略由调用方承担。

Python 3.9+，仅标准库，无需安装依赖。演示使用自制合成事件。

```sh
python3 -m unittest -v
python3 demo.py
python3 demo_session.py
python3 demo_routed.py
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

## 活动间隙会话

`SessionWindows(sources, gap, *, pending_limit, open_limit, delivery_limit)` 不再按固定宽度切窗，而是按同一键相邻事件时刻的间隙划分：相邻时刻相差不超过 `gap`（含传递连接）的事件属于同一会话。会话 `Window.start` 取首个事件时刻，`end` 取最后一个事件时刻加 `gap + 1`，计数与合计覆盖会话内全部事件。`gap` 为 1–1,000,000 的整数，`open_limit` 为 1–65,536 的整数，二者与其余额度一样拒绝布尔值。乱序事件可以把两段已有的会话连成一段；交接撤销切点及之后的旧代事件，若被撤销的是唯一连接槽，剩余事件会重新拆成相应会话。只有所有源的连续完整进度都到达某个会话的 `end` 时才封存它，封存后内容固定、不会重开。

`open_limit` 限制整个实例尚未封存的会话数，与按 `(源, 代次, 时刻, 键)` 计的输入槽额度 `pending_limit` 相互独立：先做完全部旧的输入校验，再按 `pending_limit` 检查新槽，最后才判断新增事件是否会让开放会话数超 `open_limit`。向已有槽叠加事件、延伸或连接现有会话都不会增加开放会话数；只有真正新开一段会话且超额时才抛 `SessionFull`，被拒调用不留下任何输入或额度变动。交接拆开会话可能暂时超过 `open_limit`，此时仍接受不增加开放会话数的输入，直到封存重新腾出余量。

```python
from windows import BufferFull, SessionFull, SessionWindows

w = SessionWindows(["west", "east"], 4,
                   pending_limit=6, open_limit=2, delivery_limit=1)
w.add("west", 1, "k", 2)
w.add("west", 9, "k", 3)          # 1 与 9 相差 8 > gap，已有两段开放会话

try:
    w.add("east", 7, "y", 11)     # y 会新开第三段开放会话，超过 open_limit
except SessionFull as error:
    print(f"开放会话已满，先不接入新键: {error}")

# 只在已有会话里补事件：占输入槽，但不增加开放会话数。
for tick, value in ((2, 1), (3, 1), (10, 1), (11, 1)):
    w.add("west", tick, "k", value)

try:
    w.add("east", 16, "q", 1)     # 新槽受 pending_limit 约束
except BufferFull as error:
    print(f"输入槽已满，推进水位封存并领取后再重试: {error}")

w.advance("west", 16)
w.advance("east", 16)             # 交付堵塞时进度与封存照常进行，返回 ()
while True:
    batch = w.poll(1)             # 按 (end, start, key) 领取已封存行
    if batch is None:
        break
    w.ack(batch.receipt)          # 领取即释放该行输入槽，确认只还交付额度
w.add("east", 16, "q", 1)         # 时刻等于水位仍可接收，被拒输入重试成功
```

`add` / `advance` / `handoff` / `poll` / `retry` / `ack` 的签名、`generation` 关键字、槽身份、代次区间、迟到与错误分类、连续批号、补发和乱序确认都与 `Windows` 的交接/交付模式一致。每个活跃算子的存储只随有效槽数、未确认行数和各源现存代次上限增长；同一槽内的事件条数、已封存会话和空水位推进都不会随历史累积。

## 按事件时刻路由到不同接收端

`RoutedSessionWindows(sources, gap, *, initial_routes, sinks, pending_limit, open_limit, route_limit, delivery_limit)` 在活动会话之上再加一层"按事件时刻选路"的配置。采集、聚合、源校验、槽身份、代次区间、交接撤销、`open_limit` 准入、封存以及 `add` / `advance` / `handoff` 的语义都与 `SessionWindows` 相同；一个键的会话仍由该键所有有效事实共同划分，与接收端分流无关。

- `initial_routes` 是业务键 → 初始接收端的映射，1–64 个键。`sinks` 是 1–8 个不同的接收端名。键、接收端名都是非空字符串，映射的值必须来自 `sinks`。
- `route_limit` 是整个算子可保留的显式路由变更数（1–65,536）。`delivery_limit` 是**每个接收端各自**的在途配额。所有额度都拒绝布尔值。

### 配置进度

`set_route(key, effective, sink)` 提交"从事件时刻 `effective` 起路由到 `sink`"的变更；同一键取 `effective <= tick` 的最近变更，没有则用 `initial_routes`。未完成的配置可以乱序提交，用同一 `(key, effective)` 再写一次只是替换、不增加占用；不同 `effective` 各计一条，即使接收端相同。`advance_route(key, watermark)` 承诺该键今后不再写入更早的配置时刻（水位单调不减，等于水位的变更仍可写）。两方法成功返回 `None`。

```python
from windows import LateRoute, RouteFull

w.set_route("a", 2, "blue")
try:
    w.set_route("a", 4, "blue")       # 新增一条变更超过 route_limit
except RouteFull:
    print("先回收已安全的旧变更再重试")
try:
    w.set_route("a", 1, "amber")      # 低于该键已承诺的配置水位
except LateRoute:
    print("迟到配置被拒绝")
# 非法参数 → ValueError；未知键或接收端 → KeyError。
```

`set_route` 先校验参数，再查迟到（`LateRoute`），最后查额度（`RouteFull`）；被拒的调用不改变后续选路、额度或可交付结果。`LateRoute` 与 `RouteFull` 都可从 `windows` 导入。

`compact_routes(key)` 主动回收，返回按升序排列的已回收变更时刻元组。回收边界是所有事实源的连续完整进度与该键配置水位的较小值；缺任一进度返回 `()`。所有严格早于边界的显式变更被移除并返还额度，最近一条被回收变更的接收端继续作为更早时刻的基准（每键一个基准，不占显式额度）。回收在活动仍开放时就生效，并冻结已接收事实在其事件时刻的选路——随后源交接改变会话形状也不会改变这些事实的归属。回收**不释放事实槽**，状态也不随已回收变更总数增长（每个事实时刻最多被前扫一次）。

### 下游交付

会话仍按事实源规则封存并立即归还开放会话额度。只有该键的配置水位**严格大于**这次会话最后一个有效事件时刻，它才具备交付资格——不需要配置水位达到会话的 `end`。尚未具备资格的会话不会挡住其他已具备资格的会话。一次完整会话为每个实际收到事件的接收端各提供一行 `Window`，各行共享同一个全局 `start`、`end`、`key`，但 `count` / `total` 只算该接收端的份额。

交付接口带上接收端参数：`poll(sink, max_rows)`、`retry(sink, receipt)`、`ack(sink, receipt)`，沿用 `DeliveryBatch`、空领取、补发、确认与异常约定。每个接收端的批号各自从 1 连续分配。`poll` 只在**该接收端**当时可领的行里按 `(end, start, key)` 取额度允许的前缀；因配置滞后而后来才具备资格的较早会话，可以排到先前已领走的行之后。`poll` 只归还本次领取行所对应的输入槽，其他接收端同一会话的槽仍占额；`ack` 只归还该端的交付行额度。合法的配置、交接和回收都不会改变已领取批次的补发结果。

### 配置额度满或某个接收端落后时

配置发布方在长会话结束前用 `compact_routes` 回收已安全的旧变更，把额度腾给新变更——这正是长会话不耗尽配置额度的关键。采集方永远不会被交付堵塞：`advance` 照常记录进度、返回 `()`，即使某接收端的在途额度用满。落后的接收端只需在稍后用自己的批号 `poll` / `retry` / `ack`，与其它接收端互不影响。

```python
from windows import RouteFull, RoutedSessionWindows

w = RoutedSessionWindows(["west", "east"], 4,
                         initial_routes={"a": "amber", "b": "blue"},
                         sinks=["amber", "blue"], pending_limit=5,
                         open_limit=3, route_limit=1, delivery_limit=1)
w.add("west", 1, "a", 2)
w.add("east", 2, "a", 5)
w.add("east", 6, "a", 7)
w.add("west", 10, "a", 11)
w.add("west", 10, "b", 13)

w.set_route("a", 2, "blue")
try:
    w.set_route("a", 8, "blue")        # 只有 1 条额度，先被拒
except RouteFull:
    pass
w.advance("west", 5)                   # 采集照常报告进度
w.advance("east", 5)
w.advance_route("a", 5)
print(w.compact_routes("a"))           # (2,)：回收已安全的旧变更，返还额度
w.set_route("a", 8, "blue")            # 同一变更重试成功

generation = w.handoff("east", 0, 6)   # east 在 6 交接并撤销旧值 7
w.add("east", 6, "a", 17, generation=generation)
w.advance("west", 15)
w.advance("east", 15, generation=generation)
w.advance("east", 6)                   # 旧代次补到切点
w.advance_route("a", 10)
w.advance_route("b", 11)
print(w.poll("blue", 1).rows)          # blue 先领 b（a 的配置只到 10）
w.advance_route("a", 11)
print(w.poll("amber", 1).rows)         # amber 立即可领 a
print(w.poll("blue", 1))               # blue 尚欠 b 未确认，暂领不到 a
w.ack("blue", 1)
print(w.poll("blue", 1).rows)          # 确认后 blue 领 a
```

完整可运行示例见 `python3 demo_routed.py`。配置发布方在遇到 `RouteFull` 时先推进事实水位与配置水位、`compact_routes` 后再重试；落后的接收端只需在自己的节奏里 `poll`，采集与配置都不必等它。

