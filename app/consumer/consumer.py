import json
import collections
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from matplotlib.animation import FuncAnimation
from matplotlib.gridspec import GridSpec
from kafka import KafkaConsumer

# ── Config ────────────────────────────────────────────────────────────────────
TOPIC          = 'AAPL'
WINDOW         = 50    # visible data points on screen
MA_PERIOD      = 10    # moving average period
POLL_MS        = 100   # kafka poll timeout

# ── Consumer ──────────────────────────────────────────────────────────────────
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# ── Data ──────────────────────────────────────────────────────────────────────
x_data     = []
y_data     = []
ma_data    = []          # moving average
ma_buf     = collections.deque(maxlen=MA_PERIOD)

# ── Style ─────────────────────────────────────────────────────────────────────
plt.style.use('dark_background')
ACCENT      = '#00D4AA'   # teal-green price line
MA_COLOR    = '#F5A623'   # amber moving average
BAND_COLOR  = '#00D4AA'   # shaded region between price and MA
GRID_COLOR  = '#2A2A3A'
TEXT_COLOR  = '#CCCCCC'

# ── Figure layout ─────────────────────────────────────────────────────────────
fig = plt.figure(figsize=(12, 6), facecolor='#0D0D1A')
fig.subplots_adjust(left=0.07, right=0.97, top=0.88, bottom=0.12)

ax = fig.add_subplot(111, facecolor='#13131F')

# Price line + fill
line_price, = ax.plot([], [], lw=1.8, color=ACCENT, zorder=3, label='Close price')
fill_below   = ax.fill_between([], [], alpha=0)   # placeholder, rebuilt each frame
line_ma,    = ax.plot([], [], lw=1.2, color=MA_COLOR, linestyle='--',
                      zorder=2, label=f'{MA_PERIOD}-pt MA')

# Axes cosmetics
ax.set_facecolor('#13131F')
ax.tick_params(colors=TEXT_COLOR, labelsize=9)
ax.xaxis.label.set_color(TEXT_COLOR)
ax.yaxis.label.set_color(TEXT_COLOR)
for spine in ax.spines.values():
    spine.set_edgecolor('#2A2A3A')

ax.set_xlabel('Tick', fontsize=10)
ax.set_ylabel('Price (USD)', fontsize=10)
ax.grid(True, color=GRID_COLOR, linewidth=0.5, linestyle='--', alpha=0.7)

# Title & legend
fig.suptitle('AAPL  •  Real-Time Close Price', fontsize=14,
             fontweight='bold', color='white', x=0.07, ha='left')
legend = ax.legend(loc='upper left', fontsize=9,
                   facecolor='#1E1E30', edgecolor='#2A2A3A',
                   labelcolor=TEXT_COLOR)

# Live price annotation
price_text = ax.text(
    0.98, 0.96, '', transform=ax.transAxes,
    fontsize=13, fontweight='bold', color=ACCENT,
    ha='right', va='top',
    bbox=dict(boxstyle='round,pad=0.3', facecolor='#1E1E30',
              edgecolor=ACCENT, linewidth=1)
)

# ── Helpers ───────────────────────────────────────────────────────────────────
def _moving_average(buf):
    return sum(buf) / len(buf) if buf else None


def init():
    ax.set_xlim(0, WINDOW)
    ax.set_ylim(0, 1)
    line_price.set_data([], [])
    line_ma.set_data([], [])
    return line_price, line_ma, price_text


def update(frame):
    global fill_below

    # ── Poll Kafka ────────────────────────────────────────────────────────────
    messages = consumer.poll(timeout_ms=POLL_MS)
    new_points = 0

    for tp, msgs in messages.items():
        for msg in msgs:
            raw = msg.value.get('Close')
            if raw is None:
                continue

            try:
                price = float(raw)           # ← THE FIX: always cast to float
            except (ValueError, TypeError):
                continue

            x_data.append(len(x_data) + 1)
            y_data.append(price)

            ma_buf.append(price)
            ma_val = _moving_average(ma_buf)
            ma_data.append(ma_val if len(ma_buf) == MA_PERIOD else None)

            new_points += 1

    if not y_data:
        return line_price, line_ma, price_text

    # ── Update main line ──────────────────────────────────────────────────────
    line_price.set_data(x_data, y_data)

    # Moving average (skip None placeholders at the start)
    ma_x = [x for x, m in zip(x_data, ma_data) if m is not None]
    ma_y = [m for m in ma_data if m is not None]
    line_ma.set_data(ma_x, ma_y)

    # ── Fill under price line ─────────────────────────────────────────────────
    fill_below.remove()
    fill_below = ax.fill_between(
        x_data, y_data,
        min(y_data) - 1,
        alpha=0.12, color=ACCENT, zorder=1
    )

    # ── Axes limits ───────────────────────────────────────────────────────────
    x_min = max(1, len(x_data) - WINDOW + 1)
    x_max = max(len(x_data) + 1, WINDOW + 1)
    ax.set_xlim(x_min, x_max)

    visible_y = y_data[max(0, len(y_data) - WINDOW):]
    y_min = min(visible_y)
    y_max = max(visible_y)
    padding = (y_max - y_min) * 0.12 or 0.5    # guard against flat line
    ax.set_ylim(y_min - padding, y_max + padding)

    # ── Live price badge ──────────────────────────────────────────────────────
    latest = y_data[-1]
    prev   = y_data[-2] if len(y_data) > 1 else latest
    arrow  = '▲' if latest >= prev else '▼'
    color  = '#00D4AA' if latest >= prev else '#FF5C5C'
    price_text.set_text(f'{arrow} ${latest:.4f}')
    price_text.set_color(color)
    price_text.get_bbox_patch().set_edgecolor(color)

    return line_price, line_ma, price_text, fill_below


# ── Run ───────────────────────────────────────────────────────────────────────
ani = FuncAnimation(
    fig, update,
    init_func=init,
    blit=False,          # blit=False so fill_between redraws correctly
    interval=1000,
    cache_frame_data=False
)

plt.show()