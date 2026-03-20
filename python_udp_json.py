# ===============================
# Script A: udp_json_print.py
#  - 受信した UDP ブロードキャストの JSON/NDJSON を標準出力に表示
#  - 使い方: python udp_json_print.py --port 12345 --pretty
# ===============================

import argparse
import socket
import sys
import json
from typing import List

def parse_lines(text: str) -> List[object]:
    """JSON 文字列 or NDJSON を配列として返す。失敗時は空配列。"""
    t = text.strip()
    if not t:
        return []
    # NDJSON (1 行 1 JSON)
    if "\n" in t and not t.lstrip().startswith(("[", "{")):
        out = []
        for i, ln in enumerate(t.splitlines()):
            ln = ln.strip()
            if not ln:
                continue
            try:
                out.append(json.loads(ln))
            except Exception as e:
                print(f"[WARN] NDJSON {i+1} 行目でパース失敗: {e}", file=sys.stderr)
        return out
    # 通常 JSON
    try:
        return [json.loads(t)]
    except Exception as e:
        print(f"[WARN] JSON パース失敗: {e}", file=sys.stderr)
        return []

def run_cli(port: int, pretty: bool, bufsize: int, encoding: str):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    except OSError:
        pass
    sock.bind(("", port))
    print(f"[INFO] UDP ポート {port} で待受中… (Ctrl+C で終了)")
    while True:
        try:
            data, addr = sock.recvfrom(bufsize)
        except KeyboardInterrupt:
            print("\n[INFO] 終了します")
            break
        text = data.decode(encoding, errors="ignore")
        objs = parse_lines(text)
        for o in objs:
            if pretty:
                print(json.dumps(o, ensure_ascii=False, indent=2))
            else:
                print(json.dumps(o, ensure_ascii=False))

if __name__ == "__main__" and False:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=12345)
    ap.add_argument("--pretty", action="store_true")
    ap.add_argument("--bufsize", type=int, default=65535)
    ap.add_argument("--encoding", default="utf-8")
    args = ap.parse_args()
    run_cli(args.port, args.pretty, args.bufsize, args.encoding)


# ===============================
# Script B: udp_json_viewer_tk.py (Tkinter GUI)
#  - UDP ブロードキャスト JSON/NDJSON を受信し、テーブル & 整形表示
#  - 最新 N 行のみ一覧(デフォ 5)、横スクロールあり、CSV エクスポート
#  - 使い方: python udp_json_viewer_tk.py
# ===============================

import threading
import time
import queue
import csv
from collections import deque
import tkinter as tk
from tkinter import ttk, filedialog, messagebox

# ---- 設定値 ----
DEFAULT_PORT = 12345
BUF_SIZE = 65535
ENCODING = "utf-8"
HISTORY_MAX = 2000   # 履歴の最大保持数
TABLE_SHOW = 5       # テーブル表示件数 (最新 N 行)
UI_REDRAW_MS = 80    # UI 更新の最短周期(ms)

# ---- 受信スレッド ----
class UdpReceiver(threading.Thread):
    def __init__(self, port: int, out_q: queue.Queue):
        super().__init__(daemon=True)
        self.port = port
        self.out_q = out_q
        self._stop = threading.Event()

    def stop(self):
        self._stop.set()

    def run(self):
        import socket
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        except OSError:
            pass
        sock.bind(("", self.port))
        sock.settimeout(0.5)
        while not self._stop.is_set():
            try:
                data, addr = sock.recvfrom(BUF_SIZE)
            except socket.timeout:
                continue
            except OSError:
                break
            text = data.decode(ENCODING, errors="ignore")
            self.out_q.put(text)
        try:
            sock.close()
        except Exception:
            pass

# ---- JSON ユーティリティ ----
import json as _json

def parse_lines_any(text: str):
    t = text.strip()
    if not t:
        return []
    # NDJSON (連結にもある程度耐性)
    if "\n" in t and not t.lstrip().startswith(("{", "[")):
        out = []
        for ln in t.splitlines():
            ln = ln.strip()
            if not ln:
                continue
            try:
                out.append(_json.loads(ln))
            except Exception:
                pass
        if out:
            return out
    # 通常 JSON
    try:
        return [_json.loads(t)]
    except Exception:
        return []

# ネストをフラット化 (キーは dot 表記)

def flatten(obj, parent_key="", out=None):
    if out is None:
        out = {}
    if isinstance(obj, dict):
        for k, v in obj.items():
            fk = f"{parent_key}.{k}" if parent_key else str(k)
            flatten(v, fk, out)
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            fk = f"{parent_key}[{i}]" if parent_key else f"[{i}]"
            flatten(v, fk, out)
    else:
        out[parent_key] = obj
    return out

# ---- GUI ----
class App(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("UDP JSON ビューア (Tkinter)")
        self.geometry("980x640")

        # 状態
        self.out_q = queue.Queue()
        self.rx_thread = None
        self.history = deque(maxlen=HISTORY_MAX)
        self.columns = []  # union columns (flattened)
        self.last_redraw_ts = 0
        self.packets = 0
        self.packets_ts = time.time()

        self._build_ui()
        self.after(30, self._poll_queue)

    def _build_ui(self):
        # 上部: コントロールバー
        top = ttk.Frame(self)
        top.pack(fill=tk.X, padx=8, pady=6)

        ttk.Label(top, text="UDP ポート:").pack(side=tk.LEFT)
        self.port_var = tk.IntVar(value=DEFAULT_PORT)
        self.port_entry = ttk.Entry(top, textvariable=self.port_var, width=8)
        self.port_entry.pack(side=tk.LEFT, padx=4)

        self.btn_start = ttk.Button(top, text="受信開始", command=self.start_rx)
        self.btn_start.pack(side=tk.LEFT, padx=4)
        self.btn_stop = ttk.Button(top, text="停止", command=self.stop_rx, state=tk.DISABLED)
        self.btn_stop.pack(side=tk.LEFT, padx=4)

        ttk.Label(top, text="表示行:").pack(side=tk.LEFT, padx=(12,2))
        self.show_var = tk.IntVar(value=TABLE_SHOW)
        self.show_spin = ttk.Spinbox(top, from_=1, to=1000, textvariable=self.show_var, width=6)
        self.show_spin.pack(side=tk.LEFT)

        self.btn_export = ttk.Button(top, text="CSV エクスポート", command=self.export_csv)
        self.btn_export.pack(side=tk.LEFT, padx=8)

        self.status_var = tk.StringVar(value="未接続")
        ttk.Label(top, textvariable=self.status_var).pack(side=tk.RIGHT)

        # 分割: 左=テーブル 右=整形 JSON
        paned = ttk.Panedwindow(self, orient=tk.HORIZONTAL)
        paned.pack(fill=tk.BOTH, expand=True, padx=8, pady=6)

        # テーブル
        left = ttk.Frame(paned)
        paned.add(left, weight=3)

        self.tree = ttk.Treeview(left, columns=self.columns, show="headings", height=10)
        xscroll = ttk.Scrollbar(left, orient=tk.HORIZONTAL, command=self.tree.xview)
        yscroll = ttk.Scrollbar(left, orient=tk.VERTICAL, command=self.tree.yview)
        self.tree.configure(xscrollcommand=xscroll.set, yscrollcommand=yscroll.set)
        self.tree.grid(row=0, column=0, sticky="nsew")
        xscroll.grid(row=1, column=0, sticky="ew")
        yscroll.grid(row=0, column=1, sticky="ns")
        left.rowconfigure(0, weight=1)
        left.columnconfigure(0, weight=1)

        # 右: 整形 JSON
        right = ttk.Frame(paned)
        paned.add(right, weight=2)
        self.text = tk.Text(right, wrap="none")
        tx_x = ttk.Scrollbar(right, orient=tk.HORIZONTAL, command=self.text.xview)
        tx_y = ttk.Scrollbar(right, orient=tk.VERTICAL, command=self.text.yview)
        self.text.configure(xscrollcommand=tx_x.set, yscrollcommand=tx_y.set)
        self.text.grid(row=0, column=0, sticky="nsew")
        tx_x.grid(row=1, column=0, sticky="ew")
        tx_y.grid(row=0, column=1, sticky="ns")
        right.rowconfigure(0, weight=1)
        right.columnconfigure(0, weight=1)

        # スタイル微調整
        style = ttk.Style(self)
        try:
            self.tk.call("source", "sun-valley.tcl")  # 任意のテーマがあれば
            style.theme_use("sun-valley-dark")
        except Exception:
            pass

    # --- 受信制御 ---
    def start_rx(self):
        port = int(self.port_var.get())
        if self.rx_thread and self.rx_thread.is_alive():
            messagebox.showinfo("情報", "既に受信中です")
            return
        self.rx_thread = UdpReceiver(port, self.out_q)
        self.rx_thread.start()
        self.status_var.set(f"受信中 : UDP:{port}")
        self.btn_start.configure(state=tk.DISABLED)
        self.btn_stop.configure(state=tk.NORMAL)
        self.packets = 0
        self.packets_ts = time.time()

    def stop_rx(self):
        if self.rx_thread:
            self.rx_thread.stop()
            self.rx_thread.join(timeout=1.0)
            self.rx_thread = None
        self.status_var.set("未接続")
        self.btn_start.configure(state=tk.NORMAL)
        self.btn_stop.configure(state=tk.DISABLED)

    # --- UI 更新 ---
    def _poll_queue(self):
        need_redraw = False
        now = time.time()
        while True:
            try:
                text = self.out_q.get_nowait()
            except queue.Empty:
                break
            objs = parse_lines_any(text)
            for o in objs:
                self.history.append(o)
                self.packets += 1
                need_redraw = True
        # PPS 表示
        dt = now - self.packets_ts
        if dt >= 1.0:
            pps = self.packets / dt
            if self.rx_thread and self.rx_thread.is_alive():
                self.status_var.set(f"受信中 : {pps:.0f} pkt/s")
            self.packets = 0
            self.packets_ts = now
        # スロットリング
        if need_redraw and (time.time()*1000 - self.last_redraw_ts > UI_REDRAW_MS):
            self._redraw()
            self.last_redraw_ts = time.time()*1000
        self.after(15, self._poll_queue)

    def _ensure_columns(self, rowdict: dict):
        # 既存列 + 新規キー
        keys = list(rowdict.keys())
        changed = False
        for k in keys:
            if k not in self.columns:
                self.columns.append(k)
                changed = True
        if changed:
            # Treeview 列を再構成
            self.tree.configure(columns=self.columns)
            for c in self.columns:
                self.tree.heading(c, text=c)
                self.tree.column(c, width=max(80, int(8*len(c))), anchor="w")

    def _redraw(self):
        # 表示対象の行を作成
        n = max(1, int(self.show_var.get()))
        rows = list(self.history)[-n:]
        flat_rows = [flatten(r) if isinstance(r, (dict, list)) else {"value": r} for r in rows]
        # 列更新
        for fr in flat_rows:
            self._ensure_columns(fr)
        # テーブル更新
        self.tree.delete(*self.tree.get_children())
        for fr in flat_rows:
            values = [self._format_cell(fr.get(c)) for c in self.columns]
            self.tree.insert("", tk.END, values=values)
        # 右側テキストに最新を表示
        if rows:
            try:
                s = _json.dumps(rows[-1], ensure_ascii=False, indent=2)
            except Exception:
                s = str(rows[-1])
            self.text.delete("1.0", tk.END)
            self.text.insert("1.0", s)

    def _format_cell(self, v):
        if v is None:
            return ""
        if isinstance(v, (int, float, bool, str)):
            return str(v)
        try:
            return _json.dumps(v, ensure_ascii=False)
        except Exception:
            return str(v)

    # --- CSV エクスポート ---
    def export_csv(self):
        if not self.history:
            messagebox.showinfo("情報", "データがありません")
            return
        rows = [flatten(r) if isinstance(r, (dict, list)) else {"value": r} for r in self.history]
        # 列 union
        cols = []
        seen = set()
        for r in rows:
            for k in r.keys():
                if k not in seen:
                    seen.add(k); cols.append(k)
        path = filedialog.asksaveasfilename(defaultextension=".csv", filetypes=[("CSV","*.csv")])
        if not path:
            return
        try:
            with open(path, "w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                w.writerow(cols)
                for r in rows:
                    w.writerow([r.get(c, "") for c in cols])
            messagebox.showinfo("完了", f"保存しました: {path}")
        except Exception as e:
            messagebox.showerror("エラー", str(e))

# --- エントリポイント (GUI) ---
if __name__ == "__main__":
    # GUI をデフォルト起動。CLI スクリプトは上の Script A を別ファイルとして保存して使用してください。
    app = App()
    app.mainloop()
