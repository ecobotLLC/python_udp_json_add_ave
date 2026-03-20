# =============================================
# Script 1: udp_json_save_print.py
# ---------------------------------------------
# UDPブロードキャストで受信した JSON/NDJSON を常時保存 (NDJSON: 1行=1JSON)
#   使い方例:
#     python udp_json_save_print.py --port 12345 --out log.jsonl --pretty --tee
#   オプション:
#     --port       受信UDPポート (既定 12345)
#     --out        保存先パス (既定 log.jsonl)。常時追記します
#     --tee        標準出力にも出す
#     --pretty     標準出力時に整形表示
#     --encoding   デコード文字コード (既定 utf-8)
#     --bufsize    UDP 受信バッファ (既定 65535)
# =============================================

import argparse
import json
import socket
import sys
import time
from typing import Iterable, List
from datetime import datetime

def parse_json_or_ndjson(text: str) -> List[object]:
    """文字列を JSON or NDJSON として解釈し、オブジェクト配列で返す。失敗なら空。"""
    t = (text or "").strip()
    if not t:
        return []
    # NDJSON 推定: 複数行 かつ 先頭が配列/オブジェクトでない
    if "\n" in t and not t.lstrip().startswith(("{", "[")):
        out = []
        for i, ln in enumerate(t.splitlines()):
            ln = ln.strip()
            if not ln:
                continue
            try:
                out.append(json.loads(ln))
            except Exception as e:
                print(f"[WARN] NDJSON {i+1}行目: {e}", file=sys.stderr)
        return out
    try:
        return [json.loads(t)]
    except Exception as e:
        print(f"[WARN] JSON パース失敗: {e}", file=sys.stderr)
        return []


def ndjson_line(obj) -> str:
    """最小化した1行JSONを返す。"""
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n"


def run_cli(port: int, out_path: str, tee: bool, pretty: bool, encoding: str, bufsize: int):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    except OSError:
        pass
    sock.bind(("", port))

    # 追記オープン (UTF-8)
    f = open(out_path, "a", encoding="utf-8")
    print(f"[INFO] UDP :{port} 受信 → 保存 {out_path}", file=sys.stderr)
    print("[INFO] 中断: Ctrl+C", file=sys.stderr)

    cnt = 0
    last_flush = time.time()

    try:
        while True:
            data, _ = sock.recvfrom(bufsize)
            text = data.decode(encoding, errors="ignore")
            objs = parse_json_or_ndjson(text)
            if not objs:
                continue
            for o in objs:
                # 常時保存 (NDJSON)
                f.write(ndjson_line(o))
                cnt += 1
                # 標準出力 (任意)
                if tee:
                    if pretty:
                        print(json.dumps(o, ensure_ascii=False, indent=2))
                    else:
                        print(json.dumps(o, ensure_ascii=False))
            # 過剰なflushを避けつつ、1秒ごとに自動flush
            if time.time() - last_flush >= 1.0:
                f.flush()
                last_flush = time.time()
    except KeyboardInterrupt:
        print("\n[INFO] 終了処理中…", file=sys.stderr)
    finally:
        try:
            f.flush(); f.close()
        except Exception:
            pass
        try:
            sock.close()
        except Exception:
            pass
        print(f"[INFO] 書き込み {cnt} 行 / 終了", file=sys.stderr)


if __name__ == "__main__" and False:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=12345)
    ap.add_argument("--out", default="log.jsonl")
    ap.add_argument("--tee", action="store_true")
    ap.add_argument("--pretty", action="store_true")
    ap.add_argument("--encoding", default="utf-8")
    ap.add_argument("--bufsize", type=int, default=65535)
    args = ap.parse_args()
    run_cli(args.port, args.out, args.tee, args.pretty, args.encoding, args.bufsize)


# =============================================
# Script 2: udp_json_viewer_tk_save.py (Tkinter GUI)
# ---------------------------------------------
# 受信JSON/NDJSONを表＋整形表示。保存先を指定して常時NDJSONで追記保存。
#   使い方:
#     python udp_json_viewer_tk_save.py
# =============================================

import csv
import json as _json
import os
import queue
import socket
import threading
import time
import tkinter as tk
from collections import deque
from tkinter import ttk, filedialog, messagebox

# --- 設定 ---
DEFAULT_PORT = 12345
BUF_SIZE = 65535
ENCODING = "utf-8"
HISTORY_MAX = 5000      # 表示用履歴の最大
TABLE_SHOW_DEFAULT = 5  # 最新N行
UI_REDRAW_MS = 80       # 再描画間隔(ms)
FLUSH_EVERY = 50        # 何行ごとにflush
FLUSH_INTERVAL = 1.0    # 何秒ごとにflush

# --- JSON utils ---

def parse_lines_any(text: str):
    t = (text or "").strip()
    if not t:
        return []
    if "\n" in t and not t.lstrip().startswith(("{", "[")):
        out = []
        if len(out) == 0:
            return t,True
        for ln in t.splitlines():
            ln = ln.strip()
            if not ln:
                continue
            try:
                out.append(_json.loads(ln))
            except Exception:
                pass
        if out:
            return out,False
    try:
        return [_json.loads(t)],False
    except Exception:
        return t,True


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


# --- UDP Receiver thread ---
class UdpReceiver(threading.Thread):
    def __init__(self, port: int, out_q: queue.Queue):
        super().__init__(daemon=True)
        self.port = port
        self.out_q = out_q
        self._stop_event = threading.Event()

    def stop(self):
        self._stop_event.set()

    def run(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        except OSError:
            pass
        sock.bind(("", self.port))
        sock.settimeout(0.5)
        while not self._stop_event.is_set():
            try:
                data, _ = sock.recvfrom(BUF_SIZE)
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


# --- GUI ---
class App(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("UDP JSON ビューア (保存つき)")
        self.geometry("1040x680")

        # state
        self.out_q = queue.Queue()
        self.rx_thread = None
        self.history = deque(maxlen=HISTORY_MAX)
        self.columns = []
        self.last_redraw_ms = 0
        self.packet_counter = 0
        self.pps_t0 = time.time()
        dt = datetime.now()
        datetime_str = dt.strftime("%Y-%m-%d %H-%M-%S")
        # save state
        self.save_enabled = tk.BooleanVar(value=True)
        self.save_path = tk.StringVar(value=os.path.abspath(datetime_str + "-log.json"))
        self._save_fh = None
        self._save_count = 0
        self._last_flush = time.time()

        self._build_ui()
        self.protocol("WM_DELETE_WINDOW", self._on_close)
        self.after(20, self._poll_queue)

    # --- UI Build ---
    def _build_ui(self):
        top = ttk.Frame(self)
        top.pack(fill=tk.X, padx=8, pady=6)

        ttk.Label(top, text="UDPポート:").pack(side=tk.LEFT)
        self.port_var = tk.IntVar(value=DEFAULT_PORT)
        ttk.Entry(top, textvariable=self.port_var, width=8).pack(side=tk.LEFT, padx=4)
        self.btn_start = ttk.Button(top, text="受信開始", command=self.start_rx)
        self.btn_start.pack(side=tk.LEFT, padx=4)
        self.btn_stop = ttk.Button(top, text="停止", command=self.stop_rx, state=tk.DISABLED)
        self.btn_stop.pack(side=tk.LEFT, padx=4)

        ttk.Label(top, text="表示行:").pack(side=tk.LEFT, padx=(12,2))
        self.show_var = tk.IntVar(value=TABLE_SHOW_DEFAULT)
        ttk.Spinbox(top, from_=1, to=2000, textvariable=self.show_var, width=6).pack(side=tk.LEFT)

        # Save controls
        sep = ttk.Separator(top, orient=tk.VERTICAL); sep.pack(side=tk.LEFT, fill=tk.Y, padx=8)
        ttk.Checkbutton(top, text="常時保存", variable=self.save_enabled, command=self._toggle_save).pack(side=tk.LEFT)
        ttk.Entry(top, textvariable=self.save_path, width=36).pack(side=tk.LEFT, padx=4)
        ttk.Button(top, text="参照…", command=self._browse_save).pack(side=tk.LEFT)
        self.save_status = ttk.Label(top, text="未保存")
        self.save_status.pack(side=tk.LEFT, padx=8)

        # Panes: left table / right json
        paned = ttk.Panedwindow(self, orient=tk.HORIZONTAL)
        paned.pack(fill=tk.BOTH, expand=True, padx=8, pady=6)

        left = ttk.Frame(paned); paned.add(left, weight=3)
        right = ttk.Frame(paned); paned.add(right, weight=2)

        self.tree = ttk.Treeview(left, columns=self.columns, show="headings")
        xscroll = ttk.Scrollbar(left, orient=tk.HORIZONTAL, command=self.tree.xview)
        yscroll = ttk.Scrollbar(left, orient=tk.VERTICAL, command=self.tree.yview)
        self.tree.configure(xscrollcommand=xscroll.set, yscrollcommand=yscroll.set)
        self.tree.grid(row=0, column=0, sticky="nsew")
        xscroll.grid(row=1, column=0, sticky="ew")
        yscroll.grid(row=0, column=1, sticky="ns")
        left.rowconfigure(0, weight=1); left.columnconfigure(0, weight=1)

        self.text = tk.Text(right, wrap="none")
        tx_x = ttk.Scrollbar(right, orient=tk.HORIZONTAL, command=self.text.xview)
        tx_y = ttk.Scrollbar(right, orient=tk.VERTICAL, command=self.text.yview)
        self.text.configure(xscrollcommand=tx_x.set, yscrollcommand=tx_y.set)
        self.text.grid(row=0, column=0, sticky="nsew")
        tx_x.grid(row=1, column=0, sticky="ew")
        tx_y.grid(row=0, column=1, sticky="ns")
        right.rowconfigure(0, weight=1); right.columnconfigure(0, weight=1)

        # Theme (あれば)
        try:
            style = ttk.Style(self)
            self.tk.call("source", "sun-valley.tcl")
            style.theme_use("sun-valley-dark")
        except Exception:
            pass

        # 初期に保存を開いておく
        self._open_save_file()

    # --- Save helpers ---
    def _browse_save(self):
        path = filedialog.asksaveasfilename(defaultextension=".json", filetypes=[("NDJSON","*.jsonl *.ndjson"),("JSON","*.json"),("All","*.*")])
        if path:
            self.save_path.set(path)
            # 保存中なら切り替え
            if self.save_enabled.get():
                self._open_save_file()
            else:
                self.save_status.configure(text=f"保存先: {path}")

    def _toggle_save(self):
        if self.save_enabled.get():
            self._open_save_file()
        else:
            self._close_save_file()

    def _open_save_file(self):
        try:
            self._close_save_file()
            path = self.save_path.get()
            os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
            self._save_fh = open(path, "a", encoding="utf-8")
            self._save_count = 0
            self._last_flush = time.time()
            self.save_status.configure(text=f"保存中: {path}")
        except Exception as e:
            self.save_enabled.set(False)
            self.save_status.configure(text=f"保存不可: {e}")

    def _close_save_file(self):
        if self._save_fh:
            try:
                self._save_fh.flush(); self._save_fh.close()
            except Exception:
                pass
            self._save_fh = None
            self.save_status.configure(text="未保存")

    def _save_obj(self, obj):
        if not (self.save_enabled.get() and self._save_fh):
            return
        try:
            line = _json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n"

            self._save_fh.write(line)
            # self._save_count += 1
            # now = time.time()
            # if self._save_count % FLUSH_EVERY == 0 or (now - self._last_flush) >= FLUSH_INTERVAL:
            #     self._save_fh.flush()
            #     self._last_flush = now
        except Exception as e:
            line = str(obj).split(",")
            self._save_fh.write(line)
            self.save_status.configure(text=f"保存エラー: {e}")

        self._save_count += 1
        now = time.time()
        if self._save_count % FLUSH_EVERY == 0 or (now - self._last_flush) >= FLUSH_INTERVAL:
            self._save_fh.flush()
            self._last_flush = now



    # --- RX control ---
    def start_rx(self):
        if self.rx_thread and self.rx_thread.is_alive():
            messagebox.showinfo("情報", "既に受信中です")
            return
        dt = datetime.now()
        datetime_str = dt.strftime("%Y-%m-%d %H-%M-%S")
        # save state
        self.save_enabled = tk.BooleanVar(value=True)
        self.save_path = tk.StringVar(value=os.path.abspath(datetime_str + "-log.json"))
        self._open_save_file()
        self.save_status.configure(text=f"保存中: {datetime_str + "-log.json"}")
        port = int(self.port_var.get())
        self.rx_thread = UdpReceiver(port, self.out_q)
        self.rx_thread.start()
        self.btn_start.configure(state=tk.DISABLED)
        self.btn_stop.configure(state=tk.NORMAL)

    def stop_rx(self):
        if self.rx_thread:
            self.rx_thread.stop()
            self.rx_thread.join(timeout=1.0)
            self.rx_thread = None
        self.btn_start.configure(state=tk.NORMAL)
        self.btn_stop.configure(state=tk.DISABLED)
        self._close_save_file()

    # --- UI Loop ---
    def _poll_queue(self):
        need_redraw = False
        while True:
            try:
                text = self.out_q.get_nowait()
            except queue.Empty:
                break
            objs,hasNMEA = parse_lines_any(text)
            if hasNMEA == False:
                for o in objs:
                    self.history.append(o)
                    self._save_obj(o)  # ★ 保存
                    self.packet_counter += 1
                    need_redraw = True
            else:
                msg = objs.split(",")
                for o in msg:
                    self.history.append(o)
                    self._save_obj(o)  # ★ 保存
                    self.packet_counter += 1
                    need_redraw = True

        # PPS 表示
        now = time.time()
        if now - self.pps_t0 >= 1.0:
            pps = self.packet_counter / (now - self.pps_t0)
            self.save_status.configure(text=(self.save_status.cget("text") + f"  |  {pps:.0f} pkt/s"))
            self.packet_counter = 0
            self.pps_t0 = now
        # レンダリング (スロットル)
        if need_redraw and (time.time()*1000 - self.last_redraw_ms > UI_REDRAW_MS):
            self._redraw()
            self.last_redraw_ms = time.time()*1000
        self.after(15, self._poll_queue)

    def _ensure_columns(self, rowdict: dict):
        changed = False
        for k in rowdict.keys():
            if k not in self.columns:
                self.columns.append(k); changed = True
        if changed:
            self.tree.configure(columns=self.columns)
            for c in self.columns:
                self.tree.heading(c, text=c)
                self.tree.column(c, width=max(80, int(8*len(c))), anchor="w")

    def _redraw(self):
        n = max(1, int(self.show_var.get()))
        rows = list(self.history)[-n:]
        flat_rows = [flatten(r) if isinstance(r, (dict, list)) else {"value": r} for r in rows]
        for fr in flat_rows:
            self._ensure_columns(fr)
        self.tree.delete(*self.tree.get_children())
        for fr in flat_rows:
            vals = [self._format_cell(fr.get(c)) for c in self.columns]
            self.tree.insert("", tk.END, values=vals)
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

    def _on_close(self):
        try:
            self.stop_rx()
        finally:
            self._close_save_file()
            self.destroy()


if __name__ == "__main__":
    app = App()
    app.mainloop()
