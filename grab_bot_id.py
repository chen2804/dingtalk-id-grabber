# -*- coding: utf-8 -*-
"""
钉钉自建企业内部机器人 chatbotUserId 抓取工具（Stream 模式）

用法：
1. 填入自建机器人的 Client ID (AppKey) 与 Client Secret (AppSecret)
2. 点「开始抓取」
3. 在钉钉里给这个机器人单独发一条任意消息
4. 工具自动显示 chatbotUserId（$:LWCP_v1:$ 开头）并生成一键跳转链接

说明：
- Stream 模式无需公网地址、无需内网穿透，只要能连钉钉即可。
- 抓取到的 chatbotUserId 就是跳转 scheme 里需要的 dingtalkid。
"""

import json
import queue
import threading
import tkinter as tk
from tkinter import ttk, messagebox
from urllib.parse import quote

# ---- 依赖检查：让打包后的 exe 在缺少依赖时也能给出友好提示 ----
try:
    import dingtalk_stream
    from dingtalk_stream import AckMessage
    _IMPORT_ERR = ""
except Exception as _e:  # noqa: BLE001
    dingtalk_stream = None
    AckMessage = None
    _IMPORT_ERR = repr(_e)

# import 失败时用一个占位基类，避免模块加载即崩溃
_BaseHandler = dingtalk_stream.ChatbotHandler if dingtalk_stream else object


def build_jump_url(bot_id: str, content: str = "") -> str:
    """拼接一键唤起机器人单聊的钉钉 scheme。dingtalkid 原样，content 做 URL 编码。"""
    url = "dingtalk://dingtalkclient/action/jumprobot?dingtalkid=" + bot_id
    if content:
        url += "&content=" + quote(content)
    return url


class GrabHandler(_BaseHandler):
    """收到机器人消息时，把 chatbotUserId 与完整报文送回主线程。"""

    def __init__(self, result_q, log_q):
        if dingtalk_stream:
            super().__init__()
        self.result_q = result_q
        self.log_q = log_q

    async def process(self, callback):
        data = callback.data or {}
        self.log_q.put(json.dumps(data, ensure_ascii=False, indent=2))
        bot_id = data.get("chatbotUserId", "")
        if bot_id:
            self.result_q.put(bot_id)
        # 尽量回一句，方便在钉钉侧确认「工具确实收到了」
        try:
            incoming = dingtalk_stream.ChatbotMessage.from_dict(data)
            self.reply_text("已收到，机器人 ID 抓取成功 ✅", incoming)
        except Exception:
            pass
        return AckMessage.STATUS_OK, "OK"


def stream_worker(client_id, client_secret, result_q, log_q, status_q):
    """在子线程里启动 Stream 客户端（start_forever 会阻塞）。"""
    try:
        credential = dingtalk_stream.Credential(client_id, client_secret)
        client = dingtalk_stream.DingTalkStreamClient(credential)
        client.register_callback_handler(
            dingtalk_stream.chatbot.ChatbotMessage.TOPIC,
            GrabHandler(result_q, log_q),
        )
        status_q.put("已连接钉钉，等待消息……请去钉钉给机器人发一条消息")
        client.start_forever()
    except Exception as e:  # noqa: BLE001
        status_q.put("连接失败：" + repr(e))


class App:
    def __init__(self, root):
        self.root = root
        self.result_q = queue.Queue()
        self.log_q = queue.Queue()
        self.status_q = queue.Queue()
        self.worker = None
        self.bot_id = ""
        self.last_raw = ""

        root.title("钉钉机器人 ID 抓取工具（Stream 模式）")
        root.geometry("720x620")
        root.minsize(680, 560)
        self._build_ui()
        self.root.after(200, self._poll)

        if _IMPORT_ERR:
            messagebox.showerror(
                "依赖缺失",
                "未正确加载 dingtalk-stream，请重新打包或联系提供者。\n" + _IMPORT_ERR,
            )

    def _build_ui(self):
        pad = {"padx": 10, "pady": 6}

        ttk.Label(
            self.root,
            text="钉钉自建机器人 chatbotUserId 抓取工具",
            font=("Microsoft YaHei", 14, "bold"),
        ).pack(anchor="w", **pad)

        ttk.Label(
            self.root,
            text="填凭证 → 开始抓取 → 去钉钉给机器人发一条消息 → 自动出 ID 和跳转链接",
            foreground="#555",
        ).pack(anchor="w", padx=10)

        frm = ttk.LabelFrame(self.root, text="1. 机器人凭证（开发者后台 → 凭证与基础信息）")
        frm.pack(fill="x", padx=10, pady=8)

        ttk.Label(frm, text="Client ID (AppKey)：").grid(row=0, column=0, sticky="w", **pad)
        self.e_cid = ttk.Entry(frm, width=48)
        self.e_cid.grid(row=0, column=1, sticky="w", **pad)

        ttk.Label(frm, text="Client Secret (AppSecret)：").grid(row=1, column=0, sticky="w", **pad)
        self.e_secret = ttk.Entry(frm, width=48, show="*")
        self.e_secret.grid(row=1, column=1, sticky="w", **pad)

        btn_frame = ttk.Frame(self.root)
        btn_frame.pack(fill="x", padx=10, pady=4)
        self.btn_start = ttk.Button(btn_frame, text="开始抓取", command=self._on_start)
        self.btn_start.pack(side="left", padx=(0, 8))
        ttk.Button(btn_frame, text="使用说明", command=self._show_help).pack(side="left")

        self.lbl_status = ttk.Label(self.root, text="状态：未开始", foreground="#666")
        self.lbl_status.pack(anchor="w", padx=10, pady=4)

        res = ttk.LabelFrame(self.root, text="2. 抓取结果")
        res.pack(fill="both", expand=True, padx=10, pady=8)

        self.txt_result = tk.Text(res, height=9, wrap="word", font=("Consolas", 10))
        self.txt_result.pack(fill="both", expand=True, padx=6, pady=6)
        self.txt_result.insert(
            "1.0",
            "等待抓取……\n\n"
            "抓到后这里会显示：\n"
            "  · chatbotUserId（即跳转链接里的 dingtalkid）\n"
            "  · 一键唤起机器人单聊的链接（可直接填进自动回复卡片按钮）\n",
        )
        self.txt_result.configure(state="disabled")

        copy_frame = ttk.Frame(self.root)
        copy_frame.pack(fill="x", padx=10, pady=2)
        ttk.Button(copy_frame, text="复制 ID", command=self._copy_id).pack(side="left", padx=(0, 8))
        ttk.Button(copy_frame, text="复制跳转链接", command=self._copy_url).pack(side="left", padx=(0, 8))
        ttk.Button(copy_frame, text="复制不带预填的链接", command=self._copy_url_plain).pack(side="left")
        ttk.Label(copy_frame, text="预填文字：").pack(side="left", padx=(16, 2))
        self.e_content = ttk.Entry(copy_frame, width=18)
        self.e_content.insert(0, "你好")
        self.e_content.pack(side="left")

        raw = ttk.LabelFrame(self.root, text="3. 收到的原始报文（排错用）")
        raw.pack(fill="both", expand=True, padx=10, pady=8)
        self.txt_raw = tk.Text(raw, height=6, wrap="word", font=("Consolas", 9))
        self.txt_raw.pack(fill="both", expand=True, padx=6, pady=6)
        self.txt_raw.configure(state="disabled")

    def _on_start(self):
        cid = self.e_cid.get().strip()
        secret = self.e_secret.get().strip()
        if not cid or not secret:
            messagebox.showwarning("缺少信息", "请先填写 Client ID 和 Client Secret")
            return
        if not dingtalk_stream:
            messagebox.showerror("依赖缺失", "dingtalk-stream 未加载，无法启动。")
            return
        self.btn_start.configure(state="disabled", text="抓取中…")
        self.lbl_status.configure(text="状态：正在连接钉钉……", foreground="#666")
        self._set_text(self.txt_result, "正在连接钉钉，请稍候……\n")
        self.bot_id = ""
        self.worker = threading.Thread(
            target=stream_worker,
            args=(cid, secret, self.result_q, self.log_q, self.status_q),
            daemon=True,
        )
        self.worker.start()

    def _poll(self):
        # 状态
        while True:
            try:
                s = self.status_q.get_nowait()
            except queue.Empty:
                break
            self.lbl_status.configure(text="状态：" + s, foreground="#0a7")
        # 原始报文
        while True:
            try:
                raw = self.log_q.get_nowait()
            except queue.Empty:
                break
            self.last_raw = raw
            self._set_text(self.txt_raw, raw)
        # 抓取结果
        while True:
            try:
                bot_id = self.result_q.get_nowait()
            except queue.Empty:
                break
            self.bot_id = bot_id
            content = self.e_content.get().strip()
            url = build_jump_url(bot_id, content)
            self._set_text(
                self.txt_result,
                "✅ 抓取成功！\n\n"
                "chatbotUserId（= 跳转链接里的 dingtalkid）：\n"
                + bot_id
                + "\n\n一键唤起机器人单聊的链接（填进自动回复卡片按钮）：\n"
                + url
                + "\n\n说明：\n"
                " · 该链接须在钉钉客户端内点击才有效。\n"
                " · 只有本企业成员、且在机器人可见范围内的人能打开。\n"
                " · 右侧「预填文字」会作为跳转后输入框的初始内容。\n",
            )
            self.lbl_status.configure(text="状态：已抓取到 ID ✅", foreground="#0a0")
            self.btn_start.configure(state="normal", text="重新抓取")
        self.root.after(200, self._poll)

    @staticmethod
    def _set_text(widget, text):
        widget.configure(state="normal")
        widget.delete("1.0", "end")
        widget.insert("1.0", text)
        widget.configure(state="disabled")

    def _copy_id(self):
        if not self.bot_id:
            messagebox.showinfo("提示", "还没有抓到 ID")
            return
        self._to_clipboard(self.bot_id, "chatbotUserId")

    def _copy_url(self):
        if not self.bot_id:
            messagebox.showinfo("提示", "还没有抓到 ID")
            return
        self._to_clipboard(
            build_jump_url(self.bot_id, self.e_content.get().strip()), "跳转链接"
        )

    def _copy_url_plain(self):
        if not self.bot_id:
            messagebox.showinfo("提示", "还没有抓到 ID")
            return
        self._to_clipboard(build_jump_url(self.bot_id), "跳转链接（无预填）")

    def _to_clipboard(self, value, name):
        self.root.clipboard_clear()
        self.root.clipboard_append(value)
        messagebox.showinfo("已复制", name + " 已复制到剪贴板")

    @staticmethod
    def _show_help():
        messagebox.showinfo(
            "使用说明",
            "1) 开发者后台 → 你的企业内部机器人应用 → 凭证与基础信息，"
            "复制 Client ID 与 Client Secret。\n\n"
            "2) 确认机器人「消息接收模式」为 Stream 模式，应用已发布，"
            "且可见范围包含你自己。\n\n"
            "3) 填入凭证点「开始抓取」，再去钉钉里给这个机器人"
            "单独发一条消息（任意内容）。\n\n"
            "4) 工具会显示 chatbotUserId 与跳转链接，点「复制跳转链接」。\n\n"
            "5) 钉钉 → 头像 → 我的状态 → 选一个状态 → 设置 → 自定义回复内容，"
            "选卡片模板，文案写「有事请先找我的机器人」，加一个按钮，"
            "按钮类型选「跳转链接」，粘贴刚才复制的链接，保存并启用该状态。\n\n"
            "小提醒：抓一次拿到 ID 后就不用再开这个工具了，"
            "跳转链接是长期有效的。",
        )


if __name__ == "__main__":
    root = tk.Tk()
    App(root)
    root.mainloop()
