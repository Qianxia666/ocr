"""P4 小字对比度门禁（WCAG 2.2 SC 1.4.3 正文口径）。

背景
----
``findings/P4_ui_ux.md`` 记 ``--faint: #7e8883`` 在白底 / 面板 / 页底上只有
3.66 / 3.47 / 3.14:1，低于正文 4.5:1。收口方式不是把 ``--faint`` 提亮，而是
「收窄使用范围」：现在 ``--faint`` 只剩两个使用点，都在 ``:disabled``（inactive
控件，SC 1.4.3 原文豁免："Text or images of text that are part of an inactive
user interface component ... have no contrast requirement."）；所有「要读的字」与
``::placeholder`` 已改用 ``--faint-strong``（5.28 / 5.00 / 4.53:1）。

为什么不能把 ``--faint`` 调到 4.5:1
-----------------------------------
在 ``--field #eceeec`` 上达到 4.5:1 要求前景相对亮度 ``L <= 0.15008``；
``--faint-strong #646e69`` 的 ``L = 0.14881``，合法窗口只剩 ``ΔL = 0.00127``，
同族中性灰里最亮的合法值就是 ``#646e69`` 本身 —— 提上去必然与 ``--faint-strong``
完全重合、抹平一级明度阶梯。故正确做法是保留色值、限制用途。

本用例把上述数字与用途约束固化，防止回归：
1. 任何「正文级」令牌在三个背景上都必须 >= 4.5:1；
2. ``var(--faint)`` 只允许出现在 inactive 选择器里（且必须仍然存在，防止用例空转）；
3. ``::placeholder`` 是真实可读内容，必须用达标令牌；
4. 用反解证明「没有既达标又能与 --faint-strong 区分的同族色」。
"""

import re
from pathlib import Path

CSS_PATH = Path(__file__).resolve().parents[1] / "static" / "console.css"

# 要读的字（编号 / 日期 / 状态 / 提示 / 正文灰）
READABLE_TOKENS = ("--ink", "--ink-2", "--ink-3", "--muted", "--faint-strong")
BACKGROUND_TOKENS = ("--panel-2", "--panel", "--field")
AA_NORMAL_TEXT = 4.5

# inactive 控件：SC 1.4.3 豁免的判定口径
INACTIVE_SELECTOR = re.compile(
    r":disabled|\[disabled(?:[\]=~|^$*]|\])|\[aria-disabled\s*=\s*[\"']?true", re.IGNORECASE
)
# 精确匹配 var(--faint)，不能误吃 var(--faint-strong)
FAINT_REF = re.compile(r"var\(\s*--faint\s*\)")
ANY_VAR = re.compile(r"var\(\s*(--[a-z0-9-]+)\s*\)", re.IGNORECASE)


def _strip_comments(css):
    return re.sub(r"/\*.*?\*/", "", css, flags=re.DOTALL)


def _iter_rules(css):
    """产出 (selector, declarations)；只产出真正含声明的叶子规则（能穿透 @media）。"""
    css = _strip_comments(css)
    stack, buf, rules = [], [], []
    for ch in css:
        if ch == "{":
            stack.append("".join(buf).strip())
            buf = []
        elif ch == "}":
            decls = "".join(buf).strip()
            buf = []
            selector = stack.pop() if stack else ""
            if decls and ":" in decls:
                rules.append((selector, decls))
        else:
            buf.append(ch)
    return rules


def _declarations(block):
    decls = []
    for part in block.split(";"):
        prop, sep, value = part.partition(":")
        if sep:
            decls.append((prop.strip().lower(), value.strip()))
    return decls


def _load_css():
    return _iter_rules(CSS_PATH.read_text(encoding="utf-8"))


def _tokens(rules):
    root = next(decls for selector, decls in rules if selector.strip() == ":root")
    found = {}
    for prop, value in _declarations(root):
        # :root 里还有 --sans / --mono 这类字体栈令牌，只收颜色
        if prop.startswith("--") and re.fullmatch(r"#[0-9a-fA-F]{6}", value):
            found[prop] = value
    return found


def _srgb_to_linear(channel):
    c = channel / 255.0
    return c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4


def _relative_luminance(hex_color):
    raw = hex_color.lstrip("#")
    r, g, b = (int(raw[i:i + 2], 16) for i in (0, 2, 4))
    return 0.2126 * _srgb_to_linear(r) + 0.7152 * _srgb_to_linear(g) + 0.0722 * _srgb_to_linear(b)


def _contrast(fg, bg):
    hi, lo = sorted((_relative_luminance(fg), _relative_luminance(bg)), reverse=True)
    return (hi + 0.05) / (lo + 0.05)


def test_readable_tokens_meet_aa_on_every_background():
    tokens = _tokens(_load_css())
    failures = []
    for fg_name in READABLE_TOKENS:
        for bg_name in BACKGROUND_TOKENS:
            ratio = _contrast(tokens[fg_name], tokens[bg_name])
            if ratio < AA_NORMAL_TEXT:
                failures.append(
                    f"{fg_name} {tokens[fg_name]} on {bg_name} {tokens[bg_name]} = {ratio:.2f}:1"
                )
    assert not failures, "正文级小字未达 AA 4.5:1：\n" + "\n".join(failures)


def test_placeholder_uses_aa_token():
    hits = []
    for selector, block in _load_css():
        if "::placeholder" not in selector:
            continue
        colors = [value for prop, value in _declarations(block) if prop == "color"]
        assert colors, f"{selector} 没有 color 声明，用例无法判定"
        for value in colors:
            assert "var(--faint-strong)" in value.replace(" ", ""), (
                f"{selector} 的 placeholder 颜色是 {value!r}；placeholder 是真实可读内容，"
                "必须用 --faint-strong（--faint 仅 3.14–3.66:1）"
            )
            hits.append(selector)
    assert len(hits) >= 2, f"placeholder 规则只找到 {len(hits)} 条，用例可能空转：{hits}"


def test_faint_is_confined_to_inactive_controls():
    offenders, allowed = [], []
    for selector, block in _load_css():
        if not any(FAINT_REF.search(value) for _, value in _declarations(block)):
            continue
        if INACTIVE_SELECTOR.search(selector):
            allowed.append(selector)
        else:
            offenders.append(selector)
    assert not offenders, (
        "var(--faint) 出现在非 inactive 选择器里（--faint 仅 3.14–3.66:1，不达 AA）："
        + ", ".join(offenders)
    )
    assert allowed, "没有找到任何 var(--faint) 的 :disabled 使用点，用例可能已空转"


def test_no_distinct_compliant_alternative_exists():
    """反解证明：同族色里没有「达标且能与 --faint-strong 区分」的候选。"""
    tokens = _tokens(_load_css())
    darkest_bg = min(
        (tokens[name] for name in BACKGROUND_TOKENS), key=_relative_luminance
    )
    luminance_cap = (_relative_luminance(darkest_bg) + 0.05) / AA_NORMAL_TEXT - 0.05
    assert _relative_luminance(tokens["--faint-strong"]) <= luminance_cap, (
        "--faint-strong 在 --field 上未达 4.5:1"
    )

    # 与 --faint-strong 同族（r = g-10, b = g-5）的候选里，合法窗口内最亮的那个
    candidates = []
    for g in range(256):
        r, b = g - 10, g - 5
        if r < 0:
            continue
        hex_color = f"#{r:02x}{g:02x}{b:02x}"
        if _relative_luminance(hex_color) <= luminance_cap:
            candidates.append(( _relative_luminance(hex_color), hex_color))
    brightest = max(candidates)
    assert brightest[1] == tokens["--faint-strong"].lower(), (
        "出现了比 --faint-strong 更亮且仍达标的同族色 "
        f"{brightest[1]}（L={brightest[0]:.5f}），可据此重做明度阶梯"
    )
    # 合法窗口极窄：与 --faint-strong 的相对亮度差不足 2%，视觉上不可区分
    gap = luminance_cap - _relative_luminance(tokens["--faint-strong"])
    assert gap / _relative_luminance(tokens["--faint-strong"]) < 0.02, (
        f"合法窗口变宽（{gap:.5f}），应重新评估是否可保留一条独立浅灰"
    )
