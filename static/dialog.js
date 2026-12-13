/* ==========================================================================
   弹层（dialog）可访问性内核
   --------------------------------------------------------------------------
   解决的问题：页面上的浮层只是 `display:none/flex` 切换的 div，
   - 键盘 Tab 会把焦点跑到浮层背后的页面里去（焦点脱逃）
   - Esc 关不掉（键盘用户只能继续 Tab）
   - 关闭后焦点丢到 body，读屏用户失去位置
   - 背景仍可点击，却对外声明 aria-modal="true"（对辅助技术说谎）

   约定（HTML 侧）：浮层元素需要
     role="dialog" aria-modal="true" aria-labelledby="<标题元素 id>"
   用法（JS 侧）：
     var dlg = initDialog(el, { opener: triggerBtn, scrim: scrimEl, inert: true,
                               onOpen: fn, onClose: fn });
     dlg.open(); dlg.close(); dlg.isOpen();

  关于 inert（背景不可交互）：
     aria-modal="true" 只是「口头声明」，必须让背景真的不可交互，才不算对读屏用户说谎。
     inert: true  → 自动把 body 的直接子元素中，除「dialog 所在分支 / 蒙层 / toast 区域」
                    之外的全部设为 inert（菜单这种嵌在 header 里的浮层正好用这条）
     inert: [el]  → 需要精确控制时显式传背景容器
     不传 inert   → 保持旧行为（不触碰背景），既有调用方零回归
   ========================================================================== */
(function () {
    'use strict';

    var FOCUSABLE = [
        'a[href]',
        'button:not([disabled])',
        'input:not([disabled])',
        'select:not([disabled])',
        'textarea:not([disabled])',
        '[tabindex]:not([tabindex="-1"])'
    ].join(',');

    /* 只收集「真的会渲染」的可聚焦元素：隐藏标题、display:none 的项要排除，
       否则 Tab 会停留在不可见元素上。 */
    function focusables(root) {
        return Array.prototype.filter.call(root.querySelectorAll(FOCUSABLE), function (el) {
            return el.getClientRects().length > 0;
        });
    }

    function initDialog(dialog, options) {
        options = options || {};
        var opener = options.opener || null;
        var scrim = options.scrim || null;
        var returnFocusTo = null;
        var inertState = [];

        function hasNativeInert() {
            return typeof HTMLElement !== 'undefined' && 'inert' in HTMLElement.prototype;
        }

        /* inert 目标：true = 自动识别背景；数组 = 调用方指定；其它 = 不处理 */
        function resolveInertTargets() {
            if (options.inert === true) {
                return Array.prototype.filter.call(document.body.children, function (el) {
                    if (el === dialog || el === scrim || el.contains(dialog)) { return false; }
                    /* toast 是 aria-live 播报区：inert 会把它移出可访问性树，导致提示静默 */
                    return !el.classList.contains('toast-region');
                });
            }
            if (options.inert && typeof options.inert.length === 'number') {
                return Array.prototype.slice.call(options.inert);
            }
            return [];
        }

        function setBackgroundInert(start) {
            if (!options.inert) { return; }
            var i;
            var el;
            if (!start) {
                for (i = 0; i < inertState.length; i += 1) {
                    el = inertState[i].el;
                    if (!inertState[i].hadInert) { el.removeAttribute('inert'); }
                    if (!inertState[i].hadAriaHidden) { el.removeAttribute('aria-hidden'); }
                    el.classList.remove('is-inert');
                }
                inertState = [];
                return;
            }
            var targets = resolveInertTargets();
            for (i = 0; i < targets.length; i += 1) {
                el = targets[i];
                if (!el || el === dialog || el === scrim || el.contains(dialog)) { continue; }
                inertState.push({
                    el: el,
                    hadInert: el.hasAttribute('inert'),
                    hadAriaHidden: el.hasAttribute('aria-hidden')
                });
                el.setAttribute('inert', '');
                /* 旧内核（Safari < 15.5）不认 inert：退化为 aria-hidden + CSS 禁点击 */
                if (!hasNativeInert()) {
                    el.setAttribute('aria-hidden', 'true');
                    el.classList.add('is-inert');
                }
            }
        }

        function onKeydown(event) {
            if (event.key === 'Escape' || event.key === 'Esc') {
                event.preventDefault();
                close();
                return;
            }
            if (event.key !== 'Tab') { return; }
            var items = focusables(dialog);
            if (!items.length) {
                event.preventDefault();
                dialog.focus();
                return;
            }
            var first = items[0];
            var last = items[items.length - 1];
            var active = document.activeElement;
            var outside = !dialog.contains(active);
            if (event.shiftKey) {
                if (outside || active === first) {
                    event.preventDefault();
                    last.focus();
                }
            } else if (outside || active === last) {
                event.preventDefault();
                first.focus();
            }
        }

        /* 触发按钮的两条状态属性一起同步：aria-expanded 表示开合，
           aria-controls 指向受控弹层（读屏据此把按钮和弹层关联起来）。 */
        function syncOpener(expanded) {
            if (!opener || !opener.setAttribute) { return; }
            opener.setAttribute('aria-expanded', expanded ? 'true' : 'false');
            if (dialog.id) { opener.setAttribute('aria-controls', dialog.id); }
        }

        function open() {
            if (dialog.classList.contains('show')) { return; }
            returnFocusTo = opener || document.activeElement;
            dialog.classList.add('show');
            if (scrim) { scrim.classList.add('show'); }
            syncOpener(true);
            /* 先让背景失活，再收焦，避免焦点落到即将被 inert 的节点上 */
            setBackgroundInert(true);
            document.addEventListener('keydown', onKeydown, true);

            var items = focusables(dialog);
            var target = items[0] || dialog;
            if (!items.length && !dialog.hasAttribute('tabindex')) {
                dialog.setAttribute('tabindex', '-1');
            }
            target.focus();
            /* 外部显隐（如 Tailwind hidden 类）由页面自己维护，开/关后各回调一次 */
            if (typeof options.onOpen === 'function') { options.onOpen(); }
        }

        function close() {
            if (!dialog.classList.contains('show')) { return; }
            dialog.classList.remove('show');
            if (scrim) { scrim.classList.remove('show'); }
            syncOpener(false);
            document.removeEventListener('keydown', onKeydown, true);
            setBackgroundInert(false);
            var back = returnFocusTo;
            returnFocusTo = null;
            /* 焦点归还到触发按钮，读屏用户回到打开前的位置 */
            if (back && typeof back.focus === 'function') { back.focus(); }
            /* Esc / 蒙层 / 程序化关闭都走这里：页面据此把 hidden 类补回去 */
            if (typeof options.onClose === 'function') { options.onClose(); }
        }

        if (scrim) { scrim.addEventListener('click', close); }

        return {
            open: open,
            close: close,
            isOpen: function () { return dialog.classList.contains('show'); }
        };
    }

    window.initDialog = initDialog;
})();
