/* ==========================================================================
   全局轻提示（toast）：替代阻塞式 alert()
   --------------------------------------------------------------------------
   为什么不用 alert()：
   - 模态阻塞主线程，用户不点确定页面就冻住；
   - 焦点被夺走且关闭后不归还，键盘/读屏用户会丢失当前上下文；
   - 样式不可控、无法承载「成功/失败」语义。
   本实现：
   - 单一常驻容器 role="status" + aria-live="polite"，内容追加即播报，
     不打断用户正在进行的操作（polite 会等当前朗读结束）；
   - 容器 pointer-events: none，提示不会挡住下面的点击；
   - 默认 4s 自动消失，退场动画在 prefers-reduced-motion 下自动降级为瞬时
     （全局动效降级块已覆盖 transition-duration）；
   - 只写 textContent，不接受 HTML，避免把接口返回拼进 DOM 造成 XSS。
   用法：showToast('已保存', 'success') / showToast('保存失败', 'error')
   ========================================================================== */
(function () {
    'use strict';

    var REGION_ID = 'toast-region';
    var DEFAULT_TIMEOUT = 4000;
    var TYPES = { success: true, error: true, info: true };

    function ensureRegion() {
        var region = document.getElementById(REGION_ID);
        if (region) { return region; }
        region = document.createElement('div');
        region.id = REGION_ID;
        region.className = 'toast-region';
        /* role="status" 隐含 aria-live="polite"，这里显式写死，避免浏览器差异 */
        region.setAttribute('role', 'status');
        region.setAttribute('aria-live', 'polite');
        region.setAttribute('aria-atomic', 'false');
        document.body.appendChild(region);
        return region;
    }

    function showToast(message, type, timeout) {
        var text = (message === null || message === undefined) ? '' : String(message);
        if (!text) { return null; }
        var kind = TYPES[type] ? type : 'info';
        var region = ensureRegion();

        var item = document.createElement('div');
        item.className = 'toast toast--' + kind;
        item.textContent = text;
        region.appendChild(item);

        var ms = (typeof timeout === 'number' && timeout > 0) ? timeout : DEFAULT_TIMEOUT;
        window.setTimeout(function () {
            item.classList.add('is-out');
            window.setTimeout(function () {
                if (item.parentNode) { item.parentNode.removeChild(item); }
            }, 220);
        }, ms);

        return item;
    }

    window.showToast = showToast;
})();
