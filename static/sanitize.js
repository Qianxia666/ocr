/*!
 * 前端输出安全工具（P4 · 修复 S-03 存储型 XSS）
 *
 * 所有不可信文本（任务 OCR 结果、文件名、用户名、错误信息、后台配置的
 * 公告/用户协议 Markdown 等）在进入 innerHTML 或模板字符串前，必须收敛到
 * 下面两个函数之一：
 *
 *   escapeHtml(value)  —— 纯文本字段：转为 HTML 实体后再拼进模板字符串
 *   purifyHtml(html)   —— 富文本字段：DOMPurify 白名单净化后写入 innerHTML
 *
 * 降级策略：DOMPurify 未加载（CDN 不可达 / SRI 校验失败）时，purifyHtml
 * 退化为「转义 + 换行」，宁可少渲染也绝不回落到原始 HTML。
 *
 * 依赖：DOMPurify（固定版本 + SRI，见各模板 <head>）
 * 许可证：本项目 GPL-3.0；DOMPurify 为 Apache-2.0 / MPL-2.0 双许可，兼容。
 */
(function (global) {
  'use strict';

  // 白名单：只放行 HTML + MathML（KaTeX 公式需要），禁用 SVG 与 <style> 标签。
  // 注意：style 属性保留，KaTeX 的排版依赖它；DOMPurify 会移除其中的危险表达式。
  var SANITIZE_CONFIG = {
    USE_PROFILES: { html: true, mathMl: true },
    FORBID_TAGS: ['style'],
    ALLOW_DATA_ATTR: false
  };

  function escapeHtml(value) {
    return String(value === null || value === undefined ? '' : value)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function isPurifierReady() {
    return typeof global.DOMPurify !== 'undefined' &&
      global.DOMPurify !== null &&
      typeof global.DOMPurify.sanitize === 'function';
  }

  function purifyHtml(html) {
    var source = String(html === null || html === undefined ? '' : html);
    if (isPurifierReady()) {
      return global.DOMPurify.sanitize(source, SANITIZE_CONFIG);
    }
    // 降级：只输出纯文本（换行用 <br> 保留），不带任何原始标签
    return escapeHtml(source).replace(/\n/g, '<br>');
  }

  global.escapeHtml = escapeHtml;
  global.purifyHtml = purifyHtml;
  global.isPurifierReady = isPurifierReady;

  // 便于 Node 环境下的单元测试（浏览器中 module 不存在，直接跳过）
  if (typeof module !== 'undefined' && module.exports) {
    module.exports = {
      escapeHtml: escapeHtml,
      purifyHtml: purifyHtml,
      isPurifierReady: isPurifierReady,
      SANITIZE_CONFIG: SANITIZE_CONFIG
    };
  }
})(typeof window !== 'undefined' ? window : globalThis);
