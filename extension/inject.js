// inject.js — runs in the page's main world.
//
// Watches fetch() and XHR for HLS playlists (.m3u8) and direct media files
// (mp4/webm/m4s). When seen, posts the URL up to the content script via
// window.postMessage. Content scripts can't easily hook fetch in the page
// world, so we have this tiny shim.

(() => {
  if (window.__subsyncInjected) return;
  window.__subsyncInjected = true;
  console.log("[SubSync inject] page-world sniffer active in", location.href);

  const MEDIA_RE = /\.(m3u8|mpd)(\?|#|$)/i;

  function report(url, kind) {
    try {
      const abs = new URL(url, location.href).href;
      window.postMessage(
        { source: "subsync-inject", kind, url: abs },
        "*"
      );
    } catch {}
  }

  const _fetch = window.fetch;
  if (_fetch) {
    window.fetch = function (input, init) {
      try {
        const u = typeof input === "string" ? input : input?.url;
        if (u && MEDIA_RE.test(u)) report(u, "fetch");
      } catch {}
      return _fetch.apply(this, arguments);
    };
  }

  const _open = XMLHttpRequest.prototype.open;
  XMLHttpRequest.prototype.open = function (method, url) {
    try {
      if (url && MEDIA_RE.test(url)) report(url, "xhr");
    } catch {}
    return _open.apply(this, arguments);
  };

  // Some players assign <video src="..."> or <source src="...">. Watch them.
  const _setAttr = Element.prototype.setAttribute;
  Element.prototype.setAttribute = function (name, value) {
    try {
      if (
        (this.tagName === "VIDEO" || this.tagName === "SOURCE") &&
        name === "src" &&
        value &&
        MEDIA_RE.test(value)
      ) {
        report(value, "element");
      }
    } catch {}
    return _setAttr.apply(this, arguments);
  };
})();
