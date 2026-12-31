(function () {
  var nodes = Array.prototype.slice.call(document.querySelectorAll("pre.mermaid"));
  if (!nodes.length || typeof mermaid === "undefined") return;

  var sources = nodes.map(function (n) {
    return n.textContent;
  });

  function currentTheme() {
    return document.documentElement.dataset.theme === "dark" ? "dark" : "default";
  }

  function render(theme) {
    mermaid.initialize({
      startOnLoad: false,
      securityLevel: "loose",
      theme: theme,
      maxTextSize: 500000,
      themeVariables: { fontSize: "15px" },
      flowchart: { useMaxWidth: true, htmlLabels: true },
      sequence: { useMaxWidth: true },
      gantt: { useMaxWidth: true },
      er: { useMaxWidth: true },
      class: { useMaxWidth: true },
      state: { useMaxWidth: true }
    });
    nodes.forEach(function (n, i) {
      n.removeAttribute("data-processed");
      n.textContent = sources[i];
    });
    mermaid.run({ nodes: nodes, suppressErrors: true }).catch(function (e) {
      console.error("mermaid render failed:", e);
    });
  }

  var rendered = currentTheme();
  render(rendered);

  new MutationObserver(function () {
    var t = currentTheme();
    if (t !== rendered) {
      rendered = t;
      render(t);
    }
  }).observe(document.documentElement, { attributes: true, attributeFilter: ["data-theme"] });
})();
