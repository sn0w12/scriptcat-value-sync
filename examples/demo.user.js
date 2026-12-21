// ==UserScript==
// @name         Value Sync Demo
// @namespace    https://example.local/value-sync-demo
// @version      1.0.0
// @description  Shares a name and counter across browsers through ScriptCat Value Sync.
// @match        https://example.com/*
// @grant        GM_getValue
// @grant        GM_setValue
// @grant        GM_deleteValue
// @grant        GM_addValueChangeListener
// @storageName  vsync-default
// ==/UserScript==

(() => {
  "use strict";

  const NAME_KEY = "demo.name";
  const COUNT_KEY = "demo.count";

  const panel = document.createElement("div");
  panel.style.cssText = "position:fixed;right:16px;top:16px;z-index:2147483647;display:flex;gap:8px;align-items:center;padding:10px 12px;background:#fff;color:#111;border:1px solid #ccc;border-radius:8px;font:14px sans-serif;box-shadow:0 2px 8px rgba(0,0,0,.15)";

  const nameInput = document.createElement("input");
  nameInput.placeholder = "Name";
  nameInput.value = GM_getValue(NAME_KEY, "");

  const incrementButton = document.createElement("button");
  incrementButton.textContent = "+1";

  const resetButton = document.createElement("button");
  resetButton.textContent = "Reset";

  const output = document.createElement("span");

  function render() {
    const name = GM_getValue(NAME_KEY, "") || "anonymous";
    const count = Number(GM_getValue(COUNT_KEY, 0));
    output.textContent = name + ": " + count;
  }

  nameInput.addEventListener("input", () => {
    if (nameInput.value) {
      GM_setValue(NAME_KEY, nameInput.value);
    } else {
      GM_deleteValue(NAME_KEY);
    }
    render();
  });

  incrementButton.addEventListener("click", () => {
    const count = Number(GM_getValue(COUNT_KEY, 0));
    GM_setValue(COUNT_KEY, count + 1);
    render();
  });

  resetButton.addEventListener("click", () => {
    GM_setValue(COUNT_KEY, 0);
    GM_deleteValue(NAME_KEY);
    nameInput.value = "";
    render();
  });

  GM_addValueChangeListener(NAME_KEY, (_key, _oldValue, newValue) => {
    if (document.activeElement !== nameInput) {
      nameInput.value = typeof newValue === "string" ? newValue : "";
    }
    render();
  });

  GM_addValueChangeListener(COUNT_KEY, render);

  panel.append(nameInput, incrementButton, resetButton, output);
  document.body.append(panel);
  render();
})();
