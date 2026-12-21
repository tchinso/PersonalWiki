(function () {
  function copyWithFallback(text) {
    const helper = document.createElement("textarea");
    helper.value = text;
    helper.setAttribute("readonly", "");
    helper.style.position = "fixed";
    helper.style.top = "-1000px";
    helper.style.left = "-1000px";
    const activeElement = document.activeElement;
    const selection = document.getSelection ? document.getSelection() : null;
    const ranges = [];
    if (selection) {
      for (let index = 0; index < selection.rangeCount; index += 1) {
        ranges.push(selection.getRangeAt(index).cloneRange());
      }
    }
    document.body.appendChild(helper);
    helper.select();

    let copied = false;
    try {
      copied = document.execCommand("copy");
    } catch (_error) {
      copied = false;
    } finally {
      document.body.removeChild(helper);
      if (selection) {
        selection.removeAllRanges();
        for (const range of ranges) {
          selection.addRange(range);
        }
      }
      if (activeElement && typeof activeElement.focus === "function") {
        activeElement.focus({ preventScroll: true });
      }
    }
    return copied;
  }

  async function copyText(text) {
    if (!text) {
      return false;
    }
    if (navigator.clipboard && navigator.clipboard.writeText) {
      try {
        await navigator.clipboard.writeText(text);
        return true;
      } catch (_error) {
        return copyWithFallback(text);
      }
    }
    return copyWithFallback(text);
  }

  function setupSyntaxCopyButtons() {
    const buttons = document.querySelectorAll(".syntax-copy");
    for (const button of buttons) {
      button.addEventListener("click", async () => {
        const fallback = button.querySelector("code");
        const text = button.dataset.copy || (fallback ? fallback.textContent : "");
        const copied = await copyText(text);
        if (!copied) {
          return;
        }

        button.classList.add("copied");
        window.setTimeout(() => {
          button.classList.remove("copied");
        }, 1200);
      });
    }
  }

  function setupCodeCopyButtons(root) {
    if (!root || !root.querySelectorAll) {
      return;
    }
    for (const code of root.querySelectorAll(".markdown-body pre > code")) {
      const pre = code.parentElement;
      if (!pre || pre.closest(".code-block")) {
        continue;
      }
      const wrapper = document.createElement("div");
      wrapper.className = "code-block";
      const button = document.createElement("button");
      button.type = "button";
      button.className = "code-copy";
      button.textContent = "복사";
      button.setAttribute("aria-label", "코드 복사");
      button.disabled = code.textContent === "";
      let timer = null;
      let request = 0;
      button.addEventListener("click", async () => {
        const current = ++request;
        clearTimeout(timer);
        const copied = await copyText(code.textContent);
        if (current !== request) {
          return;
        }
        button.textContent = copied ? "복사됨" : "복사 실패";
        button.classList.toggle("copied", copied);
        timer = window.setTimeout(() => {
          button.textContent = "복사";
          button.classList.remove("copied");
        }, 1200);
      });
      pre.parentNode.insertBefore(wrapper, pre);
      wrapper.appendChild(button);
      wrapper.appendChild(pre);
    }
  }

  function initialize() {
    setupSyntaxCopyButtons();
    setupCodeCopyButtons(document);
    const preview = document.getElementById("preview");
    if (preview && typeof MutationObserver === "function") {
      const observer = new MutationObserver(() => setupCodeCopyButtons(preview));
      observer.observe(preview, { childList: true });
    }
  }

  function toggleSpoiler(node) {
    if (!node) {
      return;
    }
    const revealed = node.classList.toggle("revealed");
    node.setAttribute("aria-pressed", revealed ? "true" : "false");
  }

  document.addEventListener("click", (event) => {
    const target = event.target.closest(".spoiler");
    if (!target) {
      return;
    }
    toggleSpoiler(target);
  });

  document.addEventListener("keydown", (event) => {
    if (event.key !== "Enter" && event.key !== " ") {
      return;
    }
    const target = event.target.closest(".spoiler");
    if (!target) {
      return;
    }
    event.preventDefault();
    toggleSpoiler(target);
  });

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initialize, { once: true });
  } else {
    initialize();
  }
})();
