(function () {
  "use strict";

  /* ------------------------------------------------------------------
     1. Theme toggle (syncs cleanly with system preference)
     ------------------------------------------------------------------ */
  var THEME_KEY = "theme";
  var root = document.documentElement;
  var themeBtn = document.getElementById("theme-toggle");
  var lightQuery = window.matchMedia("(prefers-color-scheme: light)");

  function getSystemTheme() {
    return lightQuery.matches ? "light" : "dark";
  }

  function getEffectiveTheme() {
    return root.getAttribute("data-theme") || getSystemTheme();
  }

  function saveTheme(value) {
    try {
      if (value) localStorage.setItem(THEME_KEY, value);
      else localStorage.removeItem(THEME_KEY);
    } catch (_err) {
      /* ignore storage errors in restricted browsing modes */
    }
  }

  if (themeBtn) {
    themeBtn.addEventListener("click", function () {
      var target = getEffectiveTheme() === "dark" ? "light" : "dark";
      if (target === getSystemTheme()) {
        root.removeAttribute("data-theme");
        saveTheme(null);
      } else {
        root.setAttribute("data-theme", target);
        saveTheme(target);
      }
    });
  }

  if (lightQuery.addEventListener) {
    lightQuery.addEventListener("change", function () {
      var explicit = root.getAttribute("data-theme");
      if (explicit && explicit === getSystemTheme()) {
        root.removeAttribute("data-theme");
        saveTheme(null);
      }
    });
  }

  /* ------------------------------------------------------------------
     2. Copy buttons
     ------------------------------------------------------------------ */
  function fallbackCopy(text) {
    var ta = document.createElement("textarea");
    ta.value = text;
    ta.setAttribute("readonly", "");
    ta.style.position = "fixed";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.select();
    try {
      document.execCommand("copy");
    } finally {
      document.body.removeChild(ta);
    }
  }

  document.querySelectorAll("[data-copy-target]").forEach(function (button) {
    button.addEventListener("click", function () {
      var targetId = button.getAttribute("data-copy-target");
      var codeEl = targetId ? document.getElementById(targetId) : null;
      if (!codeEl) return;

      var text = codeEl.textContent || "";
      var label = button.querySelector(".copy-label");
      var markCopied = function () {
        button.classList.add("is-copied");
        if (label) label.textContent = "Copied";
        window.clearTimeout(button._copyTimer);
        button._copyTimer = window.setTimeout(function () {
          button.classList.remove("is-copied");
          if (label) label.textContent = "Copy";
        }, 1600);
      };

      if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(text).then(markCopied, function () {
          fallbackCopy(text);
          markCopied();
        });
      } else {
        fallbackCopy(text);
        markCopied();
      }
    });
  });

  /* ------------------------------------------------------------------
     3. Restrained Hero Ridge Parallax & Elevation Rail Scroll-Spy
     ------------------------------------------------------------------ */
  var reducedMotionQuery = window.matchMedia("(prefers-reduced-motion: reduce)");
  var sections = Array.prototype.slice.call(document.querySelectorAll("[data-track-section]"));
  var stops = Array.prototype.slice.call(document.querySelectorAll(".elevation-stop"));
  var progressBar = document.getElementById("elevation-progress");
  var ridges = Array.prototype.slice.call(document.querySelectorAll("[data-parallax]")).map(function (el) {
    return {
      el: el,
      speed: parseFloat(el.getAttribute("data-parallax") || "0")
    };
  });

  var rafPending = false;
  var lastActiveId = "";

  function clamp(val, min, max) {
    return Math.max(min, Math.min(max, val));
  }

  function updateScroll() {
    rafPending = false;

    var scrollY = window.scrollY || window.pageYOffset || 0;
    var vh = window.innerHeight || 800;
    var docHeight = Math.max(1, document.documentElement.scrollHeight - vh);
    var progress = clamp(scrollY / docHeight, 0, 1);

    if (progressBar) {
      progressBar.style.height = (progress * 100).toFixed(1) + "%";
    }

    if (sections.length > 0 && stops.length > 0) {
      var refLine = vh * 0.36;
      var activeId = sections[0].getAttribute("data-track-section") || "";

      if (progress >= 0.96) {
        activeId = sections[sections.length - 1].getAttribute("data-track-section") || activeId;
      } else {
        for (var i = 0; i < sections.length; i++) {
          if (sections[i].getBoundingClientRect().top <= refLine) {
            activeId = sections[i].getAttribute("data-track-section") || activeId;
          }
        }
      }

      if (activeId !== lastActiveId) {
        lastActiveId = activeId;
        stops.forEach(function (stop) {
          if (stop.getAttribute("data-section") === activeId) stop.classList.add("is-active");
          else stop.classList.remove("is-active");
        });
      }
    }

    if (reducedMotionQuery.matches) {
      ridges.forEach(function (item) {
        item.el.style.transform = "";
      });
      return;
    }

    if (scrollY < vh * 1.4) {
      ridges.forEach(function (item) {
        var shiftY = clamp(scrollY * item.speed * 0.16, 0, 22);
        item.el.style.transform = "translate3d(0, " + shiftY.toFixed(1) + "px, 0)";
      });
    }
  }

  function scheduleUpdate() {
    if (!rafPending) {
      rafPending = true;
      window.requestAnimationFrame(updateScroll);
    }
  }

  window.addEventListener("scroll", scheduleUpdate, { passive: true });
  window.addEventListener("resize", scheduleUpdate, { passive: true });
  if (reducedMotionQuery.addEventListener) {
    reducedMotionQuery.addEventListener("change", scheduleUpdate);
  }

  updateScroll();
})();
