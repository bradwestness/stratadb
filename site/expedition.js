(function () {
  "use strict";

  /* ------------------------------------------------------------------
     1. Theme toggle (Daylight Field Atlas <-> Cavern Night Descent)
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
      /* ignore storage errors in private mode */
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
     2. Tactile mechanical Copy buttons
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
     3. Geological Strata Parallax + Rappelling Carabiner Altimeter
     ------------------------------------------------------------------ */
  var reducedMotionQuery = window.matchMedia("(prefers-reduced-motion: reduce)");
  var strataSections = Array.prototype.slice.call(document.querySelectorAll(".stratum[data-stratum-name]"));
  var parallaxNodes = Array.prototype.slice.call(document.querySelectorAll("[data-parallax]")).map(function (el) {
    return {
      el: el,
      speed: parseFloat(el.getAttribute("data-parallax") || "0"),
      anchor: el.closest(".stratum, .stratum-seam") || el
    };
  });

  var pitonStops = Array.prototype.slice.call(document.querySelectorAll(".piton-stop"));
  var belayCarriage = document.getElementById("belay-carriage");
  var rappelTrack = document.querySelector(".rappel-track");
  var altimeterNeedle = document.getElementById("altimeter-needle");

  var headerLayerName = document.getElementById("header-layer-name");
  var headerDepthVal = document.getElementById("header-depth-val");
  var railLayer = document.getElementById("rail-layer");
  var railDepth = document.getElementById("rail-depth");
  var railTemp = document.getElementById("rail-temp");

  var rafPending = false;
  var lastActiveIndex = -1;

  function clamp(val, min, max) {
    return Math.max(min, Math.min(max, val));
  }

  function updateExpedition() {
    rafPending = false;

    var scrollY = window.scrollY || window.pageYOffset || 0;
    var vh = window.innerHeight || 800;
    var docHeight = Math.max(1, document.documentElement.scrollHeight - vh);
    var progress = clamp(scrollY / docHeight, 0, 1);

    /* Move descending carabiner & rotate brass altimeter needle */
    if (belayCarriage && rappelTrack) {
      var trackHeight = rappelTrack.clientHeight || 0;
      var maxTravel = Math.max(0, trackHeight - 62);
      var yPos = progress * maxTravel;
      belayCarriage.style.transform = "translate3d(-50%, " + yPos.toFixed(1) + "px, 0)";
    }

    if (altimeterNeedle) {
      var angle = -135 + progress * 270;
      altimeterNeedle.setAttribute("transform", "rotate(" + angle.toFixed(1) + " 22 22)");
    }

    /* Determine active Earth stratum based on viewport reference line */
    var refLine = vh * 0.38;
    var activeIndex = 0;

    if (progress >= 0.96 && strataSections.length > 0) {
      activeIndex = strataSections.length - 1;
    } else {
      for (var i = 0; i < strataSections.length; i++) {
        var rect = strataSections[i].getBoundingClientRect();
        if (rect.top <= refLine) {
          activeIndex = i;
        }
      }
    }

    if (activeIndex !== lastActiveIndex && strataSections[activeIndex]) {
      lastActiveIndex = activeIndex;
      var activeSection = strataSections[activeIndex];
      var name = activeSection.getAttribute("data-stratum-name") || "SUMMIT";
      var depth = activeSection.getAttribute("data-depth") || "+4,810 m";
      var temp = activeSection.getAttribute("data-temp") || "";

      if (headerLayerName) headerLayerName.textContent = name;
      if (headerDepthVal) headerDepthVal.textContent = depth;
      if (railLayer) railLayer.textContent = name;
      if (railDepth) railDepth.textContent = depth;
      if (railTemp) railTemp.textContent = temp;

      pitonStops.forEach(function (stop, idx) {
        if (idx === activeIndex) stop.classList.add("is-active");
        else stop.classList.remove("is-active");
      });
    }

    /* Multi-layer parallax transforms (disabled when reduced-motion is on) */
    if (reducedMotionQuery.matches) {
      parallaxNodes.forEach(function (item) {
        item.el.style.transform = "";
      });
      return;
    }

    var normVh = Math.min(vh, 1100);
    for (var p = 0; p < parallaxNodes.length; p++) {
      var node = parallaxNodes[p];
      var anchorRect = node.anchor.getBoundingClientRect();

      /* Skip elements far outside viewport for smooth 60fps performance */
      if (anchorRect.bottom < -220 || anchorRect.top > vh + 220) continue;

      /* Normalize relative to viewport center so shifts stay smooth and bounded */
      var centerDelta = (anchorRect.top + anchorRect.height * 0.5) - normVh * 0.5;
      var maxShift = node.anchor.classList.contains("stratum-seam") ? 18 : 56;
      var shiftY = clamp(centerDelta * node.speed * -0.28, -maxShift, maxShift);
      node.el.style.transform = "translate3d(0, " + shiftY.toFixed(1) + "px, 0)";
    }
  }

  function scheduleUpdate() {
    if (!rafPending) {
      rafPending = true;
      window.requestAnimationFrame(updateExpedition);
    }
  }

  window.addEventListener("scroll", scheduleUpdate, { passive: true });
  window.addEventListener("resize", scheduleUpdate, { passive: true });
  if (reducedMotionQuery.addEventListener) {
    reducedMotionQuery.addEventListener("change", scheduleUpdate);
  }

  updateExpedition();
})();
