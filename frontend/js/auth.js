/**
 * User Authentication & PostgreSQL SLA Tier Synchronization Controller.
 */

import { loginUser, updateUserTier } from "./api.js";

export function createAuthController({ el, state, logger }) {
  function updateAuthUI() {
    el.headerUserEmail.textContent = state.userEmail;
    if (state.slaTier === "premium") {
      el.headerUserTier.textContent = "PREMIUM SLA";
      el.headerUserTier.className = "user-tier-badge badge-premium";
    } else {
      el.headerUserTier.textContent = "FREE TIER";
      el.headerUserTier.className = "user-tier-badge badge-free";
    }

    el.dbVerifiedTierDisplay.textContent = state.slaTier.toUpperCase();
    el.customEmailInput.value = state.userEmail;

    if (state.userEmail === "alice@example.com") {
      el.quickUserAlice.classList.add("active");
      el.quickUserBob.classList.remove("active");
    } else if (state.userEmail === "bob@example.com") {
      el.quickUserBob.classList.add("active");
      el.quickUserAlice.classList.remove("active");
    } else {
      el.quickUserAlice.classList.remove("active");
      el.quickUserBob.classList.remove("active");
    }

    if (state.slaTier === "premium") {
      el.slaPremiumBtn.classList.add("active");
      el.slaFreeBtn.classList.remove("active");
    } else {
      el.slaFreeBtn.classList.add("active");
      el.slaPremiumBtn.classList.remove("active");
    }
  }

  function applyUserAuthData(data) {
    state.userEmail = data.email;
    state.slaTier = (data.subscription_tier || "premium").toLowerCase();
    updateAuthUI();
  }

  async function syncUserAuth(email) {
    try {
      const data = await loginUser(email);
      applyUserAuthData(data);
      logger.logMessage(
        "AUTH",
        `Authenticated as ${data.email} (${data.subscription_tier.toUpperCase()} via PostgreSQL)`
      );
    } catch (err) {
      console.warn("Auth sync warning:", err);
      state.userEmail = email;
      state.slaTier = email.includes("bob") ? "free" : "premium";
      updateAuthUI();
    }
  }

  function bindEvents() {
    el.userAuthBtn.addEventListener("click", () => {
      el.loginModal.classList.remove("hidden");
    });

    el.closeLoginModalBtn.addEventListener("click", () => {
      el.loginModal.classList.add("hidden");
    });

    el.loginModal.addEventListener("click", (e) => {
      if (e.target === el.loginModal) {
        el.loginModal.classList.add("hidden");
      }
    });

    el.quickUserAlice.addEventListener("click", () => {
      syncUserAuth("alice@example.com");
      el.loginModal.classList.add("hidden");
    });

    el.quickUserBob.addEventListener("click", () => {
      syncUserAuth("bob@example.com");
      el.loginModal.classList.add("hidden");
    });

    el.btnCustomLogin.addEventListener("click", () => {
      const email = el.customEmailInput.value.trim();
      if (!email || !email.includes("@")) {
        alert("Please enter a valid email address.");
        return;
      }
      syncUserAuth(email);
      el.loginModal.classList.add("hidden");
    });

    el.btnToggleTier.addEventListener("click", async () => {
      const newTier = state.slaTier === "premium" ? "free" : "premium";
      try {
        const data = await updateUserTier(state.userEmail, newTier);
        applyUserAuthData(data);
        logger.logMessage(
          "AUTH",
          `PostgreSQL user ${state.userEmail} updated to ${data.subscription_tier.toUpperCase()}`
        );
      } catch (err) {
        alert(`Failed to update tier: ${err.message}`);
      }
    });

    el.slaFreeBtn.addEventListener("click", () => {
      if (state.slaTier !== "free") {
        syncUserAuth("bob@example.com");
      }
    });

    el.slaPremiumBtn.addEventListener("click", () => {
      if (state.slaTier !== "premium") {
        syncUserAuth("alice@example.com");
      }
    });
  }

  bindEvents();
  return { syncUserAuth, updateAuthUI };
}
