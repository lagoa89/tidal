/**
 * Tidal Admin Dashboard - Client-side JavaScript
 *
 * FOUC Prevention:
 * To prevent a flash of unstyled content when dark mode is active,
 * place the following inline script in the <head> of your HTML,
 * BEFORE any stylesheet links:
 *
 *   <script>
 *     if (localStorage.getItem('theme') === 'dark' ||
 *         (!localStorage.getItem('theme') && window.matchMedia('(prefers-color-scheme: dark)').matches)) {
 *       document.documentElement.classList.add('dark');
 *     }
 *   </script>
 */

(function () {
  'use strict';

  // ---------------------------------------------------------------------------
  // Theme toggle
  // ---------------------------------------------------------------------------

  /**
   * Toggle between dark and light themes.
   * Persists the choice to localStorage and updates the `dark` class on <html>.
   */
  function toggleTheme() {
    var root = document.documentElement;
    var isDark = root.classList.toggle('dark');
    localStorage.setItem('theme', isDark ? 'dark' : 'light');
  }

  // ---------------------------------------------------------------------------
  // Mobile sidebar toggle
  // ---------------------------------------------------------------------------

  /**
   * Toggle the mobile sidebar open/closed.
   * Expects an element with id="sidebar" and an optional overlay with
   * id="sidebar-overlay".
   */
  function toggleSidebar() {
    var sidebar = document.getElementById('sidebar');
    var overlay = document.getElementById('sidebar-overlay');

    if (sidebar) {
      sidebar.classList.toggle('-translate-x-full');
    }
    if (overlay) {
      overlay.classList.toggle('hidden');
    }
  }

  // ---------------------------------------------------------------------------
  // HTMX integration
  // ---------------------------------------------------------------------------

  /**
   * Re-initialize any dynamic elements after HTMX swaps new content into
   * the DOM.  Add per-component init calls here as the dashboard grows.
   */
  function initDynamicElements() {
    // Placeholder: add initialization for tooltips, dropdowns, charts, etc.
  }

  document.addEventListener('htmx:afterSwap', function () {
    initDynamicElements();
  });

  // Run once on initial page load as well.
  document.addEventListener('DOMContentLoaded', function () {
    initDynamicElements();
  });

  // ---------------------------------------------------------------------------
  // Expose public API on window
  // ---------------------------------------------------------------------------

  window.toggleTheme = toggleTheme;
  window.toggleSidebar = toggleSidebar;
})();
