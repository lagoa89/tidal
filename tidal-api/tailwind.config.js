/** @type {import('tailwindcss').Config} */
module.exports = {
  darkMode: "class",
  content: ["./templates/**/*.html"],
  theme: {
    extend: {
      colors: {
        tidal: {
          // Dark blues for backgrounds, text, and primary actions
          900: "#0f172a", // Deepest Navy (Backgrounds)
          800: "#1e3a8a", // Ocean Blue (Headers)
          700: "#1d4ed8", // Primary Blue (Buttons)

          // Teals for accents, icons, and gradients
          500: "#14b8a6", // Tidal Teal (Primary Accent)
          400: "#2dd4bf", // Bright Teal (Hover states)
          300: "#5eead4", // Light Teal (Highlights)

          // Light shades for backgrounds and borders
          100: "#ccfbf1", // Very light teal (Background tints)
          50: "#f0fdfa", // Almost white (Card backgrounds)
        },
        foam: {
          50: "#ecfeff",
          100: "#cffafe",
          200: "#a5f3fc",
          300: "#67e8f9",
          400: "#22d3ee",
          500: "#06b6d4",
          600: "#0891b2",
          700: "#0e7490",
          800: "#155e75",
          900: "#164e63",
          950: "#083344",
        },
      },
    },
  },
  plugins: [],
};
